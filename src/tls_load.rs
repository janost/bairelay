//! The TLS material that the config names, for RTSPS and for the MQTT client. Errors name the path or
//! the config field, never the PEM text.

use std::fs;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use bairelay_rtsp::server::{ClientAuthMode, TlsConfig};
use rustls::RootCertStore;
use rustls::pki_types::pem::{PemObject, SectionKind};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use crate::config::{Config, TlsClientAuth};

/// `None` without `certificate`.
pub fn load_rtsp_tls(config: &Config) -> Result<Option<TlsConfig>> {
	let Some(cert_path) = &config.certificate else {
		return Ok(None);
	};
	let ca_path = config.tls_client_ca.as_deref();
	load_server_tls(cert_path, config.tls_client_auth, ca_path).map(Some)
}

fn load_server_tls(
	cert_path: &str,
	tls_client_auth: TlsClientAuth,
	client_ca_path: Option<&str>,
) -> Result<TlsConfig> {
	let pem = fs::read(cert_path)
		.with_context(|| format!("failed to read TLS cert PEM: {}", pem_label(cert_path)))?;
	let PemItems { certs: chain, key } = parse_pem(&pem, cert_path)?;
	if chain.is_empty() {
		return Err(anyhow!("TLS cert PEM has no certificate: {cert_path}"));
	}
	let key = key.ok_or_else(|| anyhow!("TLS cert PEM has no private key: {cert_path}"))?;

	let client_auth = client_auth_mode(tls_client_auth, client_ca_path)?;
	TlsConfig::build(chain, key, client_auth)
		.with_context(|| format!("invalid TLS config (cert {cert_path})"))
}

fn client_auth_mode(auth: TlsClientAuth, ca_path: Option<&str>) -> Result<ClientAuthMode> {
	let roots = || {
		let ca_path = ca_path.ok_or_else(|| {
			anyhow!(
				"internal: tls_client_auth requires tls_client_ca; \
				 should have been caught by config validation"
			)
		})?;
		let pem = fs::read(ca_path)
			.with_context(|| format!("failed to read tls_client_ca: {}", pem_label(ca_path)))?;
		parse_roots("tls_client_ca", ca_path, &pem).map(Arc::new)
	};
	Ok(match auth {
		TlsClientAuth::None => ClientAuthMode::None,
		TlsClientAuth::Request => ClientAuthMode::Request { roots: roots()? },
		TlsClientAuth::Require => ClientAuthMode::Require { roots: roots()? },
	})
}

struct PemItems {
	certs: Vec<CertificateDer<'static>>,
	key: Option<PrivateKeyDer<'static>>,
}

fn parse_pem(pem: &[u8], label: &str) -> Result<PemItems> {
	let mut certs = Vec::new();
	let mut key = None;
	for item in <(SectionKind, Vec<u8>)>::pem_slice_iter(pem) {
		let (kind, der) = item.with_context(|| format!("PEM parse error in {label}"))?;
		let new_key = match kind {
			SectionKind::Certificate => {
				certs.push(CertificateDer::from(der));
				continue;
			}
			SectionKind::RsaPrivateKey => PrivateKeyDer::Pkcs1(der.into()),
			SectionKind::PrivateKey => PrivateKeyDer::Pkcs8(der.into()),
			SectionKind::EcPrivateKey => PrivateKeyDer::Sec1(der.into()),
			_ => continue,
		};
		set_key_or_reject(&mut key, new_key, label)?;
	}
	Ok(PemItems { certs, key })
}

/// Otherwise the last key would win, and rustls would only say that it does not match.
fn set_key_or_reject(
	slot: &mut Option<PrivateKeyDer<'static>>,
	new_key: PrivateKeyDer<'static>,
	cert_path: &str,
) -> Result<()> {
	if slot.is_some() {
		return Err(anyhow!(
			"TLS cert PEM contains more than one private key: {cert_path}"
		));
	}
	*slot = Some(new_key);
	Ok(())
}

/// `value` is the path or the inline PEM that the config `field` holds.
fn parse_roots(field: &str, value: &str, pem: &[u8]) -> Result<RootCertStore> {
	let source = pem_label(value);
	let certs = parse_pem(pem, &format!("{field}: {source}"))?.certs;
	if certs.is_empty() {
		return Err(anyhow!("{field} has no certificates: {source}"));
	}
	let mut roots = RootCertStore::empty();
	for der in certs {
		roots
			.add(der)
			.with_context(|| format!("{field}: unusable CA certificate in {source}"))?;
	}
	Ok(roots)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttTls {
	pub ca_pem: String,
	/// Certificate and private key, both PEM.
	pub client_auth: Option<(String, String)>,
}

/// A value with a `-----BEGIN` marker is inline PEM, anything else is a path.
pub fn read_pem_source(field: &str, value: &str) -> Result<String> {
	if value.contains("-----BEGIN") {
		return Ok(value.to_string());
	}
	let label = pem_label(value);
	let bytes = fs::read(value).with_context(|| format!("failed to read {field}: {label}"))?;
	String::from_utf8(bytes).map_err(|_| anyhow!("{field} is not a PEM text file: {label}"))
}

/// `None` without TLS. Runs the checks that the MQTT client's rustls setup does, so a bad certificate
/// fails at startup and in `check-config`, not on every connect.
pub fn load_mqtt_tls(
	tls: Option<bool>,
	ca: Option<&str>,
	client_auth: Option<(&str, &str)>,
) -> Result<Option<MqttTls>> {
	load_mqtt_tls_with(tls, ca, client_auth, || {
		bairelay_mqtt::system_ca_bundle().map_err(Into::into)
	})
}

/// The OS trust store is a parameter, so that tests do not need the host's.
fn load_mqtt_tls_with(
	tls: Option<bool>,
	ca: Option<&str>,
	client_auth: Option<(&str, &str)>,
	system_bundle: impl FnOnce() -> Result<String>,
) -> Result<Option<MqttTls>> {
	if tls == Some(false) && ca.is_some() {
		return Err(anyhow!(
			"[mqtt] tls = false contradicts ca (which enables TLS); remove one of them"
		));
	}
	let ca_pem = match ca {
		Some(ca) => {
			let pem = read_pem_source("[mqtt] ca", ca)?;
			parse_roots("[mqtt] ca", ca, pem.as_bytes())?;
			pem
		}
		None if tls == Some(true) => load_system_ca(system_bundle()?)?,
		None => {
			if client_auth.is_some() {
				return Err(anyhow!(
					"[mqtt] client_auth needs TLS: set tls = true (and ca, for a private CA)"
				));
			}
			return Ok(None);
		}
	};
	let client_auth = match client_auth {
		None => None,
		Some((cert, key)) => {
			let cert_pem = read_pem_source("[mqtt] client_auth certificate", cert)?;
			let chain = parse_pem(cert_pem.as_bytes(), "[mqtt] client_auth certificate")?.certs;
			if chain.is_empty() {
				return Err(anyhow!(
					"[mqtt] client_auth certificate has no certificate: {}",
					pem_label(cert)
				));
			}
			let key_pem = read_pem_source("[mqtt] client_auth key", key)?;
			let Some(private_key) = parse_pem(key_pem.as_bytes(), "[mqtt] client_auth key")?.key
			else {
				return Err(anyhow!(
					"[mqtt] client_auth key has no private key: {}",
					pem_label(key)
				));
			};
			// The key must match the first certificate, as rustls checks when the MQTT client connects.
			// Explicit provider: `check-config` installs no global one.
			let provider = rustls::crypto::aws_lc_rs::default_provider();
			rustls::sign::CertifiedKey::from_der(chain, private_key, &provider).map_err(|e| {
				anyhow!(
					"[mqtt] client_auth: certificate and key don't form a usable pair ({e}): {} / {}",
					pem_label(cert),
					pem_label(key)
				)
			})?;
			Some((cert_pem, key_pem))
		}
	};
	Ok(Some(MqttTls {
		ca_pem,
		client_auth,
	}))
}

/// Skips unusable entries, as rumqttc does. An explicit `ca` is strict.
fn load_system_ca(ca_pem: String) -> Result<String> {
	let certs = parse_pem(ca_pem.as_bytes(), "system trust store")?.certs;
	let mut roots = RootCertStore::empty();
	let (usable, skipped) = roots.add_parsable_certificates(certs);
	if usable == 0 {
		return Err(anyhow!(
			"[mqtt] tls: the system trust store has no usable CA certificates"
		));
	}
	tracing::info!(
		usable,
		skipped,
		"MQTT TLS verifies the broker against the system trust store"
	);
	Ok(ca_pem)
}

/// For error texts: the path, but never inline text, even if its `-----BEGIN` line got lost.
fn pem_label(value: &str) -> &str {
	if value.contains("-----BEGIN") {
		"inline PEM"
	} else if value.contains('\n') || value.len() > 256 {
		"inline value without a -----BEGIN line"
	} else {
		value
	}
}

#[cfg(test)]
pub(crate) mod test_pki {
	use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, KeyUsagePurpose};

	pub(crate) struct Pki {
		pub ca_pem: String,
		pub client_cert_pem: String,
		pub client_key_pem: String,
	}

	impl Pki {
		pub(crate) fn generate() -> Self {
			let ca_kp = KeyPair::generate().unwrap();
			let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
			ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
			ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
			let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_kp).unwrap();
			let client_kp = KeyPair::generate().unwrap();
			let client = CertificateParams::new(vec!["bairelay".into()])
				.unwrap()
				.signed_by(&client_kp, &ca)
				.unwrap();
			Pki {
				ca_pem: ca.pem(),
				client_cert_pem: client.pem(),
				client_key_pem: client_kp.serialize_pem(),
			}
		}
	}
}

#[cfg(test)]
mod mqtt_tls_tests {
	use super::test_pki::Pki;
	use super::*;

	fn file(dir: &tempfile::TempDir, name: &str, body: &str) -> String {
		let p = dir.path().join(name);
		std::fs::write(&p, body).unwrap();
		p.to_string_lossy().into_owned()
	}

	#[test]
	fn no_ca_and_no_client_auth_is_plain_mqtt() {
		assert_eq!(load_mqtt_tls(None, None, None).unwrap(), None);
	}

	#[test]
	fn paths_are_read_and_validated() {
		let pki = Pki::generate();
		let dir = tempfile::tempdir().unwrap();
		let ca = file(&dir, "ca.pem", &pki.ca_pem);
		let cert = file(&dir, "c.pem", &pki.client_cert_pem);
		let key = file(&dir, "c.key", &pki.client_key_pem);
		let tls = load_mqtt_tls(None, Some(&ca), Some((&cert, &key)))
			.unwrap()
			.unwrap();
		assert_eq!(tls.ca_pem, pki.ca_pem);
		assert_eq!(
			tls.client_auth,
			Some((pki.client_cert_pem, pki.client_key_pem))
		);
	}

	#[test]
	fn mqtt_tls_rejects() {
		let pki = Pki::generate();
		let other_key = Pki::generate().client_key_pem;
		let dir = tempfile::tempdir().unwrap();
		let key_file = file(&dir, "ca.pem", &pki.client_key_pem);
		let broken = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
		let half_broken = file(&dir, "half.pem", &format!("{}{broken}", pki.ca_pem));
		let (ca, cert, key) = (
			pki.ca_pem.as_str(),
			pki.client_cert_pem.as_str(),
			pki.client_key_pem.as_str(),
		);
		for (case, tls, ca, client_auth, says) in [
			(
				"TLS off",
				None,
				None,
				Some((cert, key)),
				["client_auth", "needs TLS"],
			),
			(
				"TLS off, with a ca",
				Some(false),
				Some(ca),
				None,
				["tls = false", "contradicts ca"],
			),
			(
				"a ca file without a certificate",
				None,
				Some(&key_file),
				None,
				["ca has no certificates", &key_file],
			),
			(
				"a ca file with a broken certificate behind a good one",
				None,
				Some(&half_broken),
				None,
				["unusable CA certificate", &half_broken],
			),
			(
				"a missing ca file",
				None,
				Some("/nonexistent/ca.pem"),
				None,
				["[mqtt] ca", "/nonexistent/ca.pem"],
			),
			(
				"certificate and key swapped",
				None,
				Some(ca),
				Some((key, cert)),
				["client_auth certificate", "has no certificate"],
			),
			(
				"a certificate as the key",
				None,
				Some(ca),
				Some((cert, cert)),
				["client_auth key", "has no private key"],
			),
			(
				"the key of another certificate",
				None,
				Some(ca),
				Some((cert, &other_key)),
				["client_auth", "don't form a usable pair"],
			),
		] {
			let err = load_mqtt_tls(tls, ca, client_auth).expect_err(case);
			let err = err.to_string();
			assert!(says.iter().all(|s| err.contains(s)), "{case}: {err}");
		}
	}

	#[test]
	fn inline_pem_errors_do_not_echo_the_pem() {
		let pki = Pki::generate();
		let err = load_mqtt_tls(None, Some(&pki.client_key_pem), None)
			.expect_err("must fail")
			.to_string();
		assert!(err.contains("inline PEM"), "got: {err}");
		assert!(!err.contains("PRIVATE KEY"), "PEM leaked into error: {err}");
	}

	#[test]
	fn empty_system_trust_store_is_rejected() {
		let err = load_mqtt_tls_with(Some(true), None, None, || Ok(String::new()))
			.expect_err("must fail")
			.to_string();
		assert!(err.contains("no usable CA certificates"), "got: {err}");
	}

	#[test]
	fn tls_with_ca_uses_the_ca() {
		let pki = Pki::generate();
		let tls = load_mqtt_tls(Some(true), Some(&pki.ca_pem), None)
			.unwrap()
			.unwrap();
		assert_eq!(tls.ca_pem, pki.ca_pem);
	}

	#[test]
	fn tls_without_ca_accepts_client_auth() {
		let pki = Pki::generate();
		let auth = Some((pki.client_cert_pem.as_str(), pki.client_key_pem.as_str()));
		let store = pki.ca_pem.clone();
		let tls = load_mqtt_tls_with(Some(true), None, auth, || Ok(store))
			.unwrap()
			.unwrap();
		assert_eq!(tls.ca_pem, pki.ca_pem);
		assert_eq!(
			tls.client_auth,
			Some((pki.client_cert_pem, pki.client_key_pem))
		);
	}

	#[test]
	fn malformed_inline_value_is_not_echoed() {
		let pki = Pki::generate();
		let body: String = pki
			.client_key_pem
			.lines()
			.filter(|l| !l.starts_with("-----"))
			.collect::<Vec<_>>()
			.join("\n");
		let err = load_mqtt_tls(None, Some(&body), None)
			.expect_err("must fail")
			.to_string();
		assert!(err.contains("without a -----BEGIN line"), "got: {err}");
		assert!(!err.contains(&body[..20]), "key text leaked: {err}");
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, KeyUsagePurpose};
	use std::io::Write;
	use tempfile::NamedTempFile;

	fn write_temp_pem(contents: &[u8]) -> NamedTempFile {
		let mut f = NamedTempFile::new().unwrap();
		f.write_all(contents).unwrap();
		f.flush().unwrap();
		f
	}

	fn ca_and_server_bundle() -> (String, String) {
		// (server-bundle.pem, ca.pem)
		let ca_kp = KeyPair::generate().unwrap();
		let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
		ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
		ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
		let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_kp).unwrap();

		let server_kp = KeyPair::generate().unwrap();
		let server_params = CertificateParams::new(vec!["localhost".into()]).unwrap();
		let server = server_params.signed_by(&server_kp, &ca).unwrap();

		let server_bundle = format!("{}{}", server.pem(), server_kp.serialize_pem());
		let ca_pem = ca.pem();
		(server_bundle, ca_pem)
	}

	#[test]
	fn load_server_tls_accepts_a_bundle_with_and_without_client_auth() {
		let (bundle, ca) = ca_and_server_bundle();
		let bundle = write_temp_pem(bundle.as_bytes());
		let ca = write_temp_pem(ca.as_bytes());
		for (mode, ca) in [
			(TlsClientAuth::None, None),
			(TlsClientAuth::Require, ca.path().to_str()),
		] {
			load_server_tls(bundle.path().to_str().unwrap(), mode, ca)
				.unwrap_or_else(|e| panic!("{mode:?}: {e:#}"));
		}
	}

	#[test]
	fn client_auth_is_the_mode_of_the_config() {
		let ca = write_temp_pem(ca_and_server_bundle().1.as_bytes());
		let mode = |auth| client_auth_mode(auth, ca.path().to_str()).unwrap();
		assert!(matches!(mode(TlsClientAuth::None), ClientAuthMode::None));
		assert!(matches!(
			mode(TlsClientAuth::Request),
			ClientAuthMode::Request { .. }
		));
		assert!(matches!(
			mode(TlsClientAuth::Require),
			ClientAuthMode::Require { .. }
		));
	}

	#[test]
	fn server_tls_rejects() {
		let (bundle, _ca) = ca_and_server_bundle();
		let (cert, key) = bundle.split_at(bundle.find("-----BEGIN PRIVATE KEY").unwrap());
		let two_keys = format!("{bundle}{}", KeyPair::generate().unwrap().serialize_pem());
		for (pem, says) in [
			(key, "no certificate"),
			(cert, "no private key"),
			(&two_keys, "more than one private key"),
		] {
			let file = write_temp_pem(pem.as_bytes());
			let path = file.path().to_str().unwrap();
			let err = load_server_tls(path, TlsClientAuth::None, None).unwrap_err();
			let err = err.to_string();
			assert!(err.contains(says) && err.contains(path), "{says}: {err}");
		}
		let missing = load_server_tls("/nonexistent/path.pem", TlsClientAuth::None, None);
		let err = missing.unwrap_err().to_string();
		assert!(err.contains("/nonexistent/path.pem"), "{err}");
		let inline = load_server_tls(&bundle, TlsClientAuth::None, None);
		let err = format!("{:#}", inline.unwrap_err());
		assert!(err.contains("PEM: inline PEM"), "{err}");

		let file = write_temp_pem(bundle.as_bytes());
		let ca = write_temp_pem(b"# nothing here\n");
		let ca = ca.path().to_str().unwrap();
		let path = file.path().to_str().unwrap();
		let err = load_server_tls(path, TlsClientAuth::Request, Some(ca)).unwrap_err();
		let err = err.to_string();
		assert!(err.contains("no certificates") && err.contains(ca), "{err}");
	}
}
