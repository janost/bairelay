//! The OS trust store for MQTT over TLS without a `ca`, as PEM so that it is used like a `ca` file.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::error::MqttError;

pub fn system_ca_bundle() -> Result<String, MqttError> {
	let loaded = rustls_native_certs::load_native_certs();
	for e in &loaded.errors {
		tracing::warn!(error = %e, "skipping unreadable system CA source");
	}
	if loaded.certs.is_empty() {
		return Err(MqttError::ConfigError(
			"[mqtt] tls = true without ca, but no system CA certificates were found; \
			 set ca to the broker's CA file"
				.into(),
		));
	}
	Ok(pem_bundle(loaded.certs.iter().map(|c| c.as_ref())))
}

/// PEM-encode DER certificates, 64-column base64 per RFC 7468.
fn pem_bundle<'a>(certs: impl Iterator<Item = &'a [u8]>) -> String {
	let mut out = String::new();
	for der in certs {
		out.push_str("-----BEGIN CERTIFICATE-----\n");
		let b64 = BASE64.encode(der);
		for line in b64.as_bytes().chunks(64) {
			out.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
			out.push('\n');
		}
		out.push_str("-----END CERTIFICATE-----\n");
	}
	out
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn pem_bundle_wraps_each_certificate_at_64_columns() {
		let der = [0xABu8; 100]; // 136 base64 characters
		let pem = pem_bundle([&der[..], &[1][..]].into_iter());
		let lines: Vec<&str> = pem.lines().collect();
		let widths: Vec<usize> = lines[1..4].iter().map(|line| line.len()).collect();
		assert_eq!(widths, [64, 64, 8]);
		assert_eq!(BASE64.decode(lines[1..4].concat()).unwrap(), der);
		let (begin, end) = ("-----BEGIN CERTIFICATE-----", "-----END CERTIFICATE-----");
		assert_eq!(lines[0], begin);
		assert_eq!(lines[4..], [end, begin, "AQ==", end]);
	}
}
