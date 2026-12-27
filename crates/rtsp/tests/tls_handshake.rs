use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rcgen::{CertificateParams, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig as RustlsClientConfig, RootCertStore};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

use bairelay_rtsp::provider::{StreamError, StreamProvider, SubscriptionHandle};
use bairelay_rtsp::server::{ClientAuthMode, RtspServer, ServerConfig, TlsConfig};
use bairelay_rtsp::url::StreamKind;

struct EmptyProvider;

#[async_trait]
impl StreamProvider for EmptyProvider {
	async fn subscribe(
		&self,
		_camera: &str,
		_kind: StreamKind,
		_user: Option<&str>,
	) -> Result<SubscriptionHandle, StreamError> {
		Err(StreamError::UnknownCamera)
	}
}

struct Pki {
	server_chain: Vec<CertificateDer<'static>>,
	server_key: PrivateKeyDer<'static>,
	ca_root_store: Arc<RootCertStore>,
	client_chain: Vec<CertificateDer<'static>>,
	client_key: PrivateKeyDer<'static>,
}

fn make_pki() -> Pki {
	use rcgen::{BasicConstraints, IsCa, KeyUsagePurpose};

	let ca_kp = KeyPair::generate().unwrap();
	let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
	ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
	ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
	ca_params.distinguished_name = {
		let mut dn = rcgen::DistinguishedName::new();
		dn.push(rcgen::DnType::CommonName, "bairelay-test-ca");
		dn
	};
	let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_kp).unwrap();

	let server_kp = KeyPair::generate().unwrap();
	let server_params =
		CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
	let server_cert = server_params.signed_by(&server_kp, &ca).unwrap();

	let client_kp = KeyPair::generate().unwrap();
	let client_params = CertificateParams::new(vec!["test-client".into()]).unwrap();
	let client_cert = client_params.signed_by(&client_kp, &ca).unwrap();

	let mut roots = RootCertStore::empty();
	roots.add(ca.der().clone()).unwrap();

	Pki {
		server_chain: vec![server_cert.der().clone()],
		server_key: PrivateKeyDer::Pkcs8(server_kp.serialize_der().into()),
		ca_root_store: Arc::new(roots),
		client_chain: vec![client_cert.der().clone()],
		client_key: PrivateKeyDer::Pkcs8(client_kp.serialize_der().into()),
	}
}

async fn spawn_tls_server(tls: TlsConfig) -> (SocketAddr, CancellationToken) {
	// Another process could take the port before `serve` binds it again.
	let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = probe.local_addr().unwrap();
	drop(probe);

	let cancel = CancellationToken::new();
	let server_cancel = cancel.clone();
	let provider: Arc<dyn StreamProvider> = Arc::new(EmptyProvider);
	let cfg = ServerConfig {
		bind: addr,
		realm: "tls-test".to_string(),
		users: vec![],
		tls: Some(tls),
		max_connections: None,
	};
	tokio::spawn(async move {
		let _ = RtspServer::serve(cfg, provider, server_cancel).await;
	});

	for _ in 0..20 {
		tokio::time::sleep(Duration::from_millis(50)).await;
		if TcpStream::connect(addr).await.is_ok() {
			break;
		}
	}
	(addr, cancel)
}

fn client_builder() -> rustls::ConfigBuilder<RustlsClientConfig, rustls::WantsVerifier> {
	let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
	RustlsClientConfig::builder_with_provider(provider)
		.with_safe_default_protocol_versions()
		.unwrap()
}

fn make_client_config(roots: &Arc<RootCertStore>) -> Arc<RustlsClientConfig> {
	let mut store = RootCertStore::empty();
	for c in roots.roots.iter() {
		store.roots.push(c.clone());
	}
	let cfg = client_builder()
		.with_root_certificates(store)
		.with_no_client_auth();
	Arc::new(cfg)
}

fn make_client_config_with_cert(
	roots: &Arc<RootCertStore>,
	chain: Vec<CertificateDer<'static>>,
	key: PrivateKeyDer<'static>,
) -> Arc<RustlsClientConfig> {
	let mut store = RootCertStore::empty();
	for c in roots.roots.iter() {
		store.roots.push(c.clone());
	}
	let cfg = client_builder()
		.with_root_certificates(store)
		.with_client_auth_cert(chain, key)
		.expect("with_client_auth_cert");
	Arc::new(cfg)
}

#[tokio::test]
async fn tls_handshake_completes_for_no_client_auth() {
	let pki = make_pki();
	let tls = TlsConfig::build(pki.server_chain, pki.server_key, ClientAuthMode::None)
		.expect("build TlsConfig");
	let (addr, cancel) = spawn_tls_server(tls).await;

	let connector = TlsConnector::from(make_client_config(&pki.ca_root_store));
	let tcp = TcpStream::connect(addr).await.unwrap();
	let server_name = ServerName::try_from("localhost").unwrap();
	let res = connector.connect(server_name, tcp).await;
	assert!(res.is_ok(), "handshake must succeed: {res:?}");

	cancel.cancel();
}

#[tokio::test]
async fn require_mode_rejects_client_without_cert() {
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	let pki = make_pki();
	let tls = TlsConfig::build(
		pki.server_chain,
		pki.server_key,
		ClientAuthMode::Require {
			roots: Arc::clone(&pki.ca_root_store),
		},
	)
	.expect("build TlsConfig");
	let (addr, cancel) = spawn_tls_server(tls).await;

	let connector = TlsConnector::from(make_client_config(&pki.ca_root_store));
	let tcp = TcpStream::connect(addr).await.unwrap();
	let server_name = ServerName::try_from("localhost").unwrap();
	// Under TLS 1.3 the client may learn of the refusal only on its first read or write.
	match connector.connect(server_name, tcp).await {
		Err(_) => {} // Handshake-time rejection — expected.
		Ok(mut tls_stream) => {
			let _ = tls_stream
				.write_all(b"OPTIONS rtsp://x/ RTSP/1.0\r\nCSeq: 1\r\n\r\n")
				.await;
			let mut buf = [0u8; 1024];
			let res = tokio::time::timeout(Duration::from_secs(2), tls_stream.read(&mut buf))
				.await
				.expect("read deadline");
			assert!(
				matches!(res, Ok(0) | Err(_)),
				"server must drop connection: got {res:?}"
			);
		}
	}

	cancel.cancel();
}

#[tokio::test]
async fn request_mode_accepts_client_without_cert() {
	let pki = make_pki();
	let tls = TlsConfig::build(
		pki.server_chain,
		pki.server_key,
		ClientAuthMode::Request {
			roots: Arc::clone(&pki.ca_root_store),
		},
	)
	.expect("build TlsConfig");
	let (addr, cancel) = spawn_tls_server(tls).await;

	let connector = TlsConnector::from(make_client_config(&pki.ca_root_store));
	let tcp = TcpStream::connect(addr).await.unwrap();
	let server_name = ServerName::try_from("localhost").unwrap();
	let res = connector.connect(server_name, tcp).await;
	assert!(
		res.is_ok(),
		"handshake must succeed without client cert in Request mode: {res:?}"
	);

	cancel.cancel();
}

fn make_wrong_ca_client_chain() -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
	use rcgen::{BasicConstraints, IsCa, KeyUsagePurpose};

	let ca_kp = KeyPair::generate().unwrap();
	let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
	ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
	ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
	ca_params.distinguished_name = {
		let mut dn = rcgen::DistinguishedName::new();
		dn.push(rcgen::DnType::CommonName, "wrong-ca");
		dn
	};
	let ca = rcgen::CertifiedIssuer::self_signed(ca_params, ca_kp).unwrap();

	let client_kp = KeyPair::generate().unwrap();
	let client_params = CertificateParams::new(vec!["wrong-client".into()]).unwrap();
	let client_cert = client_params.signed_by(&client_kp, &ca).unwrap();

	(
		vec![client_cert.der().clone()],
		PrivateKeyDer::Pkcs8(client_kp.serialize_der().into()),
	)
}

#[tokio::test]
async fn require_mode_rejects_client_cert_signed_by_wrong_ca() {
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	let pki = make_pki();
	let tls = TlsConfig::build(
		pki.server_chain,
		pki.server_key,
		ClientAuthMode::Require {
			roots: Arc::clone(&pki.ca_root_store),
		},
	)
	.expect("build TlsConfig");
	let (addr, cancel) = spawn_tls_server(tls).await;

	let (wrong_chain, wrong_key) = make_wrong_ca_client_chain();
	let connector = TlsConnector::from(make_client_config_with_cert(
		&pki.ca_root_store,
		wrong_chain,
		wrong_key,
	));
	let tcp = TcpStream::connect(addr).await.unwrap();
	let server_name = ServerName::try_from("localhost").unwrap();
	// Under TLS 1.3 the client may learn of the refusal only on its first read or write.
	match connector.connect(server_name, tcp).await {
		Err(_) => {} // Handshake-time rejection.
		Ok(mut tls_stream) => {
			let _ = tls_stream
				.write_all(b"OPTIONS rtsp://x/ RTSP/1.0\r\nCSeq: 1\r\n\r\n")
				.await;
			let mut buf = [0u8; 1024];
			let res = tokio::time::timeout(Duration::from_secs(2), tls_stream.read(&mut buf))
				.await
				.expect("read deadline");
			assert!(
				matches!(res, Ok(0) | Err(_)),
				"server must drop wrong-CA client: got {res:?}"
			);
		}
	}

	cancel.cancel();
}

#[tokio::test]
async fn request_mode_rejects_client_cert_signed_by_wrong_ca() {
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	let pki = make_pki();
	let tls = TlsConfig::build(
		pki.server_chain,
		pki.server_key,
		ClientAuthMode::Request {
			roots: Arc::clone(&pki.ca_root_store),
		},
	)
	.expect("build TlsConfig");
	let (addr, cancel) = spawn_tls_server(tls).await;

	let (wrong_chain, wrong_key) = make_wrong_ca_client_chain();
	let connector = TlsConnector::from(make_client_config_with_cert(
		&pki.ca_root_store,
		wrong_chain,
		wrong_key,
	));
	let tcp = TcpStream::connect(addr).await.unwrap();
	let server_name = ServerName::try_from("localhost").unwrap();
	match connector.connect(server_name, tcp).await {
		Err(_) => {} // Handshake-time rejection.
		Ok(mut tls_stream) => {
			let _ = tls_stream
				.write_all(b"OPTIONS rtsp://x/ RTSP/1.0\r\nCSeq: 1\r\n\r\n")
				.await;
			let mut buf = [0u8; 1024];
			let res = tokio::time::timeout(Duration::from_secs(2), tls_stream.read(&mut buf))
				.await
				.expect("read deadline");
			assert!(
				matches!(res, Ok(0) | Err(_)),
				"server must drop wrong-CA client even in Request mode: got {res:?}"
			);
		}
	}

	cancel.cancel();
}

#[tokio::test]
async fn require_mode_accepts_valid_client_cert() {
	let pki = make_pki();
	let tls = TlsConfig::build(
		pki.server_chain,
		pki.server_key,
		ClientAuthMode::Require {
			roots: Arc::clone(&pki.ca_root_store),
		},
	)
	.expect("build TlsConfig");
	let (addr, cancel) = spawn_tls_server(tls).await;

	let connector = TlsConnector::from(make_client_config_with_cert(
		&pki.ca_root_store,
		pki.client_chain,
		pki.client_key,
	));
	let tcp = TcpStream::connect(addr).await.unwrap();
	let server_name = ServerName::try_from("localhost").unwrap();
	let res = connector.connect(server_name, tcp).await;
	assert!(
		res.is_ok(),
		"handshake with valid client cert must succeed: {res:?}"
	);

	cancel.cancel();
}
