use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

struct Identity {
	chain: Vec<CertificateDer<'static>>,
	key: PrivateKeyDer<'static>,
}

/// A CA with one server and one client certificate.
struct Pki {
	roots: Arc<RootCertStore>,
	server: Identity,
	client: Identity,
}

fn make_pki() -> Pki {
	let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
	ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
	ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
	let ca = rcgen::CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();
	let mut roots = RootCertStore::empty();
	roots.add(ca.der().clone()).unwrap();

	let identity = |name: &str| {
		let key = KeyPair::generate().unwrap();
		let params = CertificateParams::new(vec![name.into()]).unwrap();
		Identity {
			chain: vec![params.signed_by(&key, &ca).unwrap().der().clone()],
			key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
		}
	};
	Pki {
		roots: Arc::new(roots),
		server: identity("localhost"),
		client: identity("test-client"),
	}
}

async fn spawn_tls_server(tls: TlsConfig) -> (SocketAddr, CancellationToken) {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let addr = listener.local_addr().unwrap();
	let cfg = ServerConfig {
		bind: addr,
		realm: "tls-test".to_string(),
		users: vec![],
		tls: Some(tls),
		max_connections: None,
	};
	let cancel = CancellationToken::new();
	tokio::spawn(RtspServer::serve_with_listener(
		listener,
		cfg,
		Arc::new(EmptyProvider),
		cancel.clone(),
	));
	(addr, cancel)
}

/// The status line of the reply to OPTIONS, empty when the server closes the connection. Under
/// TLS 1.3 the handshake of the client succeeds before the server judges the certificate.
async fn options(
	addr: SocketAddr,
	roots: &Arc<RootCertStore>,
	client: Option<&Identity>,
) -> String {
	let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
	let config = ClientConfig::builder_with_provider(provider)
		.with_safe_default_protocol_versions()
		.unwrap()
		.with_root_certificates(Arc::clone(roots));
	let config = match client {
		None => config.with_no_client_auth(),
		Some(id) => config
			.with_client_auth_cert(id.chain.clone(), id.key.clone_key())
			.unwrap(),
	};

	let tcp = TcpStream::connect(addr).await.unwrap();
	let name = ServerName::try_from("localhost").unwrap();
	let Ok(mut stream) = TlsConnector::from(Arc::new(config))
		.connect(name, tcp)
		.await
	else {
		return String::new();
	};
	let _ = stream
		.write_all(b"OPTIONS rtsps://localhost/ RTSP/1.0\r\nCSeq: 1\r\n\r\n")
		.await;
	let mut buf = [0u8; 1024];
	let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
		.await
		.expect("neither a reply nor a closed connection")
		.unwrap_or(0);
	let reply = String::from_utf8_lossy(&buf[..n]);
	reply.lines().next().unwrap_or_default().to_string()
}

#[tokio::test]
async fn client_auth_modes() {
	let pki = make_pki();
	let other_ca = make_pki();
	let request = || ClientAuthMode::Request {
		roots: Arc::clone(&pki.roots),
	};
	let require = || ClientAuthMode::Require {
		roots: Arc::clone(&pki.roots),
	};
	for (case, client_auth, client, served) in [
		("none, no certificate", ClientAuthMode::None, None, true),
		("request, no certificate", request(), None, true),
		("request, our CA", request(), Some(&pki.client), true),
		(
			"request, other CA",
			request(),
			Some(&other_ca.client),
			false,
		),
		("require, no certificate", require(), None, false),
		("require, our CA", require(), Some(&pki.client), true),
		(
			"require, other CA",
			require(),
			Some(&other_ca.client),
			false,
		),
	] {
		let server = &pki.server;
		let tls =
			TlsConfig::build(server.chain.clone(), server.key.clone_key(), client_auth).unwrap();
		let (addr, cancel) = spawn_tls_server(tls).await;
		let status = options(addr, &pki.roots, client).await;
		let expected = if served { "RTSP/1.0 200 OK" } else { "" };
		assert_eq!(status, expected, "{case}");
		cancel.cancel();
	}
}

#[tokio::test(start_paused = true)]
async fn a_client_that_never_starts_the_handshake_is_dropped_after_10_s() {
	let Identity { chain, key } = make_pki().server;
	let tls = TlsConfig::build(chain, key, ClientAuthMode::None).unwrap();
	let (addr, cancel) = spawn_tls_server(tls).await;
	let mut client = TcpStream::connect(addr).await.unwrap();
	let connected = tokio::time::Instant::now();
	let read = tokio::time::timeout(Duration::from_secs(60), client.read(&mut [0u8; 1])).await;
	assert_eq!(read.expect("the connection stays open").unwrap(), 0);
	assert_eq!(connected.elapsed().as_secs(), 10);
	cancel.cancel();
}
