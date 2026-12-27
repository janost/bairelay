use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use bairelay_rtsp::buffer::LastFrameBuffer;
use bairelay_rtsp::codec::{AudioCodec, VideoCodec};
use bairelay_rtsp::provider::{Frame, StreamError, StreamProvider, SubscriptionHandle};
use bairelay_rtsp::rtsp::auth::UserCred;
use bairelay_rtsp::sdp::{AudioParams, SdpParams, VideoParams};
use bairelay_rtsp::server::{RtspServer, ServerConfig, TlsConfig};
use bairelay_rtsp::url::StreamKind;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_util::sync::CancellationToken;

/// The server runs until the test ends.
pub async fn spawn_server(
	provider: Arc<dyn StreamProvider>,
	users: Vec<UserCred>,
	tls: Option<TlsConfig>,
) -> SocketAddr {
	let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
	let bind = listener.local_addr().unwrap();
	let config = ServerConfig {
		realm: "bairelay-test".to_string(),
		users,
		tls,
		max_connections: 256,
	};
	let never = CancellationToken::new();
	tokio::spawn(RtspServer::serve_with_listener(
		listener, config, provider, never,
	));
	bind
}

/// The camera `cam1` with H.264 video and AAC sound. The test sends the frames.
pub struct MockCamera {
	pub frames: broadcast::Sender<Frame>,
	/// Each subscription holds a clone.
	pub guard: Arc<()>,
}

impl MockCamera {
	pub fn new() -> Arc<Self> {
		Arc::new(Self {
			// As many as in production.
			frames: broadcast::Sender::new(64),
			guard: Arc::new(()),
		})
	}
}

#[async_trait::async_trait]
impl StreamProvider for MockCamera {
	async fn subscribe(
		&self,
		camera: &str,
		_kind: StreamKind,
		_user: Option<&str>,
		_peer: IpAddr,
	) -> Result<SubscriptionHandle, StreamError> {
		if camera != "cam1" {
			return Err(StreamError::UnknownCamera);
		}
		Ok(SubscriptionHandle {
			frames: self.frames.subscribe(),
			outdated: Default::default(),
			sdp_params: SdpParams {
				session_name: "cam1".to_string(),
				video: Some(VideoParams {
					codec: VideoCodec::H264,
					sps: vec![0x67, 0x42, 0x00, 0x1F],
					pps: vec![0x68, 0xCE, 0x3C, 0x80],
					vps: None,
				}),
				audio: Some(AudioParams {
					codec: AudioCodec::Aac,
					sample_rate: 16_000,
					channels: 1,
					asc_hex: Some("1408".to_string()),
				}),
			},
			last_frame: Arc::new(LastFrameBuffer::new()),
			guard: Box::new(Arc::clone(&self.guard)),
		})
	}
}

pub struct Identity {
	pub chain: Vec<CertificateDer<'static>>,
	pub key: PrivateKeyDer<'static>,
}

pub struct TestCa {
	issuer: CertifiedIssuer<'static, KeyPair>,
	pub roots: Arc<RootCertStore>,
}

impl TestCa {
	pub fn new() -> Self {
		let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
		params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
		params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
		let issuer = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
		let mut roots = RootCertStore::empty();
		roots.add(issuer.der().clone()).unwrap();
		let roots = Arc::new(roots);
		Self { issuer, roots }
	}

	pub fn identity(&self, name: &str) -> Identity {
		let key = KeyPair::generate().unwrap();
		let params = CertificateParams::new(vec![name.into()]).unwrap();
		Identity {
			chain: vec![params.signed_by(&key, &self.issuer).unwrap().der().clone()],
			key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
		}
	}
}

/// Expects a server certificate for `localhost`.
pub async fn connect_tls(
	addr: SocketAddr,
	ca: &TestCa,
	client: Option<&Identity>,
) -> io::Result<TlsStream<TcpStream>> {
	let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
	let config = ClientConfig::builder_with_provider(provider)
		.with_safe_default_protocol_versions()
		.unwrap()
		.with_root_certificates(Arc::clone(&ca.roots));
	let config = match client {
		None => config.with_no_client_auth(),
		Some(id) => config
			.with_client_auth_cert(id.chain.clone(), id.key.clone_key())
			.unwrap(),
	};
	let tcp = TcpStream::connect(addr).await.unwrap();
	let name = ServerName::try_from("localhost").unwrap();
	TlsConnector::from(Arc::new(config))
		.connect(name, tcp)
		.await
}
