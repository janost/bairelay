use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

use bairelay_rtsp::log_limit::LogLimit;
use bairelay_rtsp::log_limited;
use bairelay_rtsp::provider::{StreamError, StreamProvider, SubscriptionHandle};
use bairelay_rtsp::url::StreamKind;

use crate::audio_presence::AudioPresence;
use crate::camera::CameraHandle;
use crate::config::StreamConfig;
use crate::locks::RwLockPoisonRecover as _;
use crate::wake_lock::{Linger, WakeLockGuard};

pub struct CameraProvider {
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	log_limit: LogLimit,
}

impl CameraProvider {
	pub fn new(cameras: Arc<HashMap<String, Arc<CameraHandle>>>) -> Self {
		Self {
			cameras,
			log_limit: LogLimit::default(),
		}
	}
}

#[async_trait::async_trait]
impl StreamProvider for CameraProvider {
	async fn subscribe(
		&self,
		camera: &str,
		kind: StreamKind,
		authenticated_user: Option<&str>,
		peer: IpAddr,
	) -> Result<SubscriptionHandle, StreamError> {
		let handle = self.cameras.get(camera).ok_or(StreamError::UnknownCamera)?;

		// An empty list admits every user. Without RTSP users there is no name to check.
		if let Some(user) = authenticated_user {
			let permitted = &handle.config().permitted_users;
			if !permitted.is_empty() && !permitted.iter().any(|u| u == user) {
				return Err(StreamError::AccessDenied);
			}
		}

		// Before the wake lock: a refused stream must not wake the camera.
		let configured = handle.config().stream;
		if configured != StreamConfig::All && configured.first() != Some(kind) {
			return Err(StreamError::Unavailable(format!(
				"camera {camera} does not serve {kind}: its `stream` option is {configured:?}"
			)));
		}

		log_limited!(
			self.log_limit.due(peer, &format!("{camera} {kind}")),
			info,
			camera = %camera,
			stream = %kind,
			user = authenticated_user,
			"RTSP client asks for the stream"
		);
		// Lives in the returned handle until the client disconnects.
		let guard: WakeLockGuard = handle.wake_lock().acquire(Linger::Viewer);

		let source = handle.stream_source(kind).await?;
		// Held to the end: the stream ends itself after some time without a receiver.
		let _in_use = source.subscribe();
		// Covers a cold battery wake and the first keyframe; short on mains power.
		source
			.await_sdp_ready(handle.power().timeouts().sdp_ready)
			.await
			.map_err(|e| StreamError::Unavailable(e.to_string()))?;

		let presence = *handle.audio_presence().read_recover();
		if presence != AudioPresence::Absent {
			source.await_audio().await;
		}

		Ok(SubscriptionHandle {
			// Not `_in_use`: it can be more frames behind than the channel holds.
			frames: source.subscribe(),
			sdp_params: source.sdp_params(),
			last_frame: source.last_frame(),
			guard: Box::new(guard),
		})
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
	use bairelay_neolink_core::bcmedia::model::{BcMedia, BcMediaIframe, VideoType};
	use bairelay_rtsp::codec::{AudioCodec, VideoCodec};
	use bairelay_rtsp::rtsp::auth::UserCred;
	use bairelay_rtsp::sdp::{AudioParams, SdpParams, VideoParams};
	use bairelay_rtsp::server::{ClientAuthMode, RtspServer, ServerConfig, TlsConfig};
	use std::time::Duration;
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	use tokio::net::{TcpListener, TcpStream};
	use tokio::sync::broadcast::error::TryRecvError;
	use tokio_util::sync::CancellationToken;

	use crate::config::test_helpers::minimal_camera_config;
	use crate::stream_source::StreamSource;

	const PEER: IpAddr = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);

	fn provider_for(cfg: crate::config::CameraConfig) -> (CameraProvider, Arc<CameraHandle>) {
		let handle = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
		let cameras = HashMap::from([("cam".to_string(), Arc::clone(&handle))]);
		(CameraProvider::new(Arc::new(cameras)), handle)
	}

	fn sdp(video: bool, audio: bool) -> SdpParams {
		SdpParams {
			session_name: "u".into(),
			video: video.then(|| VideoParams {
				codec: VideoCodec::H264,
				sps: vec![0x67, 0x42, 0, 0x1f],
				pps: vec![0x68, 0xce, 0x38, 0x80],
				vps: None,
			}),
			audio: audio.then_some(AudioParams {
				codec: AudioCodec::Aac,
				sample_rate: 16_000,
				channels: 1,
				asc_hex: None,
			}),
		}
	}

	#[tokio::test(start_paused = true)]
	async fn subscribe_serves_video_with_or_without_audio() {
		for (presence, audio_comes, audio_served, waited) in [
			(AudioPresence::Absent, true, false, 0.0..0.2),
			(AudioPresence::Unknown, true, true, 2.0..2.5),
			(AudioPresence::Present, true, true, 2.0..2.5),
			(AudioPresence::Unknown, false, false, 2.9..3.2),
			(AudioPresence::Present, false, false, 2.9..3.2),
		] {
			let (provider, handle) = provider_for(minimal_camera_config("cam"));
			let source = StreamSource::start_inert_for_test();
			source.set_sdp_params_for_test(sdp(true, false));
			handle.insert_stream_source_for_test(StreamKind::Main, Arc::clone(&source));
			handle.set_driver_for_test(FakeCameraBuilder::new().build());
			*handle.audio_presence().write().unwrap() = presence;
			tokio::spawn(async move {
				tokio::time::sleep(Duration::from_millis(2200)).await;
				source.set_sdp_params_for_test(sdp(true, audio_comes));
			});

			let row = format!("{presence:?}, audio comes: {audio_comes}");
			let started = tokio::time::Instant::now();
			let sub = provider
				.subscribe("cam", StreamKind::Main, None, PEER)
				.await;
			let sub = sub.unwrap_or_else(|e| panic!("{row}: {e}"));
			let elapsed = started.elapsed().as_secs_f64();
			assert!(waited.contains(&elapsed), "{row}: waited {elapsed} s");
			assert_eq!(sub.sdp_params.audio.is_some(), audio_served, "{row}");
			assert_eq!(handle.wake_lock().count(), 1, "{row}");
			drop(sub);
			let sleeps = tokio::time::Instant::now() + Duration::from_secs(45);
			assert_eq!(handle.wake_lock().idle_deadline(), Some(sleeps), "{row}");

			// A SETUP after the DESCRIBE, or the next viewer.
			let started = tokio::time::Instant::now();
			let again = provider
				.subscribe("cam", StreamKind::Main, None, PEER)
				.await;
			assert!(again.is_ok(), "{row}");
			let elapsed = started.elapsed().as_secs_f64();
			assert!(elapsed < 0.2, "{row}: waited {elapsed} s again");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_waiting_subscribe_keeps_the_source_and_gets_a_fresh_receiver() {
		let (provider, handle) = provider_for(minimal_camera_config("cam"));
		let (source, camera) = StreamSource::start_fed_for_test(Duration::from_secs(60));
		handle.insert_stream_source_for_test(StreamKind::Main, Arc::clone(&source));
		handle.set_driver_for_test(FakeCameraBuilder::new().build());
		let keyframe_after_1_s = async {
			tokio::time::sleep(Duration::from_secs(1)).await;
			assert_eq!(source.subscribers(), 1, "a stream without viewers ends");
			for _ in 0..100 {
				let iframe = BcMediaIframe {
					video_type: VideoType::H264,
					microseconds: 0,
					time: None,
					data: vec![0, 0, 1, 0x67, 0, 0, 1, 0x68, 0, 0, 1, 0x65],
				};
				camera.send(BcMedia::Iframe(iframe)).unwrap();
			}
			source.set_sdp_params_for_test(sdp(true, true));
		};
		let (sub, ()) = tokio::join!(
			provider.subscribe("cam", StreamKind::Main, None, PEER),
			keyframe_after_1_s
		);
		let first = sub.unwrap_or_else(|e| panic!("{e}")).frames.try_recv();
		assert!(matches!(first, Err(TryRecvError::Empty)), "{first:?}");
	}

	#[tokio::test]
	async fn camera_provider_subscribe_unknown_camera_rejects() {
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("registered"),
			cancel,
			None,
		));
		let mut map = HashMap::new();
		map.insert("registered".to_string(), handle);
		let provider = CameraProvider::new(Arc::new(map));
		let err = provider
			.subscribe("nope", StreamKind::Main, None, PEER)
			.await
			.err()
			.expect("unknown camera");
		assert!(matches!(err, StreamError::UnknownCamera));
	}

	#[tokio::test]
	async fn a_refused_subscribe_leaves_the_wake_lock_alone() {
		let mut cfg = minimal_camera_config("cam");
		cfg.permitted_users = vec!["alice".to_string()];
		cfg.stream = StreamConfig::Sub;
		let (provider, handle) = provider_for(cfg);

		let bob = provider
			.subscribe("cam", StreamKind::Main, Some("bob"), PEER)
			.await;
		assert!(matches!(bob.err(), Some(StreamError::AccessDenied)));
		assert!(handle.wake_lock().idle_deadline().is_none());

		let alice = provider
			.subscribe("cam", StreamKind::Main, Some("alice"), PEER)
			.await;
		let alice = alice.err().unwrap().to_string();
		assert!(alice.contains("does not serve"), "{alice}");
		assert!(handle.wake_lock().idle_deadline().is_none());
	}

	#[tokio::test]
	async fn subscribe_serves_only_the_configured_streams() {
		use StreamKind::{Extern, Main, Sub};
		for (stream, served) in [
			(StreamConfig::None, &[][..]),
			(StreamConfig::All, &[Main, Sub, Extern]),
			(StreamConfig::Main, &[Main]),
			(StreamConfig::Sub, &[Sub]),
			(StreamConfig::Extern, &[Extern]),
		] {
			// Cancelled, so a served stream fails at once in `stream_source`.
			let cancel = CancellationToken::new();
			cancel.cancel();
			let mut cfg = minimal_camera_config("cam");
			cfg.stream = stream;
			let handle = Arc::new(CameraHandle::new(cfg, cancel, None));
			let provider = CameraProvider::new(Arc::new(HashMap::from([("cam".into(), handle)])));
			for kind in [Main, Sub, Extern] {
				let err = provider
					.subscribe("cam", kind, None, PEER)
					.await
					.err()
					.unwrap();
				assert_eq!(
					!err.to_string().contains("does not serve"),
					served.contains(&kind),
					"{stream:?} {kind}: {err}"
				);
			}
		}
	}

	#[tokio::test]
	async fn an_address_gets_one_line_in_the_log_for_each_reason() {
		let mut cfg = minimal_camera_config("cam");
		cfg.stream = StreamConfig::Sub;
		let handle = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
		let (source, _camera) = StreamSource::start_fed_for_test(Duration::MAX);
		source.set_sdp_params_for_test(sdp(true, true));
		handle.insert_stream_source_for_test(StreamKind::Sub, source);
		handle.set_driver_for_test(FakeCameraBuilder::new().build());
		let cameras = ["cam", "cam2"].map(|name| (name.to_string(), Arc::clone(&handle)));
		let provider = Arc::new(CameraProvider::new(Arc::new(HashMap::from(cameras))));
		let cancel = CancellationToken::new();
		let _guard = cancel.clone().drop_guard();
		let certificate = rcgen::generate_simple_self_signed(["bairelay".into()]).unwrap();
		let key = certificate.signing_key.serialize_der().try_into().unwrap();
		let chain = vec![certificate.cert.der().clone()];
		let tls = TlsConfig::build(chain, key, ClientAuthMode::None).unwrap();
		let alice = UserCred {
			name: "alice".into(),
			password: "secret".into(),
		};
		let mut addresses = vec![];
		for (users, tls) in [(vec![], None), (vec![], Some(tls)), (vec![alice], None)] {
			let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
			addresses.push(listener.local_addr().unwrap());
			let config = ServerConfig {
				realm: "test".into(),
				users,
				tls,
				max_connections: 256,
			};
			let provider = Arc::clone(&provider);
			let server =
				RtspServer::serve_with_listener(listener, config, provider, cancel.clone());
			tokio::spawn(server);
		}
		let [open, rtsps, with_users] = addresses[..] else {
			unreachable!()
		};

		let describe = |path: &str| format!("DESCRIBE rtsp://x/{path} RTSP/1.0\r\nCSeq: 1\r\n");
		let setup = |track: u8, transport: &str| {
			format!(
				"SETUP rtsp://x/cam/trackID={track} RTSP/1.0\r\nCSeq: 1\r\nTransport: {transport}\r\n"
			)
		};
		// `alice:wrong`
		let login = "Authorization: Basic YWxpY2U6d3Jvbmc=\r\n";
		for (server, request, reason) in [
			(open, "junk\r\n".into(), "malformed RTSP message"),
			(
				open,
				"\x16\x03\x01".into(),
				"a TLS client on the plain port?",
			),
			(open, "x".repeat(70_000), "request buffer exceeded limit"),
			(open, describe("cam/nosuch"), "no stream at this path"),
			(open, describe("nosuch"), "no camera with this name"),
			(open, describe("cam"), "does not serve main"),
			(open, describe("cam/sub"), "RTSP client asks for the stream"),
			(
				open,
				describe("cam2/sub"),
				"RTSP client asks for the stream",
			),
			(open, setup(9, ""), "no such track"),
			(open, setup(0, "x"), "transport not supported"),
			(rtsps, "junk\r\n".into(), "TLS handshake failed"),
			(with_users, describe("cam") + login, "RTSP login refused"),
		] {
			let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
			for _ in 0..3 {
				let mut client = TcpStream::connect(server).await.unwrap();
				// The server may close the connection before it has read everything.
				let _ = client.write_all(format!("{request}\r\n").as_bytes()).await;
				let _ = client.shutdown().await;
				let _ = client.read_to_end(&mut vec![]).await;
			}
			let logs = logs.text();
			let lines = logs.lines().filter(|l| l.contains(reason));
			let (debug, above): (Vec<_>, Vec<_>) = lines.partition(|l| l.contains("DEBUG"));
			assert_eq!((above.len(), debug.len()), (1, 2), "{reason}: {logs}");
		}
	}
}
