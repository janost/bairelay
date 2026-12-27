use std::collections::HashMap;
use std::sync::Arc;

use bairelay_rtsp::provider::{StreamError, StreamProvider, SubscriptionHandle};
use bairelay_rtsp::url::StreamKind;

use crate::audio_presence::AudioPresence;
use crate::camera::CameraHandle;
use crate::config::StreamConfig;
use crate::wake_lock::{Linger, WakeLockGuard};

pub struct CameraProvider {
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
}

impl CameraProvider {
	pub fn new(cameras: Arc<HashMap<String, Arc<CameraHandle>>>) -> Self {
		Self { cameras }
	}
}

#[async_trait::async_trait]
impl StreamProvider for CameraProvider {
	async fn subscribe(
		&self,
		camera: &str,
		kind: StreamKind,
		authenticated_user: Option<&str>,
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
		let served = match configured {
			StreamConfig::None => false,
			StreamConfig::All => true,
			StreamConfig::Main => kind == StreamKind::Main,
			StreamConfig::Sub => kind == StreamKind::Sub,
			StreamConfig::Extern => kind == StreamKind::Extern,
		};
		if !served {
			return Err(StreamError::Unavailable(format!(
				"camera {camera} does not serve {kind}: its `stream` option is {configured:?}"
			)));
		}

		tracing::info!(
			camera = %camera,
			stream = %kind,
			user = authenticated_user,
			"RTSP client asks for the stream"
		);
		// Lives in the returned handle until the client disconnects.
		let guard: WakeLockGuard = handle.wake_lock().acquire(Linger::Viewer);

		let source = handle.stream_source(kind).await?;
		// Held to the end, so that the prune sweep sees the source in use during the waits.
		let _in_use = source.subscribe();
		// Covers a cold battery wake and the first keyframe; short on mains power.
		source
			.await_sdp_ready(handle.power().timeouts().sdp_ready)
			.await
			.map_err(|e| StreamError::Unavailable(e.to_string()))?;

		let presence = *handle
			.audio_presence()
			.read()
			.expect("presence lock poisoned");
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
	use bairelay_rtsp::codec::{AudioCodec, VideoCodec};
	use bairelay_rtsp::provider::Frame;
	use bairelay_rtsp::sdp::{AudioParams, SdpParams, VideoParams};
	use std::time::Duration;
	use tokio::sync::broadcast::error::TryRecvError;
	use tokio_util::sync::CancellationToken;

	use crate::config::test_helpers::minimal_camera_config;
	use crate::stream_source::StreamSource;

	#[test]
	fn camera_provider_implements_stream_provider() {
		fn assert_impl<T: StreamProvider>() {}
		assert_impl::<CameraProvider>();
	}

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
			let sub = provider.subscribe("cam", StreamKind::Main, None).await;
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
			let again = provider.subscribe("cam", StreamKind::Main, None).await;
			assert!(again.is_ok(), "{row}");
			let elapsed = started.elapsed().as_secs_f64();
			assert!(elapsed < 0.2, "{row}: waited {elapsed} s again");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_waiting_subscribe_keeps_the_source_and_gets_a_fresh_receiver() {
		let (provider, handle) = provider_for(minimal_camera_config("cam"));
		let (source, camera) =
			StreamSource::start_inert_for_test_with_gap_and_injector(Duration::from_secs(60));
		handle.insert_stream_source_for_test(StreamKind::Main, Arc::clone(&source));
		handle.set_driver_for_test(FakeCameraBuilder::new().build());
		let keyframe_after_1_s = async {
			tokio::time::sleep(Duration::from_secs(1)).await;
			assert_eq!(
				source.subscribers(),
				1,
				"the prune sweep must not see it unused"
			);
			for _ in 0..100 {
				camera.broadcast_live_video_frame(Frame::Video {
					codec: VideoCodec::H264,
					nals: vec![],
					pts_90khz: 0,
					keyframe: false,
				});
			}
			source.set_sdp_params_for_test(sdp(true, true));
		};
		let (sub, ()) = tokio::join!(
			provider.subscribe("cam", StreamKind::Main, None),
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
			.subscribe("nope", StreamKind::Main, None)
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
			.subscribe("cam", StreamKind::Main, Some("bob"))
			.await;
		assert!(matches!(bob.err(), Some(StreamError::AccessDenied)));
		assert!(handle.wake_lock().idle_deadline().is_none());

		let alice = provider
			.subscribe("cam", StreamKind::Main, Some("alice"))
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
				let err = provider.subscribe("cam", kind, None).await.err().unwrap();
				assert_eq!(
					!err.to_string().contains("does not serve"),
					served.contains(&kind),
					"{stream:?} {kind}: {err}"
				);
			}
		}
	}
}
