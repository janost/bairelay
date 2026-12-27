//! At boot, connects every camera once, and fetches a keyframe of the stream that RTSP serves first.
//! A camera that cannot be reached starts without.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bairelay_rtsp::url::StreamKind;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::audio_presence::AudioPresence;
use crate::camera::CameraHandle;
use crate::wake_lock::Linger;

const PER_CAMERA_TIMEOUT: Duration = Duration::from_secs(30);

const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(15);

pub async fn warm_last_frame_buffers(
	cameras: &Arc<HashMap<String, Arc<CameraHandle>>>,
	serve_rtsp: bool,
	cancel: CancellationToken,
) {
	if cameras.is_empty() {
		return;
	}

	tracing::info!(cameras = cameras.len(), "Connecting every camera once");

	let mut set = tokio::task::JoinSet::new();
	for (name, handle) in cameras.iter() {
		let handle = Arc::clone(handle);
		let name = name.clone();
		let cancel_task = cancel.clone();
		let span = crate::orchestrator::camera_span(&name);
		let stream = handle.config().stream.first().filter(|_| serve_rtsp);
		let wake = async move {
			let _guard = handle.wake_lock().acquire(Linger::Viewer);
			tokio::select! {
				// First: at the shutdown the camera ends too, which is no failure.
				biased;
				_ = cancel_task.cancelled() => {
					tracing::debug!(camera = %name, "startup wake cancelled");
				}
				result = tokio::time::timeout(
					PER_CAMERA_TIMEOUT,
					warm_one(&handle, &name, stream),
				) => match result {
					Ok(Ok(())) => {}
					Ok(Err(e)) => {
						tracing::warn!(camera = %name, error = %e, "The camera was not ready at the start");
					}
					Err(_) => {
						tracing::warn!(
							camera = %name,
							timeout_s = PER_CAMERA_TIMEOUT.as_secs(),
							"The camera was not ready at the start: no answer in time"
						);
					}
				},
			}
		};
		set.spawn(wake.instrument(span));
	}

	while set.join_next().await.is_some() {}
	if !cancel.is_cancelled() {
		tracing::info!("Startup wake cycle complete");
	}
}

async fn warm_one(
	handle: &CameraHandle,
	name: &str,
	kind: Option<StreamKind>,
) -> anyhow::Result<()> {
	let Some(kind) = kind else {
		let deadline = tokio::time::Instant::now() + PER_CAMERA_TIMEOUT;
		let connected = handle.wait_connected(deadline).await;
		anyhow::ensure!(connected.is_some(), "the camera did not connect");
		return Ok(());
	};
	tracing::info!(camera = %name, stream = %kind, "Warming last-frame buffer");

	let source = handle.stream_source(kind).await?;
	// Without a receiver the stream could end before a slow camera sends its first keyframe. It
	// goes on after this, for a client that connects now.
	let _in_use = source.subscribe();
	source
		.await_sdp_ready(FIRST_FRAME_TIMEOUT)
		.await
		.map_err(anyhow::Error::msg)?;

	let has_audio = source.await_audio().await;
	// A stream that ended says nothing about audio, and another stream may have sent some.
	let presence = handle.audio_presence();
	if !has_audio && source.is_alive() {
		let mut presence = presence.write().expect("presence lock poisoned");
		if *presence == AudioPresence::Unknown {
			*presence = AudioPresence::Absent;
		}
	}
	tracing::info!(
		camera = %name,
		presence = ?*presence.read().expect("presence lock poisoned"),
		"audio presence observed at startup"
	);
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::config::StreamConfig;
	use bairelay_rtsp::codec::VideoCodec;
	use bairelay_rtsp::sdp::{SdpParams, VideoParams};

	/// Its stream delivers no frame. It has its own cancel token.
	fn silent_camera() -> (Arc<CameraHandle>, Arc<crate::stream_source::StreamSource>) {
		let handle = Arc::new(CameraHandle::new(
			crate::config::test_helpers::minimal_camera_config("cam"),
			CancellationToken::new(),
			None,
		));
		let source = crate::stream_source::StreamSource::start_inert_for_test();
		handle.insert_stream_source_for_test(
			bairelay_rtsp::url::StreamKind::Main,
			Arc::clone(&source),
		);
		(handle, source)
	}

	fn driver() -> Arc<bairelay_neolink_core::bc_protocol::FakeCamera> {
		bairelay_neolink_core::bc_protocol::FakeCameraBuilder::new().build()
	}

	async fn seconds_to_warm(
		handle: &Arc<CameraHandle>,
		serve_rtsp: bool,
		cancel: CancellationToken,
	) -> u64 {
		let cameras = Arc::new(HashMap::from([("cam".to_string(), Arc::clone(handle))]));
		let start = tokio::time::Instant::now();
		warm_last_frame_buffers(&cameras, serve_rtsp, cancel).await;
		start.elapsed().as_secs()
	}

	#[tokio::test(start_paused = true)]
	async fn the_first_stream_that_rtsp_serves_is_opened() {
		use StreamKind::{Extern, Main, Sub};
		for (serve_rtsp, option, opened) in [
			(true, StreamConfig::All, Some(Main)),
			(true, StreamConfig::Sub, Some(Sub)),
			(true, StreamConfig::Extern, Some(Extern)),
			(true, StreamConfig::None, None),
			(false, StreamConfig::All, None),
		] {
			let mut config = crate::config::test_helpers::minimal_camera_config("cam");
			config.stream = option;
			let handle = Arc::new(CameraHandle::new(config, CancellationToken::new(), None));
			handle.set_driver_for_test(driver());
			let sources = [Main, Sub, Extern].map(|kind| {
				let source = crate::stream_source::StreamSource::start_inert_for_test();
				handle.insert_stream_source_for_test(kind, Arc::clone(&source));
				(kind, source)
			});
			let wake = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move { seconds_to_warm(&handle, serve_rtsp, CancellationToken::new()).await }
			});
			tokio::time::sleep(Duration::from_secs(1)).await;
			for (kind, source) in &sources {
				let viewers = usize::from(opened == Some(*kind));
				assert_eq!(
					source.subscribers(),
					viewers,
					"{serve_rtsp} {option:?} {kind}"
				);
			}
			let secs = if opened.is_some() { 15 } else { 0 };
			assert_eq!(wake.await.unwrap(), secs, "{serve_rtsp} {option:?}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn without_a_stream_the_wake_ends_when_the_camera_connects() {
		use crate::config::PowerSource::{Auto, Battery, Mains};
		for (case, power, connects_after_secs, awake_secs) in [
			("battery, asleep", Battery, Some(3), 3),
			(
				"battery, answers 400 while it wakes up",
				Battery,
				Some(20),
				20,
			),
			("mains", Mains, Some(0), 0),
			("mains, link down", Mains, None, 30),
			("power unknown", Auto, Some(3), 3),
		] {
			let mut config = crate::config::test_helpers::minimal_camera_config("cam");
			config.power = Some(power);
			let handle = Arc::new(CameraHandle::new(config, CancellationToken::new(), None));
			let wake = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move { seconds_to_warm(&handle, false, CancellationToken::new()).await }
			});
			tokio::task::yield_now().await;
			if let Some(secs) = connects_after_secs {
				tokio::time::sleep(Duration::from_secs(secs)).await;
				assert_eq!(handle.wake_lock().count(), 1, "{case}");
				handle.set_driver_for_test(driver());
			}
			assert_eq!(wake.await.unwrap(), awake_secs, "{case}");
			assert_eq!(handle.wake_lock().count(), 0, "{case}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_shutdown_ends_the_wake_without_a_warning_or_a_success() {
		let logs = crate::test_logs::capture_at(tracing::Level::INFO);
		// Many times: a `select!` without an order takes the right arm half the time.
		for _ in 0..20 {
			let cancel = CancellationToken::new();
			let config = crate::config::test_helpers::minimal_camera_config("cam");
			let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));
			let after_1_s = async {
				tokio::time::sleep(Duration::from_secs(1)).await;
				cancel.cancel();
			};
			let warm = seconds_to_warm(&handle, true, cancel.clone());
			let (took, ()) = tokio::join!(warm, after_1_s);
			assert_eq!(took, 1);
		}
		let logs = logs.text();
		assert!(!logs.contains("WARN"), "{logs}");
		assert!(!logs.contains("complete"), "{logs}");
	}

	#[tokio::test(start_paused = true)]
	async fn warm_last_frame_buffers_times_out_per_camera() {
		let (handle, _source) = silent_camera();
		let warm = tokio::spawn({
			let handle = Arc::clone(&handle);
			async move { seconds_to_warm(&handle, true, CancellationToken::new()).await }
		});
		// Connected after 20 s, so that the limit for the first frame would end at 35 s.
		tokio::time::sleep(Duration::from_secs(20)).await;
		assert_eq!(handle.wake_lock().count(), 1);
		handle.set_driver_for_test(driver());
		assert_eq!(warm.await.unwrap(), PER_CAMERA_TIMEOUT.as_secs());
		let sleeps = tokio::time::Instant::now() + Duration::from_secs(45);
		assert_eq!(handle.wake_lock().idle_deadline(), Some(sleeps));
	}

	#[tokio::test(start_paused = true)]
	async fn warm_gives_up_without_a_keyframe() {
		for (stream_ends, gives_up_after_secs) in [(false, 15), (true, 1)] {
			let (handle, source) = silent_camera();
			handle.set_driver_for_test(driver());
			let after_1_s = async {
				tokio::time::sleep(Duration::from_secs(1)).await;
				assert_eq!(source.subscribers(), 1, "a stream without viewers ends");
				if stream_ends {
					source.stop();
				}
			};
			let warm = seconds_to_warm(&handle, true, CancellationToken::new());
			let (took, ()) = tokio::join!(warm, after_1_s);
			assert_eq!(took, gives_up_after_secs);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn warm_stores_whether_audio_came() {
		for (before, stream_ends, after) in [
			(AudioPresence::Unknown, false, AudioPresence::Absent),
			(AudioPresence::Unknown, true, AudioPresence::Unknown),
			(AudioPresence::Present, false, AudioPresence::Present),
		] {
			let (handle, source) = silent_camera();
			source.set_sdp_params_for_test(SdpParams {
				session_name: "cam".into(),
				video: Some(VideoParams {
					codec: VideoCodec::H264,
					sps: vec![0x67],
					pps: vec![0x68],
					vps: None,
				}),
				audio: None,
			});
			handle.set_driver_for_test(driver());
			*handle.audio_presence().write().unwrap() = before;
			if stream_ends {
				tokio::spawn(async move {
					tokio::time::sleep(Duration::from_secs(1)).await;
					source.stop();
				});
			}

			seconds_to_warm(&handle, true, CancellationToken::new()).await;

			assert_eq!(*handle.audio_presence().read().unwrap(), after);
		}
	}
}
