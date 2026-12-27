//! At boot, connects every camera once to fetch a keyframe of its main stream. A camera that cannot be
//! reached starts without it.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::audio_presence::AudioPresence;
use crate::camera::CameraHandle;
use crate::wake_lock::Linger;

const PER_CAMERA_TIMEOUT: Duration = Duration::from_secs(30);

const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(15);

const FRAME_POLL_INTERVAL: Duration = Duration::from_millis(200);

pub async fn warm_last_frame_buffers(
	cameras: &Arc<HashMap<String, Arc<CameraHandle>>>,
	cancel: CancellationToken,
) {
	if cameras.is_empty() {
		return;
	}

	tracing::info!(cameras = cameras.len(), "Starting startup wake cycle");

	let mut set = tokio::task::JoinSet::new();
	for (name, handle) in cameras.iter() {
		let handle = Arc::clone(handle);
		let name = name.clone();
		let cancel_task = cancel.clone();
		let span = crate::orchestrator::camera_span(&name);
		let wake = async move {
			let _guard = handle.wake_lock().acquire(Linger::Viewer);
			tokio::select! {
				_ = cancel_task.cancelled() => {
					tracing::debug!(camera = %name, "startup wake cancelled");
				}
				result = tokio::time::timeout(
					PER_CAMERA_TIMEOUT,
					warm_one(&handle, &name, cancel_task.clone()),
				) => match result {
					Ok(Ok(())) => {}
					Ok(Err(e)) => {
						tracing::warn!(camera = %name, error = %e, "startup wake failed");
					}
					Err(_) => {
						tracing::warn!(
							camera = %name,
							timeout_s = PER_CAMERA_TIMEOUT.as_secs(),
							"startup wake timed out"
						);
					}
				},
			}
		};
		set.spawn(wake.instrument(span));
	}

	while set.join_next().await.is_some() {}
	tracing::info!("Startup wake cycle complete");
}

async fn warm_one(
	handle: &CameraHandle,
	name: &str,
	cancel: CancellationToken,
) -> anyhow::Result<()> {
	use bairelay_rtsp::url::StreamKind;

	tracing::info!(camera = %name, "Warming last-frame buffer");

	let source = tokio::select! {
		_ = cancel.cancelled() => anyhow::bail!("cancelled"),
		r = handle.stream_source(StreamKind::Main) => {
			r.map_err(|e| anyhow::anyhow!("stream_source failed: {e}"))?
		}
	};

	let start = tokio::time::Instant::now();
	while !source.last_frame().has_video() {
		if !source.is_alive() {
			anyhow::bail!("the camera ended the stream before the first keyframe");
		}
		if start.elapsed() > FIRST_FRAME_TIMEOUT {
			anyhow::bail!("no video in {}s", FIRST_FRAME_TIMEOUT.as_secs());
		}
		tokio::select! {
			_ = cancel.cancelled() => anyhow::bail!("cancelled"),
			_ = tokio::time::sleep(FRAME_POLL_INTERVAL) => {}
		}
	}

	let has_audio = tokio::select! {
		_ = cancel.cancelled() => anyhow::bail!("cancelled"),
		has_audio = source.await_audio() => has_audio,
	};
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

	// The source stays registered: an RTSP client that connects now uses it. Stopping it here
	// would race with that client's SETUP and leave it without RTP.
	drop(source);

	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::Arc;
	use std::time::Duration;

	#[tokio::test]
	async fn warm_last_frame_buffers_empty_map_returns_instantly() {
		use std::collections::HashMap;
		let cameras: Arc<HashMap<String, Arc<crate::camera::CameraHandle>>> =
			Arc::new(HashMap::new());
		let cancel = CancellationToken::new();
		tokio::time::timeout(
			Duration::from_millis(200),
			warm_last_frame_buffers(&cameras, cancel),
		)
		.await
		.expect("warm on empty map should return well under 200ms");
	}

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

	async fn seconds_to_warm(handle: &Arc<CameraHandle>, cancel: CancellationToken) -> u64 {
		let cameras = Arc::new(HashMap::from([("cam".to_string(), Arc::clone(handle))]));
		let start = tokio::time::Instant::now();
		warm_last_frame_buffers(&cameras, cancel).await;
		start.elapsed().as_secs()
	}

	#[tokio::test(start_paused = true)]
	async fn warm_last_frame_buffers_propagates_cancel() {
		let (handle, _source) = silent_camera();
		handle.set_driver_for_test(driver());
		let cancel = CancellationToken::new();
		let canceller = cancel.clone();
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_secs(1)).await;
			canceller.cancel();
		});
		assert_eq!(seconds_to_warm(&handle, cancel).await, 1);
	}

	#[tokio::test(start_paused = true)]
	async fn warm_last_frame_buffers_times_out_per_camera() {
		let (handle, _source) = silent_camera();
		let warm = tokio::spawn({
			let handle = Arc::clone(&handle);
			async move { seconds_to_warm(&handle, CancellationToken::new()).await }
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
			if stream_ends {
				tokio::spawn(async move {
					tokio::time::sleep(Duration::from_secs(1)).await;
					source.stop();
				});
			}
			let took = seconds_to_warm(&handle, CancellationToken::new()).await;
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
			source
				.last_frame()
				.replace_video(bairelay_rtsp::buffer::VideoBurst {
					codec: bairelay_rtsp::codec::VideoCodec::H264,
					iframe_nals: vec![vec![0x65, 0xaa].into()],
					captured_pts_90khz: 0,
					audio_pts: 1,
				});
			handle.set_driver_for_test(driver());
			*handle.audio_presence().write().unwrap() = before;
			if stream_ends {
				tokio::spawn(async move {
					tokio::time::sleep(Duration::from_secs(1)).await;
					source.stop();
				});
			}

			seconds_to_warm(&handle, CancellationToken::new()).await;

			assert_eq!(*handle.audio_presence().read().unwrap(), after);
		}
	}
}
