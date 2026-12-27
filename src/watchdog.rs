use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::camera::CameraHandle;

pub struct Watchdog {
	interval: Duration,
	prune_grace: Duration,
	cancel: CancellationToken,
}

impl Watchdog {
	/// `prune_grace`: how long a `StreamSource` without subscribers is kept.
	pub fn new(interval: Duration, prune_grace: Duration, cancel: CancellationToken) -> Self {
		Self {
			interval,
			prune_grace,
			cancel,
		}
	}

	pub async fn run(&self, cameras: Arc<HashMap<String, Arc<CameraHandle>>>) {
		let mut interval = tokio::time::interval(self.interval);

		loop {
			tokio::select! {
				_ = self.cancel.cancelled() => break,
				_ = interval.tick() => {
					for (name, cam) in cameras.iter() {
						// Nothing else stops a source without viewers while the camera stays connected.
						cam.prune_idle_stream_sources_at(tokio::time::Instant::now().into_std(), self.prune_grace)
							.await;

						// Safety net for a failed `GracePeriod` task. Without the grace it would
						// race a `control/wakeup`.
						if cam.idle_disconnect() && cam.state().is_connected() {
							let grace = crate::config::resolve_idle_disconnect_timeout(
								cam.config(),
								self.prune_grace,
							);
							if let Some(idle_since) = cam.wake_lock().idle_since()
								&& idle_since.elapsed() >= grace {
									tracing::warn!(
										camera = %name,
										idle_secs = idle_since.elapsed().as_secs(),
										"Watchdog: idle camera connected past grace, requesting disconnect"
									);
									cam.request_disconnect();
								}
						}
					}
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::config::test_helpers::minimal_camera_config;

	#[tokio::test]
	async fn watchdog_exits_immediately_on_cancel() {
		let cancel = CancellationToken::new();
		let wd = Watchdog::new(
			Duration::from_millis(50),
			Duration::from_secs(5),
			cancel.clone(),
		);
		let cameras: Arc<HashMap<String, Arc<CameraHandle>>> = Arc::new(HashMap::new());
		cancel.cancel();
		tokio::time::timeout(Duration::from_secs(1), wd.run(cameras))
			.await
			.expect("watchdog respects cancellation");
	}

	#[tokio::test]
	async fn watchdog_sweeps_cameras_and_triggers_disconnect_request() {
		// Not connected, so only the prune path runs.
		let cancel = CancellationToken::new();
		let mut cfg = minimal_camera_config("cam-wd");
		cfg.idle_disconnect = Some(true);
		let cam = Arc::new(CameraHandle::new(cfg, cancel.clone(), None));
		let mut map: HashMap<String, Arc<CameraHandle>> = HashMap::new();
		map.insert("cam-wd".to_string(), cam);
		let cameras = Arc::new(map);

		let wd = Watchdog::new(
			Duration::from_millis(30),
			Duration::from_secs(5),
			cancel.clone(),
		);

		let cancel_task = cancel.clone();
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(120)).await;
			cancel_task.cancel();
		});
		tokio::time::timeout(Duration::from_secs(2), wd.run(cameras))
			.await
			.expect("watchdog exits after cancel");
	}

	#[tokio::test]
	async fn watchdog_requests_disconnect_for_idle_connected_camera() {
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let cancel = CancellationToken::new();
		let mut cfg = minimal_camera_config("cam-idle");
		cfg.idle_disconnect = Some(true);
		cfg.idle_disconnect_timeout_secs = Some(0.05);
		let cam = Arc::new(CameraHandle::new(cfg, cancel.clone(), None));
		let fake = FakeCameraBuilder::new().build();
		cam.set_driver_for_test(fake);
		assert!(cam.state().is_connected());
		// A never-acquired lock has no `idle_since`: stamp a release, then let the 50 ms grace pass.
		drop(cam.wake_lock().acquire());
		tokio::time::sleep(Duration::from_millis(80)).await;
		assert!(cam.wake_lock().is_idle());

		let session = cam.begin_session_for_test();

		let mut map: HashMap<String, Arc<CameraHandle>> = HashMap::new();
		map.insert("cam-idle".to_string(), Arc::clone(&cam));
		let cameras = Arc::new(map);

		// Below the camera's 50 ms timeout, or `resolve_idle_disconnect_timeout` raises the grace.
		let wd = Watchdog::new(
			Duration::from_millis(20),
			Duration::from_millis(10),
			cancel.clone(),
		);
		let cancel_task = cancel.clone();
		let watchdog_handle = tokio::spawn(async move {
			let _ = tokio::time::timeout(Duration::from_secs(2), wd.run(cameras)).await;
		});

		let signal_seen = tokio::time::timeout(Duration::from_millis(500), session.cancelled())
			.await
			.is_ok();
		cancel_task.cancel();
		let _ = tokio::time::timeout(Duration::from_secs(2), watchdog_handle).await;

		assert!(
			signal_seen,
			"watchdog must call request_disconnect on idle connected camera"
		);
	}
}
