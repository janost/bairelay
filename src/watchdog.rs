use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::camera::CameraHandle;

pub struct Watchdog {
	interval: Duration,
	cancel: CancellationToken,
}

impl Watchdog {
	pub fn new(interval: Duration, cancel: CancellationToken) -> Self {
		Self { interval, cancel }
	}

	pub async fn run(&self, cameras: Arc<HashMap<String, Arc<CameraHandle>>>) {
		let mut interval = tokio::time::interval(self.interval);

		loop {
			tokio::select! {
				_ = self.cancel.cancelled() => break,
				_ = interval.tick() => {
					for (name, cam) in cameras.iter() {
						// Safety net for a failed `GracePeriod` task.
						if cam.idle_disconnect()
							&& cam.state().is_connected()
							&& let Some(deadline) = cam.wake_lock().idle_deadline()
							&& deadline <= tokio::time::Instant::now()
						{
							tracing::warn!(
								camera = %name,
								overdue_secs = deadline.elapsed().as_secs(),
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

#[cfg(test)]
mod tests {
	use super::*;
	use crate::config::test_helpers::minimal_camera_config;
	use crate::wake_lock::Linger;

	#[tokio::test(start_paused = true)]
	async fn watchdog_disconnects_only_an_idle_camera() {
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		for (idle_disconnect, lock_held, disconnects) in [
			(true, false, true),
			(true, true, false),
			(false, false, false),
		] {
			let mut cfg = minimal_camera_config("cam");
			cfg.idle_disconnect = Some(idle_disconnect);
			cfg.idle_disconnect_timeout_secs = Some(10.0);
			let cancel = CancellationToken::new();
			let cam = Arc::new(CameraHandle::new(cfg, cancel.clone(), None));
			cam.set_driver_for_test(FakeCameraBuilder::new().build());
			let session = cam.begin_session_for_test();
			// The watchdog leaves a lock alone that was never taken.
			drop(cam.wake_lock().acquire(Linger::Viewer));
			let _lock = lock_held.then(|| cam.wake_lock().acquire(Linger::Viewer));

			let wd = Watchdog::new(Duration::from_secs(1), cancel.clone());
			let cameras = Arc::new(HashMap::from([("cam".to_string(), Arc::clone(&cam))]));
			let run = tokio::spawn(async move { wd.run(cameras).await });

			tokio::time::sleep(Duration::from_millis(9_500)).await;
			assert!(!session.is_cancelled(), "inside the grace period");
			tokio::time::sleep(Duration::from_secs(1)).await;
			assert_eq!(
				session.is_cancelled(),
				disconnects,
				"idle_disconnect {idle_disconnect}, lock held {lock_held}"
			);
			cancel.cancel();
			run.await.unwrap();
		}
	}
}
