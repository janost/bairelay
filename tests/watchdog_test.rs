use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use bairelay::camera::CameraHandle;
use bairelay::config::test_helpers::minimal_camera_config;
use bairelay::watchdog::Watchdog;

#[tokio::test]
async fn watchdog_runs_and_cancels() {
	let cancel = CancellationToken::new();
	let watchdog = Watchdog::new(Duration::from_millis(50), Duration::ZERO, cancel.clone());

	let cameras: Arc<HashMap<String, Arc<CameraHandle>>> = Arc::new(HashMap::new());

	let handle = tokio::spawn({
		let cameras = Arc::clone(&cameras);
		async move {
			watchdog.run(cameras).await;
		}
	});

	tokio::time::sleep(Duration::from_millis(150)).await;
	cancel.cancel();

	tokio::time::timeout(Duration::from_secs(1), handle)
		.await
		.expect("watchdog should finish within 1s")
		.expect("watchdog task should not panic");
}

#[tokio::test]
async fn watchdog_does_not_panic_with_cameras() {
	let cancel = CancellationToken::new();
	let watchdog = Watchdog::new(Duration::from_millis(50), Duration::ZERO, cancel.clone());

	let config = minimal_camera_config("test_cam");
	let cam = Arc::new(CameraHandle::new(config, cancel.clone(), None));
	let mut cameras = HashMap::new();
	cameras.insert("test_cam".to_string(), cam);
	let cameras = Arc::new(cameras);

	let handle = tokio::spawn({
		let cameras = Arc::clone(&cameras);
		async move {
			watchdog.run(cameras).await;
		}
	});

	tokio::time::sleep(Duration::from_millis(150)).await;
	cancel.cancel();

	tokio::time::timeout(Duration::from_secs(1), handle)
		.await
		.expect("watchdog should finish within 1s (with cameras)")
		.expect("watchdog task should not panic (with cameras)");
}

#[tokio::test]
async fn watchdog_skips_camera_with_idle_disconnect_false() {
	let cancel = CancellationToken::new();
	let watchdog = Watchdog::new(Duration::from_millis(50), Duration::ZERO, cancel.clone());

	let config = minimal_camera_config("no_idle");
	assert_eq!(config.idle_disconnect, None);
	let cam = Arc::new(CameraHandle::new(config, cancel.clone(), None));
	assert!(cam.state().is_disconnected());

	let mut cameras = HashMap::new();
	cameras.insert("no_idle".to_string(), cam.clone());
	let cameras = Arc::new(cameras);

	let handle = tokio::spawn({
		let cameras = Arc::clone(&cameras);
		async move {
			watchdog.run(cameras).await;
		}
	});

	tokio::time::sleep(Duration::from_millis(200)).await;
	cancel.cancel();

	tokio::time::timeout(Duration::from_secs(1), handle)
		.await
		.expect("watchdog should finish (idle_disconnect=false)")
		.expect("watchdog should not panic (idle_disconnect=false)");

	assert!(cam.state().is_disconnected());
}

#[tokio::test]
async fn watchdog_skips_disconnected_camera_with_zero_wake_locks() {
	let cancel = CancellationToken::new();
	let watchdog = Watchdog::new(Duration::from_millis(50), Duration::ZERO, cancel.clone());

	let mut config = minimal_camera_config("idle_cam");
	config.idle_disconnect = Some(true);

	let cam = Arc::new(CameraHandle::new(config, cancel.clone(), None));
	assert!(cam.state().is_disconnected());
	assert!(cam.wake_lock().is_idle());

	let mut cameras = HashMap::new();
	cameras.insert("idle_cam".to_string(), cam.clone());
	let cameras = Arc::new(cameras);

	let handle = tokio::spawn({
		let cameras = Arc::clone(&cameras);
		async move {
			watchdog.run(cameras).await;
		}
	});

	tokio::time::sleep(Duration::from_millis(200)).await;
	cancel.cancel();

	tokio::time::timeout(Duration::from_secs(1), handle)
		.await
		.expect("watchdog should finish (disconnected cam)")
		.expect("watchdog should not panic (disconnected cam)");

	assert!(cam.state().is_disconnected());
}

#[tokio::test]
async fn watchdog_does_not_disconnect_camera_with_active_wake_lock() {
	let cancel = CancellationToken::new();
	let watchdog = Watchdog::new(Duration::from_millis(50), Duration::ZERO, cancel.clone());

	let mut config = minimal_camera_config("held_cam");
	config.idle_disconnect = Some(true);
	let cam = Arc::new(CameraHandle::new(config, cancel.clone(), None));

	let _guard = cam.wake_lock().acquire();
	assert!(!cam.wake_lock().is_idle());

	let mut cameras = HashMap::new();
	cameras.insert("held_cam".to_string(), cam.clone());
	let cameras = Arc::new(cameras);

	let handle = tokio::spawn({
		let cameras = Arc::clone(&cameras);
		async move {
			watchdog.run(cameras).await;
		}
	});

	tokio::time::sleep(Duration::from_millis(200)).await;
	cancel.cancel();

	tokio::time::timeout(Duration::from_secs(1), handle)
		.await
		.expect("watchdog should finish (active wake lock)")
		.expect("watchdog should not panic (active wake lock)");
}
