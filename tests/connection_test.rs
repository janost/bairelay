use std::time::Duration;

#[tokio::test]
async fn republish_cached_status_emits_each_set_field_as_retained() {
	use bairelay::camera::CameraHandle;
	use bairelay::config::test_helpers::minimal_camera_config;
	use bairelay::preview_state::PreviewState;
	use bairelay::status_cache::SentPreview;
	use bairelay_mqtt::control::IrMode;
	use bairelay_neolink_core::bc_protocol::AiObject;
	use tokio_util::sync::CancellationToken;

	let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
	let cancel = CancellationToken::new();
	let cam = CameraHandle::new(minimal_camera_config("cam1"), cancel, Some(mqtt));
	let cache = cam.status_cache();
	cache.set_battery_level(73);
	cache.set_motion(true);
	cache.set_floodlight(false);
	cache.set_floodlight_tasks(true);
	cache.set_pir(false);
	cache.set_ir(IrMode::Auto);
	cache.set_led(true);
	cache.set_ptz_preset("Home");
	cache.set_ai_objects([AiObject::Vehicle].into_iter().collect());
	*cache.lock_preview().await = Some(SentPreview {
		jpeg: "camera".into(),
		state: PreviewState::Sleeping,
		payload: "captioned".into(),
	});

	cam.republish_cached_status().await.unwrap();

	let mut published = mock.published();
	published.sort();
	let want = [
		("status", "disconnected"),
		("status/ai/animal", "off"),
		("status/ai/face", "off"),
		("status/ai/package", "off"),
		("status/ai/person", "off"),
		("status/ai/vehicle", "on"),
		("status/battery_level", "73"),
		("status/floodlight", r#"{"state":"off"}"#),
		("status/floodlight_tasks", "on"),
		("status/ir", "auto"),
		("status/led", "on"),
		("status/motion", "on"),
		("status/pir", "off"),
		("status/preview", "Y2FwdGlvbmVk"),
		("status/ptz/preset", "Home"),
	]
	.map(|(topic, payload)| {
		let topic = format!("bairelay/cam1/{topic}");
		(topic, payload.as_bytes().to_vec(), true)
	});
	assert_eq!(published, want);
}

/// A cached `on` is replayed all the same: it proves that the camera has the object.
#[tokio::test]
async fn republish_cached_status_skips_retracted_ai_off() {
	use bairelay::camera::CameraHandle;
	use bairelay::capabilities::{CameraCapabilities, Presence};
	use bairelay::config::test_helpers::minimal_camera_config;
	use bairelay_neolink_core::bc_protocol::AiObject;
	use tokio_util::sync::CancellationToken;

	let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
	let cancel = CancellationToken::new();
	let cam = CameraHandle::new(minimal_camera_config("cam1"), cancel, Some(mqtt));
	cam.set_capabilities_for_test(CameraCapabilities {
		ai: Presence::Present,
		doorbell: Presence::Absent,
		..Default::default()
	});
	cam.status_cache()
		.set_ai_objects([AiObject::Package].into_iter().collect());

	cam.republish_cached_status()
		.await
		.expect("republish must succeed");

	let ai: Vec<(String, Vec<u8>)> = mock
		.published()
		.into_iter()
		.filter(|(t, _, _)| t.starts_with("bairelay/cam1/status/ai/"))
		.map(|(t, p, _)| (t, p))
		.collect();
	let row = |object: &str, payload: &[u8]| {
		(
			format!("bairelay/cam1/status/ai/{object}"),
			payload.to_vec(),
		)
	};
	assert_eq!(
		ai,
		vec![
			row("person", b"off"),
			row("vehicle", b"off"),
			row("animal", b"off"),
			row("package", b"on"),
		]
	);
}

#[tokio::test(start_paused = true)]
async fn republish_cached_status_reads_ai_cache_under_publish_lock() {
	use bairelay::camera::CameraHandle;
	use bairelay::config::test_helpers::minimal_camera_config;
	use bairelay_neolink_core::bc_protocol::{AiObject, AiObjects};
	use std::sync::Arc;
	use tokio_util::sync::CancellationToken;

	let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
	let cam = Arc::new(CameraHandle::new(
		minimal_camera_config("cam1"),
		CancellationToken::new(),
		Some(mqtt),
	));
	let cache = cam.status_cache();
	cache.set_ai_objects([AiObject::Vehicle].into_iter().collect());

	let guard = cache.lock_ai_publish().await;
	let replay = tokio::spawn({
		let cam = Arc::clone(&cam);
		async move { cam.republish_cached_status().await }
	});
	tokio::time::sleep(Duration::from_millis(1)).await;
	assert!(!replay.is_finished(), "replay waits on the AI lock");
	cache.set_ai_objects(AiObjects::default());
	drop(guard);
	tokio::time::timeout(Duration::from_secs(1), replay)
		.await
		.expect("replay must finish once the lock is free")
		.unwrap()
		.expect("republish must succeed");

	let ai: Vec<(String, Vec<u8>)> = mock
		.published()
		.into_iter()
		.filter(|(t, _, _)| t.starts_with("bairelay/cam1/status/ai/"))
		.map(|(t, p, _)| (t, p))
		.collect();
	assert_eq!(ai.len(), 5, "{ai:?}");
	assert!(
		ai.iter().all(|(_, p)| p == b"off"),
		"stale on replayed: {ai:?}"
	);
}

#[tokio::test]
async fn republish_cached_status_sends_only_the_connection_when_cache_empty() {
	use bairelay::camera::CameraHandle;
	use bairelay::config::test_helpers::minimal_camera_config;
	use tokio_util::sync::CancellationToken;

	let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
	let cancel = CancellationToken::new();
	let cam = CameraHandle::new(minimal_camera_config("cam1"), cancel, Some(mqtt));

	cam.republish_cached_status()
		.await
		.expect("empty-cache republish must succeed");

	let connection = (
		"bairelay/cam1/status".to_string(),
		b"disconnected".to_vec(),
		true,
	);
	assert_eq!(mock.published(), [connection]);
}
