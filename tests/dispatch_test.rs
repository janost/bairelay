use std::collections::HashMap;
use std::sync::Arc;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use bairelay::camera::CameraHandle;
use bairelay::config::test_helpers::minimal_camera_config;
use bairelay::mqtt_dispatch::{Request, dispatch_control};
use bairelay_mqtt::control::parse_control_message;

const PREFIX: &str = "bairelay";

fn dummy_mqtt_client() -> bairelay_mqtt::SharedMqttClient {
	let cfg = bairelay_mqtt::MqttConfig {
		broker_addr: "127.0.0.1".to_string(),
		port: 0,
		credentials: None,
		ca: None,
		client_auth: None,
	};
	let (client, _event_loop) = bairelay_mqtt::connect(&cfg, "test-dispatch", PREFIX);
	client
}

#[tokio::test]
async fn dispatch_multiple_commands_to_disconnected() {
	let cancel = CancellationToken::new();
	let config = minimal_camera_config("multi");
	let cam = Arc::new(CameraHandle::new(config, cancel.clone(), None));

	let mut cameras: HashMap<String, Arc<CameraHandle>> = HashMap::new();
	cameras.insert("multi".to_string(), Arc::clone(&cam));

	let mqtt = dummy_mqtt_client();

	let topics_and_payloads = [
		("bairelay/multi/control/floodlight", b"on" as &[u8]),
		("bairelay/multi/control/led", b"off"),
		("bairelay/multi/control/ir", b"auto"),
		("bairelay/multi/control/pir", b"on"),
		("bairelay/multi/control/reboot", b""),
		("bairelay/multi/control/ptz", b"up 10"),
		("bairelay/multi/control/zoom", b"0.5"),
		("bairelay/multi/control/siren", b"on"),
		("bairelay/multi/control/wakeup", b"5"),
		("bairelay/multi/query/battery", b""),
		("bairelay/multi/query/pir", b""),
	];

	cancel.cancel();
	for (topic, payload) in &topics_and_payloads {
		let (camera, cmd) = parse_control_message(PREFIX, topic, payload)
			.unwrap()
			.unwrap_or_else(|| panic!("valid control message for {topic}"));
		let request = Request {
			camera: camera.to_string(),
			topic: topic.to_string(),
			cmd,
			arrived: Instant::now(),
		};
		dispatch_control(request, &cameras, &mqtt, PREFIX).await;
	}

	assert!(
		cam.wake_lock().is_idle(),
		"wake lock must return to idle after dispatch unwinds"
	);
}
