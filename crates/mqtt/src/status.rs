use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::ai::AiObject;
use crate::client::SharedMqttClient;
use crate::control::IrMode;
use crate::error::MqttError;
use crate::topics;

/// HA's discovery template reads the `state` key.
pub(crate) fn floodlight_state_json(on: bool) -> &'static str {
	if on {
		r#"{"state":"on"}"#
	} else {
		r#"{"state":"off"}"#
	}
}

pub struct StatusPublisher<'a> {
	client: &'a SharedMqttClient,
	topic_prefix: String,
	camera_name: String,
}

impl<'a> StatusPublisher<'a> {
	pub fn new(client: &'a SharedMqttClient, topic_prefix: &str, camera_name: &str) -> Self {
		Self {
			client,
			topic_prefix: topic_prefix.to_string(),
			camera_name: camera_name.to_string(),
		}
	}

	pub async fn publish_connection(&self, online: bool) -> Result<(), MqttError> {
		let payload = if online { "connected" } else { "disconnected" };
		let topic = topics::status(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}

	pub async fn publish_motion(&self, detected: bool) -> Result<(), MqttError> {
		let payload = if detected { "on" } else { "off" };
		let topic = topics::status_motion(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}

	pub async fn publish_ai_object(
		&self,
		object: AiObject,
		detected: bool,
	) -> Result<(), MqttError> {
		let payload = if detected { "on" } else { "off" };
		let topic = topics::status_ai(&self.topic_prefix, &self.camera_name, object);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}

	/// Not retained: a retained press would replay on every reconnect.
	pub async fn publish_doorbell_press(&self) -> Result<(), MqttError> {
		let topic = topics::status_doorbell(&self.topic_prefix, &self.camera_name);
		self.client.publish(&topic, b"press").await
	}

	/// Sent at startup, before the first motion event.
	pub async fn publish_motion_unknown(&self) -> Result<(), MqttError> {
		let topic = topics::status_motion(&self.topic_prefix, &self.camera_name);
		self.client.publish_retained(&topic, b"unknown").await
	}

	pub async fn publish_battery_level(&self, percent: u8) -> Result<(), MqttError> {
		let clamped = percent.min(100);
		let topic = topics::status_battery_level(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, clamped.to_string().as_bytes())
			.await
	}

	pub async fn publish_preview(&self, jpeg_data: &[u8]) -> Result<(), MqttError> {
		let encoded = BASE64.encode(jpeg_data);
		let topic = topics::status_preview(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, encoded.as_bytes())
			.await
	}

	/// JSON because HA's `light` reads it through a template; the tasks `switch` takes a bare `on`.
	pub async fn publish_floodlight(&self, on: bool) -> Result<(), MqttError> {
		let payload = floodlight_state_json(on);
		let topic = topics::status_floodlight(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}

	pub async fn publish_floodlight_tasks_enabled(&self, enabled: bool) -> Result<(), MqttError> {
		let payload = if enabled { "on" } else { "off" };
		let topic = topics::status_floodlight_tasks(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}

	pub async fn publish_pir(&self, enabled: bool) -> Result<(), MqttError> {
		let payload = if enabled { "on" } else { "off" };
		let topic = topics::status_pir(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}

	pub async fn publish_ir(&self, mode: IrMode) -> Result<(), MqttError> {
		let topic = topics::status_ir(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, mode.as_payload().as_bytes())
			.await
	}

	/// Empty while the preset is not known.
	pub async fn publish_ptz_preset(&self, name: &str) -> Result<(), MqttError> {
		let topic = topics::status_ptz_preset(&self.topic_prefix, &self.camera_name);
		self.client.publish_retained(&topic, name.as_bytes()).await
	}

	pub async fn publish_led(&self, on: bool) -> Result<(), MqttError> {
		let payload = if on { "on" } else { "off" };
		let topic = topics::status_led(&self.topic_prefix, &self.camera_name);
		self.client
			.publish_retained(&topic, payload.as_bytes())
			.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn every_status_publish_has_topic_payload_and_retain_flag() {
		let (client, mock) = crate::test_support::mock_client();
		let status = StatusPublisher::new(&client, "neolink", "cam1");
		status.publish_connection(true).await.unwrap();
		status.publish_connection(false).await.unwrap();
		status.publish_motion(true).await.unwrap();
		status.publish_motion(false).await.unwrap();
		status.publish_motion_unknown().await.unwrap();
		for object in AiObject::ALL {
			status.publish_ai_object(object, true).await.unwrap();
		}
		let person = AiObject::Person;
		status.publish_ai_object(person, false).await.unwrap();
		status.publish_doorbell_press().await.unwrap();
		status.publish_battery_level(0).await.unwrap();
		status.publish_battery_level(200).await.unwrap();
		status.publish_preview(&[0xFF, 0xD8, 0xFF]).await.unwrap();
		status.publish_floodlight(true).await.unwrap();
		status.publish_floodlight(false).await.unwrap();
		for enabled in [true, false] {
			status
				.publish_floodlight_tasks_enabled(enabled)
				.await
				.unwrap();
		}
		status.publish_pir(true).await.unwrap();
		status.publish_pir(false).await.unwrap();
		status.publish_ir(IrMode::On).await.unwrap();
		status.publish_ir(IrMode::Off).await.unwrap();
		status.publish_ir(IrMode::Auto).await.unwrap();
		status.publish_led(true).await.unwrap();
		status.publish_led(false).await.unwrap();
		status.publish_ptz_preset("Home").await.unwrap();

		let want = [
			("", "connected", true),
			("", "disconnected", true),
			("/motion", "on", true),
			("/motion", "off", true),
			("/motion", "unknown", true),
			("/ai/person", "on", true),
			("/ai/vehicle", "on", true),
			("/ai/animal", "on", true),
			("/ai/face", "on", true),
			("/ai/package", "on", true),
			("/ai/person", "off", true),
			// A retained press would come again on every reconnect.
			("/doorbell", "press", false),
			("/battery_level", "0", true),
			("/battery_level", "100", true),
			("/preview", "/9j/", true),
			("/floodlight", r#"{"state":"on"}"#, true),
			("/floodlight", r#"{"state":"off"}"#, true),
			("/floodlight_tasks", "on", true),
			("/floodlight_tasks", "off", true),
			("/pir", "on", true),
			("/pir", "off", true),
			("/ir", "on", true),
			("/ir", "off", true),
			("/ir", "auto", true),
			("/led", "on", true),
			("/led", "off", true),
			("/ptz/preset", "Home", true),
		]
		.map(|(leaf, payload, retained)| {
			let topic = format!("neolink/cam1/status{leaf}");
			(topic, payload.as_bytes().to_vec(), retained)
		});
		assert_eq!(mock.published(), want);
	}
}
