//! Typed view of Supervisor's `/data/options.json`.

use serde::Deserialize;
use toml::{Table, Value};

/// From `bashio::services 'mqtt'`; all `None` without Supervisor's MQTT integration.
#[derive(Debug, Clone, Default)]
pub struct MqttServiceFlags {
	pub host: Option<String>,
	pub port: Option<u16>,
	pub username: Option<String>,
	pub password: Option<String>,
	pub ssl: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HassioOptions {
	#[serde(default = "default_topic_prefix")]
	pub topic_prefix: String,
	#[serde(default = "default_log_level")]
	pub log_level: String,
	#[serde(default)]
	pub cameras: Vec<HassioCamera>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HassioCamera {
	pub name: String,
	#[serde(default)]
	pub address: Option<String>,
	#[serde(default)]
	pub uid: Option<String>,
	#[serde(default)]
	pub username: Option<String>,
	pub password: String,
	/// Unset (the form's default) lets the camera's power source decide.
	#[serde(default)]
	pub idle_disconnect: Option<bool>,
}

fn default_topic_prefix() -> String {
	"bairelay".into()
}

fn default_log_level() -> String {
	"info".into()
}

/// Only what the form and Supervisor set, so that the operator's file can override it key by key.
///
/// `mqtt.ssl` is ignored: the certificate of `core-mosquitto` does not verify and Supervisor gives out
/// no CA. TLS to the broker is set in the overlay.
pub fn build_base_config(opts: &HassioOptions, mqtt: &MqttServiceFlags) -> Table {
	// Discovery is the reason to run the add-on, so it is on without an overlay.
	let mut broker = toml::toml! { discovery = { topic = "homeassistant" } };
	broker.insert("topic_prefix".into(), opts.topic_prefix.clone().into());
	if let Some(host) = &mqtt.host {
		broker.insert("broker_addr".into(), host.clone().into());
		if let Some(port) = mqtt.port {
			broker.insert("port".into(), i64::from(port).into());
		}
		if let (Some(user), Some(pass)) = (&mqtt.username, &mqtt.password) {
			let credentials = vec![user.clone(), pass.clone()];
			broker.insert("credentials".into(), credentials.into());
		}
	}
	let cameras: Vec<Value> = opts.cameras.iter().map(camera_table).collect();
	Table::from_iter([
		("mqtt".to_string(), broker.into()),
		("cameras".to_string(), cameras.into()),
	])
}

fn camera_table(form: &HassioCamera) -> Value {
	let mut camera = Table::new();
	camera.insert("name".into(), form.name.clone().into());
	camera.insert("password".into(), form.password.clone().into());
	for (key, value) in [
		("address", &form.address),
		("uid", &form.uid),
		("username", &form.username),
	] {
		// The form sends a field that was cleared as "".
		if let Some(value) = value.as_deref().filter(|v| !v.is_empty()) {
			camera.insert(key.into(), value.into());
		}
	}
	if let Some(idle) = form.idle_disconnect {
		camera.insert("idle_disconnect".into(), idle.into());
	}
	camera.into()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn mqtt_service_gives_port_and_credentials() {
		let opts: HassioOptions = serde_json::from_str("{}").unwrap();
		for (host, port, username, password, want) in [
			(None, Some(1883), Some("u"), Some("p"), ""),
			(Some("b"), None, None, None, "broker_addr = 'b'"),
			(
				Some("b"),
				Some(8883),
				Some("u"),
				None,
				"broker_addr = 'b'\nport = 8883",
			),
			(
				Some("b"),
				Some(8883),
				None,
				Some("p"),
				"broker_addr = 'b'\nport = 8883",
			),
			(
				Some("b"),
				Some(8883),
				Some("u"),
				Some("p"),
				"broker_addr = 'b'\nport = 8883\ncredentials = ['u', 'p']",
			),
		] {
			let flags = MqttServiceFlags {
				host: host.map(Into::into),
				port,
				username: username.map(Into::into),
				password: password.map(Into::into),
				ssl: true,
			};
			let mut want: Table = toml::from_str(want).unwrap();
			want.extend(toml::toml! {
				topic_prefix = "bairelay"
				discovery = { topic = "homeassistant" }
			});
			let base = build_base_config(&opts, &flags);
			assert_eq!(base["mqtt"], want.into(), "{flags:?}");
		}
	}
}
