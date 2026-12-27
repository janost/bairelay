use serde::Deserialize as _;
use toml::{Table, Value};

use crate::config::{Config, parse_toml, toml_error, validate_top_level_key_placement};

/// Puts the operator's file over `base`, the settings of the form and Supervisor: a key of the file
/// wins, tables merge, and cameras match by `name`.
pub fn merge(mut base: Table, overlay: &str) -> Result<(Table, Config), String> {
	let mut overlay: Table = parse_toml(overlay)?;
	validate_top_level_key_placement(&overlay)?;

	let broker = base.get("mqtt").and_then(|m| m.get("broker_addr"));
	if broker.is_none() && !overlay.contains_key("mqtt") {
		base.remove("mqtt");
	}
	if let Some(mqtt) = overlay.get_mut("mqtt").and_then(Value::as_table_mut) {
		rename(mqtt, "server", "broker_addr");
		drop_empty(mqtt, "broker_addr");
		// The port and the login from Supervisor belong to its own broker.
		if let Some(base) = base.get_mut("mqtt").and_then(Value::as_table_mut)
			&& let Some(addr) = mqtt.get("broker_addr")
			&& base.get("broker_addr") != Some(addr)
		{
			base.remove("port");
			base.remove("credentials");
		}
	}
	for camera in cameras_mut(&mut overlay) {
		rename(camera, "pass", "password");
		rename(camera, "idle", "idle_disconnect");
		rename(camera, "idle_disc", "idle_disconnect");
		drop_empty(camera, "username");
	}

	merge_tables(&mut base, overlay);
	for camera in cameras_mut(&mut base) {
		camera.entry("username").or_insert_with(|| "admin".into());
	}
	// A table has no line numbers, so an error names the key.
	let config = Config::deserialize(base.clone()).map_err(|e| toml_error(&e, ""))?;
	Ok((base, config))
}

fn cameras_mut(config: &mut Table) -> impl Iterator<Item = &mut Table> {
	let cameras = config.get_mut("cameras").and_then(Value::as_array_mut);
	cameras
		.into_iter()
		.flatten()
		.filter_map(Value::as_table_mut)
}

/// With both spellings in the file the alias stays, and the parser refuses the second value.
fn rename(table: &mut Table, alias: &str, key: &str) {
	if !table.contains_key(key)
		&& let Some(value) = table.remove(alias)
	{
		table.insert(key.into(), value);
	}
}

/// An empty value is a field that was left blank, as in the form.
fn drop_empty(table: &mut Table, key: &str) {
	if table.get(key).and_then(Value::as_str) == Some("") {
		table.remove(key);
	}
}

fn merge_tables(base: &mut Table, overlay: Table) {
	for (key, value) in overlay {
		match (base.get_mut(&key), value) {
			(Some(Value::Table(base)), Value::Table(overlay)) => merge_tables(base, overlay),
			(Some(Value::Array(base)), Value::Array(overlay)) if key == "cameras" => {
				merge_cameras(base, overlay);
			}
			(_, value) => {
				base.insert(key, value);
			}
		}
	}
}

/// A camera of the form takes one camera of the file. A second one with its name stays, so that
/// `validate_config` refuses it.
fn merge_cameras(base: &mut Vec<Value>, mut overlay: Vec<Value>) {
	for camera in base.iter_mut().filter_map(Value::as_table_mut) {
		let same = overlay
			.iter()
			.position(|o| o.get("name") == camera.get("name"));
		if let Some(Value::Table(same)) = same.map(|i| overlay.remove(i)) {
			merge_tables(camera, same);
		}
	}
	base.append(&mut overlay);
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::hassio::options::{MqttServiceFlags, build_base_config};

	fn merged(broker: bool, cameras: &str, overlay: &str) -> Result<Table, String> {
		let form = format!(r#"{{"topic_prefix":"neolink","cameras":{cameras}}}"#);
		let service = MqttServiceFlags {
			host: broker.then(|| "core-mosquitto".into()),
			port: Some(8883),
			username: Some("addons".into()),
			password: Some("pw".into()),
		};
		let base = build_base_config(&serde_json::from_str(&form).unwrap(), &service);
		merge(base, overlay).map(|(table, _)| table)
	}

	#[test]
	fn the_file_wins_key_by_key() {
		let hallway = r#"[{"name":"Hallway","address":"192.0.2.10","uid":"","username":"operator","password":"pw","idle_disconnect":true}]"#;
		let no_user = r#"[{"name":"Hallway","uid":"U","username":"","password":"pw"}]"#;
		for (broker, cameras, overlay, want) in [
			// Supervisor's broker.
			(
				true,
				"[]",
				"",
				"cameras = []\n[mqtt]\nbroker_addr = 'core-mosquitto'\nport = 8883\ncredentials = ['addons', 'pw']\ntopic_prefix = 'neolink'\ndiscovery.topic = 'homeassistant'",
			),
			(
				true,
				"[]",
				"[mqtt]\nport = 1883\ntopic_prefix = 'bairelay'",
				"cameras = []\n[mqtt]\nbroker_addr = 'core-mosquitto'\nport = 1883\ncredentials = ['addons', 'pw']\ntopic_prefix = 'bairelay'\ndiscovery.topic = 'homeassistant'",
			),
			(
				true,
				"[]",
				"[mqtt.discovery]\ntopic = 'ha'",
				"cameras = []\n[mqtt]\nbroker_addr = 'core-mosquitto'\nport = 8883\ncredentials = ['addons', 'pw']\ntopic_prefix = 'neolink'\ndiscovery.topic = 'ha'",
			),
			(
				true,
				"[]",
				"[mqtt]\nserver = 'b'\ndiscovery.features = []",
				"cameras = []\n[mqtt]\nbroker_addr = 'b'\ntopic_prefix = 'neolink'\ndiscovery = { topic = 'homeassistant', features = [] }",
			),
			(
				true,
				"[]",
				"[mqtt]\nbroker_addr = ''\nport = 1883",
				"cameras = []\n[mqtt]\nbroker_addr = 'core-mosquitto'\nport = 1883\ncredentials = ['addons', 'pw']\ntopic_prefix = 'neolink'\ndiscovery.topic = 'homeassistant'",
			),
			(
				true,
				"[]",
				"[mqtt]\nbroker_addr = 'core-mosquitto'\ntls = true",
				"cameras = []\n[mqtt]\nbroker_addr = 'core-mosquitto'\nport = 8883\ncredentials = ['addons', 'pw']\ntls = true\ntopic_prefix = 'neolink'\ndiscovery.topic = 'homeassistant'",
			),
			// No broker from Supervisor.
			(false, "[]", "", "cameras = []"),
			(
				false,
				"[]",
				"[mqtt]\nbroker_addr = 'b'",
				"cameras = []\n[mqtt]\nbroker_addr = 'b'\ntopic_prefix = 'neolink'\ndiscovery.topic = 'homeassistant'",
			),
			(
				false,
				"[]",
				"bind_port = 8554\ntalk_dir = '/media'\n[wake_server]\nenable = false",
				"cameras = []\nbind_port = 8554\ntalk_dir = '/media'\n[wake_server]\nenable = false",
			),
			// Cameras.
			(
				false,
				hallway,
				"",
				"[[cameras]]\nname = 'Hallway'\naddress = '192.0.2.10'\nusername = 'operator'\npassword = 'pw'\nidle_disconnect = true",
			),
			(
				false,
				hallway,
				"[[cameras]]\nname = 'Hallway'\nusername = ''\nidle = false\npass = 'new'\npause.bridge_gaps = false\n[[cameras]]\nname = 'Garage'\npassword = 'g'",
				"[[cameras]]\nname = 'Hallway'\naddress = '192.0.2.10'\nusername = 'operator'\npassword = 'new'\nidle_disconnect = false\npause.bridge_gaps = false\n[[cameras]]\nname = 'Garage'\nusername = 'admin'\npassword = 'g'",
			),
			(
				false,
				no_user,
				"[[cameras]]\nname = 'Hallway'\nidle_disc = true",
				"[[cameras]]\nname = 'Hallway'\nuid = 'U'\nusername = 'admin'\npassword = 'pw'\nidle_disconnect = true",
			),
			// A name that the file has twice.
			(
				false,
				"[]",
				"[[cameras]]\nname = 'New'\naddress = '192.0.2.11'\n[[cameras]]\nname = 'New'\naddress = '192.0.2.12'",
				"[[cameras]]\nname = 'New'\naddress = '192.0.2.11'\nusername = 'admin'\n[[cameras]]\nname = 'New'\naddress = '192.0.2.12'\nusername = 'admin'",
			),
			(
				false,
				no_user,
				"[[cameras]]\nname = 'Hallway'\nuid = 'V'\n[[cameras]]\nname = 'Hallway'\nuid = 'W'",
				"[[cameras]]\nname = 'Hallway'\nuid = 'V'\nusername = 'admin'\npassword = 'pw'\n[[cameras]]\nname = 'Hallway'\nuid = 'W'\nusername = 'admin'",
			),
		] {
			let want: Table = toml::from_str(want).unwrap();
			let got = merged(broker, cameras, overlay);
			assert_eq!(got, Ok(want), "{cameras}\n{overlay}");
		}
	}

	#[test]
	fn errors_name_the_place_and_never_the_value() {
		for (overlay, says) in [
			(
				"[[cameras]]\nname = 'front'\npassword = \"48151623\n",
				"line 3, column 21: invalid basic string",
			),
			(
				"[[cameras]]\nname = 'front'\npassword = 48151623",
				"in `cameras.password`: expected a string",
			),
			(
				"[[cameras]]\nname = 'front'\nusername = 48151623",
				"in `cameras.username`: expected a string",
			),
			(
				"[[cameras]]\nname = 'front'\npass = '48151623'\npassword = '48151623'",
				"in `cameras`: duplicate field `password`",
			),
			(
				"[wake_server]\ncloud_password = '48151623'",
				"misplaced top-level keys",
			),
			(
				"[mqtt]\ncredentials = ['u', '48151623']",
				"in `mqtt`: missing field `broker_addr`",
			),
		] {
			let err = merged(false, "[]", overlay).unwrap_err();
			assert!(err.starts_with(says), "{overlay}: {err}");
			assert!(!err.contains("48151623"), "{overlay}: {err}");
		}
	}
}
