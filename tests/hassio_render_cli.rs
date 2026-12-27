use assert_cmd::Command;
use predicates::str::contains;
use tempfile::TempDir;

/// Renders as the add-on's run script does, and lets `check-config` read the result.
fn render(cameras: &str, overlay: &str, mqtt: [&str; 4]) -> String {
	let tmp = TempDir::new().unwrap();
	let path = |name: &str| tmp.path().join(name).to_str().unwrap().to_owned();
	let (options, config, out) = (path("options.json"), path("config.toml"), path("out.toml"));
	let form = format!(r#"{{"topic_prefix":"bairelay","log_level":"info","cameras":{cameras}}}"#);
	std::fs::write(&options, form).unwrap();
	std::fs::write(&config, overlay).unwrap();
	let [host, port, user, pass] = mqtt;
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["render-hassio-config", "--options-json", &options])
		.args(["--overlay", &config, "--output", &out])
		.args(["--mqtt-host", host, "--mqtt-port", port])
		.args(["--mqtt-user", user, "--mqtt-pass", pass])
		.assert()
		.success();
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["check-config", "-c", &out])
		.assert()
		.success();
	std::fs::read_to_string(out).unwrap()
}

#[test]
fn bairelay_accepts_what_it_rendered() {
	const HALLWAY: &str = r#"[{"name":"Hallway","address":"192.168.1.50","password":"secret"}]"#;
	const MOSQUITTO: [&str; 4] = ["core-mosquitto", "1883", "addons", "pw"];
	// The run script passes port 0 when Home Assistant offers no MQTT service.
	const NO_BROKER: [&str; 4] = ["", "0", "", ""];
	const CLOUD: &str = "cloud_account = 'me@example.com'\ncloud_password = 'secret'\n[[cameras]]\nname = 'Door'\nusername = 'admin'\nuid = '9527000ABCDEF123'\ndiscovery = 'cloud'";
	for (cameras, overlay, mqtt, says) in [
		(
			HALLWAY,
			"[wake_server]\nenable = true\n[[cameras]]\nname = 'Hallway'\nchannel_id = 0",
			MOSQUITTO,
			&["core-mosquitto", "Hallway", "[wake_server]"][..],
		),
		(HALLWAY, "", NO_BROKER, &["Hallway"]),
		("[]", CLOUD, MOSQUITTO, &["me@example.com", "Door"]),
		("[]", "", NO_BROKER, &[]),
	] {
		let rendered = render(cameras, overlay, mqtt);
		for text in says {
			assert!(rendered.contains(text), "{text}:\n{rendered}");
		}
		assert_eq!(rendered.contains("[mqtt]"), mqtt == MOSQUITTO, "{rendered}");
	}
}

#[test]
fn render_hassio_config_fails_on_missing_options_file() {
	Command::cargo_bin("bairelay")
		.unwrap()
		.args([
			"render-hassio-config",
			"--options-json",
			"/tmp/nonexistent-options.json",
		])
		.assert()
		.failure()
		.stderr(contains("read options.json"));
}
