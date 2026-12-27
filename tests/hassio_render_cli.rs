use assert_cmd::Command;
use predicates::str::contains;
use tempfile::TempDir;

/// Renders as the add-on's run script does, and lets `check-config` read the result.
#[cfg(unix)]
fn render(cameras: &str, overlay: &str, mqtt_service: &str) -> String {
	use std::os::unix::fs::PermissionsExt;

	let tmp = TempDir::new().unwrap();
	let path = |name: &str| tmp.path().join(name).to_str().unwrap().to_owned();
	let (options, config, out) = (path("options.json"), path("config.toml"), path("out.toml"));
	let form = format!(r#"{{"topic_prefix":"bairelay","log_level":"info","cameras":{cameras}}}"#);
	std::fs::write(&options, form).unwrap();
	std::fs::write(&config, overlay).unwrap();
	std::fs::write(&out, "from an older version").unwrap();
	std::fs::set_permissions(&out, std::fs::Permissions::from_mode(0o644)).unwrap();
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["render-hassio-config", "--options-json", &options])
		.args(["--overlay", &config, "--output", &out])
		.args(["--mqtt-service", "/dev/stdin"])
		.write_stdin(mqtt_service)
		.assert()
		.success();
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["check-config", "-c", &out])
		.assert()
		.success();
	let mode = std::fs::metadata(&out).unwrap().permissions().mode();
	assert_eq!(mode & 0o777, 0o600, "it holds every password");
	std::fs::read_to_string(out).unwrap()
}

#[cfg(unix)]
#[test]
fn bairelay_accepts_what_it_rendered() {
	const HALLWAY: &str = r#"[{"name":"Hallway","address":"192.168.1.50","password":"secret"}]"#;
	const MOSQUITTO: &str = r#"{"addon":"core_mosquitto","host":"core-mosquitto","port":1883,"ssl":false,"protocol":"3.1.1","username":"addons","password":"pw"}"#;
	const NO_LOGIN: &str = r#"{"host":"broker","port":1883,"username":null}"#;
	const CLOUD: &str = "cloud_account = 'me@example.com'\ncloud_password = 'secret'\n[[cameras]]\nname = 'Door'\nuid = '9527000ABCDEF123'\ndiscovery = 'cloud'";
	for (cameras, overlay, service, says) in [
		(
			HALLWAY,
			"[wake_server]\nenable = true\n[[cameras]]\nname = 'Hallway'\nchannel_id = 0",
			MOSQUITTO,
			&["core-mosquitto", "addons", "Hallway", "[wake_server]"][..],
		),
		(HALLWAY, "", "", &["Hallway"]),
		("[]", "", NO_LOGIN, &["broker_addr = \"broker\""]),
		("[]", CLOUD, MOSQUITTO, &["me@example.com", "Door"]),
		("[]", "", "", &[]),
	] {
		let rendered = render(cameras, overlay, service);
		for text in says {
			assert!(rendered.contains(text), "{text}:\n{rendered}");
		}
		let broker = [
			rendered.contains("[mqtt]"),
			rendered.contains("credentials"),
		];
		let want = [!service.is_empty(), service == MOSQUITTO];
		assert_eq!(broker, want, "{rendered}");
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
