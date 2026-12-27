#![allow(clippy::disallowed_methods)]

//! Runs the real binary, without a camera.

use assert_cmd::Command;
use predicates::prelude::*;

#[test]
fn missing_config_file_exits_2() {
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["battery", "-c", "/nonexistent.toml", "cam"])
		.assert()
		.code(2);
}

#[test]
fn unknown_camera_name_exits_2() {
	let tmp = tempfile::NamedTempFile::new().unwrap();
	std::fs::write(
		tmp.path(),
		r#"
bind = "0.0.0.0"
[[cameras]]
name = "driveway"
username = "admin"
password = "x"
address = "192.168.1.1:9000"
"#,
	)
	.unwrap();
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["battery", "-c"])
		.arg(tmp.path())
		.arg("not-a-real-camera")
		.assert()
		.code(2)
		.stderr(predicate::str::contains("not-a-real-camera"));
}

#[test]
fn snapshot_json_without_output_exits_2() {
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["--json", "snapshot", "-c", "/nonexistent.toml", "driveway"])
		.assert()
		.code(2)
		.stdout(predicate::str::contains("requires --output"));
}

fn camera_at(address: std::net::SocketAddr) -> tempfile::NamedTempFile {
	let config = tempfile::NamedTempFile::new().unwrap();
	let camera = format!(
		"[[cameras]]\nname = 'cam0'\nusername = 'u'\npassword = ''\ndiscovery = 'local'\naddress = '{address}'"
	);
	std::fs::write(config.path(), camera).unwrap();
	config
}

#[test]
fn a_refused_connect_exits_4() {
	// Bound without listening: it refuses, and nobody else gets the port.
	let refusing = tokio::net::TcpSocket::new_v4().unwrap();
	refusing.bind("127.0.0.1:0".parse().unwrap()).unwrap();
	let config = camera_at(refusing.local_addr().unwrap());
	for command in [
		&["battery", "cam0"][..],
		&["snapshot", "cam0", "--use-stream-raw"],
	] {
		Command::cargo_bin("bairelay")
			.unwrap()
			.arg("-c")
			.arg(config.path())
			.args(command)
			.assert()
			.code(4)
			.stderr(predicate::str::contains("connect failed"));
	}
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_ends_a_running_command_with_130() {
	let silent_camera = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let config = camera_at(silent_camera.local_addr().unwrap());
	let mut bairelay = std::process::Command::new(env!("CARGO_BIN_EXE_bairelay"))
		.arg("-c")
		.arg(config.path())
		.args(["battery", "cam0"])
		.stderr(std::process::Stdio::null())
		.spawn()
		.unwrap();
	let connect = silent_camera.accept();
	let _connection = tokio::time::timeout(std::time::Duration::from_secs(30), connect)
		.await
		.expect("bairelay connects")
		.unwrap();
	let kill = std::process::Command::new("kill")
		.args(["-TERM", &bairelay.id().to_string()])
		.status()
		.unwrap();
	assert!(kill.success());
	assert_eq!(bairelay.wait().unwrap().code(), Some(130));
}

#[test]
fn help_lists_all_oneshot_subcommands() {
	Command::cargo_bin("bairelay")
		.unwrap()
		.arg("--help")
		.assert()
		.success()
		.stdout(
			predicate::str::contains("reboot")
				.and(predicate::str::contains("snapshot"))
				.and(predicate::str::contains("battery"))
				.and(predicate::str::contains("floodlight"))
				.and(predicate::str::contains("presets"))
				.and(predicate::str::contains("set-time"))
				.and(predicate::str::contains("version"))
				.and(predicate::str::contains("siren")),
		);
}
