#![allow(clippy::disallowed_methods)]

//! Runs the real binary, without a camera.

use assert_cmd::Command;
use bairelay::config::CLOUD_AUTH_FILE;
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
		"[[cameras]]\nname = 'cam0'\nusername = 'u'\npassword = 'p'\ndiscovery = 'local'\naddress = '{address}'"
	);
	std::fs::write(config.path(), camera).unwrap();
	config
}

/// The socket is bound without listening: it refuses, and nobody else gets the port.
fn refusing_camera() -> (tokio::net::TcpSocket, tempfile::NamedTempFile) {
	let refusing = tokio::net::TcpSocket::new_v4().unwrap();
	refusing.bind("127.0.0.1:0".parse().unwrap()).unwrap();
	let config = camera_at(refusing.local_addr().unwrap());
	(refusing, config)
}

#[test]
fn a_refused_connect_exits_4() {
	let (_refusing, config) = refusing_camera();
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
#[test]
fn the_log_shows_control_characters_as_text() {
	let mut dir = tempfile::Builder::new();
	let dir = dir.prefix("a\n\u{1b}b").tempdir().unwrap();
	let config = dir.path().join("config.toml");
	std::fs::write(&config, "").unwrap();
	std::fs::write(dir.path().join(CLOUD_AUTH_FILE), "not JSON").unwrap();
	Command::cargo_bin("bairelay")
		.unwrap()
		.args(["check-config", "-c"])
		.arg(config)
		.env_remove("RUST_LOG")
		.assert()
		.success()
		.stderr(predicate::str::contains(r"/a\n\u{1b}b"));
}

#[test]
fn an_empty_password_from_a_pipe_exits_2() {
	let (_refusing, config) = refusing_camera();
	Command::cargo_bin("bairelay")
		.unwrap()
		.arg("-c")
		.arg(config.path())
		.args(["users", "cam0", "password", "bob"])
		.write_stdin("\n")
		.assert()
		.code(2)
		.stderr(predicate::str::contains("password must not be empty"));
}

#[cfg(unix)]
fn send_sigterm(bairelay: &std::process::Child) {
	let kill = std::process::Command::new("kill")
		.args(["-TERM", &bairelay.id().to_string()])
		.status()
		.unwrap();
	assert!(kill.success());
}

#[cfg(target_os = "linux")]
#[test]
fn an_interrupted_password_prompt_exits_130_and_turns_the_echo_on_again() {
	use rustix::{pty, termios};

	fn wait_until(mut done: impl FnMut() -> bool, what: &str) {
		for _ in 0..1000 {
			if done() {
				return;
			}
			std::thread::sleep(std::time::Duration::from_millis(10));
		}
		panic!("not within 10 s: {what}");
	}

	let (_refusing, config) = refusing_camera();
	for ctrl_c in [true, false] {
		// Without CLOEXEC bairelay would hold its own keyboard open and outlive a failed test.
		let flags = pty::OpenptFlags::RDWR | pty::OpenptFlags::NOCTTY | pty::OpenptFlags::CLOEXEC;
		let keyboard = pty::openpt(flags).unwrap();
		pty::unlockpt(&keyboard).unwrap();
		let terminal = pty::ioctl_tiocgptpeer(&keyboard, flags).unwrap();
		let echo = || {
			let modes = termios::tcgetattr(&terminal).unwrap().local_modes;
			modes.contains(termios::LocalModes::ECHO)
		};
		assert!(echo());

		// The prompt opens /dev/tty, so the pseudo-terminal has to be the controlling one.
		let mut bairelay = std::process::Command::new("setsid")
			.args(["--ctty", env!("CARGO_BIN_EXE_bairelay"), "-c"])
			.arg(config.path())
			.args(["users", "cam0", "password", "bob"])
			.stdin(terminal.try_clone().unwrap())
			.stdout(std::process::Stdio::null())
			.stderr(std::process::Stdio::null())
			.spawn()
			.unwrap();
		wait_until(|| !echo(), "the prompt");
		if ctrl_c {
			rustix::io::write(&keyboard, b"\x03").unwrap();
		} else {
			send_sigterm(&bairelay);
		}

		let mut status = None;
		wait_until(
			|| {
				status = bairelay.try_wait().unwrap();
				status.is_some()
			},
			"the exit",
		);
		assert_eq!(status.unwrap().code(), Some(130), "Ctrl+C: {ctrl_c}");
		assert!(echo(), "Ctrl+C: {ctrl_c}");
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
	send_sigterm(&bairelay);
	assert_eq!(bairelay.wait().unwrap().code(), Some(130));
}
