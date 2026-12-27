//! Start-up and one-shot steps. The `_to` functions take writers, so tests can read the output.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use tokio_util::sync::CancellationToken;

use crate::cli::{Cli, Command};
use crate::config::{Config, parse_config, validate_config};
use crate::mqtt_loop::build_broker_config;
use crate::oneshot::classify;
use crate::oneshot::dispatch::{dispatch_oneshot, find_camera_config, snapshot_preflight};
use crate::oneshot::output::{Mode, Outcome, format_failure, format_success};
use crate::oneshot::{runner, snapshot};
use crate::tls_load::load_rtsp_tls;

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
	#[error(
		"config file not found: {}. Pass one with -c <file>; sample_config.toml is a starting point.",
		.0.display()
	)]
	NotFound(PathBuf),
	#[error("read {}: {source}", path.display())]
	Read {
		path: PathBuf,
		source: std::io::Error,
	},
	#[error("parse {}: {msg}", path.display())]
	Parse { path: PathBuf, msg: String },
	#[error("validate {}: {msg}", path.display())]
	Validate { path: PathBuf, msg: String },
}

impl LoadError {
	pub fn exit_code(&self) -> i32 {
		match self {
			LoadError::NotFound(_) => classify::EXIT_USAGE,
			_ => classify::EXIT_CONFIG,
		}
	}
}

/// Also attaches the MFA trust token that `cloud-authorise` saved next to the config file.
pub fn load_config(path: &Path) -> Result<Config, LoadError> {
	let path_buf = || path.to_path_buf();
	let config_str = std::fs::read_to_string(path).map_err(|source| {
		if source.kind() == std::io::ErrorKind::NotFound {
			LoadError::NotFound(path_buf())
		} else {
			LoadError::Read {
				path: path_buf(),
				source,
			}
		}
	})?;
	let mut config = parse_config(&config_str).map_err(|msg| LoadError::Parse {
		path: path_buf(),
		msg,
	})?;
	crate::config::apply_cloud_auth(&mut config, path);
	validate_config(&config).map_err(|msg| LoadError::Validate {
		path: path_buf(),
		msg,
	})?;
	Ok(config)
}

/// The services that a mode runs.
#[derive(Clone, Copy)]
pub struct Services {
	pub mqtt: bool,
	pub rtsp: bool,
}

pub struct Prepared {
	pub config: Config,
	/// `None` also when `[mqtt]` is set but the mode runs no MQTT.
	pub broker: Option<bairelay_mqtt::MqttConfig>,
	pub rtsp_tls: Option<bairelay_rtsp::server::TlsConfig>,
	/// `None` when it is off.
	pub wake_server: Option<bairelay_wake_server::config::RuntimeConfig>,
}

/// Every check of the config that can stop the daemon, and its warnings. A mode does not fail over the
/// files and ports of a service that it does not run.
pub fn prepare(path: &Path, services: Services) -> Result<Prepared, LoadError> {
	let invalid = |msg: String| LoadError::Validate {
		path: path.to_path_buf(),
		msg,
	};
	let mut config = load_config(path)?;
	crate::config::warn_neolink_keys(&config);
	crate::config::warn_wire_debug_enabled(&config);
	crate::config::warn_loopback_webhook_advertise(&config);

	let broker = if services.mqtt {
		build_broker_config(&config).map_err(|e| invalid(format!("{e:#}")))?
	} else {
		None
	};
	if broker.is_none() {
		if !services.rtsp {
			return Err(invalid(
				"no [mqtt] section, so `bairelay mqtt` has nothing to do; add one (see sample_config.toml) or run `bairelay rtsp`"
					.into(),
			));
		}
		if services.mqtt {
			tracing::info!(
				"no [mqtt] section in the config: only RTSP is served, and Home Assistant gets no entities"
			);
		}
		// Their only output is MQTT. Without it each event would wake the camera for nothing.
		let push = config.push_listener.take().is_some_and(|p| p.enable);
		let webhook = config.webhook.take().is_some_and(|w| w.enable);
		if push || webhook {
			tracing::warn!(
				"[push_listener] and [webhook] report motion and presses over MQTT, which does not run; they stay off"
			);
		}
	}
	crate::config::check_tcp_ports(&config, services.rtsp).map_err(invalid)?;
	let rtsp_tls = if services.rtsp {
		crate::config::warn_plain_port_without_login(&config);
		load_rtsp_tls(&config).map_err(|e| invalid(format!("{e:#}")))?
	} else {
		None
	};
	let wake_server = config.wake_server.as_ref().filter(|w| w.enable).map(|w| {
		let enabled = config.cameras.iter().filter(|c| c.enabled);
		let uids = enabled.filter_map(|c| c.uid.clone());
		bairelay_wake_server::config::RuntimeConfig::from_block(w, config.bind_addr, uids)
	});
	Ok(Prepared {
		config,
		broker,
		rtsp_tls,
		wake_server,
	})
}

/// `false` if `cancel` fired first.
pub async fn sleep_or_cancel(delay: Duration, cancel: &CancellationToken) -> bool {
	tokio::select! {
		_ = tokio::time::sleep(delay) => true,
		_ = cancel.cancelled() => false,
	}
}

pub async fn bind_service_listener(
	name: &str,
	ip: std::net::IpAddr,
	port: u16,
) -> Result<tokio::net::TcpListener> {
	let addr = std::net::SocketAddr::new(ip, port);
	tokio::net::TcpListener::bind(addr)
		.await
		.with_context(|| format!("{name} bind failed on {addr}"))
}

/// The signal handlers are installed when this returns.
pub fn spawn_shutdown_cancel(token: CancellationToken) -> tokio::task::JoinHandle<()> {
	let requested = crate::shutdown_signal::requested();
	tokio::spawn(async move {
		let signal = requested.await;
		tracing::info!(signal, "Shutdown requested, aborting one-shot");
		token.cancel();
		crate::shutdown_signal::force_exit_on_next(crate::oneshot::classify::EXIT_INTERRUPTED);
	})
}

pub fn emit_success_to<W1: std::io::Write, W2: std::io::Write>(
	mode: Mode,
	outcome: &Outcome,
	stdout: &mut W1,
	stderr: &mut W2,
) {
	let (out, err) = format_success(mode, outcome);
	if !out.is_empty() {
		let _ = stdout.write_all(out.as_bytes());
	}
	if !err.is_empty() {
		let _ = stderr.write_all(err.as_bytes());
	}
}

pub fn emit_failure_to<W1: std::io::Write, W2: std::io::Write>(
	mode: Mode,
	err: &anyhow::Error,
	kind: &str,
	stdout: &mut W1,
	stderr: &mut W2,
) {
	let s = format_failure(mode, err, kind);
	match mode {
		Mode::Json => {
			let _ = stdout.write_all(s.as_bytes());
		}
		Mode::Human => {
			let _ = stderr.write_all(s.as_bytes());
		}
	}
}

fn run_check_config_to<W1: std::io::Write, W2: std::io::Write>(
	cli: &Cli,
	mode: Mode,
	stdout: &mut W1,
	stderr: &mut W2,
) -> i32 {
	let services = Services {
		mqtt: true,
		rtsp: true,
	};
	let config = match prepare(cli.config_path(), services) {
		Ok(prepared) => prepared.config,
		Err(e) => {
			let code = e.exit_code();
			let kind = crate::cli_convert::exit_code_to_kind(code);
			emit_failure_to(mode, &anyhow::Error::new(e), kind, stdout, stderr);
			return code;
		}
	};
	let summary = format!(
		"config OK: {} camera(s), bind {}\n",
		config.cameras.len(),
		std::net::SocketAddr::new(config.bind_addr, config.bind_port),
	);
	match mode {
		Mode::Json => {
			let _ = writeln!(
				stdout,
				r#"{{"ok":true,"cameras":{}}}"#,
				config.cameras.len()
			);
		}
		Mode::Human => {
			let _ = stdout.write_all(summary.as_bytes());
		}
	}
	classify::EXIT_OK
}

pub async fn run_oneshot_to<W1: std::io::Write, W2: std::io::Write>(
	cli: &Cli,
	stdout: &mut W1,
	stderr: &mut W2,
) -> i32 {
	use futures::FutureExt;

	let mode = if cli.json { Mode::Json } else { Mode::Human };

	match &cli.command {
		Command::CheckConfig => return run_check_config_to(cli, mode, stdout, stderr),
		Command::CloudAuthorise { method } => {
			let path = cli.config_path();
			let config = match load_config(path) {
				Ok(c) => c,
				Err(e) => {
					let _ = writeln!(stderr, "cloud-authorise: {e}");
					return e.exit_code();
				}
			};
			return crate::oneshot::cloud_authorise::run(path, &config, method).await;
		}
		_ => {}
	}

	let on_terminal = std::io::IsTerminal::is_terminal(&std::io::stdout());
	if let Err(e) = snapshot_preflight(cli.json, on_terminal, &cli.command) {
		emit_failure_to(mode, &e, "usage", stdout, stderr);
		return classify::EXIT_USAGE;
	}

	let result: Result<Outcome> = async {
		let config = load_config(cli.config_path())?;

		let camera_name = cli.camera_name().expect("oneshot without camera name");
		let cam_cfg = find_camera_config(&config, camera_name)?;

		let cancel = CancellationToken::new();
		spawn_shutdown_cancel(cancel.clone());

		// The WAV is loaded before connecting, so a bad file never wakes the camera.
		if let Command::Talk { file, volume, .. } = &cli.command {
			use crate::oneshot::errors::UsageError;
			crate::talk::check_volume(*volume)
				.map_err(|e| UsageError::new(format!("talk: {e:#}")))?;
			// The CLI is operator-run: `talk_dir` restricts MQTT only.
			let clip = crate::talk::load_clip(file, None)
				.await
				.map_err(|e| UsageError::new(format!("talk: {}: {e}", file.display())))?;
			let op_timeout = crate::talk::clip_duration(&clip) + crate::talk::TALK_OP_MARGIN;
			let volume = *volume;
			let talk_cfg = cam_cfg.clone();
			return runner::run_with_op_timeout(
				&config,
				&cam_cfg,
				&cli.command,
				cancel,
				op_timeout,
				move |cam| {
					async move {
						crate::oneshot::talk::run(
							cam as &dyn bairelay_neolink_core::bc_protocol::CameraDriver,
							&talk_cfg,
							&clip,
							volume,
						)
						.await
					}
					.boxed()
				},
			)
			.await;
		}
		// Raw capture needs the concrete `BcCamera`, so it does not go through `dispatch_oneshot`.
		if let Command::Snapshot {
			output: out,
			use_stream_raw: true,
			..
		} = &cli.command
		{
			let out = out.clone();
			return runner::run(&config, &cam_cfg, &cli.command, cancel, move |cam| {
				async move { snapshot::via_stream(cam, out.as_deref()).await }.boxed()
			})
			.await;
		}
		let mut cmd = cli.command.clone();
		// Prompt before connecting: the op timeout runs from connect.
		crate::oneshot::password_source::resolve_command(&mut cmd, &cancel).await?;
		runner::run(&config, &cam_cfg, &cli.command, cancel, move |cam| {
			async move {
				dispatch_oneshot(
					cam as &dyn bairelay_neolink_core::bc_protocol::CameraDriver,
					&cmd,
				)
				.await
			}
			.boxed()
		})
		.await
	}
	.await;

	match result {
		Ok(outcome) => {
			emit_success_to(mode, &outcome, stdout, stderr);
			classify::EXIT_OK
		}
		Err(e) => {
			let code = classify::classify(&e);
			let kind = crate::cli_convert::exit_code_to_kind(code);
			emit_failure_to(mode, &e, kind, stdout, stderr);
			code
		}
	}
}

/// Unlocked handles on purpose: a `StderrLock` held across an await deadlocks the runtime as soon as
/// a worker thread writes a log record.
pub async fn run_oneshot(cli: &Cli) -> i32 {
	run_oneshot_to(cli, &mut std::io::stdout(), &mut std::io::stderr()).await
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::cli::Cli;

	fn cli_from(args: &[&str]) -> Cli {
		use clap::Parser;
		Cli::try_parse_from(args).expect("cli parse")
	}

	fn write_config(dir: &Path, toml: &str) -> PathBuf {
		let path = dir.join("config.toml");
		std::fs::write(&path, toml).unwrap();
		path
	}

	#[test]
	fn load_config_maps_each_failure_to_its_exit_code() {
		let dir = tempfile::tempdir().unwrap();
		let missing = load_config(&dir.path().join("absent.toml")).unwrap_err();
		assert!(matches!(missing, LoadError::NotFound(_)), "{missing}");
		assert_eq!(missing.exit_code(), classify::EXIT_USAGE);

		let unreadable = load_config(dir.path()).unwrap_err();
		assert!(matches!(unreadable, LoadError::Read { .. }), "{unreadable}");

		let bad_toml = write_config(dir.path(), "not { valid toml = [[[");
		let parse = load_config(&bad_toml).unwrap_err();
		assert!(matches!(parse, LoadError::Parse { .. }), "{parse}");

		let invalid = write_config(
			dir.path(),
			"bind = \"127.0.0.1\"\nbind_port = 0\ncameras = []\n",
		);
		let validate = load_config(&invalid).unwrap_err();
		assert!(matches!(validate, LoadError::Validate { .. }), "{validate}");
		for e in [unreadable, parse, validate] {
			assert_eq!(e.exit_code(), classify::EXIT_CONFIG, "{e}");
		}
	}

	#[test]
	fn load_config_attaches_the_cloud_trust_token() {
		let dir = tempfile::tempdir().unwrap();
		let path = write_config(
			dir.path(),
			r#"
cloud_account = "owner@example.com"
cloud_password = "pw"
[[cameras]]
name = "cloud"
uid = "95270000ABCDEFGH"
username = "admin"
password = "x"
discovery = "cloud"
"#,
		);
		let expiry = time::OffsetDateTime::now_utc().unix_timestamp() + 86_400;
		std::fs::write(
			dir.path().join(crate::config::CLOUD_AUTH_FILE),
			format!(
				r#"{{"account":"owner@example.com","mfa_trust_token":"TT","expiry_unix_s":{expiry}}}"#
			),
		)
		.unwrap();
		let config = load_config(&path).expect("valid cloud config");
		let auth = config.cloud_auth.expect("credential next to the config");
		assert_eq!(auth.mfa_trust_token.as_deref(), Some("TT"));
	}

	#[test]
	fn emit_success_to_keeps_the_two_streams_apart() {
		for (outcome, stdout, stderr) in [
			(Outcome::Reboot, "", "ok (reboot sent)\n"),
			(Outcome::Siren, "", "ok (siren triggered)\n"),
			(Outcome::Floodlight { state: true }, "Floodlight: on\n", ""),
		] {
			let (mut out, mut err) = (Vec::new(), Vec::new());
			emit_success_to(Mode::Human, &outcome, &mut out, &mut err);
			assert_eq!(out, stdout.as_bytes(), "{outcome:?}");
			assert_eq!(err, stderr.as_bytes(), "{outcome:?}");
		}
	}

	#[test]
	fn emit_failure_to_json_writes_to_stdout_only() {
		let err_in = anyhow::anyhow!("boom \u{9b}2J");
		let mut out = Vec::new();
		let mut errbuf = Vec::new();
		emit_failure_to(Mode::Json, &err_in, "protocol", &mut out, &mut errbuf);
		assert!(errbuf.is_empty(), "Json mode must not touch stderr");
		let got: serde_json::Value = serde_json::from_slice(&out).unwrap();
		let want = serde_json::json!({ "ok": false, "kind": "protocol", "error": "boom \u{9b}2J" });
		assert_eq!(got, want);
		assert!(!String::from_utf8(out).unwrap().contains('\u{9b}'));
	}

	#[test]
	fn emit_failure_to_human_writes_to_stderr_only() {
		let err_in = anyhow::anyhow!("boom \u{1b}[2J:\n  - second line\n");
		let mut out = Vec::new();
		let mut errbuf = Vec::new();
		emit_failure_to(Mode::Human, &err_in, "protocol", &mut out, &mut errbuf);
		assert!(out.is_empty(), "Human mode must not touch stdout");
		let s = String::from_utf8(errbuf).expect("utf8");
		assert_eq!(s, "error: boom \\u{1b}[2J:\n  - second line\n");
	}

	#[tokio::test(start_paused = true)]
	async fn sleep_or_cancel_says_whether_the_sleep_ended() {
		let ms = Duration::from_millis;
		for (cancel_at, slept, after) in [(90, true, 60), (10, false, 10), (0, false, 0)] {
			let token = CancellationToken::new();
			let start = tokio::time::Instant::now();
			let sleep = async { (sleep_or_cancel(ms(60), &token).await, start.elapsed()) };
			let cancel = async {
				tokio::time::sleep(ms(cancel_at)).await;
				token.cancel();
			};
			let (got, ()) = tokio::join!(sleep, cancel);
			assert_eq!(got, (slept, ms(after)), "cancel at {cancel_at} ms");
		}
	}

	#[tokio::test]
	async fn bind_service_listener_binds_and_names_a_port_conflict() {
		let ip = std::net::IpAddr::from([127, 0, 0, 1]);
		let listener = bind_service_listener("webhook listener", ip, 0)
			.await
			.unwrap();
		let port = listener.local_addr().unwrap().port();
		let err = bind_service_listener("webhook listener", ip, port)
			.await
			.unwrap_err();
		let msg = format!("{err:#}");
		assert!(
			msg.contains("webhook listener") && msg.contains(&port.to_string()),
			"{msg}"
		);
	}

	#[tokio::test]
	async fn run_oneshot_cloud_authorise_malformed_config_is_config_error() {
		let f = tempfile::NamedTempFile::new().unwrap();
		std::fs::write(f.path(), "this is = not valid toml {{").unwrap();
		let p = f.path().display().to_string();
		let cli = cli_from(&["bairelay", "cloud-authorise", "-c", &p]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_eq!(code, classify::EXIT_CONFIG);
	}

	#[tokio::test]
	async fn usage_errors_come_before_the_connect() {
		// Bound without listening: a connect is refused and ends with exit code 4.
		let refusing = tokio::net::TcpSocket::new_v4().unwrap();
		refusing.bind("127.0.0.1:0".parse().unwrap()).unwrap();
		let address = refusing.local_addr().unwrap();
		let dir = tempfile::tempdir().unwrap();
		let config = format!(
			"[[cameras]]\nname = 'cam0'\nusername = 'u'\npassword = 'p'\ndiscovery = 'local'\naddress = '{address}'"
		);
		let config = write_config(dir.path(), &config).display().to_string();
		let in_dir = |name: &str| dir.path().join(name).display().to_string();
		for (name, rate, samples) in [
			("clip.wav", 16_000, 4),
			("empty.wav", 16_000, 0),
			("61_s.wav", 1, 61),
		] {
			let wav = crate::talk::wav::tests::make_wav(rate, 1, &vec![0; samples]);
			std::fs::write(in_dir(name), wav).unwrap();
		}

		for args in [
			&["users", "cam0", "password", "bob", ""][..],
			&["--json", "snapshot", "cam0"],
			&["snapshot", "cam0", "-f", &in_dir("missing/x.jpg")],
			&["talk", "cam0", "-f", &in_dir("missing.wav")],
			&["talk", "cam0", "-f", &in_dir("empty.wav")],
			&["talk", "cam0", "-f", &in_dir("61_s.wav")],
			&["talk", "cam0", "-f", &in_dir("clip.wav"), "--volume", "nan"],
		] {
			let cli = cli_from(&[&["bairelay", "-c", &config], args].concat());
			let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
			assert_eq!(code, classify::EXIT_USAGE, "{args:?}");
		}
	}

	#[test]
	fn prepare_takes_what_the_mode_runs_and_says_what_stays_off() {
		const BROKER: &str = "[mqtt]\nbroker_addr = 'b'\n";
		const BAD_BROKER: &str = "[mqtt]\nbroker_addr = 'b'\nca = '/nonexistent/ca.pem'\n";
		const BAD_CERT: &str = "certificate = '/nonexistent/cert.pem'\n";
		const PUSH: &str = "[wake_server]\nenable = true\n[push_listener]\nenable = true\n";
		const RTSP_PORT: &str = "push_listener_port = 8554\n";
		const WEBHOOK: &str = "[webhook]\nenable = true\n";
		const ONLY_RTSP: &str = "INFO bairelay::run_support: no [mqtt] section";
		const LISTENERS_OFF: &str =
			"WARN bairelay::run_support: [push_listener] and [webhook] report";
		const PLAIN_PORT: &str = "RTSP on bind_port 8554 shows every camera";
		const CAMERA: &str =
			"[[cameras]]\nname = 'c'\nusername = 'a'\npassword = 'p'\nuid = '9527000TESTCAM01'\n";

		let pki = crate::tls_load::test_pki::Pki::generate();
		let dir = tempfile::tempdir().unwrap();
		let file = |name: &str, body: &str| {
			let path = dir.path().join(name);
			std::fs::write(&path, body).unwrap();
			path.display().to_string()
		};
		let cert = file("server.pem", &(pki.client_cert_pem + &pki.client_key_pem));
		let ca = file("ca.pem", &pki.ca_pem);
		let mutual_tls = &*format!(
			"certificate = '{cert}'\ntls_client_ca = '{ca}'\ntls_client_auth = 'require'\n"
		);

		let run = |mqtt, rtsp, toml: &[&str]| {
			let path = write_config(dir.path(), &(toml.concat() + CAMERA));
			let logs = crate::test_logs::capture_at(tracing::Level::INFO);
			let prepared = prepare(&path, Services { mqtt, rtsp });
			(prepared, logs.text())
		};
		for (mqtt, rtsp, toml, says) in [
			(true, false, &[PUSH][..], "no [mqtt] section"),
			(true, false, &[BAD_BROKER], "/nonexistent/ca.pem"),
			(true, true, &[BAD_BROKER], "/nonexistent/ca.pem"),
			(false, true, &[BAD_CERT], "/nonexistent/cert.pem"),
			(true, true, &[BROKER, PUSH, RTSP_PORT], "must differ"),
		] {
			let err = run(mqtt, rtsp, toml).0.err().expect(says).to_string();
			assert!(err.contains(says), "{toml:?}: {err}");
		}
		for (mqtt, rtsp, toml, listeners, says) in [
			(true, true, &[BROKER, PUSH, WEBHOOK][..], true, &[][..]),
			(
				true,
				false,
				&[BAD_CERT, BROKER, PUSH, RTSP_PORT, WEBHOOK],
				true,
				&[],
			),
			(true, false, &[mutual_tls, BROKER, PUSH, WEBHOOK], true, &[]),
			(true, true, &[], false, &[ONLY_RTSP]),
			(
				true,
				true,
				&[PUSH, RTSP_PORT],
				false,
				&[ONLY_RTSP, LISTENERS_OFF],
			),
			(false, true, &[BAD_BROKER, WEBHOOK], false, &[LISTENERS_OFF]),
			(false, true, &[mutual_tls], false, &[PLAIN_PORT]),
		] {
			let (prepared, logs) = run(mqtt, rtsp, toml);
			let Prepared { config, broker, .. } =
				prepared.unwrap_or_else(|e| panic!("{toml:?}: {e}"));
			let on = [config.push_listener.is_some(), config.webhook.is_some()];
			assert_eq!(on, [listeners; 2], "{toml:?}");
			assert_eq!(broker.is_some(), listeners, "{toml:?}");
			assert_eq!(logs.lines().count(), says.len(), "{toml:?}: {logs}");
			for says in says {
				assert!(logs.contains(says), "{says}: {logs}");
			}
		}
	}

	fn check_config_capture(cli: &Cli) -> (i32, Vec<u8>, Vec<u8>) {
		use futures::FutureExt;
		let mut out = Vec::new();
		let mut err = Vec::new();
		let code = run_oneshot_to(cli, &mut out, &mut err).now_or_never();
		(code.expect("nothing to wait for"), out, err)
	}

	#[test]
	fn check_config_happy_path_returns_zero_and_writes_summary() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
[[cameras]]
name = "front"
address = "10.0.0.10:9000"
username = "admin"
password = "x"
"#;
		std::fs::write(f.path(), toml).unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let (code, out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_OK);
		assert!(err.is_empty(), "Human OK path must not write to stderr");
		let s = String::from_utf8(out).expect("utf8");
		assert!(s.starts_with("config OK: 1 camera(s)"));
	}

	#[test]
	fn check_config_rejects_what_would_stop_bairelay() {
		let dir = tempfile::tempdir().unwrap();
		for (toml, says) in [
			(
				"[[cameras]]\nname = 'door'\naddress = '10.0.0.10'\nusername = 'a'\npassword = 'x'\n\
				 [cameras.talk_config]\naudio_type = 'aac'",
				"audio_type",
			),
			(
				"certificate = '/nonexistent/cert.pem'",
				"/nonexistent/cert.pem",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\nca = '/nonexistent/ca.pem'",
				"/nonexistent/ca.pem",
			),
		] {
			let path = write_config(dir.path(), toml).display().to_string();
			let cli = cli_from(&["bairelay", "check-config", "-c", &path]);
			let (code, _out, err) = check_config_capture(&cli);
			assert_eq!(code, classify::EXIT_CONFIG, "{says}");
			let err = String::from_utf8(err).unwrap();
			assert!(err.contains(says), "{says}: {err}");
		}
	}

	#[test]
	fn check_config_malformed_toml_returns_config() {
		let f = tempfile::NamedTempFile::new().unwrap();
		std::fs::write(f.path(), b"not { valid toml = [[[").unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let (code, out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_CONFIG);
		assert!(out.is_empty());
		let s = String::from_utf8(err).expect("utf8");
		assert!(s.contains("parse"));
	}

	#[test]
	fn check_config_runs_neolink_compat_warnings_without_failing() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
tokio_console = true

[wake_server]
enable = true

[webhook]
enable = true
webhook_advertise = "127.0.0.1:8780"

[[cameras]]
name = "front"
address = "10.0.0.10:9000"
uid = "952700"
username = "admin"
password = "x"
debug = true

[cameras.pause]
timeout = 9.0
"#;
		std::fs::write(f.path(), toml).unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let (code, _out, _err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_OK);
		let logs = logs.text();
		for says in [
			"tokio_console",
			"pause.timeout",
			"[cameras] debug",
			"webhook_advertise",
			"uid shorter than 16 characters",
		] {
			assert!(logs.contains(says), "{says}: {logs}");
		}
	}

	#[test]
	fn check_config_json_mode_writes_ok_payload() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
cameras = []
"#;
		std::fs::write(f.path(), toml).unwrap();
		let cli = cli_from(&[
			"bairelay",
			"--json",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let (code, out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_OK);
		assert!(err.is_empty(), "Json OK path must not write to stderr");
		let s = String::from_utf8(out).expect("utf8");
		assert!(s.contains("\"ok\":true"));
		assert!(s.contains("\"cameras\":0"));
	}
}
