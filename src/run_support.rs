//! Start-up and one-shot steps. The `_to` functions take writers, so tests can read the output.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use tokio_util::sync::CancellationToken;

use crate::cli::{Cli, Command};
use crate::config::{Config, parse_config, validate_config};
use crate::oneshot::classify;
use crate::oneshot::dispatch::{dispatch_oneshot, find_camera_config, snapshot_json_preflight};
use crate::oneshot::output::{Mode, Outcome, format_failure, format_success};
use crate::oneshot::{runner, snapshot};

pub fn cli_output_mode(cli: &Cli) -> Mode {
	if cli.json { Mode::Json } else { Mode::Human }
}

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
	#[error("config file not found: {}", .0.display())]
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

/// `false` if `cancel` fired first.
pub async fn sleep_or_cancel(delay: Duration, cancel: &CancellationToken) -> bool {
	tokio::select! {
		_ = tokio::time::sleep(delay) => true,
		_ = cancel.cancelled() => false,
	}
}

pub fn resolve_bind_ip(
	key: &str,
	explicit: Option<&str>,
	top_level: &str,
) -> Result<std::net::IpAddr> {
	match explicit {
		Some(addr) => addr
			.parse()
			.with_context(|| format!("Invalid {key} {addr}")),
		None => top_level
			.parse()
			.with_context(|| format!("Invalid bind address {top_level}")),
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

pub fn on_shutdown_signal(token: &CancellationToken, signal: &str) {
	tracing::info!(signal, "Shutdown requested, aborting one-shot");
	token.cancel();
}

/// The signal handlers are installed when this returns.
pub fn spawn_shutdown_cancel(token: CancellationToken) -> tokio::task::JoinHandle<()> {
	let requested = crate::shutdown_signal::requested();
	tokio::spawn(async move {
		let signal = requested.await;
		on_shutdown_signal(&token, signal);
		crate::shutdown_signal::force_exit_on_next(crate::oneshot::classify::EXIT_INTERRUPTED);
	})
}

pub fn camera_names(config: &Config) -> Vec<String> {
	config.cameras.iter().map(|c| c.name.clone()).collect()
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

pub fn run_check_config_to<W1: std::io::Write, W2: std::io::Write>(
	cli: &Cli,
	mode: Mode,
	stdout: &mut W1,
	stderr: &mut W2,
) -> i32 {
	let path = cli.config_path();
	let config = match load_config(path) {
		Ok(c) => c,
		Err(e) => {
			let code = e.exit_code();
			let kind = crate::cli_convert::exit_code_to_kind(code);
			emit_failure_to(mode, &anyhow::Error::new(e), kind, stdout, stderr);
			return code;
		}
	};
	// Called for its checks only: it loads the MQTT certificates.
	if let Err(e) = crate::mqtt_loop::build_broker_config(&config) {
		let msg = anyhow::anyhow!(format!("validate {}: {:#}", path.display(), e));
		emit_failure_to(mode, &msg, "config", stdout, stderr);
		return classify::EXIT_CONFIG;
	}
	crate::config::warn_deprecated_pause_fields(&config);
	crate::config::warn_neolink_compat_fields(&config);
	crate::config::warn_wire_debug_enabled(&config);
	crate::config::warn_loopback_webhook_advertise(&config);
	crate::config::warn_idle_timeout_below_prune_floor(&config);
	let summary = format!(
		"config OK: {} camera(s), bind {}:{}\n",
		config.cameras.len(),
		config.bind_addr,
		config.bind_port,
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

	let mode = cli_output_mode(cli);

	if cli.is_check_config() {
		return run_check_config_to(cli, mode, stdout, stderr);
	}

	if cli.is_cloud_authorise() {
		let method = match &cli.command {
			crate::cli::Command::CloudAuthorise { method } => method.clone(),
			_ => unreachable!("is_cloud_authorise gated the variant"),
		};
		let path = cli.config_path();
		let config = match load_config(path) {
			Ok(c) => c,
			Err(e) => {
				let _ = writeln!(stderr, "cloud-authorise: {e}");
				return e.exit_code();
			}
		};
		return crate::oneshot::cloud_authorise::run(path, &config, &method).await;
	}

	if let Err(e) = snapshot_json_preflight(cli.json, &cli.command) {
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
			return runner::run_with_op_timeout(&cam_cfg, cancel, op_timeout, move |cam| {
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
			})
			.await;
		}
		// Raw capture needs the concrete `BcCamera`, so it does not go through `dispatch_oneshot`.
		if let Command::Snapshot {
			output: out,
			use_stream,
			use_stream_raw: true,
			..
		} = &cli.command
		{
			if *use_stream {
				tracing::info!(
					"--use-stream is a neolink-compat no-op on bairelay (battery cams all support `snap`); \
					delegating to get_snapshot. Use --use-stream-raw if you want NAL bytes."
				);
			}
			let out = out.clone();
			let json = cli.json;
			return runner::run(&cam_cfg, cancel, move |cam| {
				async move { snapshot::run(cam, out.as_deref(), json, true).await }.boxed()
			})
			.await;
		}
		let mut cmd = cli.command.clone();
		// Prompt before connecting: the op timeout runs from connect.
		crate::oneshot::password_source::resolve_command(&mut cmd)?;
		let json = cli.json;
		runner::run(&cam_cfg, cancel, move |cam| {
			async move {
				dispatch_oneshot(
					cam as &dyn bairelay_neolink_core::bc_protocol::CameraDriver,
					&cmd,
					json,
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
	use crate::config::test_helpers::minimal_camera_config;

	fn cli_from(args: &[&str]) -> Cli {
		use clap::Parser;
		Cli::try_parse_from(args).expect("cli parse")
	}

	#[test]
	fn cli_output_mode_json_flag_picks_json() {
		let cli = cli_from(&["bairelay", "--json", "mqtt-rtsp", "-c", "x.toml"]);
		assert!(matches!(cli_output_mode(&cli), Mode::Json));
	}

	#[test]
	fn cli_output_mode_default_is_human() {
		let cli = cli_from(&["bairelay", "mqtt-rtsp", "-c", "x.toml"]);
		assert!(matches!(cli_output_mode(&cli), Mode::Human));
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
		let expiry = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_secs()
			+ 86_400;
		std::fs::write(
			dir.path().join(crate::config::CLOUD_AUTH_FILE),
			format!(
				r#"{{"account":"owner@example.com","mfa_trust_token":"TT","expiry_unix_s":{expiry}}}"#
			),
		)
		.unwrap();
		let config = load_config(&path).expect("valid cloud config");
		assert_eq!(
			config.cameras[0].cloud_mfa_trust_token.as_deref(),
			Some("TT")
		);
	}

	#[test]
	fn camera_names_empty_when_no_cameras() {
		let cfg = Config::default();
		assert!(camera_names(&cfg).is_empty());
	}

	#[test]
	fn camera_names_preserves_insertion_order() {
		let cfg = Config {
			cameras: vec![
				minimal_camera_config("a"),
				minimal_camera_config("b"),
				minimal_camera_config("c"),
			],
			..Config::default()
		};
		assert_eq!(camera_names(&cfg), vec!["a", "b", "c"]);
	}

	#[test]
	fn emit_success_to_routes_snapshot_payload_to_stdout_and_stderr() {
		let mut out = Vec::new();
		let mut err = Vec::new();
		emit_success_to(
			Mode::Human,
			&Outcome::Snapshot {
				bytes: 4,
				path: Some("/tmp/x.jpg".into()),
				format: "jpeg".into(),
			},
			&mut out,
			&mut err,
		);
		assert!(!out.is_empty() || !err.is_empty());
		let (expected_out, expected_err) = format_success(
			Mode::Human,
			&Outcome::Snapshot {
				bytes: 4,
				path: Some("/tmp/x.jpg".into()),
				format: "jpeg".into(),
			},
		);
		assert_eq!(out, expected_out.as_bytes());
		assert_eq!(err, expected_err.as_bytes());
	}

	#[test]
	fn emit_failure_to_json_writes_to_stdout_only() {
		let err_in = anyhow::anyhow!("boom");
		let mut out = Vec::new();
		let mut errbuf = Vec::new();
		emit_failure_to(Mode::Json, &err_in, "protocol", &mut out, &mut errbuf);
		assert!(errbuf.is_empty(), "Json mode must not touch stderr");
		let s = String::from_utf8(out).expect("utf8");
		assert!(s.contains("\"ok\": false"));
		assert!(s.contains("\"kind\": \"protocol\""));
	}

	#[test]
	fn emit_failure_to_human_writes_to_stderr_only() {
		let err_in = anyhow::anyhow!("boom");
		let mut out = Vec::new();
		let mut errbuf = Vec::new();
		emit_failure_to(Mode::Human, &err_in, "protocol", &mut out, &mut errbuf);
		assert!(out.is_empty(), "Human mode must not touch stdout");
		let s = String::from_utf8(errbuf).expect("utf8");
		assert!(s.contains("boom"));
	}

	#[test]
	fn on_shutdown_signal_cancels_token() {
		let tok = CancellationToken::new();
		assert!(!tok.is_cancelled());
		on_shutdown_signal(&tok, "SIGTERM");
		assert!(tok.is_cancelled());
	}

	#[tokio::test]
	async fn sleep_or_cancel_returns_true_on_natural_completion() {
		let tok = CancellationToken::new();
		let res = sleep_or_cancel(Duration::from_millis(0), &tok).await;
		assert!(res, "zero-duration sleep must return true (sleep won)");
	}

	#[tokio::test]
	async fn sleep_or_cancel_returns_false_when_token_already_cancelled() {
		let tok = CancellationToken::new();
		tok.cancel();
		let res = sleep_or_cancel(Duration::from_secs(60), &tok).await;
		assert!(!res, "pre-cancelled token must short-circuit the sleep");
	}

	#[tokio::test(start_paused = true)]
	async fn sleep_or_cancel_returns_false_on_concurrent_cancel() {
		let tok = CancellationToken::new();
		let tok_for_canceller = tok.clone();
		let canceller = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(10)).await;
			tok_for_canceller.cancel();
		});
		let res = sleep_or_cancel(Duration::from_secs(60), &tok).await;
		assert!(!res, "cancel firing during sleep must return false");
		let _ = canceller.await;
	}

	#[test]
	fn resolve_bind_ip_prefers_the_listener_key() {
		let top = "0.0.0.0";
		assert_eq!(
			resolve_bind_ip("webhook_addr", Some("127.0.0.1"), top).unwrap(),
			std::net::IpAddr::from([127, 0, 0, 1])
		);
		assert_eq!(
			resolve_bind_ip("webhook_addr", None, top).unwrap(),
			std::net::IpAddr::from([0, 0, 0, 0])
		);
		let err = resolve_bind_ip("webhook_addr", Some("nope"), top).unwrap_err();
		assert!(format!("{err:#}").contains("webhook_addr"), "{err:#}");
		let err = resolve_bind_ip("webhook_addr", None, "nope").unwrap_err();
		assert!(format!("{err:#}").contains("nope"), "{err:#}");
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
	async fn run_oneshot_missing_config_file_returns_usage_exit() {
		let cli = cli_from(&[
			"bairelay",
			"snapshot",
			"cam0",
			"--output",
			"/tmp/x.jpg",
			"-c",
			"/nonexistent-config-xyzz.toml",
		]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_eq!(code, classify::EXIT_USAGE);
	}

	#[tokio::test]
	async fn run_oneshot_cloud_authorise_missing_config_is_usage() {
		let cli = cli_from(&[
			"bairelay",
			"cloud-authorise",
			"-c",
			"/nonexistent-ca-xyz.toml",
		]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_eq!(code, classify::EXIT_USAGE);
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
	async fn run_oneshot_unknown_camera_returns_nonzero() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
cameras = []
"#;
		std::fs::write(f.path(), toml).unwrap();
		let p = f.path().display().to_string();
		let cli = cli_from(&[
			"bairelay",
			"snapshot",
			"cam-missing",
			"--output",
			"/tmp/x.jpg",
			"-c",
			&p,
		]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_ne!(code, classify::EXIT_OK);
	}

	#[tokio::test]
	async fn run_oneshot_resolves_the_users_password_before_connecting() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
[[cameras]]
name = "cam0"
address = "127.0.0.1:65502"
username = "u"
password = ""
discovery = "local"
"#;
		std::fs::write(f.path(), toml).unwrap();
		let p = f.path().display().to_string();
		let cli = cli_from(&["bairelay", "users", "cam0", "password", "bob", "", "-c", &p]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_eq!(code, classify::EXIT_USAGE);
	}

	#[tokio::test]
	async fn run_oneshot_dispatch_path_returns_nonzero_on_tcp_failure() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
[[cameras]]
name = "cam0"
address = "127.0.0.1:65500"
username = "u"
password = ""
discovery = "local"
"#;
		std::fs::write(f.path(), toml).unwrap();
		let p = f.path().display().to_string();
		let cli = cli_from(&["bairelay", "battery", "cam0", "-c", &p]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_ne!(code, classify::EXIT_OK);
	}

	#[tokio::test]
	async fn run_oneshot_use_stream_raw_path_returns_nonzero_on_tcp_failure() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
[[cameras]]
name = "cam0"
address = "127.0.0.1:65501"
username = "u"
password = ""
discovery = "local"
"#;
		std::fs::write(f.path(), toml).unwrap();
		let p = f.path().display().to_string();
		let outpath = tempfile::NamedTempFile::new().unwrap();
		let outpath_s = outpath.path().display().to_string();
		let cli = cli_from(&[
			"bairelay",
			"snapshot",
			"cam0",
			"--use-stream-raw",
			"--output",
			&outpath_s,
			"-c",
			&p,
		]);
		let code = run_oneshot_to(&cli, &mut Vec::new(), &mut Vec::new()).await;
		assert_ne!(code, classify::EXIT_OK);
	}

	fn check_config_capture(cli: &Cli) -> (i32, Vec<u8>, Vec<u8>) {
		let mode = cli_output_mode(cli);
		let mut out = Vec::new();
		let mut err = Vec::new();
		let code = run_check_config_to(cli, mode, &mut out, &mut err);
		(code, out, err)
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
	fn check_config_rejects_non_adpcm_talk_config() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
[[cameras]]
name = "door"
address = "10.0.0.10:9000"
username = "admin"
password = "x"
[cameras.talk_config]
audio_type = "aac"
"#;
		std::fs::write(f.path(), toml).unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let (code, _out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_CONFIG);
		let s = String::from_utf8(err).expect("utf8");
		assert!(s.contains("audio_type"), "stderr: {s}");
	}

	#[test]
	fn check_config_missing_file_returns_usage() {
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			"/nonexistent-bairelay-check-xxxx.toml",
		]);
		let (code, out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_USAGE);
		assert!(out.is_empty(), "Human err path must not write to stdout");
		let s = String::from_utf8(err).expect("utf8");
		assert!(s.contains("not found"));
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
	fn check_config_validation_failure_returns_config() {
		// `bind_port = 0` needs a certificate.
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 0
cameras = []
"#;
		std::fs::write(f.path(), toml).unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let (code, _out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_CONFIG);
		let s = String::from_utf8(err).expect("utf8");
		assert!(s.contains("validate"));
	}

	#[test]
	fn check_config_runs_neolink_compat_warnings_without_failing() {
		let f = tempfile::NamedTempFile::new().unwrap();
		let toml = r#"
bind = "127.0.0.1"
bind_port = 8554
tokio_console = true

[[cameras]]
name = "front"
address = "10.0.0.10:9000"
username = "admin"
password = "x"
idle_disconnect_timeout_secs = 5.0

[cameras.pause]
timeout = 9.0
on_motion = true
"#;
		std::fs::write(f.path(), toml).unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&f.path().display().to_string(),
		]);
		let (code, _out, _err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_OK);
	}

	#[test]
	fn check_config_directory_path_classifies_as_config_not_usage() {
		// Reading a directory gives an error other than `NotFound`.
		let dir = tempfile::tempdir().unwrap();
		let cli = cli_from(&[
			"bairelay",
			"check-config",
			"-c",
			&dir.path().display().to_string(),
		]);
		let (code, _out, err) = check_config_capture(&cli);
		assert_eq!(code, classify::EXIT_CONFIG);
		let s = String::from_utf8(err).expect("utf8");
		assert!(s.contains("read"));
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

	#[tokio::test]
	async fn spawn_shutdown_cancel_returns_handle() {
		let tok = CancellationToken::new();
		let handle = spawn_shutdown_cancel(tok.clone());
		handle.abort();
		let _ = handle.await;
	}
}
