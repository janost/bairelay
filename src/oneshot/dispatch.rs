use std::path::Path;

use anyhow::Result;
use bairelay_neolink_core::bc_protocol::CameraDriver;

use crate::cli::{Command, FloodlightState, OnOff, PtzCommand};
use crate::cli_convert::{
	clone_service_action, clone_user_action, ptz_cmd_or_list, ptz_direction_to_core,
	service_name_to_core,
};
use crate::oneshot::{
	abilities, battery, errors::UsageError, floodlight, output::Outcome, pir, presets, ptz, reboot,
	services, set_time, siren, snapshot, status_light, users, version, webhook,
};

/// Finds before the camera wakes that its picture could not be written.
pub fn snapshot_preflight(json_mode: bool, stdout_is_terminal: bool, cmd: &Command) -> Result<()> {
	let Command::Snapshot { output, .. } = cmd else {
		return Ok(());
	};
	let refusal = match output {
		None if json_mode => {
			"snapshot --json requires --output <path> (can't mix JSON and bytes on stdout)".into()
		}
		None if stdout_is_terminal => {
			"snapshot writes the picture to stdout; pass -f <file> or redirect it".into()
		}
		None => return Ok(()),
		Some(path) => match check_output(path) {
			Ok(()) => return Ok(()),
			Err(e) => format!("cannot write {}: {e}", path.display()),
		},
	};
	Err(UsageError::new(refusal).into())
}

/// Refuses a missing directory, a directory and a read-only file. Creates no probe file: removing it
/// could delete a picture that another program has just put there.
fn check_output(path: &Path) -> std::io::Result<()> {
	match path.symlink_metadata() {
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => match path.parent() {
			Some(dir) if !dir.as_os_str().is_empty() => dir.metadata().map(drop),
			_ => Ok(()),
		},
		Err(e) => Err(e),
		Ok(found) if found.is_file() || found.is_dir() => std::fs::OpenOptions::new()
			.append(true)
			.open(path)
			.map(drop),
		// The reader of a pipe takes an open and close for the end, and a link can lead to a pipe.
		Ok(_) => Ok(()),
	}
}

/// An unknown name is a typo: `UsageError` (exit 2), not a config error (exit 3).
pub fn find_camera_config(
	config: &crate::config::Config,
	camera_name: &str,
) -> Result<crate::config::CameraConfig> {
	use crate::oneshot::errors::UsageError;
	config
		.cameras
		.iter()
		.find(|c| c.name == camera_name)
		.cloned()
		.ok_or_else(|| {
			let names: Vec<_> = config.cameras.iter().map(|c| c.name.as_str()).collect();
			let names = names.join(", ");
			UsageError::new(format!(
				"no camera named '{camera_name}' in the config; it has: {names}"
			))
			.into()
		})
}

pub async fn dispatch_oneshot(cam: &dyn CameraDriver, cmd: &Command) -> Result<Outcome> {
	match cmd {
		Command::Reboot(_) => reboot::run(cam).await,
		Command::Battery(_) => battery::run(cam).await,
		Command::Version(_) => version::run(cam).await,
		Command::Siren(_) => siren::run(cam).await,
		Command::Abilities(_) => abilities::run(cam).await,
		Command::Webhook(_) => webhook::run(cam).await,
		Command::Presets(_) => presets::run(cam).await,
		Command::SetTime(_) => set_time::run(cam).await,
		Command::Snapshot {
			use_stream_raw: true,
			..
		} => Err(anyhow::anyhow!(
			"internal: raw snapshot routed through generic camera dispatch"
		)),
		Command::Snapshot {
			output, use_stream, ..
		} => {
			if *use_stream {
				tracing::info!(
					"--use-stream is a neolink-compat no-op on bairelay (battery cams all support `snap`); \
					delegating to get_snapshot. Use --use-stream-raw if you want NAL bytes."
				);
			}
			snapshot::via_snap(cam, output.as_deref()).await
		}
		Command::Floodlight { state, .. } => {
			let set = state.as_ref().map(|s| matches!(s, FloodlightState::On));
			floodlight::run(cam, set).await
		}
		Command::Pir { state, .. } => {
			let set = state.as_ref().map(|s| matches!(s, OnOff::On));
			pir::run(cam, set).await
		}
		Command::StatusLight { state, .. } => {
			let set = state.as_ref().map(|s| matches!(s, OnOff::On));
			status_light::run(cam, set).await
		}
		Command::Ptz { cmd, .. } => {
			let cmd = ptz_cmd_or_list(cmd);
			match cmd {
				PtzCommand::Preset { preset_id } => ptz::preset(cam, preset_id).await,
				PtzCommand::Assign { preset_id, name } => ptz::assign(cam, preset_id, name).await,
				PtzCommand::Control {
					amount,
					direction,
					speed,
				} => ptz::control(cam, ptz_direction_to_core(direction), amount, speed).await,
				PtzCommand::Zoom { amount } => ptz::zoom(cam, amount).await,
			}
		}
		Command::Services {
			service, action, ..
		} => match service {
			None => services::run_all(cam).await,
			Some(svc) => {
				let svc = service_name_to_core(*svc);
				let action = clone_service_action(action);
				services::run(cam, svc, action).await
			}
		},
		Command::Users { action, .. } => {
			let action = clone_user_action(action)?;
			users::run(cam, action).await
		}
		Command::Mqtt | Command::Rtsp { .. } | Command::MqttRtsp { .. } => {
			// A bug in our routing: a plain error exits 1, not the usage code 2.
			Err(anyhow::anyhow!(
				"internal: service-mode command routed through oneshot dispatch"
			))
		}
		Command::Talk { .. } => Err(anyhow::anyhow!(
			"internal: talk routed through generic camera dispatch"
		)),
		Command::CheckConfig => Err(anyhow::anyhow!(
			"internal: check-config routed through camera dispatch"
		)),
		Command::CloudAuthorise { .. } => Err(anyhow::anyhow!(
			"internal: cloud-authorise routed through camera dispatch"
		)),
		Command::RenderHassioConfig { .. } => Err(anyhow::anyhow!(
			"internal: render-hassio-config routed through camera dispatch"
		)),
	}
}

#[cfg(test)]
mod tests {

	use super::*;
	use crate::cli::OneShotArgs;
	use bairelay_neolink_core::bc::xml::{
		AbilityInfo, BatteryInfo, FloodlightStatus, FloodlightStatusList, HttpPort, HttpsPort,
		LedState, OnvifPort, Preset, PresetList, PtzPreset, RfAlarmCfg, RtmpPort, RtspPort,
		ServerPort, User, UserList, VersionInfo,
	};
	use bairelay_neolink_core::bc_protocol::{FakeCalls, FakeCamera, FakeCameraBuilder};
	use std::sync::Arc;

	fn args() -> OneShotArgs {
		OneShotArgs {
			camera: "cam1".to_string(),
		}
	}

	async fn fake_with_every_reply() -> Arc<FakeCamera> {
		let (tx, rx) = tokio::sync::mpsc::channel(1);
		tx.send(FloodlightStatusList {
			floodlight_status_list: vec![FloodlightStatus { status: 1 }],
			..Default::default()
		})
		.await
		.unwrap();
		FakeCameraBuilder::new()
			.with_abilityinfo(|| {
				Ok(AbilityInfo {
					username: "admin".into(),
					..Default::default()
				})
			})
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 50,
					..Default::default()
				})
			})
			.with_floodlight_stream(rx)
			.with_ha_cfg(|| Ok(None))
			.with_ledstate(|| {
				Ok(LedState {
					light_state: "open".into(),
					..Default::default()
				})
			})
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			.with_ptz_preset(|| {
				let deck = Preset {
					id: 5,
					name: Some("deck".into()),
					..Default::default()
				};
				Ok(PtzPreset {
					preset_list: PresetList { preset: vec![deck] },
					..Default::default()
				})
			})
			.with_serverport(|| Ok(ServerPort::default()))
			.with_http(|| {
				Ok(HttpPort {
					port: 80,
					..Default::default()
				})
			})
			.with_https(|| Ok(HttpsPort::default()))
			.with_rtmp(|| Ok(RtmpPort::default()))
			.with_rtsp(|| Ok(RtspPort::default()))
			.with_onvif(|| Ok(OnvifPort::default()))
			.with_users(|| {
				let alice = User {
					user_name: "alice".into(),
					..Default::default()
				};
				Ok(UserList {
					user_list: Some(vec![alice]),
					..Default::default()
				})
			})
			.with_version(|| {
				Ok(VersionInfo {
					model: Some("Argus".into()),
					..Default::default()
				})
			})
			.build()
	}

	async fn run_line(cam: &FakeCamera, line: &str) -> Outcome {
		use clap::Parser;
		let args = std::iter::once("bairelay").chain(line.split(' '));
		let cli = crate::cli::Cli::try_parse_from(args).unwrap();
		dispatch_oneshot(cam, &cli.command).await.unwrap()
	}

	#[tokio::test]
	async fn dispatch_answers_each_command() {
		let deck = r#"Presets { presets: [Preset { id: 5, name: Some("deck")"#;
		for (line, outcome) in [
			("reboot cam1", "Reboot"),
			("siren cam1", "Siren"),
			("set-time cam1", "SetTime {"),
			("battery cam1", "Battery { percent: 50"),
			("version cam1", r#"Version { model: "Argus""#),
			("abilities cam1", r#"Abilities { username: "admin""#),
			("webhook cam1", "Webhook { supported: false"),
			("floodlight cam1", "Floodlight { state: true"),
			("pir cam1", "Pir { enable: true"),
			("status-light cam1", "StatusLight { state: true"),
			("presets cam1", deck),
			("ptz cam1", deck),
			("ptz cam1 preset", deck),
			("services cam1", "ServiceList {"),
			(
				"services cam1 http",
				r#"Service { service: "http", port: 80"#,
			),
			(
				"users cam1",
				r#"UsersList { users: [UserInfo { name: "alice""#,
			),
		] {
			let fake = fake_with_every_reply().await;
			let got = format!("{:?}", run_line(&fake, line).await);
			assert!(got.starts_with(outcome), "{line}: {got}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_sends_each_change_to_the_camera() {
		fn sent<T: std::fmt::Debug>(calls: &std::sync::Mutex<T>) -> String {
			format!("{:?}", calls.lock().unwrap())
		}
		type Sent = fn(&FakeCalls) -> String;
		let rows: [(&str, Sent, &str); 14] = [
			("reboot cam1", |c| sent(&c.reboot), "1"),
			("siren cam1", |c| sent(&c.siren), "1"),
			(
				"set-time cam1",
				|c| c.set_time.lock().unwrap().len().to_string(),
				"1",
			),
			(
				"floodlight cam1 on",
				|c| sent(&c.set_floodlight_manual),
				"[(true, 30)]",
			),
			(
				"floodlight cam1 off",
				|c| sent(&c.set_floodlight_manual),
				"[(false, 30)]",
			),
			("pir cam1 on", |c| sent(&c.pir_set), "[true]"),
			("pir cam1 off", |c| sent(&c.pir_set), "[false]"),
			(
				"status-light cam1 off",
				|c| sent(&c.led_light_set),
				"[false]",
			),
			("ptz cam1 preset 3", |c| sent(&c.moveto_ptz_preset), "[3]"),
			(
				"ptz cam1 assign 1 spot",
				|c| sent(&c.set_ptz_preset),
				r#"[(1, "spot")]"#,
			),
			(
				"ptz cam1 control 1 up 5",
				|c| sent(&c.send_ptz),
				"[(Up, 5.0), (Stop, 5.0)]",
			),
			("ptz cam1 zoom 1.5", |c| sent(&c.zoom_to), "[1500]"),
			(
				"services cam1 http on",
				|c| sent(&c.set_http),
				"[(Some(true), None)]",
			),
			(
				"users cam1 delete bob",
				|c| sent(&c.delete_user),
				r#"["bob"]"#,
			),
		];
		for (line, calls, want) in rows {
			let fake = fake_with_every_reply().await;
			run_line(&fake, line).await;
			assert_eq!(calls(fake.calls()), want, "{line}");
		}
	}

	#[tokio::test]
	async fn dispatch_snapshot_runs_snap_path() {
		let fake = FakeCameraBuilder::new()
			.with_snapshot(|| Ok(b"JPEG".to_vec()))
			.build();
		let tmp = tempfile::NamedTempFile::new().unwrap();
		let path = tmp.path().to_path_buf();
		let cmd = Command::Snapshot {
			common: args(),
			output: Some(path.clone()),
			use_stream: false,
			use_stream_raw: false,
		};
		let out = dispatch_oneshot(&*fake, &cmd).await.unwrap();
		match out {
			Outcome::Snapshot { bytes, format, .. } => {
				assert_eq!(bytes, 4);
				assert_eq!(format, "jpeg");
			}
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[test]
	fn snapshot_preflight_refuses_what_cannot_be_written() {
		use clap::Parser;
		let dir = tempfile::tempdir().unwrap();
		let in_dir = |name: &str| dir.path().join(name).display().to_string();
		std::fs::write(in_dir("old.jpg"), "old").unwrap();
		for (json, terminal, flags, says) in [
			(false, false, &[][..], None),
			(false, false, &["--use-stream-raw"], None),
			(true, false, &[], Some("--output")),
			(false, true, &[], Some("-f <file>")),
			(false, true, &["--use-stream-raw"], Some("-f <file>")),
			(true, true, &["-f", &in_dir("new.jpg")], None),
			(false, false, &["-f", &in_dir("old.jpg")], None),
			(false, false, &["-f", "in-the-current-dir.jpg"], None),
			(false, false, &["-f", &in_dir("no/x.jpg")], Some("no/x.jpg")),
			(
				false,
				false,
				&["-f", &in_dir("old.jpg/x")],
				Some("old.jpg/x"),
			),
			(false, false, &["-f", &in_dir("")], Some("cannot write")),
		] {
			let args = [&["bairelay", "snapshot", "cam1"], flags].concat();
			let command = crate::cli::Cli::try_parse_from(args).unwrap().command;
			let refusal = snapshot_preflight(json, terminal, &command).err();
			assert_eq!(refusal.is_some(), says.is_some(), "{flags:?}: {refusal:?}");
			if let (Some(refusal), Some(says)) = (refusal, says) {
				assert!(refusal.is::<UsageError>(), "{refusal:#}");
				assert!(refusal.to_string().contains(says), "{refusal:#}");
			}
		}
		let files: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
		assert_eq!(files.len(), 1, "{files:?}");
		assert_eq!(std::fs::read(in_dir("old.jpg")).unwrap(), b"old");
		#[cfg(unix)]
		{
			let link = dir.path().join("link");
			std::os::unix::fs::symlink("absent", &link).unwrap();
			check_output(&link).unwrap();
			assert!(link.is_symlink());
		}
	}

	#[test]
	fn find_camera_config_goes_by_name() {
		let cfg = crate::config::test_helpers::two_camera_config();
		assert_eq!(find_camera_config(&cfg, "cam2").unwrap().name, "cam2");
		let err = find_camera_config(&cfg, "cam3").unwrap_err();
		assert!(err.is::<UsageError>(), "{err:#}");
	}

	#[tokio::test]
	async fn dispatch_service_variants_classify_as_unexpected() {
		use crate::oneshot::classify::{EXIT_UNEXPECTED, EXIT_USAGE, classify};

		let raw_snapshot = Command::Snapshot {
			common: args(),
			output: None,
			use_stream: false,
			use_stream_raw: true,
		};
		let cases = [Command::Mqtt, Command::CheckConfig, raw_snapshot];
		for cmd in &cases {
			let fake = FakeCameraBuilder::new().build();
			let err = dispatch_oneshot(&*fake, cmd).await.unwrap_err();
			let code = classify(&err);
			assert_eq!(
				code, EXIT_UNEXPECTED,
				"command {cmd:?} should classify as EXIT_UNEXPECTED ({EXIT_UNEXPECTED}), \
				 not {code} (EXIT_USAGE = {EXIT_USAGE}); err = {err:#}"
			);
			assert!(
				format!("{err:#}").contains("internal:"),
				"error must mark itself as an internal/programmer-bug, got: {err:#}"
			);
		}
	}
}
