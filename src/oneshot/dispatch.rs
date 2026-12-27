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

/// The JSON status line would corrupt the JPEG on stdout. Checked before connecting.
pub fn snapshot_json_preflight(json_mode: bool, cmd: &Command) -> Result<()> {
	if json_mode && let Command::Snapshot { output: None, .. } = cmd {
		return Err(UsageError::new(
			"snapshot --json requires --output <path> (can't mix JSON and bytes on stdout)",
		)
		.into());
	}
	Ok(())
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
			UsageError::new(format!("camera '{}' not found in config", camera_name)).into()
		})
}

pub async fn dispatch_oneshot(
	cam: &dyn CameraDriver,
	cmd: &Command,
	json: bool,
) -> Result<Outcome> {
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
			output,
			use_stream,
			use_stream_raw,
			..
		} => {
			if *use_stream {
				tracing::info!(
					"--use-stream is a neolink-compat no-op on bairelay (battery cams all support `snap`); \
					delegating to get_snapshot. Use --use-stream-raw if you want NAL bytes."
				);
			}
			let path: Option<&Path> = output.as_deref();
			snapshot::run_via_driver(cam, path, json, *use_stream_raw).await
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
	use crate::cli::{
		OneShotArgs, PtzCommand, PtzDirection, ServiceAction, ServiceName, UserAction,
	};
	use bairelay_neolink_core::bc::xml::{
		BatteryInfo, HttpPort, HttpsPort, LedState, OnvifPort, PtzPreset, RfAlarmCfg, RtmpPort,
		RtspPort, ServerPort, UserList, VersionInfo,
	};
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	fn args() -> OneShotArgs {
		OneShotArgs {
			camera: "cam1".to_string(),
		}
	}

	#[tokio::test]
	async fn dispatch_reboot_runs_reboot_branch() {
		let fake = FakeCameraBuilder::new().build();
		let out = dispatch_oneshot(&*fake, &Command::Reboot(args()), false)
			.await
			.unwrap();
		assert_eq!(out, Outcome::Reboot);
		assert_eq!(*fake.calls().reboot.lock().unwrap(), 1);
	}

	#[tokio::test]
	async fn dispatch_battery_runs_battery_branch() {
		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 50,
					voltage: 3800,
					charge_status: "none".into(),
					low_power: 0,
					..Default::default()
				})
			})
			.build();
		let out = dispatch_oneshot(&*fake, &Command::Battery(args()), false)
			.await
			.unwrap();
		match out {
			Outcome::Battery { percent, .. } => assert_eq!(percent, 50),
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[tokio::test]
	async fn dispatch_version_runs_version_branch() {
		let fake = FakeCameraBuilder::new()
			.with_version(|| Ok(VersionInfo::default()))
			.build();
		let out = dispatch_oneshot(&*fake, &Command::Version(args()), false)
			.await
			.unwrap();
		assert!(matches!(out, Outcome::Version { .. }));
	}

	#[tokio::test]
	async fn dispatch_siren_runs_siren_branch() {
		let fake = FakeCameraBuilder::new().build();
		let out = dispatch_oneshot(&*fake, &Command::Siren(args()), false)
			.await
			.unwrap();
		assert_eq!(out, Outcome::Siren);
		assert_eq!(*fake.calls().siren.lock().unwrap(), 1);
	}

	#[tokio::test]
	async fn dispatch_presets_runs_presets_branch() {
		let fake = FakeCameraBuilder::new()
			.with_ptz_preset(|| Ok(PtzPreset::default()))
			.build();
		let out = dispatch_oneshot(&*fake, &Command::Presets(args()), false)
			.await
			.unwrap();
		assert!(matches!(out, Outcome::Presets { .. }));
	}

	#[tokio::test]
	async fn dispatch_set_time_runs_set_time_branch() {
		let fake = FakeCameraBuilder::new().build();
		let out = dispatch_oneshot(&*fake, &Command::SetTime(args()), false)
			.await
			.unwrap();
		assert!(matches!(out, Outcome::SetTime { .. }));
		assert_eq!(fake.calls().set_time.lock().unwrap().len(), 1);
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
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		match out {
			Outcome::Snapshot { bytes, format, .. } => {
				assert_eq!(bytes, 4);
				assert_eq!(format, "jpeg");
			}
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[tokio::test]
	async fn dispatch_snapshot_use_stream_logs_and_still_snaps() {
		let fake = FakeCameraBuilder::new()
			.with_snapshot(|| Ok(b"X".to_vec()))
			.build();
		let tmp = tempfile::NamedTempFile::new().unwrap();
		let path = tmp.path().to_path_buf();
		let cmd = Command::Snapshot {
			common: args(),
			output: Some(path),
			use_stream: true, // exercises the neolink-compat log branch
			use_stream_raw: false,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::Snapshot { .. }));
	}

	#[tokio::test]
	async fn dispatch_snapshot_use_stream_raw_rejected_via_driver() {
		let fake = FakeCameraBuilder::new().build();
		let cmd = Command::Snapshot {
			common: args(),
			output: None,
			use_stream: false,
			use_stream_raw: true, // driver-only harness rejects this
		};
		let err = dispatch_oneshot(&*fake, &cmd, false).await.unwrap_err();
		assert!(format!("{err:#}").contains("use-stream-raw requires a concrete BcCamera"));
	}

	#[tokio::test]
	async fn dispatch_floodlight_read_runs_read_branch() {
		use bairelay_neolink_core::bc::xml::{FloodlightStatus, FloodlightStatusList};
		let (tx, rx) = tokio::sync::mpsc::channel(1);
		tx.send(FloodlightStatusList {
			floodlight_status_list: vec![FloodlightStatus {
				channel_id: 0,
				status: 1,
			}],
			..Default::default()
		})
		.await
		.unwrap();
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let cmd = Command::Floodlight {
			common: args(),
			state: None,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::Floodlight { .. }));
	}

	#[tokio::test]
	async fn dispatch_floodlight_on_runs_set_branch() {
		use bairelay_neolink_core::bc::xml::FloodlightStatusList;
		let (tx, rx) = tokio::sync::mpsc::channel(1);
		tx.send(FloodlightStatusList::default()).await.unwrap();
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let cmd = Command::Floodlight {
			common: args(),
			state: Some(FloodlightState::On),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(fake.calls().set_floodlight_manual.lock().unwrap().len(), 1);
	}

	#[tokio::test]
	async fn dispatch_pir_read_runs_read_branch() {
		let fake = FakeCameraBuilder::new()
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			.build();
		let cmd = Command::Pir {
			common: args(),
			state: None,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::Pir { .. }));
	}

	#[tokio::test]
	async fn dispatch_pir_set_runs_set_branch() {
		// `pir::run` reads the state back after the write.
		let fake = FakeCameraBuilder::new()
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			.build();
		let cmd = Command::Pir {
			common: args(),
			state: Some(OnOff::On),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(*fake.calls().pir_set.lock().unwrap(), vec![true]);
	}

	#[tokio::test]
	async fn dispatch_webhook_runs_read_branch() {
		let fake = FakeCameraBuilder::new().with_ha_cfg(|| Ok(None)).build();
		let out = dispatch_oneshot(&*fake, &Command::Webhook(args()), false)
			.await
			.unwrap();
		assert!(matches!(
			out,
			Outcome::Webhook {
				supported: false,
				..
			}
		));
	}

	#[tokio::test]
	async fn dispatch_status_light_read_runs_read_branch() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(LedState::default()))
			.build();
		let cmd = Command::StatusLight {
			common: args(),
			state: None,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::StatusLight { .. }));
	}

	#[tokio::test]
	async fn dispatch_status_light_set_runs_set_branch() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(LedState::default()))
			.build();
		let cmd = Command::StatusLight {
			common: args(),
			state: Some(OnOff::Off),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(!fake.calls().led_light_set.lock().unwrap().is_empty());
	}

	#[tokio::test]
	async fn dispatch_ptz_preset_runs_preset_branch() {
		let fake = FakeCameraBuilder::new()
			.with_ptz_preset(|| Ok(PtzPreset::default()))
			.build();
		let cmd = Command::Ptz {
			common: args(),
			cmd: Some(PtzCommand::Preset { preset_id: None }),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
	}

	#[tokio::test]
	async fn dispatch_ptz_assign_runs_assign_branch() {
		let fake = FakeCameraBuilder::new().build();
		let cmd = Command::Ptz {
			common: args(),
			cmd: Some(PtzCommand::Assign {
				preset_id: 1,
				name: "spot".into(),
			}),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(fake.calls().set_ptz_preset.lock().unwrap().len(), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_ptz_control_runs_send_branch() {
		let fake = FakeCameraBuilder::new().build();
		let cmd = Command::Ptz {
			common: args(),
			cmd: Some(PtzCommand::Control {
				amount: 1,
				direction: PtzDirection::Up,
				speed: Some(32),
			}),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(fake.calls().send_ptz.lock().unwrap().len(), 2);
	}

	#[tokio::test]
	async fn dispatch_ptz_zoom_runs_zoom_branch() {
		let fake = FakeCameraBuilder::new().build();
		let cmd = Command::Ptz {
			common: args(),
			cmd: Some(PtzCommand::Zoom { amount: 1500.0 }),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(fake.calls().zoom_to.lock().unwrap().len(), 1);
	}

	#[tokio::test]
	async fn dispatch_services_none_runs_run_all_branch() {
		let fake = FakeCameraBuilder::new()
			.with_serverport(|| Ok(ServerPort::default()))
			.with_http(|| Ok(HttpPort::default()))
			.with_https(|| Ok(HttpsPort::default()))
			.with_rtsp(|| Ok(RtspPort::default()))
			.with_rtmp(|| Ok(RtmpPort::default()))
			.with_onvif(|| Ok(OnvifPort::default()))
			.build();
		let cmd = Command::Services {
			common: args(),
			service: None,
			action: None,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::ServiceList { .. }));
	}

	#[tokio::test]
	async fn dispatch_services_some_runs_single_service_branch() {
		let fake = FakeCameraBuilder::new()
			.with_http(|| Ok(HttpPort::default()))
			.build();
		let cmd = Command::Services {
			common: args(),
			service: Some(ServiceName::Http),
			action: None,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::Service { .. }));
	}

	#[tokio::test]
	async fn dispatch_services_with_action_runs_set_path() {
		let fake = FakeCameraBuilder::new()
			.with_http(|| Ok(HttpPort::default()))
			.build();
		let cmd = Command::Services {
			common: args(),
			service: Some(ServiceName::Http),
			action: Some(ServiceAction::On),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(fake.calls().set_http.lock().unwrap().len(), 1);
	}

	#[tokio::test]
	async fn dispatch_abilities_runs_abilities_branch() {
		use bairelay_neolink_core::bc::xml::{AbilityInfo, AbilityInfoSubModule, AbilityInfoToken};
		let fake = FakeCameraBuilder::new()
			.with_abilityinfo(|| {
				Ok(AbilityInfo {
					username: "admin".into(),
					system: Some(AbilityInfoToken {
						sub_module: vec![AbilityInfoSubModule {
							channel_id: Some(0),
							ability_value: "reboot_rw".into(),
						}],
					}),
					..Default::default()
				})
			})
			.build();
		let out = dispatch_oneshot(&*fake, &Command::Abilities(args()), false)
			.await
			.unwrap();
		match out {
			Outcome::Abilities {
				username, entries, ..
			} => {
				assert_eq!(username, "admin");
				assert_eq!(entries.len(), 1);
			}
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[tokio::test]
	async fn dispatch_users_list_runs_users_branch() {
		let fake = FakeCameraBuilder::new()
			.with_users(|| Ok(UserList::default()))
			.build();
		let cmd = Command::Users {
			common: args(),
			action: None,
		};
		let out = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert!(matches!(out, Outcome::UsersList { .. }));
	}

	#[tokio::test]
	async fn dispatch_users_delete_runs_delete_branch() {
		let fake = FakeCameraBuilder::new()
			.with_users(|| {
				Ok(UserList {
					version: "1.1".into(),
					user_list: Some(vec![bairelay_neolink_core::bc::xml::User {
						user_name: "alice".into(),
						user_level: 1,
						..Default::default()
					}]),
				})
			})
			.build();
		let cmd = Command::Users {
			common: args(),
			action: Some(UserAction::Delete {
				name: "alice".into(),
			}),
		};
		let _ = dispatch_oneshot(&*fake, &cmd, false).await.unwrap();
		assert_eq!(fake.calls().delete_user.lock().unwrap().len(), 1);
	}

	#[test]
	fn snapshot_json_preflight_rejects_snapshot_without_output() {
		let cmd = Command::Snapshot {
			common: args(),
			output: None,
			use_stream: false,
			use_stream_raw: false,
		};
		let err = snapshot_json_preflight(true, &cmd).unwrap_err();
		assert!(format!("{err:#}").contains("requires --output"));
	}

	#[test]
	fn snapshot_json_preflight_allows_snapshot_with_output() {
		let cmd = Command::Snapshot {
			common: args(),
			output: Some(std::path::PathBuf::from("/tmp/x.jpg")),
			use_stream: false,
			use_stream_raw: false,
		};
		snapshot_json_preflight(true, &cmd).unwrap();
	}

	#[test]
	fn snapshot_json_preflight_allows_non_snapshot_in_json_mode() {
		snapshot_json_preflight(true, &Command::Reboot(args())).unwrap();
	}

	#[test]
	fn snapshot_json_preflight_allows_snapshot_without_json_mode() {
		let cmd = Command::Snapshot {
			common: args(),
			output: None,
			use_stream: false,
			use_stream_raw: false,
		};
		snapshot_json_preflight(false, &cmd).unwrap();
	}

	#[test]
	fn find_camera_config_returns_clone_when_present() {
		use crate::config::test_helpers::minimal_camera_config;
		let mut cfg = crate::config::Config::default();
		cfg.cameras.push(minimal_camera_config("cam-a"));
		cfg.cameras.push(minimal_camera_config("cam-b"));
		let got = find_camera_config(&cfg, "cam-b").unwrap();
		assert_eq!(got.name, "cam-b");
	}

	#[test]
	fn find_camera_config_errors_when_name_missing() {
		let cfg = crate::config::Config::default();
		let err = find_camera_config(&cfg, "nope").unwrap_err();
		assert!(format!("{err:#}").contains("not found in config"));
	}

	#[tokio::test]
	async fn dispatch_service_variants_classify_as_unexpected() {
		use crate::oneshot::classify::{EXIT_UNEXPECTED, EXIT_USAGE, classify};

		let cases = [Command::Mqtt, Command::CheckConfig];
		for cmd in &cases {
			let fake = FakeCameraBuilder::new().build();
			let err = dispatch_oneshot(&*fake, cmd, false).await.unwrap_err();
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
