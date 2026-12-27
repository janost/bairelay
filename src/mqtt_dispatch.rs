use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::timeout;

use bairelay_mqtt::control::{ControlCommand, IrMode, PtzDirection};
use bairelay_mqtt::{SharedMqttClient, StatusPublisher, topics};

use bairelay_neolink_core::bc_protocol::{CameraDriver, Direction, Error as CoreError, LightState};

use crate::camera::CameraHandle;
use crate::camera_tasks::{
	LedWrite, battery_info_with_retry, publish_after_led_write, snapshot_with_retry,
};

pub async fn dispatch_control(
	cmd: ControlCommand,
	cameras: &HashMap<String, Arc<CameraHandle>>,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	let camera_name = cmd.camera_name().to_owned();
	let Some(cam) = cameras.get(&camera_name) else {
		tracing::warn!(camera = %camera_name, "Control for unknown camera");
		return;
	};

	// Detached: it holds the wake lock for `minutes`.
	if let ControlCommand::Wakeup { minutes, .. } = &cmd {
		tracing::info!(camera = %camera_name, minutes, "Wakeup requested");
		let wl = cam.wake_lock().clone();
		let cam_clone = Arc::clone(cam);
		let cancel = cam_clone.cancel_token().clone();
		let mins = *minutes;
		tokio::spawn(async move {
			let _guard = wl.acquire();
			let connect_timeout = tokio::time::timeout(Duration::from_secs(120), async {
				loop {
					if cam_clone.state().is_connected() {
						return;
					}
					tokio::time::sleep(Duration::from_millis(500)).await;
				}
			});
			tokio::select! {
				_ = cancel.cancelled() => return,
				result = connect_timeout => {
					if result.is_err() {
						tracing::warn!(camera = %cam_clone.name(), "Wakeup timed out waiting for camera to connect");
						return;
					}
				}
			}
			// `minutes` count from the connect.
			tokio::select! {
				_ = cancel.cancelled() => {},
				_ = tokio::time::sleep(Duration::from_secs(mins as u64 * 60)) => {},
			}
		});
		return;
	}

	// Loads the WAV before it takes the wake lock: a bad path must not wake a battery camera.
	if let ControlCommand::Talk { path, .. } = &cmd {
		dispatch_talk(cam, path, mqtt, topic_prefix).await;
		return;
	}

	// Wakes a sleeping camera and keeps it awake until the dispatch ends.
	let _guard = cam.wake_lock().acquire();
	let reply_topic = cmd.control_topic(topic_prefix);
	tracing::debug!(camera = %camera_name, command = %reply_topic, "Dispatching control command");

	let bc = match cam.bc_camera() {
		Some(bc) => bc,
		None => {
			// An Argus connects in 1-3 s; the rest is margin for slow discovery.
			tracing::info!(
				camera = %camera_name,
				"Camera not connected; waking and waiting before dispatch"
			);
			match wait_for_bc_camera(cam, Duration::from_secs(15)).await {
				Some(bc) => bc,
				None => {
					tracing::warn!(
						camera = %camera_name,
						"Timed out waiting for camera to connect; dropping command"
					);
					return;
				}
			}
		}
	};

	const CMD_TIMEOUT: Duration = Duration::from_secs(30);

	let result = match cmd {
		ControlCommand::Floodlight { state, .. } => {
			timeout_to_result(timeout(CMD_TIMEOUT, bc.set_floodlight_manual(state, 30)).await)
		}
		ControlCommand::FloodlightTasks { state, .. } => {
			timeout_to_result(timeout(CMD_TIMEOUT, bc.floodlight_tasks_enable(state)).await)
		}
		ControlCommand::Led {
			camera: ref cam_name,
			state,
		} => {
			let _led = cam.led_write_lock().lock().await;
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.led_light_set(state)).await);
			// Publish only for confirmed hardware: for missing hardware the re-read is a placeholder.
			let present = cam
				.capabilities()
				.is_some_and(|c| c.status_led.is_present());
			if result.is_ok() && present {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam_name);
				let cache = cam.status_cache();
				let written = LedWrite::Led(state);
				publish_after_led_write(&*bc, &publisher, &cache, written).await;
			}
			result
		}
		ControlCommand::Ir {
			camera: ref cam_name,
			mode,
		} => {
			let ls = match mode {
				IrMode::On => LightState::On,
				IrMode::Off => LightState::Off,
				IrMode::Auto => LightState::Auto,
			};
			let _led = cam.led_write_lock().lock().await;
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.irled_light_set(ls)).await);
			let present = cam.capabilities().is_some_and(|c| c.ir_leds.is_present());
			if result.is_ok() && present {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam_name);
				let cache = cam.status_cache();
				let written = LedWrite::Ir(mode);
				publish_after_led_write(&*bc, &publisher, &cache, written).await;
			}
			result
		}
		ControlCommand::Pir {
			camera: ref cam_name,
			state,
		} => {
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.pir_set(state)).await);
			if result.is_ok() {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam_name);
				let _ = publisher.publish_pir(state).await;
				cam.status_cache().set_pir(state);
			}
			result
		}
		ControlCommand::Reboot { .. } => timeout_to_result(timeout(CMD_TIMEOUT, bc.reboot()).await),
		ControlCommand::Ptz {
			direction, amount, ..
		} => {
			let dir = match direction {
				PtzDirection::Up => Direction::Up,
				PtzDirection::Down => Direction::Down,
				PtzDirection::Left => Direction::Left,
				PtzDirection::Right => Direction::Right,
			};
			crate::ptz::ptz_move(&*bc, dir, amount, crate::ptz::DEFAULT_SPEED).await
		}
		ControlCommand::PtzPreset {
			ref camera,
			preset_id,
		} => {
			let result =
				timeout_to_result(timeout(CMD_TIMEOUT, bc.moveto_ptz_preset(preset_id)).await);
			if result.is_ok()
				&& let Some(name) = cam.preset_name_for_id(preset_id)
			{
				let topic = topics::status_ptz_preset(topic_prefix, camera);
				let _ = mqtt.publish_retained(&topic, name.as_bytes()).await;
			}
			result
		}
		ControlCommand::PtzPresetByName {
			ref camera,
			ref name,
		} => match cam.preset_id_for_name(name) {
			Some(preset_id) => {
				let result =
					timeout_to_result(timeout(CMD_TIMEOUT, bc.moveto_ptz_preset(preset_id)).await);
				if result.is_ok() {
					let topic = topics::status_ptz_preset(topic_prefix, camera);
					let _ = mqtt.publish_retained(&topic, name.as_bytes()).await;
				}
				result
			}
			None => {
				// A typo or a stale dashboard: the reply must be FAIL, as the camera does not move.
				tracing::warn!(camera = %camera, name = %name, "PTZ preset name not in cache");
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"PTZ preset name not in cache",
				))
			}
		},
		ControlCommand::PtzAssign {
			preset_id, name, ..
		} => timeout_to_result(timeout(CMD_TIMEOUT, bc.set_ptz_preset(preset_id, name)).await),
		ControlCommand::Zoom { level, .. } => crate::ptz::zoom(&*bc, level).await,
		ControlCommand::Siren { state, .. } => {
			if state {
				timeout_to_result(timeout(CMD_TIMEOUT, bc.siren()).await)
			} else {
				Ok(())
			}
		}
		ControlCommand::Wakeup { .. } | ControlCommand::Talk { .. } => {
			// Both returned at the top of the function.
			unreachable!()
		}
		// Query replies are XML and not retained, as in neolink.
		ControlCommand::QueryBattery { .. } => query_battery(cam, &*bc, mqtt, topic_prefix).await,
		ControlCommand::QueryPreview { .. } => query_preview(cam, &*bc, mqtt, topic_prefix).await,
		ControlCommand::QueryPir { ref camera, .. } => {
			match timeout(CMD_TIMEOUT, bc.get_pirstate()).await {
				Ok(Ok(pir_state)) => {
					let topic = topics::status_pir(topic_prefix, camera);
					if let Ok(xml) = serialize_xml(&pir_state) {
						let _ = mqtt.publish(&topic, xml.as_bytes()).await;
					}
				}
				Ok(Err(e)) => tracing::warn!(camera = %camera, error = %e, "PIR query failed"),
				Err(_) => tracing::warn!(camera = %camera, "PIR query timed out"),
			}
			Ok(())
		}
		ControlCommand::QueryPtzPreset { ref camera } => {
			match timeout(CMD_TIMEOUT, bc.get_ptz_preset()).await {
				Ok(Ok(p)) => {
					let presets: Vec<(u8, String)> = p
						.preset_list
						.preset
						.into_iter()
						.filter_map(|preset| preset.name.map(|n| (preset.id, n)))
						.collect();
					cam.replace_preset_cache(presets);
					if let Err(e) = cam.publish_discovery().await {
						tracing::warn!(
							camera = %camera,
							error = %e,
							"QueryPtzPreset: discovery republish failed"
						);
					}
				}
				Ok(Err(e)) => {
					tracing::warn!(camera = %camera, error = %e, "QueryPtzPreset: get_ptz_preset failed")
				}
				Err(_) => {
					tracing::warn!(camera = %camera, "QueryPtzPreset: get_ptz_preset timed out")
				}
			}
			Ok(())
		}
	};

	let reply = if result.is_ok() { "OK" } else { "FAIL" };
	tracing::debug!(camera = %camera_name, command = %reply_topic, result = reply, "Command completed");
	let _ = mqtt.publish(&reply_topic, reply.as_bytes()).await;

	if let Err(e) = result {
		tracing::warn!(camera = %camera_name, command = %reply_topic, error = %e, "Control command failed");
	}
}

async fn query_battery(
	cam: &CameraHandle,
	bc: &dyn CameraDriver,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) -> Result<(), CoreError> {
	let reply = battery_info_with_retry(bc, cam.name(), cam.cancel_token())
		.await
		.ok_or(CoreError::Other("cancelled"))?;
	let info = timeout_to_result(reply)?;
	let topic = topics::status_battery(topic_prefix, cam.name());
	if let Ok(xml) = serialize_xml(&info) {
		let _ = mqtt.publish(&topic, xml.as_bytes()).await;
	}
	Ok(())
}

async fn query_preview(
	cam: &CameraHandle,
	bc: &dyn CameraDriver,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) -> Result<(), CoreError> {
	let snapshot = snapshot_with_retry(bc, cam.name(), cam.cancel_token())
		.await
		.ok_or(CoreError::Other("cancelled"))?;
	let jpeg = bytes::Bytes::from(timeout_to_result(snapshot)?);
	// Otherwise the preview poller publishes its older picture over this one.
	cam.set_preview_jpeg(jpeg.clone());

	// CPU work, so off the runtime.
	let overlay = cam.config().pause.preview_overlay;
	let state = *cam.preview_state_rx().borrow();
	let payload = tokio::task::spawn_blocking(move || {
		crate::preview_overlay::rendered_preview(jpeg, overlay, state, None)
	})
	.await
	.map_err(|e| {
		tracing::warn!(camera = %cam.name(), error = %e, "QueryPreview render failed");
		CoreError::Other("preview render failed")
	})?;
	StatusPublisher::new(mqtt, topic_prefix, cam.name())
		.publish_preview(&payload)
		.await
		.map_err(|e| {
			tracing::warn!(camera = %cam.name(), error = %e, "QueryPreview publish failed");
			CoreError::Other("preview publish failed")
		})
}

async fn wait_for_bc_camera(
	cam: &Arc<CameraHandle>,
	deadline: Duration,
) -> Option<Arc<dyn bairelay_neolink_core::bc_protocol::CameraDriver>> {
	let cancel = cam.cancel_token().clone();
	let cam_clone = Arc::clone(cam);
	let inner = async move {
		loop {
			if let Some(bc) = cam_clone.bc_camera() {
				return Some(bc);
			}
			tokio::time::sleep(Duration::from_millis(250)).await;
		}
	};
	tokio::select! {
		_ = cancel.cancelled() => None,
		result = tokio::time::timeout(deadline, inner) => result.ok().flatten(),
	}
}

/// Errors on `status/talk` carry only [`crate::talk::TalkError::code`], never the path or OS text.
async fn dispatch_talk(cam: &Arc<CameraHandle>, path: &str, mqtt: &SharedMqttClient, prefix: &str) {
	let camera = cam.name().to_string();
	let status_topic = topics::status_talk(prefix, &camera);
	let result = run_talk(cam, path, mqtt, &status_topic).await;
	let (status, reply) = match &result {
		Ok(()) => ("done".to_string(), "OK"),
		Err(e) => {
			tracing::warn!(camera = %camera, code = e.code(), error = %e, "talk failed");
			(format!("error: {}", e.code()), "FAIL")
		}
	};
	let _ = mqtt.publish(&status_topic, status.as_bytes()).await;
	let _ = mqtt
		.publish(&topics::control_talk(prefix, &camera), reply.as_bytes())
		.await;
}

async fn run_talk(
	cam: &Arc<CameraHandle>,
	path: &str,
	mqtt: &SharedMqttClient,
	status_topic: &str,
) -> Result<(), crate::talk::TalkError> {
	use crate::talk::TalkError;
	// The payload names a host file, so MQTT talk is opt-in: without
	// talk_dir any broker client could make bairelay open any file.
	let talk_dir = cam
		.config()
		.talk_dir
		.as_deref()
		.ok_or(TalkError::Disabled)?;
	let _talking = cam.talk_lock().try_lock().map_err(|_| TalkError::Busy)?;
	let clip = crate::talk::load_clip(std::path::Path::new(path), Some(talk_dir)).await?;
	let _guard = cam.wake_lock().acquire();
	let bc = match cam.bc_camera() {
		Some(bc) => bc,
		None => wait_for_bc_camera(cam, Duration::from_secs(15))
			.await
			.ok_or_else(|| {
				TalkError::Camera(anyhow::anyhow!("camera did not connect within 15 s"))
			})?,
	};
	let _ = mqtt.publish(status_topic, b"playing").await;
	let deadline = crate::talk::clip_duration(&clip) + crate::talk::TALK_OP_MARGIN;
	timeout(deadline, crate::talk::play(&*bc, cam.config(), &clip, 1.0))
		.await
		.map_err(|_| TalkError::Camera(anyhow::anyhow!("talk timed out")))?
		.map_err(TalkError::Camera)?;
	Ok(())
}

pub(crate) fn timeout_to_result<T>(
	outcome: std::result::Result<
		std::result::Result<T, bairelay_neolink_core::bc_protocol::Error>,
		tokio::time::error::Elapsed,
	>,
) -> std::result::Result<T, bairelay_neolink_core::bc_protocol::Error> {
	outcome.unwrap_or_else(|_| {
		Err(bairelay_neolink_core::bc_protocol::Error::Other(
			"Command timed out",
		))
	})
}

fn serialize_xml<T: serde::Serialize>(value: &T) -> Result<String, String> {
	quick_xml::se::to_string(value).map_err(|e| format!("XML serialization failed: {e}"))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::camera::CameraHandle;
	use crate::config::test_helpers::minimal_camera_config;
	use bairelay_neolink_core::bc_protocol::{FakeCamera, FakeCameraBuilder};
	use std::sync::Arc as StdArc;
	use tokio_util::sync::CancellationToken;

	#[test]
	fn timeout_to_result_forwards_ok_value() {
		let r: std::result::Result<u32, bairelay_neolink_core::bc_protocol::Error> =
			timeout_to_result(Ok(Ok(42)));
		assert_eq!(r.unwrap(), 42);
	}

	#[test]
	fn timeout_to_result_forwards_inner_error() {
		let r: std::result::Result<u32, bairelay_neolink_core::bc_protocol::Error> =
			timeout_to_result(Ok(Err(
				bairelay_neolink_core::bc_protocol::Error::AuthFailed,
			)));
		assert!(matches!(
			r.unwrap_err(),
			bairelay_neolink_core::bc_protocol::Error::AuthFailed
		));
	}

	#[tokio::test]
	async fn timeout_to_result_elapsed_becomes_other_command_timed_out() {
		let elapsed = tokio::time::timeout(
			Duration::from_millis(1),
			std::future::pending::<
				std::result::Result<(), bairelay_neolink_core::bc_protocol::Error>,
			>(),
		)
		.await
		.unwrap_err();
		let r: std::result::Result<(), bairelay_neolink_core::bc_protocol::Error> =
			timeout_to_result(Err(elapsed));
		let err = r.unwrap_err();
		assert!(format!("{err}").contains("Command timed out"));
	}

	fn test_cameras(name: &str) -> HashMap<String, Arc<CameraHandle>> {
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(minimal_camera_config(name), cancel, None));
		let mut map = HashMap::new();
		map.insert(name.to_string(), handle);
		map
	}

	fn test_cameras_with_fake(
		name: &str,
		fake: StdArc<FakeCamera>,
	) -> (HashMap<String, Arc<CameraHandle>>, StdArc<FakeCamera>) {
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(minimal_camera_config(name), cancel, None));
		let driver: Arc<dyn CameraDriver> = fake.clone();
		handle.set_driver_for_test(driver);
		let mut map = HashMap::new();
		map.insert(name.to_string(), handle);
		(map, fake)
	}

	#[tokio::test]
	async fn dispatch_unknown_camera_returns_early() {
		let cameras = test_cameras("cam-known");
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cmd = ControlCommand::Floodlight {
			camera: "cam-missing".to_string(),
			state: true,
		};
		dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;
		assert_eq!(mock.count(), 0);
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_disconnected_camera_waits_awake_then_drops_on_cancel() {
		let cameras = test_cameras("cam-disc");
		let cam = Arc::clone(&cameras["cam-disc"]);
		let mqtt = SharedMqttClient::for_test_stub("dispatch-disc");
		let cmd = ControlCommand::Led {
			camera: "cam-disc".to_string(),
			state: false,
		};
		let dispatch =
			tokio::spawn(async move { dispatch_control(cmd, &cameras, &mqtt, "bairelay").await });
		tokio::time::sleep(Duration::from_secs(1)).await;
		assert_eq!(cam.wake_lock().count(), 1);

		let cancelled = tokio::time::Instant::now();
		cam.cancel_token().cancel();
		dispatch.await.unwrap();
		assert_eq!(cancelled.elapsed(), Duration::ZERO);
		assert_eq!(cam.wake_lock().count(), 0);
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_wakeup_holds_the_wake_lock_for_its_minutes() {
		let (cameras, _fake) = test_cameras_with_fake("cam-wake", FakeCameraBuilder::new().build());
		let mqtt = SharedMqttClient::for_test_stub("dispatch-wake");
		let cmd = ControlCommand::Wakeup {
			camera: "cam-wake".to_string(),
			minutes: 1,
		};
		dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;
		tokio::time::sleep(Duration::from_secs(59)).await;
		assert_eq!(cameras["cam-wake"].wake_lock().count(), 1);
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert_eq!(cameras["cam-wake"].wake_lock().count(), 0);
	}

	fn talk_cameras(
		name: &str,
		talk_dir: Option<std::path::PathBuf>,
	) -> (HashMap<String, Arc<CameraHandle>>, StdArc<FakeCamera>) {
		let mut cfg = minimal_camera_config(name);
		cfg.talk_dir = talk_dir;
		let handle = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
		let fake = FakeCameraBuilder::new()
			.with_talk_ability(|| Ok(Default::default()))
			.build();
		let driver: Arc<dyn CameraDriver> = fake.clone();
		handle.set_driver_for_test(driver);
		(HashMap::from([(name.to_string(), handle)]), fake)
	}

	async fn send_talk(
		cameras: &HashMap<String, Arc<CameraHandle>>,
		cam: &str,
		path: &str,
	) -> bairelay_mqtt::test_support::MockHandle {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::Talk {
				camera: cam.to_string(),
				path: path.to_string(),
			},
			cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		mock
	}

	fn published_on(mock: &bairelay_mqtt::test_support::MockHandle, topic: &str) -> Vec<Vec<u8>> {
		mock.published()
			.into_iter()
			.filter(|(t, _, _)| t == topic)
			.map(|(_, p, _)| p)
			.collect()
	}

	#[tokio::test]
	async fn dispatch_talk_plays_wav_and_reports_status() {
		let dir = tempfile::tempdir().unwrap();
		let wav = dir.path().join("a.wav");
		std::fs::write(
			&wav,
			crate::talk::wav::tests::make_wav(16000, 1, &[0; 2050]),
		)
		.unwrap();
		let (cameras, fake) = talk_cameras("cam-talk", Some(dir.path().to_path_buf()));

		let mock = send_talk(&cameras, "cam-talk", wav.to_str().unwrap()).await;

		let calls = fake.calls().talk.lock().unwrap();
		assert_eq!(calls.len(), 1);
		assert_eq!(calls[0].0.len(), 2 * 516);
		assert_eq!(
			published_on(&mock, "bairelay/cam-talk/status/talk"),
			vec![b"playing".to_vec(), b"done".to_vec()]
		);
		assert_eq!(
			published_on(&mock, "bairelay/cam-talk/control/talk"),
			vec![b"OK".to_vec()]
		);
	}

	#[tokio::test]
	async fn dispatch_talk_outside_talk_dir_reports_code() {
		let root = tempfile::tempdir().unwrap();
		let allowed = root.path().join("allowed");
		std::fs::create_dir(&allowed).unwrap();
		let outside = root.path().join("x.wav");
		std::fs::write(
			&outside,
			crate::talk::wav::tests::make_wav(16000, 1, &[0; 4]),
		)
		.unwrap();
		let (cameras, fake) = talk_cameras("cam-talk-dir", Some(allowed));

		let mock = send_talk(&cameras, "cam-talk-dir", outside.to_str().unwrap()).await;

		assert!(fake.calls().talk.lock().unwrap().is_empty());
		assert_eq!(
			published_on(&mock, "bairelay/cam-talk-dir/status/talk"),
			vec![b"error: outside_talk_dir".to_vec()]
		);
	}

	#[tokio::test]
	async fn dispatch_talk_while_playing_reports_busy() {
		let dir = tempfile::tempdir().unwrap();
		let wav = dir.path().join("a.wav");
		std::fs::write(&wav, crate::talk::wav::tests::make_wav(16000, 1, &[0; 4])).unwrap();
		let (cameras, fake) = talk_cameras("cam-talk-busy", Some(dir.path().to_path_buf()));
		let _playing = cameras["cam-talk-busy"].talk_lock().try_lock().unwrap();

		let mock = send_talk(&cameras, "cam-talk-busy", wav.to_str().unwrap()).await;

		assert!(fake.calls().talk.lock().unwrap().is_empty());
		assert_eq!(
			published_on(&mock, "bairelay/cam-talk-busy/status/talk"),
			vec![b"error: busy".to_vec()]
		);
	}

	#[tokio::test]
	async fn dispatch_talk_without_talk_dir_is_disabled() {
		let wav = tempfile::NamedTempFile::new().unwrap();
		std::fs::write(
			wav.path(),
			crate::talk::wav::tests::make_wav(16000, 1, &[0; 4]),
		)
		.unwrap();
		let (cameras, fake) = talk_cameras("cam-talk-off", None);

		let mock = send_talk(&cameras, "cam-talk-off", wav.path().to_str().unwrap()).await;

		assert!(fake.calls().talk.lock().unwrap().is_empty());
		assert_eq!(
			published_on(&mock, "bairelay/cam-talk-off/status/talk"),
			vec![b"error: disabled".to_vec()]
		);
		assert_eq!(
			published_on(&mock, "bairelay/cam-talk-off/control/talk"),
			vec![b"FAIL".to_vec()]
		);
		assert_eq!(cameras["cam-talk-off"].wake_lock().count(), 0);
	}

	#[tokio::test]
	async fn dispatch_reboot_invokes_driver_and_replies_ok() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-reboot", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Reboot {
				camera: "cam-reboot".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(
			*fake.calls().reboot.lock().unwrap(),
			1,
			"reboot should be invoked exactly once"
		);
		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| { t == "bairelay/cam-reboot/control/reboot" && p == b"OK" }),
			"OK reply should be published on the control topic; observed: {:?}",
			mock.published_topics()
		);
	}

	#[tokio::test]
	async fn dispatch_floodlight_on_invokes_driver_with_30s_duration() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-fl", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Floodlight {
				camera: "cam-fl".to_string(),
				state: true,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(
			*fake.calls().set_floodlight_manual.lock().unwrap(),
			vec![(true, 30)],
			"Floodlight on should call set_floodlight_manual(true, 30)"
		);
	}

	#[tokio::test]
	async fn dispatch_floodlight_off_invokes_driver_with_30s_duration() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-fl-off", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Floodlight {
				camera: "cam-fl-off".to_string(),
				state: false,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(
			*fake.calls().set_floodlight_manual.lock().unwrap(),
			vec![(false, 30)]
		);
	}

	#[tokio::test]
	async fn dispatch_pir_set_invokes_driver_and_republishes_state() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-pir", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Pir {
				camera: "cam-pir".to_string(),
				state: true,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(*fake.calls().pir_set.lock().unwrap(), vec![true]);
		let rows = mock.published();
		assert!(
			rows.iter()
				.any(|(t, p, r)| t == "bairelay/cam-pir/status/pir" && p == b"on" && *r),
			"Pir set should re-publish retained status/pir=on; observed: {:?}",
			rows
		);
		assert!(
			rows.iter()
				.any(|(t, p, _)| t == "bairelay/cam-pir/control/pir" && p == b"OK"),
			"Pir set should reply OK on the control topic; observed: {:?}",
			rows
		);
	}

	#[tokio::test]
	async fn dispatch_ptz_preset_by_name_cache_miss_replies_fail() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-pn", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::PtzPresetByName {
				camera: "cam-pn".to_string(),
				name: "Doorstep".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		let publishes = mock.published();
		let reply = publishes
			.iter()
			.find(|(t, _, _)| t == "bairelay/cam-pn/control/ptz/preset")
			.expect("dispatcher must publish on the reply topic");
		assert_eq!(reply.1, b"FAIL", "cache-miss must reply FAIL");
	}

	#[tokio::test]
	async fn dispatch_ptz_assign_invokes_driver_with_id_and_name() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-pt", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::PtzAssign {
				camera: "cam-pt".to_string(),
				preset_id: 1,
				name: "Home".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(
			*fake.calls().set_ptz_preset.lock().unwrap(),
			vec![(1u8, "Home".to_string())]
		);
	}

	/// `amount: 0.0` makes the move last zero seconds.
	#[tokio::test]
	async fn dispatch_ptz_directional_move_sends_direction_then_stop() {
		use bairelay_neolink_core::bc_protocol::Direction;

		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-pd", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Ptz {
				camera: "cam-pd".to_string(),
				direction: PtzDirection::Up,
				amount: 0.0,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		let calls = fake.calls().send_ptz.lock().unwrap().clone();
		assert_eq!(
			calls,
			vec![(Direction::Up, 32.0_f32), (Direction::Stop, 32.0_f32)],
			"directional Ptz should issue the direction then an unconditional Stop"
		);
	}

	#[tokio::test]
	async fn dispatch_ptz_directional_still_stops_on_error() {
		use bairelay_neolink_core::bc_protocol::Direction;

		// The fake can't fail `send_ptz`, so this only checks that a stop follows the move.
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-pe", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Ptz {
				camera: "cam-pe".to_string(),
				direction: PtzDirection::Left,
				amount: 0.0,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		let calls = fake.calls().send_ptz.lock().unwrap().clone();
		assert_eq!(calls.len(), 2, "must record two send_ptz calls");
		assert_eq!(calls[1].0, Direction::Stop, "second call must be Stop");
	}

	#[tokio::test]
	async fn dispatch_ptz_preset_invokes_driver_moveto() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-pm", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::PtzPreset {
				camera: "cam-pm".to_string(),
				preset_id: 3,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(*fake.calls().moveto_ptz_preset.lock().unwrap(), vec![3u8]);
	}

	#[tokio::test]
	async fn dispatch_led_on_invokes_driver() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(led_state("auto", "open")))
			.build();
		let (cameras, fake) = test_cameras_with_fake("cam-led", fake);
		with_led_hardware(&cameras["cam-led"]);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		dispatch_control(
			ControlCommand::Led {
				camera: "cam-led".to_string(),
				state: true,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert_eq!(*fake.calls().led_light_set.lock().unwrap(), vec![true]);
		let rows = mock.published();
		assert!(
			rows.iter()
				.any(|(t, p, _)| t == "bairelay/cam-led/control/led" && p == b"OK")
		);
		assert!(
			rows.iter()
				.any(|(t, p, r)| t == "bairelay/cam-led/status/led" && p == b"on" && *r),
			"status/led must be republished; observed: {rows:?}"
		);
		assert_eq!(cameras["cam-led"].status_cache().led(), Some(true));
	}

	#[tokio::test]
	async fn dispatch_ir_maps_each_mode_variant() {
		use bairelay_neolink_core::bc_protocol::LightState;
		let cases = [
			(IrMode::On, LightState::On),
			(IrMode::Off, LightState::Off),
			(IrMode::Auto, LightState::Auto),
		];
		for (mode, expected) in cases {
			let cam_state = match mode {
				IrMode::On => "open",
				IrMode::Off => "close",
				IrMode::Auto => "auto",
			};
			let fake = FakeCameraBuilder::new()
				.with_ledstate(move || Ok(led_state(cam_state, "close")))
				.build();
			let (cameras, fake) = test_cameras_with_fake("cam-ir", fake);
			with_led_hardware(&cameras["cam-ir"]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			dispatch_control(
				ControlCommand::Ir {
					camera: "cam-ir".to_string(),
					mode,
				},
				&cameras,
				&mqtt,
				"bairelay",
			)
			.await;
			let calls = fake.calls().irled_light_set.lock().unwrap().clone();
			assert_eq!(calls.len(), 1, "one irled_light_set call per dispatch");
			assert_eq!(calls[0], expected);
			assert!(
				mock.published()
					.iter()
					.any(|(t, p, r)| t == "bairelay/cam-ir/status/ir"
						&& p == mode.as_payload().as_bytes()
						&& *r)
			);
			assert_eq!(cameras["cam-ir"].status_cache().ir(), Some(mode));
		}
	}

	use crate::capabilities::Presence;

	fn with_led_hardware(cam: &CameraHandle) {
		cam.set_capabilities_for_test(crate::capabilities::CameraCapabilities {
			status_led: Presence::Present,
			ir_leds: Presence::Present,
			..Default::default()
		});
	}

	#[tokio::test]
	async fn dispatch_led_and_ir_with_unknown_presence_publish_no_state() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(led_state("close", "open")))
			.build();
		let (cameras, fake) = test_cameras_with_fake("cam-unk", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let led = ControlCommand::Led {
			camera: "cam-unk".to_string(),
			state: true,
		};
		let ir = ControlCommand::Ir {
			camera: "cam-unk".to_string(),
			mode: IrMode::Auto,
		};
		dispatch_control(led, &cameras, &mqtt, "bairelay").await;
		dispatch_control(ir, &cameras, &mqtt, "bairelay").await;
		assert_eq!(fake.calls().led_light_set.lock().unwrap().len(), 1);
		assert_eq!(fake.calls().irled_light_set.lock().unwrap().len(), 1);
		assert!(status_rows(&mock, "bairelay/cam-unk/status/led").is_empty());
		assert!(status_rows(&mock, "bairelay/cam-unk/status/ir").is_empty());
		let cache = cameras["cam-unk"].status_cache();
		assert_eq!((cache.led(), cache.ir()), (None, None));
	}

	#[tokio::test]
	async fn dispatch_led_on_camera_without_status_led_publishes_no_state() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(led_state("auto", "open")))
			.build();
		let (cameras, fake) = test_cameras_with_fake("cam-noled", fake);
		cameras["cam-noled"].set_capabilities_for_test(crate::capabilities::CameraCapabilities {
			status_led: Presence::Absent,
			ir_leds: Presence::Present,
			..Default::default()
		});
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cmd = ControlCommand::Led {
			camera: "cam-noled".to_string(),
			state: false,
		};
		dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;
		assert_eq!(fake.calls().led_light_set.lock().unwrap().len(), 1);
		assert!(status_rows(&mock, "bairelay/cam-noled/status/led").is_empty());
	}

	fn led_state(ir: &str, light: &str) -> bairelay_neolink_core::bc::xml::LedState {
		bairelay_neolink_core::bc::xml::LedState {
			state: ir.into(),
			light_state: light.into(),
			..Default::default()
		}
	}

	fn status_rows(mock: &bairelay_mqtt::test_support::MockHandle, topic: &str) -> Vec<Vec<u8>> {
		mock.published()
			.into_iter()
			.filter(|(t, _, _)| t == topic)
			.map(|(_, p, _)| p)
			.collect()
	}

	#[tokio::test]
	async fn dispatch_ir_publishes_camera_state_not_requested_mode() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(led_state("auto", "close")))
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-ir", fake);
		with_led_hardware(&cameras["cam-ir"]);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cmd = ControlCommand::Ir {
			camera: "cam-ir".to_string(),
			mode: IrMode::On,
		};
		dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;
		assert_eq!(
			status_rows(&mock, "bairelay/cam-ir/status/ir"),
			vec![b"auto".to_vec()]
		);
		assert_eq!(cameras["cam-ir"].status_cache().ir(), Some(IrMode::Auto));
	}

	#[tokio::test]
	async fn dispatch_led_falls_back_to_requested_when_reread_fails() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"reread refused",
				))
			})
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-led", fake);
		with_led_hardware(&cameras["cam-led"]);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cmd = ControlCommand::Led {
			camera: "cam-led".to_string(),
			state: false,
		};
		dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;
		assert_eq!(
			status_rows(&mock, "bairelay/cam-led/status/led"),
			vec![b"off".to_vec()]
		);
		assert_eq!(cameras["cam-led"].status_cache().led(), Some(false));
	}

	#[tokio::test]
	async fn dispatch_ir_on_camera_without_ir_leds_publishes_no_state() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| Ok(led_state("close", "close")))
			.build();
		let (cameras, fake) = test_cameras_with_fake("cam-noir", fake);
		cameras["cam-noir"].set_capabilities_for_test(crate::capabilities::CameraCapabilities {
			status_led: Presence::Present,
			ir_leds: Presence::Absent,
			..Default::default()
		});
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cmd = ControlCommand::Ir {
			camera: "cam-noir".to_string(),
			mode: IrMode::Off,
		};
		dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;
		assert_eq!(fake.calls().irled_light_set.lock().unwrap().len(), 1);
		assert!(status_rows(&mock, "bairelay/cam-noir/status/ir").is_empty());
		assert_eq!(cameras["cam-noir"].status_cache().ir(), None);
	}

	#[tokio::test]
	async fn dispatch_failed_led_and_ir_writes_publish_nothing() {
		let fake = FakeCameraBuilder::new().with_led_writes_failing().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-x", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let led = ControlCommand::Led {
			camera: "cam-x".to_string(),
			state: true,
		};
		let ir = ControlCommand::Ir {
			camera: "cam-x".to_string(),
			mode: IrMode::Off,
		};
		dispatch_control(led, &cameras, &mqtt, "bairelay").await;
		dispatch_control(ir, &cameras, &mqtt, "bairelay").await;
		assert!(status_rows(&mock, "bairelay/cam-x/status/led").is_empty());
		assert!(status_rows(&mock, "bairelay/cam-x/status/ir").is_empty());
		let cache = cameras["cam-x"].status_cache();
		assert_eq!((cache.led(), cache.ir()), (None, None));
		assert_eq!(
			status_rows(&mock, "bairelay/cam-x/control/led"),
			vec![b"FAIL".to_vec()]
		);
	}

	#[tokio::test]
	async fn dispatch_siren_on_invokes_driver_and_off_is_noop() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-siren", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::Siren {
				camera: "cam-siren".to_string(),
				state: true,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert_eq!(*fake.calls().siren.lock().unwrap(), 1);

		dispatch_control(
			ControlCommand::Siren {
				camera: "cam-siren".to_string(),
				state: false,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert_eq!(
			*fake.calls().siren.lock().unwrap(),
			1,
			"off-path must not invoke siren()"
		);
	}

	#[tokio::test]
	async fn dispatch_floodlight_tasks_invokes_driver() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-ft", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::FloodlightTasks {
				camera: "cam-ft".to_string(),
				state: true,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert_eq!(
			*fake.calls().floodlight_tasks_enable.lock().unwrap(),
			vec![true]
		);
	}

	#[tokio::test]
	async fn dispatch_zoom_scales_level_to_zoom_to() {
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-zoom", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::Zoom {
				camera: "cam-zoom".to_string(),
				level: 0.5,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert_eq!(*fake.calls().zoom_to.lock().unwrap(), vec![500u32]);
	}

	#[tokio::test]
	async fn dispatch_query_battery_publishes_xml() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 42,
					..Default::default()
				})
			})
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qb", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::QueryBattery {
				camera: "cam-qb".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t == "bairelay/cam-qb/status/battery"
					&& std::str::from_utf8(p).unwrap_or("").contains("42"))
		);
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_query_waits_for_a_waking_camera_and_reports_failure() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use bairelay_neolink_core::bc_protocol::Error;
		use std::sync::atomic::{AtomicUsize, Ordering};
		let jpeg = {
			// The overlay renderer needs a JPEG that decodes.
			let img = image::RgbImage::from_pixel(8, 8, image::Rgb([0, 0, 0]));
			let mut out = std::io::Cursor::new(Vec::new());
			image::DynamicImage::ImageRgb8(img)
				.write_to(&mut out, image::ImageFormat::Jpeg)
				.expect("encode");
			out.into_inner()
		};
		let waking = |id| Error::CameraServiceUnavailable { id, code: 400 };
		type Row = (&'static str, usize, fn(u32) -> Error, usize, bool);
		let rows: [Row; 4] = [
			("ready", 0, waking, 1, true),
			("still waking", 1, waking, 2, true),
			("never ready", usize::MAX, waking, 7, false),
			(
				"link dropped",
				usize::MAX,
				|_| Error::DroppedConnection,
				1,
				false,
			),
		];
		for (name, failures, error, asked, ok) in rows {
			for query in ["preview", "battery"] {
				let calls = StdArc::new(AtomicUsize::new(0));
				let count = StdArc::clone(&calls);
				let answer = move |id| {
					if count.fetch_add(1, Ordering::Relaxed) < failures {
						return Err(error(id));
					}
					Ok(())
				};
				let camera = "cam".to_string();
				let fake = FakeCameraBuilder::new();
				let (fake, command) = if query == "preview" {
					let picture = jpeg.clone();
					(
						fake.with_snapshot(move || answer(109).map(|()| picture.clone())),
						ControlCommand::QueryPreview { camera },
					)
				} else {
					(
						fake.with_battery_info(move || {
							answer(253).map(|()| BatteryInfo::default())
						}),
						ControlCommand::QueryBattery { camera },
					)
				};
				let (cameras, _fake) = test_cameras_with_fake("cam", fake.build());
				let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
				dispatch_control(command, &cameras, &mqtt, "bairelay").await;

				assert_eq!(calls.load(Ordering::Relaxed), asked, "{query}, {name}");
				let published = mock.published();
				let status = format!("bairelay/cam/status/{query}");
				assert_eq!(
					published.iter().any(|(t, _, _)| *t == status),
					ok,
					"{query}, {name}: {status}"
				);
				let topic = format!("bairelay/cam/query/{query}");
				let reply: &[u8] = if ok { b"OK" } else { b"FAIL" };
				assert!(
					published.iter().any(|(t, p, _)| *t == topic && p == reply),
					"{query}, {name}: {:?}",
					mock.published_topics()
				);
				assert_eq!(
					cameras["cam"].preview_jpeg().is_some(),
					ok && query == "preview",
					"{query}, {name}: the preview poller's picture"
				);
			}
		}
	}

	#[tokio::test]
	async fn dispatch_query_preview_passthrough_when_overlay_disabled() {
		let jpeg: Vec<u8> = {
			let img = image::RgbImage::from_pixel(8, 8, image::Rgb([0, 0, 0]));
			let mut out = Vec::new();
			image::DynamicImage::ImageRgb8(img)
				.write_to(
					&mut std::io::Cursor::new(&mut out),
					image::ImageFormat::Jpeg,
				)
				.expect("encode");
			out
		};
		let jpeg_clone = jpeg.clone();
		let fake = FakeCameraBuilder::new()
			.with_snapshot(move || Ok(jpeg_clone.clone()))
			.build();

		let cancel = CancellationToken::new();
		let mut cfg = minimal_camera_config("cam-qpov");
		cfg.pause.preview_overlay = false;
		let handle = Arc::new(CameraHandle::new(cfg, cancel, None));
		let driver: Arc<dyn CameraDriver> = fake;
		handle.set_driver_for_test(driver);
		let mut cameras = HashMap::new();
		cameras.insert("cam-qpov".to_string(), handle);

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::QueryPreview {
				camera: "cam-qpov".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		assert!(
			mock.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-qpov/status/preview")
		);
	}

	#[tokio::test]
	async fn dispatch_query_pir_publishes_xml() {
		use bairelay_neolink_core::bc::xml::RfAlarmCfg;
		let fake = FakeCameraBuilder::new()
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qpir", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::QueryPir {
				camera: "cam-qpir".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert!(
			mock.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-qpir/status/pir")
		);
	}

	#[tokio::test]
	async fn dispatch_query_pir_handles_driver_error() {
		let fake = FakeCameraBuilder::new()
			.with_pirstate(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"pir refused",
				))
			})
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qpe", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::QueryPir {
				camera: "cam-qpe".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-qpe/status/pir")
		);
	}

	#[tokio::test]
	async fn dispatch_query_ptz_preset_refreshes_cache_and_replies_ok() {
		use bairelay_neolink_core::bc::xml::{Preset, PresetList, PtzPreset};
		let fake = FakeCameraBuilder::new()
			.with_ptz_preset(|| {
				Ok(PtzPreset {
					preset_list: PresetList {
						preset: vec![
							Preset {
								id: 1,
								name: Some("Garden".to_string()),
								..Default::default()
							},
							Preset {
								id: 2,
								name: Some("Driveway".to_string()),
								..Default::default()
							},
						],
					},
					..Default::default()
				})
			})
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qptz", fake);
		cameras
			.get("cam-qptz")
			.unwrap()
			.set_preset_cache_for_test(vec![(99, "stale".to_string())]);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::QueryPtzPreset {
				camera: "cam-qptz".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert_eq!(
			cameras.get("cam-qptz").unwrap().preset_cache(),
			vec![(1u8, "Garden".to_string()), (2u8, "Driveway".to_string())],
			"QueryPtzPreset must replace the cache with fresh camera data"
		);
		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t == "bairelay/cam-qptz/query/ptz/preset" && p == b"OK")
		);
	}

	#[tokio::test]
	async fn dispatch_query_ptz_preset_driver_error_preserves_cache() {
		let fake = FakeCameraBuilder::new()
			.with_ptz_preset(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"ptz refused",
				))
			})
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qptze", fake);
		cameras
			.get("cam-qptze")
			.unwrap()
			.set_preset_cache_for_test(vec![(7, "Front".to_string())]);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(
			ControlCommand::QueryPtzPreset {
				camera: "cam-qptze".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert_eq!(
			cameras.get("cam-qptze").unwrap().preset_cache(),
			vec![(7u8, "Front".to_string())],
			"driver error must not clobber the previously-cached presets"
		);
		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t == "bairelay/cam-qptze/query/ptz/preset" && p == b"OK")
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_query_ptz_preset_timeout_path() {
		let fake = FakeCameraBuilder::new().with_ptz_preset_pending().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qptzt", fake);
		cameras
			.get("cam-qptzt")
			.unwrap()
			.set_preset_cache_for_test(vec![(3, "Side".to_string())]);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = dispatch_control(
			ControlCommand::QueryPtzPreset {
				camera: "cam-qptzt".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		);
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(31)).await;
		});
		assert_eq!(
			cameras.get("cam-qptzt").unwrap().preset_cache(),
			vec![(3u8, "Side".to_string())],
			"timeout must not clobber the previously-cached presets"
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_ptz_with_positive_amount_sleeps_before_stop() {
		use bairelay_neolink_core::bc_protocol::Direction;

		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-pds", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		// 32 / DEFAULT_SPEED = 1 s between move and stop.
		dispatch_control(
			ControlCommand::Ptz {
				camera: "cam-pds".to_string(),
				direction: PtzDirection::Right,
				amount: 32.0,
			},
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;

		let calls = fake.calls().send_ptz.lock().unwrap().clone();
		assert_eq!(
			calls,
			vec![(Direction::Right, 32.0_f32), (Direction::Stop, 32.0_f32)]
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_query_battery_timeout_path() {
		let fake = FakeCameraBuilder::new().with_battery_info_pending().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qbt", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = dispatch_control(
			ControlCommand::QueryBattery {
				camera: "cam-qbt".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		);
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(31)).await;
		});
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-qbt/status/battery"),
			"timeout path must NOT publish status/battery"
		);
		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t == "bairelay/cam-qbt/query/battery" && p == b"FAIL")
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_query_pir_timeout_path() {
		let fake = FakeCameraBuilder::new().with_pirstate_pending().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qpit", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = dispatch_control(
			ControlCommand::QueryPir {
				camera: "cam-qpit".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		);
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(31)).await;
		});
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-qpit/status/pir")
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_query_preview_timeout_path() {
		let fake = FakeCameraBuilder::new().with_snapshot_pending().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-qpvt", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = dispatch_control(
			ControlCommand::QueryPreview {
				camera: "cam-qpvt".to_string(),
			},
			&cameras,
			&mqtt,
			"bairelay",
		);
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(31)).await;
		});
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-qpvt/status/preview")
		);
		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t == "bairelay/cam-qpvt/query/preview" && p == b"FAIL")
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_ptz_directional_timeout_still_stops() {
		use bairelay_neolink_core::bc_protocol::Direction;
		let fake = FakeCameraBuilder::new().with_send_ptz_pending().build();
		let (cameras, fake) = test_cameras_with_fake("cam-ptt", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = dispatch_control(
			ControlCommand::Ptz {
				camera: "cam-ptt".to_string(),
				direction: PtzDirection::Down,
				amount: 0.0,
			},
			&cameras,
			&mqtt,
			"bairelay",
		);
		// Two 30 s timeouts: the move, then the stop.
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(70)).await;
		});
		let calls = fake.calls().send_ptz.lock().unwrap().clone();
		assert_eq!(calls.len(), 2, "both directional and stop calls recorded");
		assert_eq!(calls[0].0, Direction::Down);
		assert_eq!(calls[1].0, Direction::Stop);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_siren_timeout_path() {
		let fake = FakeCameraBuilder::new().with_siren_pending().build();
		let (cameras, fake) = test_cameras_with_fake("cam-st", fake);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = dispatch_control(
			ControlCommand::Siren {
				camera: "cam-st".to_string(),
				state: true,
			},
			&cameras,
			&mqtt,
			"bairelay",
		);
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(31)).await;
		});
		assert_eq!(*fake.calls().siren.lock().unwrap(), 1);
	}

	#[test]
	fn serialize_xml_round_trips_a_struct() {
		#[derive(serde::Serialize)]
		#[serde(rename = "Battery")]
		struct Battery {
			percent: u8,
		}
		let s = serialize_xml(&Battery { percent: 42 }).expect("serialize ok");
		assert!(s.contains("percent"));
		assert!(s.contains("42"));
	}
}
