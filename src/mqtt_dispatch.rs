use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

use bairelay_mqtt::control::{ControlCommand, IrMode, PtzDirection};
use bairelay_mqtt::{SharedMqttClient, StatusPublisher, topics};

use bairelay_neolink_core::bc_protocol::{CameraDriver, Direction, Error as CoreError, LightState};

use crate::camera::CameraHandle;
use crate::camera_tasks::{
	LedWrite, battery_info_with_retry, publish_after_led_write, snapshot_with_retry,
};

/// Per camera.
const QUEUE_LEN: usize = 32;
/// A mains camera gets more than the 10 s of an RTSP client.
const MIN_CONNECT_WAIT: Duration = Duration::from_secs(15);
const WAKEUP_CONNECT_WAIT: Duration = Duration::from_secs(120);
const CMD_TIMEOUT: Duration = Duration::from_secs(30);
const NOT_CONNECTED: CoreError = CoreError::Other("camera did not connect");

/// Runs the commands of each camera in the order of their arrival. Dropping it ends the workers.
pub(crate) struct CommandQueues {
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	queues: HashMap<String, mpsc::Sender<(Instant, ControlCommand)>>,
	_workers: JoinSet<()>,
}

impl CommandQueues {
	pub(crate) fn new(
		cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
		mqtt: SharedMqttClient,
		topic_prefix: String,
	) -> Self {
		let mut queues = HashMap::new();
		let mut workers = JoinSet::new();
		for name in cameras.keys() {
			let (tx, mut rx) = mpsc::channel(QUEUE_LEN);
			queues.insert(name.clone(), tx);
			let (cameras, mqtt, prefix) =
				(Arc::clone(&cameras), mqtt.clone(), topic_prefix.clone());
			workers.spawn(async move {
				while let Some((arrived, cmd)) = rx.recv().await {
					dispatch_control(cmd, arrived, &cameras, &mqtt, &prefix).await;
				}
			});
		}
		Self {
			cameras,
			mqtt,
			topic_prefix,
			queues,
			_workers: workers,
		}
	}

	/// Does not wait, not even for the publish of `FAIL`: the caller polls the MQTT event loop.
	pub(crate) fn dispatch(&self, cmd: ControlCommand) {
		let arrived = Instant::now();
		let mqtt = self.mqtt.clone();
		let queue = self.queues.get(cmd.camera_name());
		let Some(queue) = queue.filter(|_| waits_for_its_turn(&cmd)) else {
			let (cameras, prefix) = (Arc::clone(&self.cameras), self.topic_prefix.clone());
			tokio::spawn(async move {
				dispatch_control(cmd, arrived, &cameras, &mqtt, &prefix).await;
			});
			return;
		};
		if let Err(e) = queue.try_send((arrived, cmd)) {
			let error = e.to_string();
			let topic = e.into_inner().1.control_topic(&self.topic_prefix);
			tracing::warn!(command = %topic, error, "MQTT command does not fit in the queue of its camera; replying FAIL");
			tokio::spawn(async move { mqtt.publish(&topic, b"FAIL").await });
		}
	}
}

/// The others can take a minute or more and must not hold up a light switch.
fn waits_for_its_turn(cmd: &ControlCommand) -> bool {
	!matches!(
		cmd,
		ControlCommand::Wakeup { .. }
			| ControlCommand::Talk { .. }
			| ControlCommand::QueryBattery { .. }
			| ControlCommand::QueryPreview { .. }
			| ControlCommand::QueryPir { .. }
			| ControlCommand::QueryPtzPreset { .. }
	)
}

fn connect_deadline(cam: &CameraHandle, arrived: Instant) -> Instant {
	arrived + MIN_CONNECT_WAIT.max(cam.power().timeouts().wait_connected)
}

pub async fn dispatch_control(
	cmd: ControlCommand,
	arrived: Instant,
	cameras: &HashMap<String, Arc<CameraHandle>>,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	let camera_name = cmd.camera_name().to_owned();
	let Some(cam) = cameras.get(&camera_name) else {
		tracing::warn!(camera = %camera_name, "Control for unknown camera");
		return;
	};
	let reply_topic = cmd.control_topic(topic_prefix);

	if let ControlCommand::Wakeup { minutes, .. } = cmd {
		tracing::info!(camera = %camera_name, minutes, "Wakeup requested");
		let _guard = cam.wake_lock().acquire();
		let connected = cam
			.wait_connected(arrived + WAKEUP_CONNECT_WAIT)
			.await
			.is_some();
		let result = if connected {
			Ok(())
		} else {
			Err(NOT_CONNECTED)
		};
		reply(&camera_name, &reply_topic, result, mqtt).await;
		if connected {
			let hold = Duration::from_secs(u64::from(minutes) * 60);
			crate::run_support::sleep_or_cancel(hold, cam.cancel_token()).await;
		}
		return;
	}

	// Loads the WAV before it takes the wake lock: a bad path must not wake a battery camera.
	if let ControlCommand::Talk { path, .. } = &cmd {
		dispatch_talk(cam, path, arrived, mqtt, topic_prefix).await;
		return;
	}

	// The camera has no command for `off`, so it must not wake a battery camera.
	if let ControlCommand::Siren { state: false, .. } = &cmd {
		reply(&camera_name, &reply_topic, Ok(()), mqtt).await;
		return;
	}

	tracing::debug!(camera = %camera_name, command = %reply_topic, "Dispatching control command");
	let deadline = connect_deadline(cam, arrived);
	// Wakes a sleeping camera and keeps it awake until the dispatch ends.
	let _guard = if cam.state().is_connected() {
		Some(cam.wake_lock().acquire())
	} else if Instant::now() < deadline {
		tracing::info!(
			camera = %camera_name,
			"Camera not connected; waking and waiting before dispatch"
		);
		Some(cam.wake_lock().acquire())
	} else {
		// Its time ran out in the queue: too old to wake the camera for.
		None
	};
	let result = match cam.wait_connected(deadline).await {
		Some(bc) => run_command(cmd, cam, &*bc, mqtt, topic_prefix).await,
		None => Err(NOT_CONNECTED),
	};
	reply(&camera_name, &reply_topic, result, mqtt).await;
}

async fn reply(camera: &str, topic: &str, result: Result<(), CoreError>, mqtt: &SharedMqttClient) {
	let reply = if result.is_ok() { "OK" } else { "FAIL" };
	tracing::debug!(camera = %camera, command = %topic, result = reply, "Command completed");
	let _ = mqtt.publish(topic, reply.as_bytes()).await;

	if let Err(e) = result {
		tracing::warn!(camera = %camera, command = %topic, error = %e, "Control command failed");
	}
}

async fn run_command(
	cmd: ControlCommand,
	cam: &CameraHandle,
	bc: &dyn CameraDriver,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) -> Result<(), CoreError> {
	match cmd {
		ControlCommand::Floodlight { ref camera, state } => {
			let result =
				timeout_to_result(timeout(CMD_TIMEOUT, bc.set_floodlight_manual(state, 30)).await);
			// The camera's own message can come before the listener for it has started.
			if result.is_ok() && cam.config().mqtt.enable_floodlight {
				cam.status_cache().set_floodlight(state);
				let publisher = StatusPublisher::new(mqtt, topic_prefix, camera);
				let _ = publisher.publish_floodlight(state).await;
			}
			result
		}
		ControlCommand::FloodlightTasks { state, .. } => {
			timeout_to_result(timeout(CMD_TIMEOUT, bc.floodlight_tasks_enable(state)).await)
		}
		ControlCommand::Led {
			camera: ref cam_name,
			state,
		} => {
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.led_light_set(state)).await);
			// Publish only for confirmed hardware: for missing hardware the re-read is a placeholder.
			let present = cam
				.capabilities()
				.is_some_and(|c| c.status_led.is_present());
			if result.is_ok() && present {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam_name);
				let cache = cam.status_cache();
				let written = LedWrite::Led(state);
				publish_after_led_write(bc, &publisher, &cache, written).await;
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
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.irled_light_set(ls)).await);
			let present = cam.capabilities().is_some_and(|c| c.ir_leds.is_present());
			if result.is_ok() && present {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam_name);
				let cache = cam.status_cache();
				let written = LedWrite::Ir(mode);
				publish_after_led_write(bc, &publisher, &cache, written).await;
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
			let speed = crate::ptz::DEFAULT_SPEED;
			tokio::select! {
				result = crate::ptz::ptz_move(bc, dir, amount, speed) => result,
				// The process can end before the move does, and then the camera keeps turning.
				_ = cam.cancel_token().cancelled() => {
					let stopped = crate::ptz::ptz_move(bc, Direction::Stop, 0.0, speed).await;
					stopped.and(Err(CoreError::Other("cancelled")))
				}
			}
		}
		ControlCommand::PtzPreset {
			ref camera,
			ref preset,
		} => {
			// Without the list a preset named `2` would pass as the id 2.
			if cam.preset_cache().is_none() {
				query_presets(cam, bc).await?;
			}
			let id = cam.preset_id_for_name(preset);
			let Some(id) = id.or_else(|| preset.parse().ok()) else {
				// A typo or a stale dashboard: the reply must be FAIL, as the camera does not move.
				tracing::warn!(camera = %camera, preset = ?preset, "No PTZ preset has this name");
				return Err(CoreError::Other("unknown PTZ preset"));
			};
			timeout_to_result(timeout(CMD_TIMEOUT, bc.moveto_ptz_preset(id)).await)?;
			if let Some(name) = cam.preset_name_for_id(id) {
				let topic = topics::status_ptz_preset(topic_prefix, camera);
				let _ = mqtt.publish_retained(&topic, name.as_bytes()).await;
			}
			Ok(())
		}
		ControlCommand::PtzAssign {
			preset_id, name, ..
		} => timeout_to_result(timeout(CMD_TIMEOUT, bc.set_ptz_preset(preset_id, name)).await),
		ControlCommand::Zoom { level, .. } => crate::ptz::zoom(bc, level).await,
		ControlCommand::Siren { .. } => timeout_to_result(timeout(CMD_TIMEOUT, bc.siren()).await),
		ControlCommand::Wakeup { .. } | ControlCommand::Talk { .. } => {
			// `dispatch_control` answers both.
			unreachable!()
		}
		// Query replies are XML and not retained, as in neolink.
		ControlCommand::QueryBattery { .. } => query_battery(cam, bc, mqtt, topic_prefix).await,
		ControlCommand::QueryPreview { .. } => query_preview(cam, bc, mqtt, topic_prefix).await,
		ControlCommand::QueryPir { ref camera } => {
			let pir = timeout_to_result(timeout(CMD_TIMEOUT, bc.get_pirstate()).await)?;
			let topic = topics::status_pir(topic_prefix, camera);
			if let Ok(xml) = serialize_xml(&pir) {
				let _ = mqtt.publish(&topic, xml.as_bytes()).await;
			}
			Ok(())
		}
		ControlCommand::QueryPtzPreset { .. } => query_presets(cam, bc).await,
	}
}

/// Sends the discovery again, because the select of Home Assistant lists the presets.
async fn query_presets(cam: &CameraHandle, bc: &dyn CameraDriver) -> Result<(), CoreError> {
	let answer = timeout_to_result(timeout(CMD_TIMEOUT, bc.get_ptz_preset()).await)?;
	let presets: Vec<(u8, String)> = answer
		.preset_list
		.preset
		.into_iter()
		.filter_map(|preset| preset.name.map(|n| (preset.id, n)))
		.collect();
	cam.replace_preset_cache(presets);
	if let Err(e) = cam.publish_discovery().await {
		tracing::warn!(camera = %cam.name(), error = %e, "Failed to publish HA discovery with the new presets");
	}
	Ok(())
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

/// Errors on `status/talk` carry only [`crate::talk::TalkError::code`], never the path or OS text.
async fn dispatch_talk(
	cam: &CameraHandle,
	path: &str,
	arrived: Instant,
	mqtt: &SharedMqttClient,
	prefix: &str,
) {
	let camera = cam.name().to_string();
	let status_topic = topics::status_talk(prefix, &camera);
	let result = run_talk(cam, path, arrived, mqtt, &status_topic).await;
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
	cam: &CameraHandle,
	path: &str,
	arrived: Instant,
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
	let bc = cam
		.wait_connected(connect_deadline(cam, arrived))
		.await
		.ok_or(TalkError::Camera(NOT_CONNECTED.into()))?;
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
	use crate::test_values::{fake_jpeg, led_state, preview_rows};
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

	/// For a command that has just arrived.
	async fn dispatch_control(
		cmd: ControlCommand,
		cameras: &HashMap<String, Arc<CameraHandle>>,
		mqtt: &SharedMqttClient,
		topic_prefix: &str,
	) {
		super::dispatch_control(cmd, Instant::now(), cameras, mqtt, topic_prefix).await;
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

	/// Each row runs as a query and as a talk, which waits on its own.
	#[tokio::test(start_paused = true)]
	async fn a_command_waits_for_its_camera_and_is_answered() {
		use crate::camera::CameraState;
		use crate::config::PowerSource::{Battery, Mains};
		use std::sync::atomic::{AtomicUsize, Ordering};

		let dir = tempfile::tempdir().unwrap();
		let wav = dir.path().join("a.wav");
		std::fs::write(&wav, crate::talk::wav::tests::make_wav(16000, 1, &[0; 4])).unwrap();
		let waking = || Err(CoreError::CameraServiceUnavailable { id: 1, code: 400 });
		type Answer = fn() -> Result<(), CoreError>;
		type Row = (
			&'static str,
			Option<crate::config::PowerSource>,
			Option<u64>,
			Answer,
			&'static [u8],
			u64,
		);
		let rows: [Row; 5] = [
			(
				"battery, asleep",
				Some(Battery),
				None,
				|| Ok(()),
				b"FAIL",
				30,
			),
			(
				"battery, waking",
				Some(Battery),
				Some(20),
				waking,
				b"FAIL",
				20,
			),
			(
				"mains, connected",
				Some(Mains),
				Some(0),
				|| Ok(()),
				b"OK",
				0,
			),
			(
				"mains, link dropped",
				Some(Mains),
				None,
				|| Ok(()),
				b"FAIL",
				15,
			),
			("power unknown", None, Some(29), || Ok(()), b"OK", 29),
		];
		for (name, power, connects_after, answer, reply, secs) in rows {
			for talk in [false, true] {
				let mut cfg = minimal_camera_config("cam");
				cfg.power = power;
				cfg.talk_dir = Some(dir.path().to_path_buf());
				let cam = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
				let asked = StdArc::new(AtomicUsize::new(0));
				let ask = |asked: &StdArc<AtomicUsize>| {
					let asked = StdArc::clone(asked);
					move || {
						asked.fetch_add(1, Ordering::Relaxed);
						answer()
					}
				};
				let query = ask(&asked);
				let fake = FakeCameraBuilder::new()
					.with_pirstate(move || query().map(|()| Default::default()))
					.with_talk_ability(|| Ok(Default::default()))
					.with_talk_result(ask(&asked))
					.build();
				// The driver of the last session is cleared some seconds after its end.
				cam.set_driver_for_test(fake.clone());
				cam.set_state_for_test(CameraState::Disconnected);
				let camera = "cam".to_string();
				let (cmd, topic) = if talk {
					let path = wav.to_str().unwrap().to_string();
					let topic = "bairelay/cam/control/talk";
					(ControlCommand::Talk { camera, path }, topic)
				} else {
					(
						ControlCommand::QueryPir { camera },
						"bairelay/cam/query/pir",
					)
				};
				let cameras = HashMap::from([("cam".to_string(), Arc::clone(&cam))]);
				let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

				let start = Instant::now();
				let connect = async {
					if let Some(secs) = connects_after {
						tokio::time::sleep(Duration::from_secs(secs)).await;
						cam.set_driver_for_test(fake);
					}
				};
				tokio::join!(dispatch_control(cmd, &cameras, &mqtt, "bairelay"), connect);
				let row = format!("{name}, talk {talk}");
				assert_eq!(start.elapsed().as_secs(), secs, "{row}");
				assert_eq!(mock.on(topic), [(reply.to_vec(), false)], "{row}");
				let want = usize::from(connects_after.is_some());
				assert_eq!(asked.load(Ordering::Relaxed), want, "{row}");
				assert_eq!(cam.wake_lock().count(), 0, "{row}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_command_whose_time_ran_out_does_not_wake_the_camera() {
		let cameras = test_cameras("cam");
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let arrived = Instant::now();
		tokio::time::sleep(Duration::from_secs(30)).await;
		let cmd = ControlCommand::Pir {
			camera: "cam".to_string(),
			state: true,
		};
		super::dispatch_control(cmd, arrived, &cameras, &mqtt, "bairelay").await;
		let fail = [(b"FAIL".to_vec(), false)];
		assert_eq!(mock.on("bairelay/cam/control/pir"), fail);
		assert!(cameras["cam"].wake_lock().idle_since().is_none());
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_wakeup_is_answered_and_holds_for_its_minutes_from_the_connect() {
		for (connects_after, reply, awake_until) in [(Some(100), "OK", 160), (None, "FAIL", 120)] {
			let cameras = test_cameras("cam-wake");
			let cam = Arc::clone(&cameras["cam-wake"]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let start = Instant::now();
			let cmd = ControlCommand::Wakeup {
				camera: "cam-wake".to_string(),
				minutes: 1,
			};
			tokio::spawn(async move { dispatch_control(cmd, &cameras, &mqtt, "bairelay").await });
			if let Some(secs) = connects_after {
				tokio::time::sleep(Duration::from_secs(secs)).await;
				cam.set_driver_for_test(FakeCameraBuilder::new().build());
			}
			let end = start + Duration::from_secs(awake_until);
			tokio::time::sleep_until(end - Duration::from_secs(1)).await;
			assert_eq!(cam.wake_lock().count(), 1, "{reply}");
			tokio::time::sleep_until(end + Duration::from_secs(1)).await;
			assert_eq!(cam.wake_lock().count(), 0, "{reply}");
			assert_eq!(
				mock.on("bairelay/cam-wake/control/wakeup"),
				[(reply.as_bytes().to_vec(), false)]
			);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_failed_query_replies_fail_and_changes_nothing() {
		let refused = || CoreError::Other("refused");
		let fake = FakeCameraBuilder::new;
		let camera = || "cam".to_string();
		let battery = || ControlCommand::QueryBattery { camera: camera() };
		let preview = || ControlCommand::QueryPreview { camera: camera() };
		let pir = || ControlCommand::QueryPir { camera: camera() };
		let preset = || ControlCommand::QueryPtzPreset { camera: camera() };
		for (query, cmd, fake) in [
			("battery", battery(), fake().with_battery_info_pending()),
			("preview", preview(), fake().with_snapshot_pending()),
			("pir", pir(), fake().with_pirstate_pending()),
			("pir", pir(), fake().with_pirstate(move || Err(refused()))),
			("ptz/preset", preset(), fake().with_ptz_preset_pending()),
			(
				"ptz/preset",
				preset(),
				fake().with_ptz_preset(move || Err(refused())),
			),
		] {
			let (cameras, _fake) = test_cameras_with_fake("cam", fake.build());
			let presets = vec![(7, "Front".to_string())];
			cameras["cam"].set_preset_cache_for_test(presets.clone());
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;

			let topic = format!("bairelay/cam/query/{query}");
			assert_eq!(mock.published(), [(topic, b"FAIL".to_vec(), false)]);
			assert_eq!(cameras["cam"].preset_cache(), Some(presets));
		}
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
			mock.on("bairelay/cam-talk/status/talk"),
			[(b"playing".to_vec(), false), (b"done".to_vec(), false)]
		);
		assert_eq!(
			mock.on("bairelay/cam-talk/control/talk"),
			[(b"OK".to_vec(), false)]
		);
		assert!(cameras["cam-talk"].wake_lock().idle_since().is_some());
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
			mock.on("bairelay/cam-talk-dir/status/talk"),
			[(b"error: outside_talk_dir".to_vec(), false)]
		);
		assert!(cameras["cam-talk-dir"].wake_lock().idle_since().is_none());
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
			mock.on("bairelay/cam-talk-busy/status/talk"),
			[(b"error: busy".to_vec(), false)]
		);
		assert!(cameras["cam-talk-busy"].wake_lock().idle_since().is_none());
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
			mock.on("bairelay/cam-talk-off/status/talk"),
			[(b"error: disabled".to_vec(), false)]
		);
		assert_eq!(
			mock.on("bairelay/cam-talk-off/control/talk"),
			[(b"FAIL".to_vec(), false)]
		);
		assert!(cameras["cam-talk-off"].wake_lock().idle_since().is_none());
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
		assert_eq!(
			mock.on("bairelay/cam-reboot/control/reboot"),
			[(b"OK".to_vec(), false)]
		);
	}

	#[tokio::test]
	async fn dispatch_floodlight_switches_for_30s_and_publishes_the_state() {
		let on: &[u8] = br#"{"state":"on"}"#;
		let off: &[u8] = br#"{"state":"off"}"#;
		for (enabled, state, published) in [
			(true, true, Some(on)),
			(true, false, Some(off)),
			(false, true, None),
		] {
			let mut cfg = minimal_camera_config("cam-fl");
			cfg.mqtt.enable_floodlight = enabled;
			let cam = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
			let fake = FakeCameraBuilder::new().build();
			cam.set_driver_for_test(fake.clone());
			let cameras = HashMap::from([("cam-fl".to_string(), Arc::clone(&cam))]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let cmd = ControlCommand::Floodlight {
				camera: "cam-fl".to_string(),
				state,
			};
			dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;

			let calls = fake.calls().set_floodlight_manual.lock().unwrap().clone();
			assert_eq!(calls, [(state, 30)]);
			let want: Vec<_> = published.map(|p| (p.to_vec(), true)).into_iter().collect();
			assert_eq!(mock.on("bairelay/cam-fl/status/floodlight"), want);
			assert_eq!(cam.status_cache().floodlight(), enabled.then_some(state));
		}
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
		assert_eq!(
			mock.on("bairelay/cam-pir/status/pir"),
			[(b"on".to_vec(), true)]
		);
		assert_eq!(
			mock.on("bairelay/cam-pir/control/pir"),
			[(b"OK".to_vec(), false)]
		);
	}

	#[tokio::test]
	async fn dispatch_ptz_preset_takes_a_name_before_an_id() {
		use bairelay_neolink_core::bc::xml::{Preset, PresetList, PtzPreset};
		let answer = || PtzPreset {
			preset_list: PresetList {
				preset: [(0, "2"), (2, "Gate")]
					.map(|(id, name)| Preset {
						id,
						name: Some(name.to_string()),
						..Default::default()
					})
					.into(),
			},
			..Default::default()
		};
		/// What bairelay knows of the presets. The camera panics when a known list is asked again.
		#[derive(Debug, Clone, Copy)]
		enum List {
			Known(&'static [(u8, &'static str)]),
			Asked,
			Refused,
		}
		use List::{Asked, Known, Refused};
		const LIST: List = Known(&[(0, "2"), (2, "Gate")]);
		type Row = (
			List,
			&'static str,
			Option<u8>,
			&'static [u8],
			Option<&'static [u8]>,
		);
		let rows: [Row; 9] = [
			(LIST, "2", Some(0), b"OK", Some(b"2")),
			(LIST, "0", Some(0), b"OK", Some(b"2")),
			(LIST, "gate", Some(2), b"OK", Some(b"Gate")),
			(LIST, "7", Some(7), b"OK", None),
			(LIST, "Doorstep", None, b"FAIL", None),
			(Known(&[]), "2", Some(2), b"OK", None),
			(Asked, "2", Some(0), b"OK", Some(b"2")),
			(Asked, "Gate", Some(2), b"OK", Some(b"Gate")),
			(Refused, "2", None, b"FAIL", None),
		];
		for (list, preset, moved, reply, status) in rows {
			let fake = match list {
				Known(_) => FakeCameraBuilder::new(),
				Asked => FakeCameraBuilder::new().with_ptz_preset(move || Ok(answer())),
				Refused => {
					FakeCameraBuilder::new().with_ptz_preset(|| Err(CoreError::Other("refused")))
				}
			};
			let (cameras, fake) = test_cameras_with_fake("cam-p", fake.build());
			if let Known(presets) = list {
				let presets = presets.iter().map(|(id, name)| (*id, name.to_string()));
				cameras["cam-p"].set_preset_cache_for_test(presets.collect());
			}
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let cmd = ControlCommand::PtzPreset {
				camera: "cam-p".to_string(),
				preset: preset.to_string(),
			};
			dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;

			let row = format!("{preset}, {list:?}");
			let calls = fake.calls().moveto_ptz_preset.lock().unwrap().clone();
			assert_eq!(calls, Vec::from_iter(moved), "{row}");
			let got = mock.on("bairelay/cam-p/control/ptz/preset");
			assert_eq!(got, [(reply.to_vec(), false)], "{row}");
			let got = mock.on("bairelay/cam-p/status/ptz/preset");
			let want = Vec::from_iter(status.map(|name| (name.to_vec(), true)));
			assert_eq!(got, want, "{row}");
		}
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

	#[tokio::test]
	async fn dispatch_ptz_moves_in_each_direction_then_stops() {
		for (direction, moved) in [
			(PtzDirection::Up, Direction::Up),
			(PtzDirection::Down, Direction::Down),
			(PtzDirection::Left, Direction::Left),
			(PtzDirection::Right, Direction::Right),
		] {
			let fake = FakeCameraBuilder::new().build();
			let (cameras, fake) = test_cameras_with_fake("cam-pd", fake);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let cmd = ControlCommand::Ptz {
				camera: "cam-pd".to_string(),
				direction,
				// The move lasts zero seconds.
				amount: 0.0,
			};
			dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;

			let calls = fake.calls().send_ptz.lock().unwrap().clone();
			assert_eq!(calls, [(moved, 32.0), (Direction::Stop, 32.0)]);
			let reply = mock.on("bairelay/cam-pd/control/ptz");
			assert_eq!(reply, [(b"OK".to_vec(), false)]);
		}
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
		assert_eq!(
			mock.on("bairelay/cam-led/control/led"),
			[(b"OK".to_vec(), false)]
		);
		assert_eq!(
			mock.on("bairelay/cam-led/status/led"),
			[(b"on".to_vec(), true)]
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
			assert_eq!(
				mock.on("bairelay/cam-ir/status/ir"),
				[(mode.as_payload().as_bytes().to_vec(), true)]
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
		assert!(mock.on("bairelay/cam-unk/status/led").is_empty());
		assert!(mock.on("bairelay/cam-unk/status/ir").is_empty());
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
		assert!(mock.on("bairelay/cam-noled/status/led").is_empty());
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
			mock.on("bairelay/cam-ir/status/ir"),
			[(b"auto".to_vec(), true)]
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
			mock.on("bairelay/cam-led/status/led"),
			[(b"off".to_vec(), true)]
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
		assert!(mock.on("bairelay/cam-noir/status/ir").is_empty());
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
		assert!(mock.on("bairelay/cam-x/status/led").is_empty());
		assert!(mock.on("bairelay/cam-x/status/ir").is_empty());
		let cache = cameras["cam-x"].status_cache();
		assert_eq!((cache.led(), cache.ir()), (None, None));
		assert_eq!(
			mock.on("bairelay/cam-x/control/led"),
			[(b"FAIL".to_vec(), false)]
		);
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_siren_fires_on_on_and_lets_the_camera_sleep_on_off() {
		let siren = |state| ControlCommand::Siren {
			camera: "cam-siren".to_string(),
			state,
		};
		let ok = [(b"OK".to_vec(), false)];
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-siren", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(siren(true), &cameras, &mqtt, "bairelay").await;
		assert_eq!(*fake.calls().siren.lock().unwrap(), 1);
		assert_eq!(mock.on("bairelay/cam-siren/control/siren"), ok);

		let asleep = test_cameras("cam-siren");
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		dispatch_control(siren(false), &asleep, &mqtt, "bairelay").await;
		assert_eq!(mock.on("bairelay/cam-siren/control/siren"), ok);
		assert!(asleep["cam-siren"].wake_lock().idle_since().is_none());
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
		let status = mock.on("bairelay/cam-qb/status/battery");
		let [(xml, false)] = status.as_slice() else {
			panic!("one publish, not retained: {status:?}");
		};
		assert!(str::from_utf8(xml).unwrap().contains("42"));
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_query_waits_for_a_waking_camera_and_reports_failure() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use bairelay_neolink_core::bc_protocol::Error;
		use std::sync::atomic::{AtomicUsize, Ordering};
		let jpeg = fake_jpeg(32, 32).to_vec();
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
				let status = mock.on(&format!("bairelay/cam/status/{query}"));
				assert_eq!(status.len(), usize::from(ok), "{query}, {name}");
				let reply = mock.on(&format!("bairelay/cam/query/{query}"));
				let want: &[u8] = if ok { b"OK" } else { b"FAIL" };
				assert_eq!(reply, [(want.to_vec(), false)], "{query}, {name}");
				assert_eq!(
					cameras["cam"].preview_jpeg().is_some(),
					ok && query == "preview",
					"{query}, {name}: the preview poller's picture"
				);
			}
		}
	}

	#[tokio::test]
	async fn dispatch_query_preview_publishes_the_picture() {
		use crate::preview_state::PreviewState;

		let jpeg = fake_jpeg(32, 32);
		let captioned = crate::preview_overlay::render(&jpeg, PreviewState::Connecting);
		assert_ne!(captioned, jpeg);
		for (overlay, state, picture) in [
			(false, PreviewState::Connecting, &jpeg),
			(true, PreviewState::Live, &jpeg),
			(true, PreviewState::Connecting, &captioned),
		] {
			let snapshot = jpeg.to_vec();
			let fake = FakeCameraBuilder::new()
				.with_snapshot(move || Ok(snapshot.clone()))
				.build();
			let mut cfg = minimal_camera_config("cam-qp");
			cfg.pause.preview_overlay = overlay;
			let handle = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
			handle.set_driver_for_test(fake);
			handle.set_preview_state(state);
			let cameras = HashMap::from([("cam-qp".to_string(), handle)]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let cmd = ControlCommand::QueryPreview {
				camera: "cam-qp".to_string(),
			};
			dispatch_control(cmd, &cameras, &mqtt, "bairelay").await;

			let published = mock.on("bairelay/cam-qp/status/preview");
			assert_eq!(
				published,
				preview_rows(picture).await,
				"{overlay} {state:?}"
			);
		}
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
		assert_eq!(mock.on("bairelay/cam-qpir/status/pir").len(), 1);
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
			Some(vec![
				(1u8, "Garden".to_string()),
				(2u8, "Driveway".to_string())
			]),
			"QueryPtzPreset must replace the cache with fresh camera data"
		);
		assert_eq!(
			mock.on("bairelay/cam-qptz/query/ptz/preset"),
			[(b"OK".to_vec(), false)]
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
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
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
		let reply = mock.on("bairelay/cam-st/control/siren");
		assert_eq!(reply, [(b"FAIL".to_vec(), false)]);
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
