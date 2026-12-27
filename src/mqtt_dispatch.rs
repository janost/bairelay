use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use tracing::Instrument;

use bairelay_mqtt::control::{ControlCommand, IrMode, PtzDirection};
use bairelay_mqtt::{SharedMqttClient, StatusPublisher, topics};

use bairelay_neolink_core::bc_protocol::{CameraDriver, Direction, Error as CoreError, LightState};

use crate::camera::CameraHandle;
use crate::camera_tasks::{LedWrite, battery_info_with_retry, publish_after_led_write};
use crate::orchestrator::camera_span;
use crate::preview_state::PreviewState;
use crate::status_cache::{SentPreview, Setting};
use crate::wake_lock::Linger;

/// Per camera.
const QUEUE_LEN: usize = 32;
/// A mains camera gets more than the 10 s of an RTSP client.
const MIN_CONNECT_WAIT: Duration = Duration::from_secs(15);
const WAKEUP_CONNECT_WAIT: Duration = Duration::from_secs(120);
const CMD_TIMEOUT: Duration = Duration::from_secs(30);
/// For reading back what a command wrote.
const REREAD_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const FLOODLIGHT_HOLD_SECS: u16 = 30;
const NOT_CONNECTED: CoreError = CoreError::Other("camera did not connect");
const NOT_CHANGED: CoreError = CoreError::Other("the camera did not make the change");

/// A command as it came in. The reply goes back to its `topic`.
pub struct Request {
	pub camera: String,
	pub topic: String,
	pub cmd: ControlCommand,
	pub arrived: Instant,
}

/// Runs the commands of each camera in the order of their arrival. Dropping it ends the workers.
pub(crate) struct CommandQueues {
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	queues: HashMap<String, mpsc::Sender<Request>>,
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
			let worker = async move {
				while let Some(request) = rx.recv().await {
					dispatch_control(request, &cameras, &mqtt, &prefix).await;
				}
			};
			workers.spawn(worker.instrument(camera_span(name)));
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
	pub(crate) fn dispatch(&self, request: Request) {
		let mqtt = self.mqtt.clone();
		let queue = self.queues.get(&request.camera);
		let Some(queue) = queue.filter(|_| waits_for_its_turn(&request.cmd)) else {
			let (cameras, prefix) = (Arc::clone(&self.cameras), self.topic_prefix.clone());
			let span = camera_span(&request.camera);
			let run = async move {
				dispatch_control(request, &cameras, &mqtt, &prefix).await;
			};
			tokio::spawn(run.instrument(span));
			return;
		};
		if let Err(e) = queue.try_send(request) {
			let error = e.to_string();
			let topic = e.into_inner().topic;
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
			| ControlCommand::QueryBattery
			| ControlCommand::QueryPreview
			| ControlCommand::QueryPir
			| ControlCommand::QueryPtzPreset
	)
}

fn connect_deadline(cam: &CameraHandle, arrived: Instant) -> Instant {
	arrived + MIN_CONNECT_WAIT.max(cam.power().timeouts().wait_connected)
}

pub async fn dispatch_control(
	request: Request,
	cameras: &HashMap<String, Arc<CameraHandle>>,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	let Request {
		camera: camera_name,
		topic: reply_topic,
		cmd,
		arrived,
	} = request;
	let Some(cam) = cameras.get(&camera_name) else {
		tracing::warn!(camera = %camera_name, "Control for unknown camera");
		return;
	};

	if let ControlCommand::Wakeup { minutes } = cmd {
		tracing::info!(camera = %camera_name, minutes, "Wakeup requested");
		let _guard = cam.wake_lock().acquire(Linger::Event);
		cam.try_now();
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
	if let ControlCommand::Talk { path } = &cmd {
		dispatch_talk(cam, path, arrived, mqtt, topic_prefix, &reply_topic).await;
		return;
	}

	// The camera has no command for `off`, so it must not wake a battery camera.
	if let ControlCommand::Siren { state: false } = &cmd {
		reply(&camera_name, &reply_topic, Ok(()), mqtt).await;
		return;
	}

	tracing::debug!(camera = %camera_name, command = %reply_topic, "Dispatching control command");
	let deadline = connect_deadline(cam, arrived);
	// Wakes a sleeping camera and keeps it awake until the dispatch ends.
	let _guard = if cam.state().is_connected() {
		Some(cam.wake_lock().acquire(Linger::Command))
	} else if Instant::now() < deadline {
		tracing::info!(
			camera = %camera_name,
			command = %reply_topic,
			"Camera not connected; waking and waiting before dispatch"
		);
		Some(cam.wake_lock().acquire(Linger::Command))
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
		ControlCommand::Floodlight { state } => {
			let set = bc.set_floodlight_manual(state, FLOODLIGHT_HOLD_SECS);
			let result = timeout_to_result(timeout(CMD_TIMEOUT, set).await);
			// The camera's own message can come before the listener for it has started.
			if result.is_ok() && cam.config().mqtt.enable_floodlight {
				cam.status_cache().set_floodlight(state);
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam.name());
				let _ = publisher.publish_floodlight(state).await;
			}
			result
		}
		ControlCommand::FloodlightTasks { state } => {
			let set = bc.floodlight_tasks_enable(state);
			let result = timeout_to_result(timeout(CMD_TIMEOUT, set).await);
			// A battery camera can be asleep before its next poll.
			if result.is_ok() && cam.config().mqtt.enable_floodlight {
				let reread = bc.is_floodlight_tasks_enabled().await;
				let reported = reread.unwrap_or(state);
				let cache = cam.status_cache();
				let _held = cache.lock_written(Setting::FloodlightTasks).await;
				cache.set_floodlight_tasks(reported);
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam.name());
				let _ = publisher.publish_floodlight_tasks_enabled(reported).await;
				if reported != state {
					return Err(NOT_CHANGED);
				}
			}
			result
		}
		ControlCommand::Led { state } => {
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.led_light_set(state)).await);
			// Publish only for confirmed hardware: for missing hardware the re-read is a placeholder.
			let present = cam
				.capabilities()
				.is_some_and(|c| c.status_led.is_present());
			if result.is_ok() && present {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam.name());
				let cache = cam.status_cache();
				let written = LedWrite::Led(state);
				if !publish_after_led_write(bc, &publisher, &cache, written).await {
					return Err(NOT_CHANGED);
				}
			}
			result
		}
		ControlCommand::Ir { mode } => {
			let ls = match mode {
				IrMode::On => LightState::On,
				IrMode::Off => LightState::Off,
				IrMode::Auto => LightState::Auto,
			};
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.irled_light_set(ls)).await);
			let present = cam.capabilities().is_some_and(|c| c.ir_leds.is_present());
			if result.is_ok() && present {
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam.name());
				let cache = cam.status_cache();
				let written = LedWrite::Ir(mode);
				if !publish_after_led_write(bc, &publisher, &cache, written).await {
					return Err(NOT_CHANGED);
				}
			}
			result
		}
		ControlCommand::Pir { state } => {
			let result = timeout_to_result(timeout(CMD_TIMEOUT, bc.pir_set(state)).await);
			if result.is_ok() {
				// Read back, as a camera may ignore a write and still answer OK, or not answer at all.
				let reread = timeout(REREAD_TIMEOUT, bc.get_pirstate()).await;
				let reread = reread.ok().and_then(Result::ok);
				let reported = reread.map_or(state, |pir| pir.enable == 1);
				let cache = cam.status_cache();
				let _held = cache.lock_written(Setting::Pir).await;
				cache.set_pir(reported);
				let publisher = StatusPublisher::new(mqtt, topic_prefix, cam.name());
				let _ = publisher.publish_pir(reported).await;
				if reported != state {
					return Err(NOT_CHANGED);
				}
			}
			result
		}
		ControlCommand::Reboot => timeout_to_result(timeout(CMD_TIMEOUT, bc.reboot()).await),
		ControlCommand::Ptz { direction, amount } => {
			let dir = match direction {
				PtzDirection::Up => Direction::Up,
				PtzDirection::Down => Direction::Down,
				PtzDirection::Left => Direction::Left,
				PtzDirection::Right => Direction::Right,
			};
			let speed = crate::ptz::DEFAULT_SPEED;
			let result = tokio::select! {
				result = crate::ptz::ptz_move(bc, dir, amount, speed) => result,
				// The process can end before the move does, and then the camera keeps turning.
				_ = cam.cancel_token().cancelled() => {
					let stopped = crate::ptz::ptz_move(bc, Direction::Stop, 0.0, speed).await;
					stopped.and(Err(CoreError::Other("cancelled")))
				}
			};
			// Also after an error: it can come from the stop, when the camera has turned already.
			publish_preset("", cam, mqtt, topic_prefix).await;
			result
		}
		ControlCommand::PtzPreset { preset } => {
			// Without the list a preset named `2` would pass as the id 2.
			if cam.preset_cache().is_none() {
				query_presets(cam, bc, CMD_TIMEOUT).await?;
			}
			let id = cam.preset_id_for_name(&preset);
			let Some(id) = id.or_else(|| preset.parse().ok()) else {
				// A typo or a stale dashboard: the reply must be FAIL, as the camera does not move.
				tracing::warn!(camera = %cam.name(), preset = ?preset, "No PTZ preset has this name");
				return Err(CoreError::Other("unknown PTZ preset"));
			};
			let moved = timeout_to_result(timeout(CMD_TIMEOUT, bc.moveto_ptz_preset(id)).await);
			let name = match moved {
				Ok(()) => cam.preset_name_for_id(id).unwrap_or_default(),
				Err(CoreError::CameraServiceUnavailable { .. }) => return moved,
				// The camera can have moved all the same.
				Err(_) => String::new(),
			};
			publish_preset(&name, cam, mqtt, topic_prefix).await;
			moved
		}
		ControlCommand::PtzAssign { preset_id, name } => {
			timeout_to_result(timeout(CMD_TIMEOUT, bc.set_ptz_preset(preset_id, name)).await)?;
			// Home Assistant refuses a state that is not in the list yet, so the list goes first.
			match query_presets(cam, bc, REREAD_TIMEOUT).await {
				Ok(()) => {
					let name = cam.preset_name_for_id(preset_id).unwrap_or_default();
					publish_preset(&name, cam, mqtt, topic_prefix).await;
				}
				Err(e) => {
					tracing::warn!(camera = %cam.name(), error = %e, "The preset is saved, but the camera did not send its new list");
				}
			}
			Ok(())
		}
		ControlCommand::Zoom { level } => crate::ptz::zoom(bc, level).await,
		ControlCommand::Siren { .. } => timeout_to_result(timeout(CMD_TIMEOUT, bc.siren()).await),
		ControlCommand::Wakeup { .. } | ControlCommand::Talk { .. } => {
			// `dispatch_control` answers both.
			unreachable!()
		}
		// Query replies are XML and not retained, as in neolink.
		ControlCommand::QueryBattery => query_battery(cam, bc, mqtt, topic_prefix).await,
		ControlCommand::QueryPreview => query_preview(cam, bc, mqtt, topic_prefix).await,
		ControlCommand::QueryPir => {
			let pir = timeout_to_result(timeout(CMD_TIMEOUT, bc.get_pirstate()).await)?;
			let topic = topics::status_pir(topic_prefix, cam.name());
			if let Ok(xml) = serialize_xml(&pir) {
				let _ = mqtt.publish(&topic, xml.as_bytes()).await;
			}
			Ok(())
		}
		ControlCommand::QueryPtzPreset => query_presets(cam, bc, CMD_TIMEOUT).await,
	}
}

/// The preset that the camera is at, empty when it is at none with a name.
async fn publish_preset(
	name: &str,
	cam: &CameraHandle,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	cam.status_cache().set_ptz_preset(name);
	let publisher = StatusPublisher::new(mqtt, topic_prefix, cam.name());
	let _ = publisher.publish_ptz_preset(name).await;
}

async fn query_presets(
	cam: &CameraHandle,
	bc: &dyn CameraDriver,
	limit: Duration,
) -> Result<(), CoreError> {
	let answer = timeout_to_result(timeout(limit, bc.get_ptz_preset()).await)?;
	let cache = cam.status_cache();
	let _held = cache.lock_written(Setting::Presets).await;
	cam.store_presets(answer).await;
	Ok(())
}

async fn query_battery(
	cam: &CameraHandle,
	bc: &dyn CameraDriver,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) -> Result<(), CoreError> {
	let info = timeout_to_result(timeout(CMD_TIMEOUT, battery_info_with_retry(bc)).await)?;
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
	let snapshot = timeout_to_result(timeout(CMD_TIMEOUT, bc.get_snapshot()).await)?;
	let jpeg = bytes::Bytes::from(snapshot);
	// Otherwise the preview poller publishes its older picture over this one.
	cam.set_preview_jpeg(jpeg.clone());

	let cache = cam.status_cache();
	let mut sent = cache.lock_preview().await;
	StatusPublisher::new(mqtt, topic_prefix, cam.name())
		.publish_preview(&jpeg)
		.await
		.map_err(|e| {
			tracing::warn!(camera = %cam.name(), error = %e, "QueryPreview publish failed");
			CoreError::Other("preview publish failed")
		})?;
	*sent = Some(SentPreview {
		jpeg: jpeg.clone(),
		state: PreviewState::Live,
		payload: jpeg,
	});
	Ok(())
}

/// Errors on `status/talk` carry only [`crate::talk::TalkError::code`], never the path or OS text.
async fn dispatch_talk(
	cam: &CameraHandle,
	path: &str,
	arrived: Instant,
	mqtt: &SharedMqttClient,
	prefix: &str,
	reply_topic: &str,
) {
	let status_topic = topics::status_talk(prefix, cam.name());
	let result = run_talk(cam, path, arrived, mqtt, &status_topic).await;
	let (status, reply) = match &result {
		Ok(()) => ("done".to_string(), "OK"),
		Err(e) => {
			tracing::warn!(camera = %cam.name(), code = e.code(), error = %e, "talk failed");
			(format!("error: {}", e.code()), "FAIL")
		}
	};
	let _ = mqtt.publish(&status_topic, status.as_bytes()).await;
	let _ = mqtt.publish(reply_topic, reply.as_bytes()).await;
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
	let _guard = cam.wake_lock().acquire(Linger::Command);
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

	/// A command that arrives now.
	fn request(topic: &str, payload: &str) -> Request {
		let parsed = bairelay_mqtt::parse_control_message("bairelay", topic, payload.as_bytes());
		let (camera, cmd) = parsed.unwrap().unwrap();
		Request {
			camera: camera.to_string(),
			topic: topic.to_string(),
			cmd,
			arrived: Instant::now(),
		}
	}

	async fn send(
		topic: &str,
		payload: &str,
		cameras: &HashMap<String, Arc<CameraHandle>>,
		mqtt: &SharedMqttClient,
	) {
		dispatch_control(request(topic, payload), cameras, mqtt, "bairelay").await;
	}

	/// Whether the answer to a question of `asked` is too old for the command.
	async fn is_dropped(cam: &CameraHandle, what: Setting, asked: Instant) -> bool {
		cam.status_cache().lock_read(what, asked).await.is_none()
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
		send(
			"bairelay/cam-missing/control/floodlight",
			"on",
			&cameras,
			&mqtt,
		)
		.await;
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
			// Seconds until the reply and requests to the camera, for the query and the talk.
			[(u64, usize); 2],
		);
		let rows: [Row; 5] = [
			(
				"battery, asleep",
				Some(Battery),
				None,
				|| Ok(()),
				b"FAIL",
				[(30, 0); 2],
			),
			(
				"battery, waking",
				Some(Battery),
				Some(20),
				waking,
				b"FAIL",
				[(32, 7), (20, 1)],
			),
			(
				"mains, connected",
				Some(Mains),
				Some(0),
				|| Ok(()),
				b"OK",
				[(0, 1); 2],
			),
			(
				"mains, link dropped",
				Some(Mains),
				None,
				|| Ok(()),
				b"FAIL",
				[(15, 0); 2],
			),
			(
				"power unknown",
				None,
				Some(29),
				|| Ok(()),
				b"OK",
				[(29, 1); 2],
			),
		];
		for (name, power, connects_after, answer, reply, ends) in rows {
			for (talk, (secs, asked_for)) in [false, true].into_iter().zip(ends) {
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
				let (topic, payload) = if talk {
					("bairelay/cam/control/talk", wav.to_str().unwrap())
				} else {
					("bairelay/cam/query/pir", "")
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
				tokio::join!(send(topic, payload, &cameras, &mqtt), connect);
				let row = format!("{name}, talk {talk}");
				assert_eq!(start.elapsed().as_secs(), secs, "{row}");
				assert_eq!(mock.on(topic), [(reply.to_vec(), false)], "{row}");
				assert_eq!(asked.load(Ordering::Relaxed), asked_for, "{row}");
				let sleeps = Instant::now() + Duration::from_secs(15);
				assert_eq!(cam.wake_lock().idle_deadline(), Some(sleeps), "{row}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_command_whose_time_ran_out_does_not_wake_the_camera() {
		let cameras = test_cameras("cam");
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let request = request("bairelay/cam/control/pir", "on");
		tokio::time::sleep(Duration::from_secs(30)).await;
		dispatch_control(request, &cameras, &mqtt, "bairelay").await;
		let fail = [(b"FAIL".to_vec(), false)];
		assert_eq!(mock.on("bairelay/cam/control/pir"), fail);
		assert!(cameras["cam"].wake_lock().idle_deadline().is_none());
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_wakeup_is_answered_and_holds_for_its_minutes_from_the_connect() {
		for (connects_after, reply, awake_until) in [(Some(100), "OK", 160), (None, "FAIL", 120)] {
			let cameras = test_cameras("cam-wake");
			let cam = Arc::clone(&cameras["cam-wake"]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let start = Instant::now();
			let topic = "bairelay/cam-wake/control/wakeup";
			tokio::spawn(async move { send(topic, "1", &cameras, &mqtt).await });
			if let Some(secs) = connects_after {
				tokio::time::sleep(Duration::from_secs(secs)).await;
				cam.set_driver_for_test(FakeCameraBuilder::new().build());
			}
			let end = start + Duration::from_secs(awake_until);
			tokio::time::sleep_until(end - Duration::from_secs(1)).await;
			assert_eq!(cam.wake_lock().count(), 1, "{reply}");
			tokio::time::sleep_until(end + Duration::from_secs(1)).await;
			let sleeps = end + Duration::from_secs(5);
			assert_eq!(cam.wake_lock().idle_deadline(), Some(sleeps), "{reply}");
			assert_eq!(mock.on(topic), [(reply.as_bytes().to_vec(), false)]);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_failed_query_replies_fail_and_changes_nothing() {
		let refused = || CoreError::Other("refused");
		let fake = FakeCameraBuilder::new;
		for (query, fake) in [
			("battery", fake().with_battery_info_pending()),
			("preview", fake().with_snapshot_pending()),
			("preview", fake().with_snapshot(move || Err(refused()))),
			("pir", fake().with_pirstate_pending()),
			("pir", fake().with_pirstate(move || Err(refused()))),
			("ptz/preset", fake().with_ptz_preset_pending()),
			("ptz/preset", fake().with_ptz_preset(move || Err(refused()))),
		] {
			let (cameras, _fake) = test_cameras_with_fake("cam", fake.build());
			let presets = vec![(7, "Front".to_string())];
			cameras["cam"].set_preset_cache_for_test(presets.clone());
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let topic = format!("bairelay/cam/query/{query}");
			send(&topic, "", &cameras, &mqtt).await;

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
		send(
			&format!("bairelay/{cam}/control/talk"),
			path,
			cameras,
			&mqtt,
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
		assert!(cameras["cam-talk"].wake_lock().idle_deadline().is_some());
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
		assert!(
			cameras["cam-talk-dir"]
				.wake_lock()
				.idle_deadline()
				.is_none()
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
			mock.on("bairelay/cam-talk-busy/status/talk"),
			[(b"error: busy".to_vec(), false)]
		);
		assert!(
			cameras["cam-talk-busy"]
				.wake_lock()
				.idle_deadline()
				.is_none()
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
			mock.on("bairelay/cam-talk-off/status/talk"),
			[(b"error: disabled".to_vec(), false)]
		);
		assert_eq!(
			mock.on("bairelay/cam-talk-off/control/talk"),
			[(b"FAIL".to_vec(), false)]
		);
		assert!(
			cameras["cam-talk-off"]
				.wake_lock()
				.idle_deadline()
				.is_none()
		);
	}

	#[tokio::test]
	async fn dispatch_makes_the_one_camera_call_and_replies_ok() {
		use bairelay_neolink_core::bc_protocol::FakeCalls;
		fn sent<T: std::fmt::Debug>(calls: &std::sync::Mutex<T>) -> String {
			format!("{:?}", calls.lock().unwrap())
		}
		type Sent = fn(&FakeCalls) -> String;
		let rows: [(&str, &str, Sent, &str); 3] = [
			("reboot", "", |c| sent(&c.reboot), "1"),
			(
				"floodlight_tasks",
				"on",
				|c| sent(&c.floodlight_tasks_enable),
				"[true]",
			),
			("zoom", "0.5", |c| sent(&c.zoom_to), "[500]"),
		];
		for (command, payload, calls, want) in rows {
			let topic = format!("bairelay/cam/control/{command}");
			let (cameras, fake) = test_cameras_with_fake("cam", FakeCameraBuilder::new().build());
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			send(&topic, payload, &cameras, &mqtt).await;
			assert_eq!(calls(fake.calls()), want, "{topic}");
			assert_eq!(mock.published(), [(topic, b"OK".to_vec(), false)]);
		}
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
			let payload = if state { "on" } else { "off" };
			send(
				"bairelay/cam-fl/control/floodlight",
				payload,
				&cameras,
				&mqtt,
			)
			.await;

			let calls = fake.calls().set_floodlight_manual.lock().unwrap().clone();
			assert_eq!(calls, [(state, 30)]);
			let want: Vec<_> = published.map(|p| (p.to_vec(), true)).into_iter().collect();
			assert_eq!(mock.on("bairelay/cam-fl/status/floodlight"), want);
			assert_eq!(cam.status_cache().floodlight(), enabled.then_some(state));
		}
	}

	#[tokio::test]
	async fn dispatch_floodlight_tasks_publishes_what_the_camera_reports() {
		type Answer = fn() -> Result<bool, CoreError>;
		let refused: Answer = || Err(CoreError::Other("refused"));
		let rows: [(&str, bool, Answer, Option<&str>, &str); 4] = [
			("switched off", true, || Ok(false), Some("off"), "OK"),
			("ignored", true, || Ok(true), Some("on"), "FAIL"),
			("read refused", true, refused, Some("off"), "OK"),
			("not enabled", false, || panic!("no read"), None, "OK"),
		];
		for (row, enabled, answer, published, reply) in rows {
			let mut cfg = minimal_camera_config("cam");
			cfg.mqtt.enable_floodlight = enabled;
			let cam = Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None));
			let fake = FakeCameraBuilder::new().with_is_floodlight_tasks_enabled(answer);
			cam.set_driver_for_test(fake.build());
			let cameras = HashMap::from([("cam".to_string(), Arc::clone(&cam))]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let topic = "bairelay/cam/control/floodlight_tasks";
			let asked = Instant::now();
			send(topic, "off", &cameras, &mqtt).await;

			let got = mock.on("bairelay/cam/status/floodlight_tasks");
			let want = published.map(|state| (state.as_bytes().to_vec(), true));
			assert_eq!(got, Vec::from_iter(want), "{row}");
			let cached = cam.status_cache().floodlight_tasks();
			assert_eq!(cached, published.map(|state| state == "on"), "{row}");
			let older = is_dropped(&cam, Setting::FloodlightTasks, asked).await;
			assert_eq!(older, enabled, "{row}");
			let got = mock.on(topic);
			assert_eq!(got, [(reply.as_bytes().to_vec(), false)], "{row}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_pir_publishes_what_the_camera_reports() {
		use bairelay_neolink_core::bc::xml::RfAlarmCfg;
		let fake = FakeCameraBuilder::new;
		let reports = |enable| {
			fake().with_pirstate(move || {
				Ok(RfAlarmCfg {
					enable,
					..Default::default()
				})
			})
		};
		let refuses = fake().with_pirstate(|| Err(CoreError::Other("refused")));
		for (row, state, fake, published, reply) in [
			("switched on", true, reports(1), "on", "OK"),
			("switched off", false, reports(0), "off", "OK"),
			("ignored", true, reports(0), "off", "FAIL"),
			("read refused", true, refuses, "on", "OK"),
			(
				"read hangs",
				false,
				fake().with_pirstate_pending(),
				"off",
				"OK",
			),
		] {
			let (cameras, fake) = test_cameras_with_fake("cam", fake.build());
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let payload = if state { "on" } else { "off" };
			let asked = Instant::now();
			send("bairelay/cam/control/pir", payload, &cameras, &mqtt).await;

			assert_eq!(*fake.calls().pir_set.lock().unwrap(), [state], "{row}");
			let got = mock.on("bairelay/cam/status/pir");
			assert_eq!(got, [(published.as_bytes().to_vec(), true)], "{row}");
			let got = cameras["cam"].status_cache().pir();
			assert_eq!(got, Some(published == "on"), "{row}");
			assert!(is_dropped(&cameras["cam"], Setting::Pir, asked).await);
			let got = mock.on("bairelay/cam/control/pir");
			assert_eq!(got, [(reply.as_bytes().to_vec(), false)], "{row}");
		}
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
		type Move = fn() -> Result<(), CoreError>;
		const TAKEN: Move = || Ok(());
		const REFUSED: Move = || Err(CoreError::CameraServiceUnavailable { id: 19, code: 400 });
		const NO_ANSWER: Move = || Err(CoreError::DroppedConnection);
		type Row = (
			List,
			&'static str,
			Move,
			Option<u8>,
			&'static [u8],
			Option<&'static [u8]>,
		);
		let rows: [Row; 11] = [
			(LIST, "2", TAKEN, Some(0), b"OK", Some(b"2")),
			(LIST, "0", TAKEN, Some(0), b"OK", Some(b"2")),
			(LIST, "gate", TAKEN, Some(2), b"OK", Some(b"Gate")),
			(LIST, "7", TAKEN, Some(7), b"OK", Some(b"")),
			(LIST, "7", REFUSED, Some(7), b"FAIL", None),
			(LIST, "Gate", NO_ANSWER, Some(2), b"FAIL", Some(b"")),
			(LIST, "Doorstep", TAKEN, None, b"FAIL", None),
			(Known(&[]), "2", TAKEN, Some(2), b"OK", Some(b"")),
			(Asked, "2", TAKEN, Some(0), b"OK", Some(b"2")),
			(Asked, "Gate", TAKEN, Some(2), b"OK", Some(b"Gate")),
			(Refused, "2", TAKEN, None, b"FAIL", None),
		];
		for (list, preset, answer_to_move, moved, reply, status) in rows {
			let fake = FakeCameraBuilder::new().with_moveto_ptz_preset(answer_to_move);
			let fake = match list {
				Known(_) => fake,
				Asked => fake.with_ptz_preset(move || Ok(answer())),
				Refused => fake.with_ptz_preset(|| Err(CoreError::Other("refused"))),
			};
			let (cameras, fake) = test_cameras_with_fake("cam-p", fake.build());
			if let Known(presets) = list {
				let presets = presets.iter().map(|(id, name)| (*id, name.to_string()));
				cameras["cam-p"].set_preset_cache_for_test(presets.collect());
			}
			cameras["cam-p"].status_cache().set_ptz_preset("before");
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			send("bairelay/cam-p/control/ptz/preset", preset, &cameras, &mqtt).await;

			let row = format!("{preset}, {list:?}");
			let calls = fake.calls().moveto_ptz_preset.lock().unwrap().clone();
			assert_eq!(calls, Vec::from_iter(moved), "{row}");
			let got = mock.on("bairelay/cam-p/control/ptz/preset");
			assert_eq!(got, [(reply.to_vec(), false)], "{row}");
			let got = mock.on("bairelay/cam-p/status/ptz/preset");
			let want = Vec::from_iter(status.map(|name| (name.to_vec(), true)));
			assert_eq!(got, want, "{row}");
			let cached = cameras["cam-p"].status_cache().ptz_preset();
			let want = status.unwrap_or(b"before");
			assert_eq!(cached.as_deref().map(str::as_bytes), Some(want), "{row}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn dispatch_ptz_moves_in_each_direction_then_stops() {
		for (payload, moved, hangs) in [
			("up 64", Direction::Up, false),
			("down 64", Direction::Down, false),
			("left 64", Direction::Left, false),
			("right 64", Direction::Right, false),
			("right 64", Direction::Right, true),
		] {
			let (fake, secs, reply) = if hangs {
				(FakeCameraBuilder::new().with_send_ptz_pending(), 60, "FAIL")
			} else {
				(FakeCameraBuilder::new(), 2, "OK")
			};
			let (cameras, fake) = test_cameras_with_fake("cam-pd", fake.build());
			let cache = cameras["cam-pd"].status_cache();
			cache.set_ptz_preset("Home");
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let start = tokio::time::Instant::now();
			send("bairelay/cam-pd/control/ptz", payload, &cameras, &mqtt).await;
			assert_eq!(start.elapsed(), Duration::from_secs(secs));

			let calls = fake.calls().send_ptz.lock().unwrap().clone();
			assert_eq!(calls, [(moved, 32.0), (Direction::Stop, 32.0)]);
			let got = mock.on("bairelay/cam-pd/control/ptz");
			assert_eq!(got, [(reply.as_bytes().to_vec(), false)]);
			let left = mock.on("bairelay/cam-pd/status/ptz/preset");
			assert_eq!(left, [(Vec::new(), true)], "{payload}, hangs: {hangs}");
			assert_eq!(cache.ptz_preset().as_deref(), Some(""));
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

		let asked = Instant::now();
		send("bairelay/cam-led/control/led", "on", &cameras, &mqtt).await;
		assert!(is_dropped(&cameras["cam-led"], Setting::Led, asked).await);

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
			let payload = mode.as_payload();
			let asked = Instant::now();
			send("bairelay/cam-ir/control/ir", payload, &cameras, &mqtt).await;
			assert!(is_dropped(&cameras["cam-ir"], Setting::Ir, asked).await);
			let calls = fake.calls().irled_light_set.lock().unwrap().clone();
			assert_eq!(calls.len(), 1, "one irled_light_set call per dispatch");
			assert_eq!(calls[0], expected);
			assert_eq!(
				mock.on("bairelay/cam-ir/status/ir"),
				[(payload.as_bytes().to_vec(), true)]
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
	async fn dispatch_led_and_ir_without_that_light_publish_no_state() {
		use Presence::{Absent, Present, Unknown};
		for (command, status_led, ir_leds) in [
			("led", Unknown, Unknown),
			("ir", Unknown, Unknown),
			("led", Absent, Present),
			("ir", Present, Absent),
		] {
			let row = format!("{command} {status_led:?} {ir_leds:?}");
			let topic = format!("bairelay/cam/control/{command}");
			let fake = FakeCameraBuilder::new()
				.with_ledstate(|| Ok(led_state("close", "open")))
				.build();
			let (cameras, fake) = test_cameras_with_fake("cam", fake);
			cameras["cam"].set_capabilities_for_test(crate::capabilities::CameraCapabilities {
				status_led,
				ir_leds,
				..Default::default()
			});
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			send(&topic, "off", &cameras, &mqtt).await;
			let calls = fake.calls();
			let writes = calls.led_light_set.lock().unwrap().len()
				+ calls.irled_light_set.lock().unwrap().len();
			assert_eq!(writes, 1, "{row}");
			assert_eq!(mock.published(), [(topic, b"OK".to_vec(), false)], "{row}");
			let cache = cameras["cam"].status_cache();
			assert_eq!((cache.led(), cache.ir()), (None, None), "{row}");
		}
	}

	#[tokio::test]
	async fn a_led_or_ir_write_that_the_camera_ignores_fails() {
		for (light, reported, cached) in [
			("led", "off", (Some(false), None)),
			("ir", "auto", (None, Some(IrMode::Auto))),
		] {
			let fake = FakeCameraBuilder::new()
				.with_ledstate(|| Ok(led_state("auto", "close")))
				.build();
			let (cameras, _fake) = test_cameras_with_fake("cam", fake);
			with_led_hardware(&cameras["cam"]);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let topic = format!("bairelay/cam/control/{light}");
			send(&topic, "on", &cameras, &mqtt).await;
			let got = mock.on(&format!("bairelay/cam/status/{light}"));
			assert_eq!(got, [(reported.as_bytes().to_vec(), true)]);
			let cache = cameras["cam"].status_cache();
			assert_eq!((cache.led(), cache.ir()), cached);
			assert_eq!(mock.on(&topic), [(b"FAIL".to_vec(), false)]);
		}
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
		send("bairelay/cam-led/control/led", "off", &cameras, &mqtt).await;
		assert_eq!(
			mock.on("bairelay/cam-led/status/led"),
			[(b"off".to_vec(), true)]
		);
		assert_eq!(cameras["cam-led"].status_cache().led(), Some(false));
	}

	#[tokio::test]
	async fn dispatch_failed_led_and_ir_writes_publish_nothing() {
		let fake = FakeCameraBuilder::new().with_led_writes_failing().build();
		let (cameras, _fake) = test_cameras_with_fake("cam-x", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		send("bairelay/cam-x/control/led", "on", &cameras, &mqtt).await;
		send("bairelay/cam-x/control/ir", "off", &cameras, &mqtt).await;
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
		let siren = "bairelay/cam-siren/control/siren";
		let ok = [(b"OK".to_vec(), false)];
		let fake = FakeCameraBuilder::new().build();
		let (cameras, fake) = test_cameras_with_fake("cam-siren", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		send(siren, "on", &cameras, &mqtt).await;
		assert_eq!(*fake.calls().siren.lock().unwrap(), 1);
		assert_eq!(mock.on(siren), ok);

		let asleep = test_cameras("cam-siren");
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		send(siren, "off", &asleep, &mqtt).await;
		assert_eq!(mock.on(siren), ok);
		assert!(asleep["cam-siren"].wake_lock().idle_deadline().is_none());
	}

	#[tokio::test]
	async fn dispatch_query_battery_and_pir_publish_xml() {
		use bairelay_neolink_core::bc::xml::{BatteryInfo, RfAlarmCfg};
		for (query, says) in [
			("battery", "<batteryPercent>42</batteryPercent>"),
			("pir", "<enable>1</enable>"),
		] {
			let fake = FakeCameraBuilder::new()
				.with_battery_info(|| {
					Ok(BatteryInfo {
						battery_percent: 42,
						..Default::default()
					})
				})
				.with_pirstate(|| {
					Ok(RfAlarmCfg {
						enable: 1,
						..Default::default()
					})
				})
				.build();
			let (cameras, _fake) = test_cameras_with_fake("cam", fake);
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			send(&format!("bairelay/cam/query/{query}"), "", &cameras, &mqtt).await;
			let status = mock.on(&format!("bairelay/cam/status/{query}"));
			let [(xml, false)] = status.as_slice() else {
				panic!("one publish, not retained: {status:?}");
			};
			let xml = str::from_utf8(xml).unwrap();
			assert!(xml.contains(says), "{xml}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn query_battery_waits_for_a_waking_camera_and_reports_failure() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use std::sync::atomic::{AtomicUsize, Ordering};
		type Row = (&'static str, usize, fn() -> CoreError, usize, bool);
		let waking = || CoreError::CameraServiceUnavailable { id: 253, code: 400 };
		let dropped = || CoreError::DroppedConnection;
		let rows: [Row; 4] = [
			("ready", 0, waking, 1, true),
			("still waking", 1, waking, 2, true),
			("never ready", usize::MAX, waking, 7, false),
			("link dropped", usize::MAX, dropped, 1, false),
		];
		for (name, failures, error, asked, ok) in rows {
			let calls = StdArc::new(AtomicUsize::new(0));
			let count = StdArc::clone(&calls);
			let fake = FakeCameraBuilder::new().with_battery_info(move || {
				if count.fetch_add(1, Ordering::Relaxed) < failures {
					return Err(error());
				}
				Ok(BatteryInfo::default())
			});
			let (cameras, _fake) = test_cameras_with_fake("cam", fake.build());
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			send("bairelay/cam/query/battery", "", &cameras, &mqtt).await;

			assert_eq!(calls.load(Ordering::Relaxed), asked, "{name}");
			let status = mock.on("bairelay/cam/status/battery");
			assert_eq!(status.len(), usize::from(ok), "{name}");
			let want: &[u8] = if ok { b"OK" } else { b"FAIL" };
			let reply = mock.on("bairelay/cam/query/battery");
			assert_eq!(reply, [(want.to_vec(), false)], "{name}");
		}
	}

	#[tokio::test]
	async fn dispatch_query_preview_publishes_the_picture_without_a_caption() {
		let jpeg = fake_jpeg(32, 32);
		let snapshot = jpeg.to_vec();
		let fake = FakeCameraBuilder::new()
			.with_snapshot(move || Ok(snapshot.clone()))
			.build();
		let (cameras, _fake) = test_cameras_with_fake("cam", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		send("bairelay/cam/query/preview", "", &cameras, &mqtt).await;

		let ok = [(b"OK".to_vec(), false)];
		assert_eq!(mock.on("bairelay/cam/query/preview"), ok);
		// Otherwise the preview poller publishes its older picture over this one.
		assert_eq!(cameras["cam"].preview_jpeg().as_ref(), Some(&jpeg));
		let published = mock.on("bairelay/cam/status/preview");
		assert_eq!(published, preview_rows(&jpeg).await);
		let cache = cameras["cam"].status_cache();
		let sent = cache.lock_preview().await;
		assert_eq!(sent.as_ref().map(|sent| &sent.payload), Some(&jpeg));
	}

	#[tokio::test(start_paused = true)]
	async fn a_query_and_a_saved_preset_read_the_list_again() {
		use bairelay_neolink_core::bc::xml::{Preset, PresetList, PtzPreset};
		let list = |presets: &[(u8, &str)]| {
			let presets = presets.iter().map(|(id, name)| (*id, name.to_string()));
			presets.collect::<Vec<_>>()
		};
		let old = list(&[(99, "stale")]);
		let new = list(&[(1, "Garden"), (2, "Driveway")]);
		let assign = ("control/ptz/assign", "2 Driveway");
		for ((command, payload), answers, saved, status) in [
			(("query/ptz/preset", ""), true, None, None),
			(assign, true, Some((2, "Driveway")), Some("Driveway")),
			(assign, false, Some((2, "Driveway")), None),
		] {
			let answer = new.clone();
			let mut fake = FakeCameraBuilder::new().with_ptz_preset(move || {
				let preset = |(id, name): &(u8, String)| Preset {
					id: *id,
					name: Some(name.clone()),
					..Default::default()
				};
				Ok(PtzPreset {
					preset_list: PresetList {
						preset: answer.iter().map(preset).collect(),
					},
					..Default::default()
				})
			});
			if !answers {
				fake = fake.with_ptz_preset_pending();
			}
			let (cameras, fake) = test_cameras_with_fake("cam", fake.build());
			let cam = &cameras["cam"];
			cam.set_preset_cache_for_test(old.clone());
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let topic = format!("bairelay/cam/{command}");
			let start = tokio::time::Instant::now();
			send(&topic, payload, &cameras, &mqtt).await;

			let row = format!("{command}, answers: {answers}");
			let secs = if answers { 0 } else { 10 };
			assert_eq!(start.elapsed(), Duration::from_secs(secs), "{row}");
			let calls = fake.calls().set_ptz_preset.lock().unwrap().clone();
			assert_eq!(calls, list(saved.as_slice()), "{row}");
			let want = if answers { &new } else { &old };
			assert_eq!(cam.preset_cache().as_ref(), Some(want), "{row}");
			let older = is_dropped(cam, Setting::Presets, start).await;
			assert_eq!(older, answers, "{row}");
			let got = mock.on("bairelay/cam/status/ptz/preset");
			let want = Vec::from_iter(status.map(|name| (name.as_bytes().to_vec(), true)));
			assert_eq!(got, want, "{row}");
			assert_eq!(mock.on(&topic), [(b"OK".to_vec(), false)], "{row}");
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn dispatch_siren_timeout_path() {
		let fake = FakeCameraBuilder::new().with_siren_pending().build();
		let (cameras, fake) = test_cameras_with_fake("cam-st", fake);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let dispatch = send("bairelay/cam-st/control/siren", "on", &cameras, &mqtt);
		let (_, _) = tokio::join!(dispatch, async {
			tokio::time::advance(Duration::from_secs(31)).await;
		});
		assert_eq!(*fake.calls().siren.lock().unwrap(), 1);
		let reply = mock.on("bairelay/cam-st/control/siren");
		assert_eq!(reply, [(b"FAIL".to_vec(), false)]);
	}
}
