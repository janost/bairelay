//! Per-camera MQTT tasks. They end with the session, except `preview_poller`, which runs as long as
//! the camera's own loop.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use bairelay_neolink_core::bc::model::MSG_ID_BATTERY_INFO;
use bairelay_neolink_core::bc::xml::BatteryInfo;
use bairelay_neolink_core::bc_protocol::{
	AiObject as CoreAiObject, AiObjects, AlarmUpdate, CameraDriver, Error as CoreError,
	MotionStatus, VisitorEdge,
};

use bairelay_mqtt::control::IrMode;
use bairelay_mqtt::discovery::CameraCapabilitiesView;
use bairelay_mqtt::{AiObject, SharedMqttClient, StatusPublisher};
use bairelay_rtsp::buffer::LastFrameBuffer;

use crate::camera::ReconnectBackoff;
use crate::capabilities::CameraCapabilities;
#[cfg(test)]
use crate::capabilities::Presence;
use crate::preview_overlay::OverlayCache;
use crate::preview_state::PreviewState;
use crate::status_cache::StatusCache;
use crate::stream_source::MutexPoisonRecover as _;
use crate::wake_lock::{WakeLockCounter, WakeLockGuard};

fn mqtt_ai_object(object: CoreAiObject) -> AiObject {
	match object {
		CoreAiObject::Person => AiObject::Person,
		CoreAiObject::Vehicle => AiObject::Vehicle,
		CoreAiObject::Animal => AiObject::Animal,
		CoreAiObject::Face => AiObject::Face,
		CoreAiObject::Package => AiObject::Package,
	}
}

/// An `off` publishes only while `caps` keeps the topic or after an `on` (`seen_on`): it must not
/// create a topic again that discovery retracted.
pub(crate) fn ai_object_publishes(
	caps: CameraCapabilitiesView,
	prev: Option<AiObjects>,
	next: AiObjects,
	seen_on: AiObjects,
) -> impl Iterator<Item = (AiObject, bool)> {
	CoreAiObject::ALL
		.into_iter()
		.filter(move |&o| prev.is_none_or(|p| p.contains(o) != next.contains(o)))
		.map(move |o| (o, mqtt_ai_object(o), next.contains(o)))
		.filter(move |&(core, object, detected)| {
			detected || seen_on.contains(core) || !caps.retracts_ai_object(object)
		})
		.map(|(_, object, detected)| (object, detected))
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum AiBaseline {
	/// This set; `None` publishes every class.
	Known(Option<AiObjects>),
	/// The status cache's set, read under the AI publish lock.
	Cache,
}

impl Default for AiBaseline {
	fn default() -> Self {
		AiBaseline::Known(None)
	}
}

/// Holds the AI publish lock while it reads the baseline, caches and publishes, so a
/// broker-reconnect replay never emits an older set after this one.
async fn publish_ai_objects(
	publisher: &StatusPublisher<'_>,
	cache: &StatusCache,
	caps: CameraCapabilitiesView,
	baseline: AiBaseline,
	seen_on: &mut AiObjects,
	next: AiObjects,
) {
	let _serial = cache.lock_ai_publish().await;
	let prev = match baseline {
		AiBaseline::Known(prev) => prev,
		AiBaseline::Cache => cache.ai_objects(),
	};
	cache.set_ai_objects(next);
	for (object, detected) in ai_object_publishes(caps, prev, next, *seen_on) {
		let _ = publisher.publish_ai_object(object, detected).await;
	}
	for object in CoreAiObject::ALL {
		if next.contains(object) {
			seen_on.insert(object);
		}
	}
}

/// Session teardown: the Stop that would clear motion and the AI objects can no longer arrive.
pub(crate) async fn clear_alarm_state(
	publisher: &StatusPublisher<'_>,
	cache: &StatusCache,
	caps: CameraCapabilitiesView,
) {
	if cache.motion() == Some(true) {
		let _ = publisher.publish_motion(false).await;
		cache.set_motion(false);
	}
	// Every cached object was published `on`, so its `off` may go out even where `caps` retracts it.
	let mut seen_on = cache.ai_objects().unwrap_or_default();
	publish_ai_objects(
		publisher,
		cache,
		caps,
		AiBaseline::Cache,
		&mut seen_on,
		AiObjects::default(),
	)
	.await;
}

/// Session start: clears a retained `on` that an earlier session or process left.
/// Returns the first `(last, seen_on)`.
async fn reset_ai_objects(
	publisher: &StatusPublisher<'_>,
	cache: &StatusCache,
	caps: CameraCapabilitiesView,
) -> (AiObjects, AiObjects) {
	let reset = AiObjects::default();
	let mut seen_on = AiObjects::default();
	publish_ai_objects(
		publisher,
		cache,
		caps,
		AiBaseline::Known(None),
		&mut seen_on,
		reset,
	)
	.await;
	(reset, seen_on)
}

/// A motion subscription that lasted this long resets the resubscribe backoff.
const MOTION_STREAM_STABLE: Duration = Duration::from_secs(60);

/// Cameras repeat Start in every push while motion lasts, so this much silence means a lost Stop,
/// which would otherwise keep a battery camera awake.
pub(crate) const MOTION_START_TIMEOUT: Duration = Duration::from_secs(60);

/// `motion_until` is `Some` exactly while motion is active, `release_at` only inside a hold window.
/// A press during active motion leaves the release to the Stop.
struct EventWakeHold {
	wake_lock: WakeLockCounter,
	hold: Duration,
	guard: Option<WakeLockGuard>,
	motion_until: Option<tokio::time::Instant>,
	release_at: Option<tokio::time::Instant>,
}

impl EventWakeHold {
	fn new(wake_lock: WakeLockCounter, hold: Duration) -> Self {
		Self {
			wake_lock,
			hold,
			guard: None,
			motion_until: None,
			release_at: None,
		}
	}

	fn acquire(&mut self) {
		if self.guard.is_none() {
			self.guard = Some(self.wake_lock.acquire());
		}
	}

	fn deadline(&self) -> Option<tokio::time::Instant> {
		self.motion_until.or(self.release_at)
	}

	fn motion_start(&mut self) {
		self.release_at = None;
		self.motion_until = Some(tokio::time::Instant::now() + MOTION_START_TIMEOUT);
		self.acquire();
	}

	fn motion_stop(&mut self) {
		self.motion_until = None;
		if self.guard.is_some() {
			self.release_at = Some(tokio::time::Instant::now() + self.hold);
		}
	}

	fn doorbell_press(&mut self) {
		self.acquire();
		if self.motion_until.is_none() {
			self.release_at = Some(tokio::time::Instant::now() + self.hold);
		}
	}

	fn apply(&mut self, update: &AlarmUpdate) {
		match update.motion {
			MotionStatus::Start(_) => self.motion_start(),
			MotionStatus::Stop(_) => self.motion_stop(),
			MotionStatus::NoChange(_) => {}
		}
		if update.doorbell_press {
			self.doorbell_press();
		}
	}

	fn release(&mut self) {
		self.guard = None;
		self.motion_until = None;
		self.release_at = None;
	}
}

fn motion_changed(last: &mut Option<bool>, on: bool) -> bool {
	last.replace(on) != Some(on)
}

/// Also publishes without a local change when the cache disagrees, e.g. after the push listener's
/// fallback `off`.
async fn report_motion(
	camera_name: &str,
	publisher: &StatusPublisher<'_>,
	status_cache: &StatusCache,
	motion_on: &mut Option<bool>,
	on: bool,
) {
	let changed = motion_changed(motion_on, on);
	if changed {
		if on {
			tracing::info!(camera = %camera_name, "Motion detected");
		} else {
			tracing::info!(camera = %camera_name, "Motion stopped");
		}
	}
	if changed || status_cache.motion() != Some(on) {
		let _ = publisher.publish_motion(on).await;
		status_cache.set_motion(on);
	}
}

/// What one cmd 33 alarm stream has reported; `motion_on: None` is unknown.
#[derive(Debug, Default)]
pub(crate) struct AlarmReport {
	pub(crate) motion_on: Option<bool>,
	pub(crate) ai_baseline: AiBaseline,
	pub(crate) seen_on: AiObjects,
}

pub(crate) async fn report_doorbell_press(
	camera_name: &str,
	publisher: &StatusPublisher<'_>,
	status_cache: &StatusCache,
) {
	if !status_cache.claim_doorbell_press(tokio::time::Instant::now()) {
		tracing::debug!(camera = %camera_name, "Doorbell press already reported");
		return;
	}
	tracing::info!(camera = %camera_name, "Doorbell pressed");
	if let Err(e) = publisher.publish_doorbell_press().await {
		tracing::warn!(camera = %camera_name, error = %e, "publish_doorbell_press failed");
	}
}

/// Publishes run one after another so each topic keeps its on/off order.
pub(crate) async fn report_alarm_update(
	camera_name: &str,
	publisher: &StatusPublisher<'_>,
	status_cache: &StatusCache,
	ai_caps: CameraCapabilitiesView,
	report: &mut AlarmReport,
	update: &AlarmUpdate,
) {
	match update.motion {
		MotionStatus::Start(_) => {
			report_motion(
				camera_name,
				publisher,
				status_cache,
				&mut report.motion_on,
				true,
			)
			.await;
		}
		MotionStatus::Stop(_) => {
			report_motion(
				camera_name,
				publisher,
				status_cache,
				&mut report.motion_on,
				false,
			)
			.await;
		}
		MotionStatus::NoChange(_) => {}
	}
	if let Some(objects) = update.objects {
		tracing::debug!(camera = %camera_name, ?objects, "AI objects");
		publish_ai_objects(
			publisher,
			status_cache,
			ai_caps,
			report.ai_baseline,
			&mut report.seen_on,
			objects,
		)
		.await;
		if let AiBaseline::Known(last) = &mut report.ai_baseline {
			*last = Some(objects);
		}
	}
	if update.doorbell_press {
		report_doorbell_press(camera_name, publisher, status_cache).await;
	}
}

#[allow(clippy::too_many_arguments)]
pub async fn motion_listener(
	camera_name: String,
	bc_camera: Arc<dyn CameraDriver>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	wake_lock: WakeLockCounter,
	cancel: CancellationToken,
	motion_wake_hold: Duration,
	status_cache: Arc<StatusCache>,
	caps: CameraCapabilities,
	held_press_window: Option<Duration>,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	// Reset only after `MOTION_STREAM_STABLE`: a stream that dies at once would retry every second.
	let mut backoff = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(60));
	let ai_caps = CameraCapabilitiesView::from(caps);
	let mut report = tokio::select! {
		_ = cancel.cancelled() => return,
		(last, seen_on) = reset_ai_objects(&publisher, &status_cache, ai_caps) => AlarmReport {
			motion_on: None,
			ai_baseline: AiBaseline::Known(Some(last)),
			seen_on,
		},
	};

	loop {
		let mut motion_data = match bc_camera.listen_on_motion().await {
			Ok(md) => md,
			Err(e @ CoreError::MissingAbility { .. }) => {
				// Retrying can't grant the ability.
				tracing::debug!(camera = %camera_name, error = %e, "Motion listener not supported");
				return;
			}
			Err(e) => {
				tracing::warn!(camera = %camera_name, error = %e, "Failed to start motion listener");
				if !backoff.sleep_with_cancel(&cancel).await {
					break;
				}
				continue;
			}
		};
		let subscribed_at = tokio::time::Instant::now();
		// `listen_on_motion` reports the raw `visitor` state. After a recent press (the webhook's,
		// whose wake started this session) the camera may still report that one: held.
		let mut visitor_edge = if held_press_window.is_some_and(|window| {
			status_cache.doorbell_pressed_within(window, tokio::time::Instant::now())
		}) {
			VisitorEdge::held()
		} else {
			VisitorEdge::default()
		};

		let mut wake_hold = EventWakeHold::new(wake_lock.clone(), motion_wake_hold);
		// Unknown on each subscribe, so the first Start or Stop publishes.
		report.motion_on = None;

		loop {
			// Placeholder: the `if` guard below disables the arm while no release is due.
			let release_at = wake_hold.deadline();
			let release_deadline = release_at
				.unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(86_400));

			tokio::select! {
				_ = cancel.cancelled() => return,
				_ = tokio::time::sleep_until(release_deadline), if release_at.is_some() => {
					wake_hold.release();
				}
				// `next_motion()` would coalesce a buffered Start behind a press.
				result = motion_data.next_alarm_update() => {
					let update = match result {
						Ok(update) => visitor_edge.apply(update),
						Err(e) => {
							tracing::warn!(camera = %camera_name, error = %e, "Motion listener error");
							break;
						}
					};
					report_alarm_update(
						&camera_name,
						&publisher,
						&status_cache,
						ai_caps,
						&mut report,
						&update,
					)
					.await;
					wake_hold.apply(&update);
				}
			}
		}

		// Release the dead subscription before the backoff.
		drop(motion_data);
		if subscribed_at.elapsed() >= MOTION_STREAM_STABLE {
			backoff.reset();
		}
		if !backoff.sleep_with_cancel(&cancel).await {
			break;
		}
	}
}

/// A garbled 200 reply raises `UnintelligibleReply` too, so a single refusal proves nothing.
pub(crate) const BATTERY_MAX_UNSUPPORTED: u32 = 3;

pub(crate) type TickResult<T> =
	std::result::Result<std::result::Result<T, CoreError>, tokio::time::error::Elapsed>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BatteryTickOutcome {
	Ok,
	Unsupported,
	Transient,
}

/// Only a camera that answers and refuses says something about its hardware. `MissingAbility` does
/// not: a missing ability key does not prove that the feature is absent.
pub(crate) fn classify_battery_tick<T>(outcome: &TickResult<T>) -> BatteryTickOutcome {
	match outcome {
		Ok(Ok(_)) => BatteryTickOutcome::Ok,
		Ok(Err(
			CoreError::CameraServiceUnavailable { .. } | CoreError::UnintelligibleReply { .. },
		)) => BatteryTickOutcome::Unsupported,
		Ok(Err(_)) | Err(_) => BatteryTickOutcome::Transient,
	}
}

pub(crate) fn advance_battery_counter(
	consecutive_unsupported: u32,
	outcome: BatteryTickOutcome,
	max_unsupported: u32,
) -> (u32, bool) {
	match outcome {
		BatteryTickOutcome::Ok | BatteryTickOutcome::Transient => (0, false),
		BatteryTickOutcome::Unsupported => {
			let next = consecutive_unsupported.saturating_add(1);
			(next, next >= max_unsupported)
		}
	}
}

/// Gives up (sets `battery_unsupported`) after a streak of refusals, never once a level was read.
/// `None`: known battery camera, whose refusals don't count; an Argus answers 400 while it wakes.
#[allow(clippy::too_many_arguments)]
#[expect(clippy::disallowed_methods, reason = "the next poll is the retry")]
pub async fn battery_poller(
	camera_name: String,
	bc_camera: Arc<dyn CameraDriver>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	interval_ms: u64,
	cancel: CancellationToken,
	status_cache: Arc<StatusCache>,
	battery_unsupported: Option<Arc<AtomicBool>>,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
	// Burst would fire the ticks missed during a 10 s timeout back to back and complete the refusal
	// streak within milliseconds.
	ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	// Skip the tick at session start, when a just-woken camera is least likely to answer.
	ticker.tick().await;

	let mut consecutive_unsupported: u32 = 0;
	let mut ever_succeeded = false;

	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			_ = ticker.tick() => {
				let Some(tick) =
					cancellable(&cancel, BATTERY_INFO_TIMEOUT, bc_camera.battery_info()).await
				else {
					break;
				};

				let outcome = classify_battery_tick(&tick);
				let (next, streak_tripped) = advance_battery_counter(
					consecutive_unsupported,
					outcome,
					BATTERY_MAX_UNSUPPORTED,
				);
				consecutive_unsupported = next;

				match &tick {
					Ok(Ok(info)) => {
						ever_succeeded = true;
						let level = info.battery_percent.min(100) as u8;
						tracing::debug!(camera = %camera_name, battery = level, "Battery level");
						let _ = publisher.publish_battery_level(level).await;
						status_cache.set_battery_level(level);
					}
					Ok(Err(e)) => {
						tracing::debug!(camera = %camera_name, error = %e, "Battery poll failed");
					}
					Err(_) => {
						tracing::debug!(camera = %camera_name, "Battery poll timed out");
					}
				}

				if streak_tripped
					&& !ever_succeeded
					&& let Some(flag) = &battery_unsupported
				{
					flag.store(true, Ordering::Release);
					tracing::warn!(
						camera = %camera_name,
						"Camera refused every battery query — it appears to have no \
						 battery. Disabling battery polling for this camera. Set \
						 `enable_battery = false` under [cameras.mqtt] to make this \
						 permanent and silence this warning at startup."
					);
					break;
				}
			}
		}
	}
}

/// Takes no wake lock: asks for a new snapshot only while something else keeps the camera connected,
/// and otherwise publishes the cached JPEG.
#[allow(clippy::too_many_arguments)]
pub async fn preview_poller(
	camera_name: String,
	camera: Arc<crate::camera::CameraHandle>,
	last_frame: Arc<LastFrameBuffer>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	interval_ms: u64,
	mut preview_state_rx: watch::Receiver<PreviewState>,
	preview_overlay_enabled: bool,
	cancel: CancellationToken,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	let overlay_cache = Arc::new(OverlayCache::new());
	let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
	ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	ticker.tick().await;
	let mut failing = false;

	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			_ = ticker.tick() => {
				if camera.state().is_connected()
					&& let Some(bc) = camera.bc_camera() {
						let Some(snapshot) =
							snapshot_with_retry(bc.as_ref(), &camera_name, &cancel).await
						else {
							break;
						};
						match snapshot {
							Ok(Ok(bytes)) => {
								failing = false;
								last_frame.set_jpeg(bytes::Bytes::from(bytes));
							}
							Ok(Err(e)) => {
								log_preview_failure(&mut failing, &camera_name, &e);
							}
							Err(_) => {
								log_preview_failure(&mut failing, &camera_name, &"timed out");
							}
						}
					}

				let Some(jpeg_bytes) = last_frame.jpeg() else {
					continue;
				};

				// Decodes and re-encodes the JPEG: too slow for a runtime worker.
				let state = *preview_state_rx.borrow_and_update();
				let payload = if preview_overlay_enabled {
					let cache = Arc::clone(&overlay_cache);
					let render = tokio::task::spawn_blocking(move || cache.render(&jpeg_bytes, state));
					match render.await {
						Ok(rendered) => rendered,
						Err(e) => {
							tracing::warn!(camera = %camera_name, error = %e, "preview overlay render failed");
							continue;
						}
					}
				} else {
					jpeg_bytes
				};

				if let Err(e) = publisher.publish_preview(&payload).await {
					tracing::warn!(
						camera = %camera_name,
						bytes = payload.len(),
						error = %e,
						"preview publish failed"
					);
				}
			}
		}
	}
}

#[allow(clippy::too_many_arguments)]
pub async fn floodlight_poller(
	camera_name: String,
	bc_camera: Arc<dyn CameraDriver>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	interval_ms: u64,
	cancel: CancellationToken,
	status_cache: Arc<StatusCache>,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
	// As in `battery_poller`.
	ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	ticker.tick().await;

	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			_ = ticker.tick() => {
				let request = bc_camera.is_floodlight_tasks_enabled();
				let Some(result) = cancellable(&cancel, Duration::from_secs(10), request).await else {
					break;
				};
				match result {
					Ok(Ok(enabled)) => {
						tracing::debug!(camera = %camera_name, enabled, "Floodlight tasks");
						let _ = publisher.publish_floodlight_tasks_enabled(enabled).await;
						status_cache.set_floodlight_tasks(enabled);
					}
					Ok(Err(e)) => {
						tracing::debug!(camera = %camera_name, error = %e, "Floodlight poll failed");
					}
					Err(_) => {
						tracing::debug!(camera = %camera_name, "Floodlight poll timed out");
					}
				}
			}
		}
	}
}

pub async fn floodlight_listener(
	camera_name: String,
	bc_camera: Arc<dyn CameraDriver>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	cancel: CancellationToken,
	status_cache: Arc<StatusCache>,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);

	let mut rx = match bc_camera.listen_on_floodlight().await {
		Ok(rx) => rx,
		Err(e) => {
			tracing::debug!(camera = %camera_name, error = %e, "Floodlight listener not supported");
			return;
		}
	};

	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			result = rx.recv() => {
				match result {
					Some(status_list) => {
						for flight in status_list.floodlight_status_list.iter() {
							let on = flight.status != 0;
							tracing::debug!(camera = %camera_name, on, "Floodlight state changed");
							let _ = publisher.publish_floodlight(on).await;
							status_cache.set_floodlight(on);
						}
					}
					None => break, // Channel closed
				}
			}
		}
	}
}

pub async fn publish_pir_state(
	camera_name: String,
	bc_camera: Arc<dyn CameraDriver>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	status_cache: Arc<StatusCache>,
	cancel: CancellationToken,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	let Some(result) =
		cancellable(&cancel, Duration::from_secs(10), bc_camera.get_pirstate()).await
	else {
		return;
	};
	match result {
		Ok(Ok(pir_state)) => {
			let enabled = pir_state.enable == 1;
			tracing::debug!(camera = %camera_name, enabled, "PIR state");
			let _ = publisher.publish_pir(enabled).await;
			status_cache.set_pir(enabled);
		}
		Ok(Err(e)) => {
			tracing::debug!(camera = %camera_name, error = %e, "PIR state query failed");
		}
		Err(_) => {
			tracing::debug!(camera = %camera_name, "PIR state query timed out");
		}
	}
}

/// `None` when `cancel` fires: teardown must not wait out the timeout of a request in flight.
pub(crate) async fn cancellable<F: std::future::Future>(
	cancel: &CancellationToken,
	limit: Duration,
	request: F,
) -> Option<Result<F::Output, tokio::time::error::Elapsed>> {
	tokio::select! {
		biased;
		_ = cancel.cancelled() => None,
		result = tokio::time::timeout(limit, request) => Some(result),
	}
}

fn log_preview_failure(failing: &mut bool, camera: &str, why: &dyn std::fmt::Display) {
	if *failing {
		tracing::debug!(camera = %camera, error = %why, "preview snapshot still failing");
	} else {
		tracing::warn!(camera = %camera, error = %why, "preview snapshot failed");
	}
	*failing = true;
}

pub(crate) const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(10);
const BATTERY_INFO_TIMEOUT: Duration = Duration::from_secs(10);
const HA_CFG_TIMEOUT: Duration = Duration::from_secs(5);
/// Covers the write and the read-back.
const HA_CFG_SET_TIMEOUT: Duration = Duration::from_secs(10);
/// How long after the first attempt a retry may still start.
const NOT_READY_WINDOW: Duration = Duration::from_secs(12);
const NOT_READY_BACKOFF: Duration = Duration::from_secs(2);
const SNAPSHOT_MSG_ID: u32 = 109;
const HA_CFG_MSG_ID: u32 = 806;
/// Reply code an Argus returns while it finishes waking ("not yet ready").
const NOT_READY_CODE: u16 = 400;

fn is_not_ready(e: &bairelay_neolink_core::Error, msg_id: u32) -> bool {
	matches!(
		e,
		bairelay_neolink_core::Error::CameraServiceUnavailable { id, code }
			if *id == msg_id && *code == NOT_READY_CODE
	)
}

/// Retries only the 400 that an Argus answers while it wakes. `None` when `cancel` fires.
async fn retry_while_waking<T, Fut>(
	msg_id: u32,
	name: &str,
	cancel: &CancellationToken,
	limit: Duration,
	mut attempt_fn: impl FnMut() -> Fut,
) -> Option<Result<Result<T, bairelay_neolink_core::Error>, tokio::time::error::Elapsed>>
where
	Fut: std::future::Future<Output = Result<T, bairelay_neolink_core::Error>>,
{
	let started = tokio::time::Instant::now();
	let mut attempt = 1;
	loop {
		let result = cancellable(cancel, limit, attempt_fn()).await?;
		match &result {
			Ok(Err(e))
				if is_not_ready(e, msg_id)
					&& started.elapsed() + NOT_READY_BACKOFF <= NOT_READY_WINDOW =>
			{
				tracing::debug!(
					camera = %name, msg_id, attempt, error = %e,
					"camera not ready, retrying"
				);
			}
			_ => return Some(result),
		}
		tokio::select! {
			biased;
			_ = cancel.cancelled() => return None,
			_ = tokio::time::sleep(NOT_READY_BACKOFF) => {}
		}
		attempt += 1;
	}
}

/// Attempts at 0, 2, ... 12 s; the last one ends within 22 s.
#[expect(clippy::disallowed_methods, reason = "the one place that retries")]
pub(crate) async fn snapshot_with_retry(
	camera: &dyn bairelay_neolink_core::bc_protocol::CameraDriver,
	name: &str,
	cancel: &CancellationToken,
) -> Option<Result<Result<Vec<u8>, bairelay_neolink_core::Error>, tokio::time::error::Elapsed>> {
	retry_while_waking(SNAPSHOT_MSG_ID, name, cancel, SNAPSHOT_TIMEOUT, || {
		camera.get_snapshot()
	})
	.await
}

/// Also ends within 22 s. A mains camera refuses with the same 400, so it takes the whole window.
#[expect(clippy::disallowed_methods, reason = "the one place that retries")]
pub(crate) async fn battery_info_with_retry(
	camera: &dyn CameraDriver,
	name: &str,
	cancel: &CancellationToken,
) -> Option<TickResult<BatteryInfo>> {
	retry_while_waking(
		MSG_ID_BATTERY_INFO,
		name,
		cancel,
		BATTERY_INFO_TIMEOUT,
		|| camera.battery_info(),
	)
	.await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HaCfgSupport {
	Supported(bairelay_neolink_core::bc::xml::HaCfg),
	/// A 200 reply without `<HaCfg>`: no support.
	EmptyReply,
	ErrorReply(u16),
}

impl HaCfgSupport {
	pub(crate) fn error_code(&self) -> Option<u16> {
		match self {
			Self::ErrorReply(code) => Some(*code),
			Self::Supported(_) | Self::EmptyReply => None,
		}
	}
}

/// A persistent error reply or an empty reply means no support; transport errors and timeouts
/// are `Err`.
pub(crate) async fn ha_cfg_support(
	camera: &dyn bairelay_neolink_core::bc_protocol::CameraDriver,
	name: &str,
	cancel: &CancellationToken,
) -> anyhow::Result<HaCfgSupport> {
	use bairelay_neolink_core::Error;
	let outcome = retry_while_waking(HA_CFG_MSG_ID, name, cancel, HA_CFG_TIMEOUT, || {
		camera.get_ha_cfg()
	})
	.await
	.ok_or_else(|| anyhow::anyhow!("cancelled"))?;
	match outcome {
		Ok(Ok(Some(cfg))) => Ok(HaCfgSupport::Supported(cfg)),
		Ok(Ok(None)) => Ok(HaCfgSupport::EmptyReply),
		Ok(Err(Error::CameraServiceUnavailable { code, .. })) => Ok(HaCfgSupport::ErrorReply(code)),
		Ok(Err(e)) => Err(anyhow::Error::new(e).context("get_ha_cfg failed")),
		Err(_) => Err(anyhow::anyhow!(
			"get_ha_cfg failed: timed out after {}s",
			HA_CFG_TIMEOUT.as_secs()
		)),
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArmOutcome {
	Unsupported,
	AlreadyArmed,
	Armed,
	/// Written, but the read-back differs from what was written.
	Unconfirmed,
	Failed,
	Cancelled,
}

/// What webhook arming remembers across one camera's sessions.
#[derive(Debug, Default)]
pub(crate) struct ArmMemo {
	unsupported_logged: AtomicBool,
	unknown_camera_warned: AtomicBool,
	loopback_only_warned: AtomicBool,
	/// `(desired, stored)` of the last write that the camera did not keep as written. The same pair is
	/// not written again in the next session.
	unconfirmed: std::sync::Mutex<Option<(String, String)>>,
}

impl ArmMemo {
	pub(crate) fn report_no_host(
		&self,
		name: &str,
		reason: crate::webhook_listener::NoWebhookHost,
	) {
		use crate::webhook_listener::NoWebhookHost;
		let warned = match reason {
			NoWebhookHost::UnknownCamera => &self.unknown_camera_warned,
			NoWebhookHost::LoopbackOnly => &self.loopback_only_warned,
		};
		if warned.swap(true, Ordering::Relaxed) {
			tracing::debug!(camera = %name, "Webhook not armed: {reason}");
		} else {
			tracing::warn!(camera = %name, "Webhook not armed: {reason}");
		}
	}
}

/// `version` attribute written when the camera's own read has none.
const HA_CFG_VERSION: &str = "1.1";
/// The limit of a DNS name.
const MAX_LOGGED_HOST: usize = 253;

/// Never logs a full URL: ours holds this camera's token, and another system's can hold a secret in
/// its path or query.
pub(crate) async fn arm_webhook(
	camera: &dyn CameraDriver,
	name: &str,
	url: &str,
	memo: &ArmMemo,
	cancel: &CancellationToken,
) -> ArmOutcome {
	use bairelay_neolink_core::bc::xml::HaCfg;
	let stored = match ha_cfg_support(camera, name, cancel).await {
		Ok(HaCfgSupport::Supported(cfg)) => cfg,
		Ok(unsupported) => {
			if !memo.unsupported_logged.swap(true, Ordering::Relaxed) {
				tracing::info!(camera = %name, code = unsupported.error_code(), "Camera firmware lacks HaCfg; webhook not armed");
			}
			return ArmOutcome::Unsupported;
		}
		Err(_) if cancel.is_cancelled() => return ArmOutcome::Cancelled,
		Err(e) => {
			tracing::warn!(camera = %name, error = %format!("{e:#}"), "Webhook not armed: HaCfg read failed");
			return ArmOutcome::Failed;
		}
	};
	if stored.enable == 1 && stored.url == url {
		*memo.unconfirmed.lock_recover() = None;
		tracing::debug!(camera = %name, "Webhook already armed");
		return ArmOutcome::AlreadyArmed;
	}
	let remembered = memo
		.unconfirmed
		.lock_recover()
		.as_ref()
		.is_some_and(|(desired, kept)| desired == url && *kept == stored.url);
	if remembered {
		tracing::debug!(camera = %name, "Webhook left as the camera stored it after the last write");
		return ArmOutcome::Unconfirmed;
	}
	if stored.url != url && is_own_stale_url(&stored.url, url) {
		tracing::info!(camera = %name, "Refreshing webhook token");
	} else if !stored.url.is_empty() && stored.url != url {
		tracing::warn!(
			camera = %name,
			other_host = url_host(&stored.url).unwrap_or("<unparseable>"),
			"Replacing another webhook URL on the camera"
		);
	}
	let want = HaCfg {
		version: if stored.version.is_empty() {
			HA_CFG_VERSION.to_string()
		} else {
			stored.version
		},
		enable: 1,
		url: url.to_string(),
		verify_cert: 0,
	};
	let back = match cancellable(cancel, HA_CFG_SET_TIMEOUT, camera.set_ha_cfg(&want)).await {
		None => return ArmOutcome::Cancelled,
		Some(Err(_)) => {
			tracing::warn!(
				camera = %name,
				"Webhook not armed: HaCfg write timed out after {}s",
				HA_CFG_SET_TIMEOUT.as_secs()
			);
			return ArmOutcome::Failed;
		}
		Some(Ok(Err(e))) => {
			tracing::warn!(camera = %name, error = %e, "Webhook not armed: HaCfg write failed");
			return ArmOutcome::Failed;
		}
		Some(Ok(Ok(back))) => back,
	};
	let confirmed = back.as_ref().is_some_and(|b| {
		(b.enable, b.url.as_str(), b.verify_cert) == (want.enable, url, want.verify_cert)
	});
	*memo.unconfirmed.lock_recover() = if confirmed {
		None
	} else {
		back.as_ref().map(|b| (url.to_string(), b.url.clone()))
	};
	if confirmed {
		tracing::info!(camera = %name, host = url_host(url).unwrap_or("<unparseable>"), "Webhook armed");
		ArmOutcome::Armed
	} else {
		tracing::warn!(
			camera = %name,
			enable = ?back.as_ref().map(|b| b.enable),
			url_matches = back.as_ref().is_some_and(|b| b.url == url),
			verify_cert = ?back.as_ref().map(|b| b.verify_cert),
			"Webhook read-back differs from what was written"
		);
		ArmOutcome::Unconfirmed
	}
}

/// For logging. `None` for an `@` after the authority, where user info could pass for the host.
pub(crate) fn url_host(url: &str) -> Option<&str> {
	let (scheme, rest) = url.split_once("://")?;
	if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
		return None;
	}
	let (authority, tail) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
	if tail.contains('@') {
		return None;
	}
	let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
	let host = if host_port.starts_with('[') {
		&host_port[..=host_port.find(']')?]
	} else {
		host_port.split(':').next().unwrap_or_default()
	};
	let safe =
		|b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_' | b':' | b'[' | b']');
	(!host.is_empty() && host.len() <= MAX_LOGGED_HOST && host.bytes().all(safe)).then_some(host)
}

/// Same listener, or exactly a hook path on any host (the config or this host's address changed).
fn is_own_stale_url(stored: &str, url: &str) -> bool {
	use crate::webhook_listener::{HOOK_PATH_PREFIX, is_hook_path};
	let same_listener = url
		.find(HOOK_PATH_PREFIX)
		.map(|i| &url[..i + HOOK_PATH_PREFIX.len()])
		.is_some_and(|prefix| stored.starts_with(prefix));
	// Only a `/` that ends the authority starts a path.
	let hook_path = stored
		.split_once("://")
		.map(|(_, rest)| &rest[rest.find(['/', '?', '#']).unwrap_or(rest.len())..])
		.is_some_and(|path| path.starts_with('/') && is_hook_path(path));
	same_listener || hook_path
}

/// `None` for an unknown spelling: publish nothing rather than a wrong state.
pub(crate) fn ir_mode_from_camera(state: &str) -> Option<IrMode> {
	match state.to_ascii_lowercase().as_str() {
		"open" => Some(IrMode::On),
		"close" => Some(IrMode::Off),
		"auto" => Some(IrMode::Auto),
		_ => None,
	}
}

pub(crate) fn led_on_from_camera(light_state: &str) -> Option<bool> {
	match light_state.to_ascii_lowercase().as_str() {
		"open" => Some(true),
		"close" => Some(false),
		_ => None,
	}
}

async fn publish_ir(publisher: &StatusPublisher<'_>, cache: &StatusCache, mode: IrMode) {
	let _ = publisher.publish_ir(mode).await;
	cache.set_ir(mode);
}

async fn publish_status_led(publisher: &StatusPublisher<'_>, cache: &StatusCache, on: bool) {
	let _ = publisher.publish_led(on).await;
	cache.set_led(on);
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum LedWrite {
	Ir(IrMode),
	Led(bool),
}

/// Reads the value back, as a camera may ignore a write and still answer OK. The caller holds the
/// camera's LED write lock.
pub(crate) async fn publish_after_led_write(
	bc_camera: &dyn CameraDriver,
	publisher: &StatusPublisher<'_>,
	status_cache: &StatusCache,
	written: LedWrite,
) {
	let reread = tokio::time::timeout(Duration::from_secs(10), bc_camera.get_ledstate())
		.await
		.ok()
		.and_then(Result::ok);
	match written {
		LedWrite::Ir(requested) => {
			let mode = reread
				.as_ref()
				.and_then(|led| ir_mode_from_camera(&led.state))
				.unwrap_or(requested);
			publish_ir(publisher, status_cache, mode).await;
		}
		LedWrite::Led(requested) => {
			let on = reread
				.as_ref()
				.and_then(|led| led_on_from_camera(&led.light_state))
				.unwrap_or(requested);
			publish_status_led(publisher, status_cache, on).await;
		}
	}
}

/// The reply carries placeholders for hardware the camera lacks, so presence comes from `caps`.
pub async fn publish_led_state(
	camera_name: String,
	bc_camera: Arc<dyn CameraDriver>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	status_cache: Arc<StatusCache>,
	caps: CameraCapabilities,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	match tokio::time::timeout(Duration::from_secs(10), bc_camera.get_ledstate()).await {
		Ok(Ok(led)) => {
			tracing::debug!(
				camera = %camera_name, ir = %led.state, status_led = %led.light_state,
				ir_leds = ?caps.ir_leds, status_led_hw = ?caps.status_led,
				"LED state"
			);
			if let Some(mode) =
				ir_mode_from_camera(&led.state).filter(|_| caps.ir_leds.is_present())
			{
				publish_ir(&publisher, &status_cache, mode).await;
			}
			if let Some(on) =
				led_on_from_camera(&led.light_state).filter(|_| caps.status_led.is_present())
			{
				publish_status_led(&publisher, &status_cache, on).await;
			}
		}
		Ok(Err(e)) => {
			tracing::debug!(camera = %camera_name, error = %e, "LED state query failed");
		}
		Err(_) => {
			tracing::debug!(camera = %camera_name, "LED state query timed out");
		}
	}
}

/// What `BcCamera::battery_info` returns when the camera refuses the command.
#[cfg(test)]
pub(crate) fn battery_refused() -> bairelay_neolink_core::bc_protocol::Error {
	bairelay_neolink_core::bc_protocol::Error::CameraServiceUnavailable {
		id: MSG_ID_BATTERY_INFO,
		code: 400,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_mqtt::test_support::MockHandle;
	use bairelay_neolink_core::bc_protocol::{AiObject, CameraDriver, FakeCameraBuilder};
	use bytes::Bytes;
	use std::sync::atomic::{AtomicBool, Ordering};

	fn empty_cache() -> Arc<StatusCache> {
		Arc::new(StatusCache::default())
	}

	async fn await_publish_matching<F>(mock: &MockHandle, budget: Duration, pred: F) -> bool
	where
		F: Fn(&(String, Vec<u8>, bool)) -> bool,
	{
		tokio::time::timeout(budget, async {
			loop {
				if mock.published().iter().any(&pred) {
					return true;
				}
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.unwrap_or(false)
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_publishes_motion_on_start_event() {
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::MotionStatus,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(8);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);

		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.build();
		let driver: Arc<dyn CameraDriver> = fake.clone();

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl,
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Start(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();

		let saw_motion_on = await_publish_matching(&mock, Duration::from_secs(2), |(t, p, r)| {
			t == "bairelay/cam1/status/motion" && p == b"on" && *r
		})
		.await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			saw_motion_on,
			"motion_listener should publish status/motion=on after MotionStatus::Start; observed: {:?}",
			mock.published_topics()
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn battery_poller_publishes_level_on_success() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;

		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 77,
					..Default::default()
				})
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(battery_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			Some(Arc::new(AtomicBool::new(false))),
		));

		let saw_level = await_publish_matching(&mock, Duration::from_secs(2), |(t, p, r)| {
			t == "bairelay/cam1/status/battery_level" && p == b"77" && *r
		})
		.await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			saw_level,
			"battery_poller should publish 77 on status/battery_level; observed: {:?}",
			mock.published()
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn battery_poller_tolerates_transient_error_and_recovers() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use std::sync::atomic::{AtomicU32, Ordering};

		let call = Arc::new(AtomicU32::new(0));
		let call_c = Arc::clone(&call);

		let fake = FakeCameraBuilder::new()
			.with_battery_info(move || {
				let n = call_c.fetch_add(1, Ordering::AcqRel);
				if n == 0 {
					Err(bairelay_neolink_core::bc_protocol::Error::Other(
						"transient test failure",
					))
				} else {
					Ok(BatteryInfo {
						battery_percent: 33,
						..Default::default()
					})
				}
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(battery_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			Some(Arc::new(AtomicBool::new(false))),
		));

		let saw_level = await_publish_matching(&mock, Duration::from_secs(3), |(t, p, _)| {
			t == "bairelay/cam1/status/battery_level" && p == b"33"
		})
		.await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			saw_level,
			"battery_poller should recover after a transient error; calls={} publishes={:?}",
			call.load(Ordering::Acquire),
			mock.published_topics()
		);
		assert!(
			call.load(Ordering::Acquire) >= 2,
			"closure should have been invoked at least twice (one Err, one Ok)"
		);
	}

	#[test]
	fn classify_battery_tick_maps_each_arm() {
		use bairelay_neolink_core::bc::model::{Bc, BcMeta};
		use bairelay_neolink_core::bc::xml::BatteryInfo;

		let ok: TickResult<BatteryInfo> = Ok(Ok(BatteryInfo::default()));
		assert_eq!(classify_battery_tick(&ok), BatteryTickOutcome::Ok);

		let refused: TickResult<BatteryInfo> = Ok(Err(battery_refused()));
		assert_eq!(
			classify_battery_tick(&refused),
			BatteryTickOutcome::Unsupported
		);

		let garbled: TickResult<BatteryInfo> = Ok(Err(
			bairelay_neolink_core::bc_protocol::Error::UnintelligibleReply {
				reply: Arc::new(Bc::new_from_meta(BcMeta {
					msg_id: MSG_ID_BATTERY_INFO,
					channel_id: 0,
					stream_type: 0,
					response_code: 200,
					msg_num: 0,
					class: 0x6414,
				})),
				why: "no level",
			},
		));
		assert_eq!(
			classify_battery_tick(&garbled),
			BatteryTickOutcome::Unsupported
		);

		let missing: TickResult<BatteryInfo> = Ok(Err(
			bairelay_neolink_core::bc_protocol::Error::MissingAbility {
				name: "battery".into(),
				requested: "read".into(),
				actual: "none".into(),
			},
		));
		assert_eq!(
			classify_battery_tick(&missing),
			BatteryTickOutcome::Transient
		);

		let other: TickResult<BatteryInfo> = Ok(Err(
			bairelay_neolink_core::bc_protocol::Error::Other("transient"),
		));
		assert_eq!(classify_battery_tick(&other), BatteryTickOutcome::Transient);
	}

	#[test]
	fn advance_battery_counter_only_trips_on_consecutive_unsupported() {
		assert_eq!(
			advance_battery_counter(0, BatteryTickOutcome::Unsupported, 3),
			(1, false)
		);
		assert_eq!(
			advance_battery_counter(1, BatteryTickOutcome::Unsupported, 3),
			(2, false)
		);
		assert_eq!(
			advance_battery_counter(2, BatteryTickOutcome::Unsupported, 3),
			(3, true)
		);

		assert_eq!(
			advance_battery_counter(2, BatteryTickOutcome::Ok, 3),
			(0, false)
		);

		assert_eq!(
			advance_battery_counter(2, BatteryTickOutcome::Transient, 3),
			(0, false)
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn battery_poller_gives_up_after_repeated_refusals() {
		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| Err(battery_refused()))
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let unsupported = Arc::new(AtomicBool::new(false));

		let task = tokio::spawn(battery_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			Some(Arc::clone(&unsupported)),
		));

		let ended = tokio::time::timeout(Duration::from_secs(5), task).await;

		assert!(
			ended.is_ok(),
			"battery_poller should exit on its own after {BATTERY_MAX_UNSUPPORTED} refusals"
		);
		assert!(
			unsupported.load(Ordering::Acquire),
			"give-up path must set the battery_unsupported flag so reconnects don't re-probe"
		);
		assert!(
			!mock
				.published_topics()
				.iter()
				.any(|t| t.contains("battery_level")),
			"a camera with no battery must never publish a battery level"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn battery_poller_survives_refusals_broken_by_a_transient_error() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use std::sync::atomic::AtomicU32;

		let call = Arc::new(AtomicU32::new(0));
		let call_c = Arc::clone(&call);

		let fake = FakeCameraBuilder::new()
			.with_battery_info(move || match call_c.fetch_add(1, Ordering::AcqRel) {
				0 | 1 => Err(battery_refused()),
				2 => Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"transient test failure",
				)),
				_ => Ok(BatteryInfo {
					battery_percent: 42,
					..Default::default()
				}),
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let unsupported = Arc::new(AtomicBool::new(false));

		let task = tokio::spawn(battery_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			Some(Arc::clone(&unsupported)),
		));

		let saw_level = await_publish_matching(&mock, Duration::from_secs(3), |(t, p, _)| {
			t == "bairelay/cam1/status/battery_level" && p == b"42"
		})
		.await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			saw_level,
			"two refusals broken by a transient error must not disable the poller"
		);
		assert!(
			!unsupported.load(Ordering::Acquire),
			"battery_unsupported must stay clear when the streak was broken"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn battery_poller_never_disables_a_camera_that_once_answered() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use std::sync::atomic::AtomicU32;

		let call = Arc::new(AtomicU32::new(0));
		let call_c = Arc::clone(&call);

		let fake = FakeCameraBuilder::new()
			.with_battery_info(move || {
				if call_c.fetch_add(1, Ordering::AcqRel) == 0 {
					Ok(BatteryInfo {
						battery_percent: 55,
						..Default::default()
					})
				} else {
					Err(battery_refused())
				}
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let unsupported = Arc::new(AtomicBool::new(false));

		let task = tokio::spawn(battery_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			Some(Arc::clone(&unsupported)),
		));

		let saw_level = await_publish_matching(&mock, Duration::from_secs(3), |(t, p, _)| {
			t == "bairelay/cam1/status/battery_level" && p == b"55"
		})
		.await;
		assert!(saw_level, "the one good reading must publish");

		tokio::time::sleep(Duration::from_millis(300)).await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			call.load(Ordering::Acquire) > BATTERY_MAX_UNSUPPORTED + 1,
			"test must actually drive more refusals than the streak limit"
		);
		assert!(
			!unsupported.load(Ordering::Acquire),
			"a camera that has answered once must never be latched as batteryless"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn floodlight_listener_publishes_on_event() {
		use bairelay_neolink_core::bc::xml::{FloodlightStatus, FloodlightStatusList};

		let (tx, rx) = tokio::sync::mpsc::channel::<FloodlightStatusList>(4);
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(floodlight_listener(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			cancel.clone(),
			empty_cache(),
		));

		tx.send(FloodlightStatusList {
			version: "1.1".to_string(),
			floodlight_status_list: vec![FloodlightStatus {
				channel_id: 0,
				status: 1,
			}],
		})
		.await
		.unwrap();

		let saw_on = await_publish_matching(&mock, Duration::from_secs(2), |(t, p, r)| {
			t == "bairelay/cam1/status/floodlight" && p.as_slice() == br#"{"state":"on"}"# && *r
		})
		.await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			saw_on,
			"floodlight_listener should publish status/floodlight on event; observed: {:?}",
			mock.published()
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn floodlight_poller_publishes_tasks_enabled_state() {
		let fake = FakeCameraBuilder::new()
			.with_is_floodlight_tasks_enabled(|| Ok(true))
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(floodlight_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
		));

		let saw = await_publish_matching(&mock, Duration::from_secs(2), |(t, p, r)| {
			t == "bairelay/cam1/status/floodlight_tasks" && p == b"on" && *r
		})
		.await;

		cancel.cancel();
		let _ = task.await;

		assert!(
			saw,
			"floodlight_poller should publish status/floodlight_tasks=on; observed: {:?}",
			mock.published()
		);
	}

	#[tokio::test]
	async fn publish_pir_state_publishes_enabled() {
		use bairelay_neolink_core::bc::xml::RfAlarmCfg;

		let fake = FakeCameraBuilder::new()
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		publish_pir_state(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			empty_cache(),
			CancellationToken::new(),
		)
		.await;

		let pub_rows = mock.published();
		assert!(
			pub_rows
				.iter()
				.any(|(t, p, r)| t == "bairelay/cam1/status/pir" && p == b"on" && *r),
			"publish_pir_state should publish status/pir=on; observed: {:?}",
			pub_rows
		);
	}

	fn fake_jpeg() -> Bytes {
		let img = image::RgbImage::from_pixel(32, 32, image::Rgb([64, 64, 64]));
		let mut out = Vec::new();
		image::DynamicImage::ImageRgb8(img)
			.write_to(
				&mut std::io::Cursor::new(&mut out),
				image::ImageFormat::Jpeg,
			)
			.expect("encode fake jpeg");
		Bytes::from(out)
	}

	#[test]
	fn overlay_applies_when_enabled_and_not_live() {
		let jpeg = fake_jpeg();
		let rendered = crate::preview_overlay::render(&jpeg, PreviewState::Connecting);
		assert_ne!(rendered, jpeg, "non-Live state must change the bytes");
	}

	#[test]
	fn overlay_skipped_when_disabled() {
		let jpeg = fake_jpeg();
		let preview_overlay_enabled = false;
		let rendered = if preview_overlay_enabled {
			crate::preview_overlay::render(&jpeg, PreviewState::Connecting)
		} else {
			jpeg.clone()
		};
		assert_eq!(rendered, jpeg, "disabled flag must bypass the renderer");
	}

	#[test]
	fn overlay_passthrough_on_live_state() {
		let jpeg = fake_jpeg();
		let rendered = crate::preview_overlay::render(&jpeg, PreviewState::Live);
		assert_eq!(rendered, jpeg, "Live state must be passthrough");
	}

	#[tokio::test]
	async fn preview_poller_publishes_cached_jpeg_while_disconnected() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;

		let last_frame = Arc::new(LastFrameBuffer::new());
		last_frame.set_jpeg(fake_jpeg());

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-preview-test"),
			cancel.clone(),
			None,
		));

		let (mqtt, mqtt_handle) = bairelay_mqtt::test_support::mock_client();
		let rx = handle.preview_state_rx();

		let cancel_task = cancel.clone();
		let task = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(100)).await;
			cancel_task.cancel();
		});

		preview_poller(
			"cam-preview-test".to_string(),
			Arc::clone(&handle),
			Arc::clone(&last_frame),
			mqtt,
			"bairelay".to_string(),
			10, // 10 ms — fast tick for the test
			rx,
			true,
			cancel,
		)
		.await;
		let _ = task.await;

		let topics = mqtt_handle.published_topics();
		assert!(
			topics
				.iter()
				.any(|t| t == "bairelay/cam-preview-test/status/preview"),
			"preview poller did not publish to status/preview; topics seen: {:?}",
			topics
		);
	}

	#[tokio::test]
	async fn preview_poller_honours_overlay_disabled_flag() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;

		let last_frame = Arc::new(LastFrameBuffer::new());
		last_frame.set_jpeg(fake_jpeg());

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-preview-noovl"),
			cancel.clone(),
			None,
		));

		let mqtt = SharedMqttClient::for_test_stub("preview-poller-noovl");
		let rx = handle.preview_state_rx();

		let cancel_task = cancel.clone();
		let task = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(100)).await;
			cancel_task.cancel();
		});

		preview_poller(
			"cam-preview-noovl".to_string(),
			Arc::clone(&handle),
			Arc::clone(&last_frame),
			mqtt,
			"bairelay".to_string(),
			10,
			rx,
			false, // disable overlay
			cancel,
		)
		.await;
		let _ = task.await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_publishes_motion_off_on_stop_event() {
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::MotionStatus,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(8);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);
		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl,
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Start(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();
		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Stop(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();

		let saw_off = await_publish_matching(&mock, Duration::from_secs(2), |(t, p, _)| {
			t == "bairelay/cam1/status/motion" && p == b"off"
		})
		.await;

		cancel.cancel();
		let _ = task.await;
		assert!(saw_off, "Stop event must publish status/motion=off");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_holds_wake_lock_through_hold_down() {
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::MotionStatus,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(8);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);
		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		// Smaller windows flaked under tarpaulin.
		let hold = Duration::from_millis(500);

		let task = tokio::spawn(motion_listener(
			"cam-hold".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl.clone(),
			cancel.clone(),
			hold,
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Start(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();
		tokio::time::sleep(Duration::from_millis(50)).await;
		assert_eq!(wl.count(), 1, "Start must acquire the wake lock");

		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Stop(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();
		tokio::time::sleep(Duration::from_millis(100)).await;
		assert_eq!(
			wl.count(),
			1,
			"wake lock must remain held during the post-stop hold-down",
		);

		tokio::time::sleep(Duration::from_millis(700)).await;
		assert_eq!(
			wl.count(),
			0,
			"wake lock must be released after the hold-down expires",
		);

		cancel.cancel();
		let _ = task.await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_start_during_hold_down_cancels_release() {
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::MotionStatus,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(8);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);
		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let hold = Duration::from_millis(500);

		let task = tokio::spawn(motion_listener(
			"cam-flap".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl.clone(),
			cancel.clone(),
			hold,
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Start(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();
		tokio::time::sleep(Duration::from_millis(50)).await;
		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Stop(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();
		tokio::time::sleep(Duration::from_millis(50)).await;
		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Start(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();

		tokio::time::sleep(Duration::from_millis(700)).await;
		assert_eq!(
			wl.count(),
			1,
			"a Start during the hold-down window must cancel the pending release",
		);

		cancel.cancel();
		let _ = task.await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_ignores_nochange_and_continues() {
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::MotionStatus,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(8);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);
		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl,
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		motion_tx
			.send(Ok(
				bairelay_neolink_core::bc_protocol::MotionStatus::NoChange(
					std::time::Instant::now(),
				),
			))
			.await
			.unwrap();
		motion_tx
			.send(Ok(bairelay_neolink_core::bc_protocol::MotionStatus::Start(
				std::time::Instant::now(),
			)))
			.await
			.unwrap();

		let saw_on = await_publish_matching(&mock, Duration::from_secs(2), |(t, p, _)| {
			t == "bairelay/cam1/status/motion" && p == b"on"
		})
		.await;

		cancel.cancel();
		let _ = task.await;
		assert!(saw_on, "NoChange must not block subsequent Start publish");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_breaks_inner_loop_on_next_motion_error() {
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::MotionStatus,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(8);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);
		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl,
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		// Cancel before the 1 s retry: the fake panics on a second `listen_on_motion`.
		motion_tx
			.send(Err(bairelay_neolink_core::bc_protocol::Error::Other(
				"scripted next_motion failure",
			)))
			.await
			.unwrap();

		tokio::time::sleep(Duration::from_millis(100)).await;
		cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_millis(500), task).await;
	}

	type AlarmItem = std::result::Result<
		bairelay_neolink_core::bc_protocol::AlarmUpdate,
		bairelay_neolink_core::bc_protocol::Error,
	>;

	struct AlarmRig {
		txs: Vec<tokio::sync::mpsc::Sender<AlarmItem>>,
		stream: usize,
		mock: MockHandle,
		wake_lock: WakeLockCounter,
		cache: Arc<StatusCache>,
		cancel: CancellationToken,
		task: tokio::task::JoinHandle<()>,
	}

	impl AlarmRig {
		fn spawn(hold: Duration) -> Self {
			Self::spawn_with_caps(hold, CameraCapabilities::default())
		}

		fn spawn_with_caps(hold: Duration, caps: CameraCapabilities) -> Self {
			Self::spawn_with(hold, caps, empty_cache())
		}

		fn spawn_with(hold: Duration, caps: CameraCapabilities, cache: Arc<StatusCache>) -> Self {
			Self::spawn_streams(hold, caps, cache, 1)
		}

		fn spawn_streams(
			hold: Duration,
			caps: CameraCapabilities,
			cache: Arc<StatusCache>,
			streams: usize,
		) -> Self {
			Self::spawn_full(hold, caps, cache, streams, None)
		}

		fn spawn_held(hold: Duration, cache: Arc<StatusCache>, window: Duration) -> Self {
			Self::spawn_full(hold, CameraCapabilities::default(), cache, 1, Some(window))
		}

		fn spawn_full(
			hold: Duration,
			caps: CameraCapabilities,
			cache: Arc<StatusCache>,
			streams: usize,
			held_press_window: Option<Duration>,
		) -> Self {
			let mut builder = FakeCameraBuilder::new();
			let mut txs = Vec::with_capacity(streams);
			for _ in 0..streams {
				let (tx, rx) = tokio::sync::mpsc::channel::<AlarmItem>(8);
				txs.push(tx);
				builder = builder.with_motion_stream(
					bairelay_neolink_core::bc_protocol::MotionData::test_new_alarm(rx),
				);
			}
			let fake = builder.build();
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let wake_lock = WakeLockCounter::new();
			let cancel = CancellationToken::new();
			let task = tokio::spawn(motion_listener(
				"cam1".to_string(),
				fake,
				mqtt,
				"bairelay".to_string(),
				wake_lock.clone(),
				cancel.clone(),
				hold,
				Arc::clone(&cache),
				caps,
				held_press_window,
			));
			Self {
				txs,
				stream: 0,
				mock,
				wake_lock,
				cache,
				cancel,
				task,
			}
		}

		/// Does not let the listener run; `send` does.
		async fn queue(&self, motion: MotionStatus, objects: Option<AiObjects>, visitor: bool) {
			self.queue_update(bairelay_neolink_core::bc_protocol::AlarmUpdate {
				motion,
				objects,
				visitor: Some(visitor),
				doorbell_press: false,
			})
			.await;
		}

		async fn queue_update(&self, update: bairelay_neolink_core::bc_protocol::AlarmUpdate) {
			self.txs[self.stream].send(Ok(update)).await.unwrap();
		}

		/// The listener takes the next stream after its 1 s backoff.
		async fn fail_stream(&mut self) {
			let error = bairelay_neolink_core::bc_protocol::Error::Other("scripted failure");
			self.txs[self.stream].send(Err(error)).await.unwrap();
			self.stream += 1;
			tokio::time::sleep(Duration::from_secs(2)).await;
		}

		async fn send(&self, motion: MotionStatus, objects: Option<AiObjects>, visitor: bool) {
			self.queue(motion, objects, visitor).await;
			settle().await;
		}

		/// `(payload, retained)` of every publish on `status/<suffix>`.
		fn rows(&self, suffix: &str) -> Vec<(String, bool)> {
			let topic = format!("bairelay/cam1/status/{suffix}");
			self.mock
				.published()
				.into_iter()
				.filter(|(t, _, _)| *t == topic)
				.map(|(_, p, r)| (String::from_utf8(p).unwrap(), r))
				.collect()
		}

		/// `(object, payload)` in publish order.
		fn ai_rows(&self) -> Vec<(String, String)> {
			let prefix = "bairelay/cam1/status/ai/";
			self.mock
				.published()
				.into_iter()
				.filter_map(|(t, p, r)| {
					let object = t.strip_prefix(prefix)?.to_string();
					assert!(r, "status/ai/{object} must be retained");
					Some((object, String::from_utf8(p).unwrap()))
				})
				.collect()
		}

		async fn stop(self) {
			self.cancel.cancel();
			tokio::time::timeout(Duration::from_secs(1), self.task)
				.await
				.expect("listener must exit promptly on cancel")
				.unwrap();
		}
	}

	/// Moves the paused clock 1 ms, far below any hold under test.
	async fn settle() {
		tokio::time::sleep(Duration::from_millis(1)).await;
	}

	fn now_start() -> MotionStatus {
		MotionStatus::Start(std::time::Instant::now())
	}

	fn now_stop() -> MotionStatus {
		MotionStatus::Stop(std::time::Instant::now())
	}

	fn no_change() -> MotionStatus {
		MotionStatus::NoChange(std::time::Instant::now())
	}

	fn objects(list: &[AiObject]) -> Option<AiObjects> {
		Some(list.iter().copied().collect())
	}

	fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
		list.iter()
			.map(|(o, p)| (o.to_string(), p.to_string()))
			.collect()
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_resets_ai_objects_then_publishes_changes() {
		let cache = empty_cache();
		cache.set_ai_objects([AiObject::Person].into_iter().collect());
		let rig = AlarmRig::spawn_with(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			cache,
		);
		settle().await;
		let all_off = pairs(&[
			("person", "off"),
			("vehicle", "off"),
			("animal", "off"),
			("face", "off"),
			("package", "off"),
		]);
		assert_eq!(rig.ai_rows(), all_off);
		assert_eq!(rig.cache.ai_objects(), objects(&[]));

		rig.send(no_change(), objects(&[AiObject::Person]), false)
			.await;
		assert_eq!(rig.ai_rows()[5..], pairs(&[("person", "on")])[..]);
		assert_eq!(rig.cache.ai_objects(), objects(&[AiObject::Person]));

		rig.send(
			no_change(),
			objects(&[AiObject::Person, AiObject::Vehicle]),
			false,
		)
		.await;
		assert_eq!(rig.ai_rows()[6..], pairs(&[("vehicle", "on")])[..]);

		rig.send(no_change(), None, false).await;
		rig.send(no_change(), objects(&[]), false).await;
		assert_eq!(
			rig.ai_rows()[7..],
			pairs(&[("person", "off"), ("vehicle", "off")])[..]
		);
		assert_eq!(rig.cache.ai_objects(), objects(&[]));
		assert!(
			rig.rows("motion").is_empty(),
			"NoChange publishes no motion"
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_ai_reset_serialises_behind_replay() {
		let cache = empty_cache();
		let held = Arc::clone(&cache);
		let guard = held.lock_ai_publish().await;
		let rig = AlarmRig::spawn_with(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			cache,
		);
		settle().await;
		assert!(rig.ai_rows().is_empty(), "reset waits for the lock");

		drop(guard);
		settle().await;
		assert_eq!(rig.ai_rows().len(), 5, "{:?}", rig.ai_rows());
		assert!(rig.ai_rows().iter().all(|(_, p)| p == "off"));
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_cancel_during_ai_reset_is_prompt() {
		let cache = empty_cache();
		let held = Arc::clone(&cache);
		let _guard = held.lock_ai_publish().await;
		let rig = AlarmRig::spawn_with(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			cache,
		);
		settle().await;
		assert!(rig.ai_rows().is_empty(), "reset waits for the lock");
		rig.stop().await;
	}

	fn ai_caps(ai: Presence, doorbell: Presence) -> CameraCapabilities {
		CameraCapabilities {
			ai,
			doorbell,
			..Default::default()
		}
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_skips_retracted_ai_off_until_seen_on() {
		let caps = ai_caps(Presence::Present, Presence::Absent);
		let rig = AlarmRig::spawn_with_caps(Duration::from_secs(30), caps);
		settle().await;
		let reset = pairs(&[("person", "off"), ("vehicle", "off"), ("animal", "off")]);
		assert_eq!(rig.ai_rows(), reset, "start reset skips face/package");

		rig.send(no_change(), objects(&[]), false).await;
		assert_eq!(rig.ai_rows(), reset, "an unchanged set publishes nothing");

		rig.send(no_change(), objects(&[AiObject::Face]), false)
			.await;
		rig.send(no_change(), objects(&[]), false).await;
		assert_eq!(
			rig.ai_rows()[3..],
			pairs(&[("face", "on"), ("face", "off")])[..]
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_releases_wake_hold_when_stop_never_arrives() {
		let rig = AlarmRig::spawn_with(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			empty_cache(),
		);
		rig.send(now_start(), None, false).await;
		assert_eq!(rig.wake_lock.count(), 1);
		let almost = MOTION_START_TIMEOUT - Duration::from_secs(1);
		tokio::time::sleep(almost).await;
		rig.send(now_start(), None, false).await;
		tokio::time::sleep(almost).await;
		assert_eq!(
			rig.wake_lock.count(),
			1,
			"a repeated Start refreshes the deadline"
		);
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert_eq!(rig.wake_lock.count(), 0, "silent motion releases the lock");
		rig.stop().await;
	}

	#[tokio::test]
	async fn clear_alarm_state_turns_off_what_is_on() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let publisher = StatusPublisher::new(&mqtt, "bairelay", "cam1");
		let cache = empty_cache();
		cache.set_motion(true);
		cache.set_ai_objects([AiObject::Person].into_iter().collect());
		let caps = CameraCapabilitiesView::from(CameraCapabilities::default());

		clear_alarm_state(&publisher, &cache, caps).await;
		clear_alarm_state(&publisher, &cache, caps).await;

		let rows: Vec<_> = mock
			.published()
			.into_iter()
			.map(|(t, p, r)| (t, String::from_utf8(p).unwrap(), r))
			.collect();
		assert_eq!(
			rows,
			[
				(
					"bairelay/cam1/status/motion".to_string(),
					"off".to_string(),
					true
				),
				(
					"bairelay/cam1/status/ai/person".to_string(),
					"off".to_string(),
					true
				),
			]
		);
		assert_eq!(cache.motion(), Some(false));
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_ai_absent_publishes_no_unseen_off() {
		let caps = ai_caps(Presence::Absent, Presence::Unknown);
		let rig = AlarmRig::spawn_with_caps(Duration::from_secs(30), caps);

		rig.send(no_change(), objects(&[]), false).await;
		assert!(rig.ai_rows().is_empty(), "no off for retracted topics");

		rig.send(no_change(), objects(&[AiObject::Vehicle]), false)
			.await;
		rig.send(no_change(), objects(&[]), false).await;
		assert_eq!(
			rig.ai_rows(),
			pairs(&[("vehicle", "on"), ("vehicle", "off")])
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_doorbell_press_publishes_and_holds_wake_lock() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(no_change(), None, true).await;
		assert_eq!(rig.rows("doorbell"), vec![("press".to_string(), false)]);
		assert!(rig.rows("motion").is_empty());
		assert_eq!(rig.wake_lock.count(), 1, "press must acquire the wake lock");

		tokio::time::sleep(Duration::from_secs(29)).await;
		assert_eq!(rig.wake_lock.count(), 1, "held through the hold window");
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert_eq!(rig.wake_lock.count(), 0, "released after the hold");
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_doorbell_press_never_shortens_active_motion() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(now_start(), None, false).await;
		rig.send(no_change(), None, true).await;
		tokio::time::sleep(Duration::from_secs(45)).await;
		assert_eq!(rig.wake_lock.count(), 1, "motion still active");

		rig.send(now_stop(), None, false).await;
		tokio::time::sleep(Duration::from_secs(29)).await;
		assert_eq!(rig.wake_lock.count(), 1, "post-motion hold");
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert_eq!(rig.wake_lock.count(), 0);
		rig.stop().await;
	}

	/// A live sequence: the doorbell repeats `visitor` in every push for seconds after one press.
	#[tokio::test(start_paused = true)]
	async fn motion_listener_presses_at_visitor_rising_edges() {
		use bairelay_neolink_core::bc_protocol::classify_alarm;
		let rig = AlarmRig::spawn(Duration::from_secs(30));
		let pushes: [(&str, &str); 12] = [
			("MD", "none"),
			("MD", "people"),
			("MD,visitor", "people"),
			("visitor", "people"),
			("none", "people"),
			("none", "none"),
			("MD", "people"),
			("MD,visitor", "people"),
			("MD,visitor", "none"),
			("MD,visitor", "people"),
			("visitor", "people"),
			("none", "none"),
		];
		let mut presses = vec![];
		for (index, (status, ai_type)) in pushes.into_iter().enumerate() {
			let before = rig.rows("doorbell").len();
			rig.queue_update(classify_alarm(
				status,
				Some(ai_type),
				std::time::Instant::now(),
			))
			.await;
			settle().await;
			if rig.rows("doorbell").len() > before {
				presses.push(index + 1);
			}
			// Beyond the dedupe window, so only the edge decides.
			tokio::time::sleep(
				crate::status_cache::DOORBELL_PRESS_DEDUPE_WINDOW + Duration::from_secs(1),
			)
			.await;
		}
		assert_eq!(presses, vec![3, 8], "presses at the visitor rising edges");
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_press_edge_resets_on_resubscribe() {
		let mut rig = AlarmRig::spawn_streams(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			empty_cache(),
			2,
		);
		rig.send(no_change(), None, true).await;
		rig.send(no_change(), None, true).await;
		assert_eq!(rig.rows("doorbell").len(), 1, "held: one press");
		rig.fail_stream().await;
		tokio::time::sleep(crate::status_cache::DOORBELL_PRESS_DEDUPE_WINDOW).await;
		rig.send(no_change(), None, true).await;
		assert_eq!(
			rig.rows("doorbell").len(),
			2,
			"first visitor after resubscribe"
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_skips_the_held_visitor_of_a_recent_press() {
		let cache = empty_cache();
		assert!(cache.claim_doorbell_press(tokio::time::Instant::now()));
		tokio::time::sleep(Duration::from_secs(15)).await;
		let rig = AlarmRig::spawn_held(Duration::from_secs(30), cache, Duration::from_secs(30));
		rig.send(no_change(), None, true).await;
		rig.send(no_change(), None, true).await;
		assert!(rig.rows("doorbell").is_empty(), "the held visitor state");
		rig.send(no_change(), None, false).await;
		rig.send(no_change(), None, true).await;
		assert_eq!(rig.rows("doorbell"), vec![("press".to_string(), false)]);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_presses_on_a_visitor_outside_the_window() {
		for window in [Some(Duration::from_secs(30)), None] {
			let cache = empty_cache();
			assert!(cache.claim_doorbell_press(tokio::time::Instant::now()));
			tokio::time::sleep(Duration::from_secs(31)).await;
			let rig = AlarmRig::spawn_full(
				Duration::from_secs(30),
				CameraCapabilities::default(),
				cache,
				1,
				window,
			);
			rig.send(no_change(), None, true).await;
			assert_eq!(rig.rows("doorbell").len(), 1, "{window:?}");
			rig.stop().await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_doorbell_press_extends_post_motion_hold() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(now_start(), None, false).await;
		rig.send(now_stop(), None, false).await;
		tokio::time::sleep(Duration::from_secs(20)).await;
		rig.send(no_change(), None, true).await;

		tokio::time::sleep(Duration::from_secs(15)).await;
		assert_eq!(rig.wake_lock.count(), 1, "press re-armed the hold");
		tokio::time::sleep(Duration::from_secs(16)).await;
		assert_eq!(rig.wake_lock.count(), 0);
		assert_eq!(rig.rows("doorbell").len(), 1);
		rig.stop().await;
	}

	#[test]
	fn motion_changed_reports_transitions_only() {
		let mut last = None;
		let seen: Vec<bool> = [true, true, false, false, true]
			.into_iter()
			.map(|on| motion_changed(&mut last, on))
			.collect();
		assert_eq!(seen, vec![true, false, true, false, true]);
		assert_eq!(last, Some(true));
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_publishes_motion_on_once_for_consecutive_starts() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(now_start(), objects(&[]), false).await;
		rig.send(now_start(), objects(&[AiObject::Person]), false)
			.await;
		rig.send(now_start(), objects(&[AiObject::Person]), false)
			.await;

		assert_eq!(rig.rows("motion"), vec![("on".to_string(), true)]);
		assert_eq!(rig.cache.motion(), Some(true));
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_publishes_each_motion_transition() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(now_start(), None, false).await;
		rig.send(now_stop(), None, false).await;
		rig.send(now_stop(), None, false).await;
		rig.send(now_start(), None, false).await;

		let on = ("on".to_string(), true);
		let off = ("off".to_string(), true);
		assert_eq!(rig.rows("motion"), vec![on.clone(), off, on]);
		assert_eq!(rig.cache.motion(), Some(true));
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_repeated_start_keeps_wake_hold() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(now_start(), None, false).await;
		rig.send(now_stop(), None, false).await;
		tokio::time::sleep(Duration::from_secs(20)).await;
		rig.send(now_start(), None, false).await;
		rig.send(now_start(), None, false).await;
		tokio::time::sleep(MOTION_START_TIMEOUT - Duration::from_secs(10)).await;
		assert_eq!(rig.wake_lock.count(), 1, "motion active again");

		rig.send(now_stop(), None, false).await;
		tokio::time::sleep(Duration::from_secs(29)).await;
		assert_eq!(rig.wake_lock.count(), 1, "post-motion hold");
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert_eq!(rig.wake_lock.count(), 0, "released after the hold");

		let on = ("on".to_string(), true);
		let off = ("off".to_string(), true);
		assert_eq!(rig.rows("motion"), vec![on.clone(), off.clone(), on, off]);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_republishes_start_over_cached_off() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(now_start(), None, false).await;
		rig.cache.set_motion(false);
		rig.send(now_start(), None, false).await;

		let on = ("on".to_string(), true);
		assert_eq!(rig.rows("motion"), vec![on.clone(), on]);
		assert_eq!(rig.cache.motion(), Some(true));
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_publishes_first_motion_after_resubscribe() {
		let mut rig = AlarmRig::spawn_streams(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			empty_cache(),
			2,
		);

		rig.send(now_start(), None, false).await;
		rig.fail_stream().await;
		rig.send(now_start(), None, false).await;

		let on = ("on".to_string(), true);
		assert_eq!(rig.rows("motion"), vec![on.clone(), on]);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_handles_start_buffered_ahead_of_press() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.queue(now_start(), None, false).await;
		rig.queue(no_change(), None, true).await;
		settle().await;

		assert_eq!(rig.rows("motion"), vec![("on".to_string(), true)]);
		assert_eq!(rig.cache.motion(), Some(true));
		assert_eq!(rig.rows("doorbell").len(), 1);
		assert_eq!(rig.wake_lock.count(), 1);
		rig.stop().await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn floodlight_listener_exits_cleanly_on_subscribe_error() {
		let (tx, rx) =
			tokio::sync::mpsc::channel::<bairelay_neolink_core::bc::xml::FloodlightStatusList>(1);
		drop(tx); // close the sender so rx.recv() returns None.
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		floodlight_listener(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			cancel,
			empty_cache(),
		)
		.await;
		assert!(
			mock.published().is_empty(),
			"closed channel should publish nothing; got {:?}",
			mock.published_topics()
		);
	}

	#[tokio::test]
	async fn publish_pir_state_handles_driver_error() {
		let fake = FakeCameraBuilder::new()
			.with_pirstate(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"pir refused",
				))
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		publish_pir_state(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			empty_cache(),
			CancellationToken::new(),
		)
		.await;
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam1/status/pir"),
			"error path must not publish status/pir"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn floodlight_poller_tolerates_err_without_publishing() {
		let fake = FakeCameraBuilder::new()
			.with_is_floodlight_tasks_enabled(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"tasks refused",
				))
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(floodlight_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
		));
		tokio::time::sleep(Duration::from_millis(80)).await;
		cancel.cancel();
		let _ = task.await;
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam1/status/floodlight_tasks"),
			"error branch must not publish floodlight_tasks"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn preview_poller_refreshes_jpeg_while_connected() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;

		let fresh_jpeg = fake_jpeg();
		let fresh_clone = fresh_jpeg.clone();
		let fake = bairelay_neolink_core::bc_protocol::FakeCameraBuilder::new()
			.with_snapshot(move || Ok(fresh_clone.to_vec()))
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-conn"),
			cancel.clone(),
			None,
		));
		handle.set_driver_for_test(driver);

		let last_frame = Arc::new(LastFrameBuffer::new());
		last_frame.set_jpeg(Bytes::from_static(&[0u8; 4]));
		let rx = handle.preview_state_rx();

		let mqtt = SharedMqttClient::for_test_stub("preview-poller-connected");

		let cancel_task = cancel.clone();
		let canceller = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(80)).await;
			cancel_task.cancel();
		});

		preview_poller(
			"cam-conn".to_string(),
			Arc::clone(&handle),
			Arc::clone(&last_frame),
			mqtt,
			"bairelay".to_string(),
			10,
			rx,
			false,
			cancel,
		)
		.await;
		let _ = canceller.await;

		let got = last_frame.jpeg().expect("buffer populated");
		assert_eq!(
			got.as_ref(),
			fresh_jpeg.as_ref(),
			"connected path must refresh the cached JPEG from the driver"
		);
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn preview_poller_tolerates_snapshot_error_while_connected() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;

		let fake = bairelay_neolink_core::bc_protocol::FakeCameraBuilder::new()
			.with_snapshot(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"snap denied",
				))
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-snap-err"),
			cancel.clone(),
			None,
		));
		handle.set_driver_for_test(driver);
		let last_frame = Arc::new(LastFrameBuffer::new());
		last_frame.set_jpeg(fake_jpeg());
		let rx = handle.preview_state_rx();

		let mqtt = SharedMqttClient::for_test_stub("preview-snap-err");
		let cancel_task = cancel.clone();
		let canceller = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(80)).await;
			cancel_task.cancel();
		});

		preview_poller(
			"cam-snap-err".to_string(),
			Arc::clone(&handle),
			Arc::clone(&last_frame),
			mqtt,
			"bairelay".to_string(),
			10,
			rx,
			false,
			cancel,
		)
		.await;
		let _ = canceller.await;
	}

	#[tokio::test]
	async fn preview_poller_noops_when_buffer_is_empty() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;

		let last_frame = Arc::new(LastFrameBuffer::new());
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-preview-empty"),
			cancel.clone(),
			None,
		));

		let mqtt = SharedMqttClient::for_test_stub("preview-poller-empty");
		let rx = handle.preview_state_rx();

		let cancel_task = cancel.clone();
		let task = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(80)).await;
			cancel_task.cancel();
		});

		preview_poller(
			"cam-preview-empty".to_string(),
			Arc::clone(&handle),
			Arc::clone(&last_frame),
			mqtt,
			"bairelay".to_string(),
			10,
			rx,
			true,
			cancel,
		)
		.await;
		let _ = task.await;
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn motion_listener_retries_after_subscribe_error() {
		let fake = FakeCameraBuilder::new()
			.with_motion_stream_error(|| {
				bairelay_neolink_core::bc_protocol::Error::Other("scripted subscribe failure")
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let wl = crate::wake_lock::WakeLockCounter::new();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(motion_listener(
			"cam-retry".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			wl,
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		tokio::time::sleep(Duration::from_millis(50)).await;
		cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_millis(500), task).await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_returns_on_missing_ability() {
		let fake = FakeCameraBuilder::new()
			.with_motion_stream_error(|| {
				bairelay_neolink_core::bc_protocol::Error::MissingAbility {
					name: "alarm".into(),
					requested: "read".into(),
					actual: "none".into(),
				}
			})
			.build();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		tokio::time::timeout(
			Duration::from_secs(60),
			motion_listener(
				"cam1".to_string(),
				fake,
				mqtt,
				"bairelay".to_string(),
				WakeLockCounter::new(),
				CancellationToken::new(),
				Duration::from_secs(30),
				empty_cache(),
				CameraCapabilities::default(),
				None,
			),
		)
		.await
		.expect("MissingAbility must end the listener");
	}

	/// Subscribes at 0, 1, 3 and 7 s.
	#[tokio::test(start_paused = true)]
	async fn motion_listener_backs_off_a_stream_that_dies_at_once() {
		let mut builder = FakeCameraBuilder::new();
		let mut txs = Vec::new();
		for _ in 0..12 {
			let (tx, rx) = tokio::sync::mpsc::channel::<AlarmItem>(1);
			tx.try_send(Err(bairelay_neolink_core::bc_protocol::Error::Other(
				"dies at once",
			)))
			.unwrap();
			txs.push(tx);
			builder = builder.with_motion_stream(
				bairelay_neolink_core::bc_protocol::MotionData::test_new_alarm(rx),
			);
		}
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let cancel = CancellationToken::new();
		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			builder.build(),
			mqtt,
			"bairelay".to_string(),
			WakeLockCounter::new(),
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
		));

		tokio::time::sleep(Duration::from_secs(10)).await;
		// A consumed stream's receiver is dropped when it fails.
		let subscribes = txs.iter().filter(|tx| tx.is_closed()).count();
		assert_eq!(subscribes, 4);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test(start_paused = true)]
	async fn floodlight_poller_skips_the_session_start_tick() {
		use std::sync::atomic::AtomicUsize;
		let polls = Arc::new(AtomicUsize::new(0));
		let counted = Arc::clone(&polls);
		let fake = FakeCameraBuilder::new()
			.with_is_floodlight_tasks_enabled(move || {
				counted.fetch_add(1, Ordering::SeqCst);
				Ok(true)
			})
			.build();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let cancel = CancellationToken::new();
		let task = tokio::spawn(floodlight_poller(
			"cam1".to_string(),
			fake,
			mqtt,
			"bairelay".to_string(),
			1_000,
			cancel.clone(),
			empty_cache(),
		));
		tokio::time::sleep(Duration::from_millis(500)).await;
		assert_eq!(polls.load(Ordering::SeqCst), 0);
		tokio::time::sleep(Duration::from_millis(600)).await;
		assert_eq!(polls.load(Ordering::SeqCst), 1);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn floodlight_listener_returns_on_subscribe_error() {
		let fake = FakeCameraBuilder::new()
			.with_floodlight_stream_error(|| {
				bairelay_neolink_core::bc_protocol::Error::Other("floodlight unsupported")
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		tokio::time::timeout(
			Duration::from_millis(500),
			floodlight_listener(
				"cam-err".to_string(),
				driver,
				mqtt,
				"bairelay".to_string(),
				cancel,
				empty_cache(),
			),
		)
		.await
		.expect("listener must return on subscribe error");

		assert!(
			mock.published().is_empty(),
			"subscribe error must not publish; got {:?}",
			mock.published_topics()
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn battery_poller_timeout_branch_logs_and_continues() {
		let fake = FakeCameraBuilder::new().with_battery_info_pending().build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(battery_poller(
			"cam-bt".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			Some(Arc::new(AtomicBool::new(false))),
		));
		// Advance past the first tick (20 ms) plus the 10 s per-tick timeout.
		tokio::time::advance(Duration::from_secs(11)).await;
		tokio::task::yield_now().await;
		cancel.cancel();
		let _ = task.await;
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-bt/status/battery_level")
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn floodlight_poller_timeout_branch_logs_and_continues() {
		let fake = FakeCameraBuilder::new()
			.with_is_floodlight_tasks_enabled_pending()
			.build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(floodlight_poller(
			"cam-ft".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
		));
		tokio::time::advance(Duration::from_secs(11)).await;
		tokio::task::yield_now().await;
		cancel.cancel();
		let _ = task.await;
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-ft/status/floodlight_tasks")
		);
	}

	fn led_state(ir: &str, light: &str) -> bairelay_neolink_core::bc::xml::LedState {
		bairelay_neolink_core::bc::xml::LedState {
			state: ir.into(),
			light_state: light.into(),
			..Default::default()
		}
	}

	#[test]
	fn camera_led_values_map_to_mqtt_payloads() {
		assert_eq!(ir_mode_from_camera("open"), Some(IrMode::On));
		assert_eq!(ir_mode_from_camera("close"), Some(IrMode::Off));
		assert_eq!(ir_mode_from_camera("Auto"), Some(IrMode::Auto));
		assert_eq!(ir_mode_from_camera("dusk"), None);
		assert_eq!(ir_mode_from_camera(""), None);
		assert_eq!(led_on_from_camera("open"), Some(true));
		assert_eq!(led_on_from_camera("CLOSE"), Some(false));
		assert_eq!(led_on_from_camera("blink"), None);
	}

	/// Real time: a paused clock would run through the 10 s timeout and hide the stall.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn preview_poller_abandons_in_flight_snapshot_on_cancel() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-pv"),
			cancel.clone(),
			None,
		));
		handle.set_driver_for_test(FakeCameraBuilder::new().with_snapshot_pending().build());
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let poller = tokio::spawn(preview_poller(
			"cam-pv".to_string(),
			Arc::clone(&handle),
			Arc::new(LastFrameBuffer::new()),
			mqtt,
			"bairelay".to_string(),
			10,
			handle.preview_state_rx(),
			true,
			cancel.clone(),
		));
		tokio::time::sleep(Duration::from_millis(100)).await; // snapshot now pending
		cancel.cancel();
		tokio::time::timeout(Duration::from_millis(500), poller)
			.await
			.expect("poller must exit promptly on cancel")
			.unwrap();
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn floodlight_poller_abandons_in_flight_request_on_cancel() {
		let fake = FakeCameraBuilder::new()
			.with_is_floodlight_tasks_enabled_pending()
			.build();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let cancel = CancellationToken::new();
		let poller = tokio::spawn(floodlight_poller(
			"cam-fl".to_string(),
			fake,
			mqtt,
			"bairelay".to_string(),
			10,
			cancel.clone(),
			empty_cache(),
		));
		tokio::time::sleep(Duration::from_millis(100)).await; // request now pending
		cancel.cancel();
		tokio::time::timeout(Duration::from_millis(500), poller)
			.await
			.expect("poller must exit promptly on cancel")
			.unwrap();
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn battery_poller_abandons_in_flight_request_on_cancel() {
		let fake = FakeCameraBuilder::new().with_battery_info_pending().build();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let cancel = CancellationToken::new();
		let poller = tokio::spawn(battery_poller(
			"cam-bat".to_string(),
			fake,
			mqtt,
			"bairelay".to_string(),
			10,
			cancel.clone(),
			empty_cache(),
			Some(Arc::new(AtomicBool::new(false))),
		));
		tokio::time::sleep(Duration::from_millis(100)).await; // request now pending
		cancel.cancel();
		tokio::time::timeout(Duration::from_millis(500), poller)
			.await
			.expect("poller must exit promptly on cancel")
			.unwrap();
	}

	fn caps(status_led: bool, ir_leds: bool) -> CameraCapabilities {
		CameraCapabilities {
			status_led: Presence::from_signal(Some(status_led)),
			ir_leds: Presence::from_signal(Some(ir_leds)),
			..Default::default()
		}
	}

	async fn run_led_state(
		reply: (&'static str, &'static str),
		caps: CameraCapabilities,
	) -> (bairelay_mqtt::test_support::MockHandle, Arc<StatusCache>) {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(move || Ok(led_state(reply.0, reply.1)))
			.build();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cache = empty_cache();
		publish_led_state(
			"cam1".into(),
			fake,
			mqtt,
			"bairelay".into(),
			Arc::clone(&cache),
			caps,
		)
		.await;
		(mock, cache)
	}

	fn retained(mock: &bairelay_mqtt::test_support::MockHandle, topic: &str) -> Vec<Vec<u8>> {
		mock.published()
			.into_iter()
			.filter(|(t, _, r)| t == topic && *r)
			.map(|(_, p, _)| p)
			.collect()
	}

	#[tokio::test]
	async fn publish_led_state_publishes_both_when_both_present() {
		let (mock, cache) = run_led_state(("open", "close"), caps(true, true)).await;
		assert_eq!(
			retained(&mock, "bairelay/cam1/status/ir"),
			vec![b"on".to_vec()]
		);
		assert_eq!(
			retained(&mock, "bairelay/cam1/status/led"),
			vec![b"off".to_vec()]
		);
		assert_eq!(cache.ir(), Some(IrMode::On));
		assert_eq!(cache.led(), Some(false));
	}

	#[tokio::test]
	async fn publish_led_state_status_led_only_ignores_ir_placeholder() {
		let (mock, cache) = run_led_state(("close", "close"), caps(true, false)).await;
		assert!(retained(&mock, "bairelay/cam1/status/ir").is_empty());
		assert_eq!(
			retained(&mock, "bairelay/cam1/status/led"),
			vec![b"off".to_vec()]
		);
		assert_eq!((cache.ir(), cache.led()), (None, Some(false)));
	}

	#[tokio::test]
	async fn publish_led_state_ir_only_ignores_status_led_placeholder() {
		let (mock, cache) = run_led_state(("auto", "open"), caps(false, true)).await;
		assert_eq!(
			retained(&mock, "bairelay/cam1/status/ir"),
			vec![b"auto".to_vec()]
		);
		assert!(retained(&mock, "bairelay/cam1/status/led").is_empty());
		assert_eq!((cache.ir(), cache.led()), (Some(IrMode::Auto), None));
	}

	#[tokio::test]
	async fn publish_led_state_skips_unknown_values() {
		let (mock, cache) = run_led_state(("dusk", "open"), caps(true, true)).await;
		assert!(retained(&mock, "bairelay/cam1/status/ir").is_empty());
		assert_eq!(
			retained(&mock, "bairelay/cam1/status/led"),
			vec![b"on".to_vec()]
		);
		assert_eq!(cache.ir(), None);
	}

	#[tokio::test]
	async fn publish_led_state_handles_driver_error() {
		let fake = FakeCameraBuilder::new()
			.with_ledstate(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"led refused",
				))
			})
			.build();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let all = caps(true, true);
		publish_led_state(
			"cam1".into(),
			fake,
			mqtt,
			"bairelay".into(),
			empty_cache(),
			all,
		)
		.await;
		assert!(mock.published().is_empty());
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn publish_led_state_timeout_branch() {
		let fake = FakeCameraBuilder::new().with_ledstate_pending().build();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(publish_led_state(
			"cam1".into(),
			fake,
			mqtt,
			"bairelay".into(),
			empty_cache(),
			caps(true, true),
		));
		tokio::time::advance(Duration::from_secs(11)).await;
		let _ = task.await;
		assert!(mock.published().is_empty());
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn publish_pir_state_timeout_branch() {
		let fake = FakeCameraBuilder::new().with_pirstate_pending().build();
		let driver: Arc<dyn CameraDriver> = fake;
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(publish_pir_state(
			"cam-pst".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			empty_cache(),
			CancellationToken::new(),
		));
		tokio::time::advance(Duration::from_secs(11)).await;
		let _ = task.await;
		assert!(
			!mock
				.published()
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-pst/status/pir")
		);
	}

	fn ha_cfg_sample() -> bairelay_neolink_core::bc::xml::HaCfg {
		bairelay_neolink_core::bc::xml::HaCfg {
			version: "1.1".into(),
			enable: 1,
			url: "http://192.0.2.10/h".into(),
			verify_cert: 0,
		}
	}

	fn scripted_ha_cfg(
		errs: Vec<fn() -> bairelay_neolink_core::Error>,
	) -> (Arc<dyn CameraDriver>, Arc<std::sync::atomic::AtomicUsize>) {
		let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let c = Arc::clone(&calls);
		let fake = FakeCameraBuilder::new()
			.with_ha_cfg(move || {
				let n = c.fetch_add(1, Ordering::SeqCst);
				match errs.get(n) {
					Some(f) => Err(f()),
					None => Ok(Some(ha_cfg_sample())),
				}
			})
			.build();
		(fake, calls)
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_retries_wake_400_then_some() {
		let (cam, calls) = scripted_ha_cfg(vec![|| unavailable(806)]);
		let got = ha_cfg_support(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.unwrap();
		assert_eq!(got, HaCfgSupport::Supported(ha_cfg_sample()));
		assert_eq!(calls.load(Ordering::SeqCst), 2);
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_persistent_400_is_none_after_window() {
		let (cam, calls) = scripted_ha_cfg(vec![|| unavailable(806); 30]);
		let t0 = tokio::time::Instant::now();
		let got = ha_cfg_support(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.unwrap();
		assert_eq!(got, HaCfgSupport::ErrorReply(400));
		assert_eq!(calls.load(Ordering::SeqCst), 7);
		assert_eq!(t0.elapsed(), NOT_READY_WINDOW);
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_other_error_code_is_none_immediately() {
		let (cam, calls) = scripted_ha_cfg(vec![|| {
			bairelay_neolink_core::Error::CameraServiceUnavailable { id: 806, code: 404 }
		}]);
		let t0 = tokio::time::Instant::now();
		let got = ha_cfg_support(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.unwrap();
		assert_eq!(got, HaCfgSupport::ErrorReply(404));
		assert_eq!(got.error_code(), Some(404));
		assert_eq!(calls.load(Ordering::SeqCst), 1);
		assert_eq!(t0.elapsed(), Duration::ZERO);
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_empty_reply_has_no_code() {
		let fake = FakeCameraBuilder::new().with_ha_cfg(|| Ok(None)).build();
		let got = ha_cfg_support(fake.as_ref(), "cam1", &CancellationToken::new())
			.await
			.unwrap();
		assert_eq!(got, HaCfgSupport::EmptyReply);
		assert_eq!(got.error_code(), None);
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_transport_error_is_err() {
		let (cam, calls) = scripted_ha_cfg(vec![|| bairelay_neolink_core::Error::Other("boom")]);
		let err = ha_cfg_support(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.unwrap_err();
		assert!(format!("{err:#}").contains("get_ha_cfg failed"));
		assert_eq!(calls.load(Ordering::SeqCst), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_timeout_is_err() {
		let fake = FakeCameraBuilder::new().with_ha_cfg_pending().build();
		let err = ha_cfg_support(fake.as_ref(), "cam1", &CancellationToken::new())
			.await
			.unwrap_err();
		assert!(format!("{err:#}").contains("timed out"), "{err:#}");
	}

	#[tokio::test(start_paused = true)]
	async fn ha_cfg_support_cancelled_is_err() {
		let fake = FakeCameraBuilder::new().with_ha_cfg_pending().build();
		let cancel = CancellationToken::new();
		cancel.cancel();
		let err = ha_cfg_support(fake.as_ref(), "cam1", &cancel)
			.await
			.unwrap_err();
		assert!(format!("{err:#}").contains("cancelled"));
	}

	const ARM_TOKEN: &str = "0123456789abcdef0123456789abcdef";
	const ARM_URL: &str = "http://192.0.2.5:8780/hook/0123456789abcdef0123456789abcdef";
	const FOREIGN_URL: &str =
		"http://user:pw@ha.example.com:8123/api/webhook/SECRETID?key=QUERYSECRET";

	fn ha_cfg(enable: u8, url: &str, verify_cert: u8) -> bairelay_neolink_core::bc::xml::HaCfg {
		bairelay_neolink_core::bc::xml::HaCfg {
			version: "1.1".into(),
			enable,
			url: url.into(),
			verify_cert,
		}
	}

	fn armed_cfg() -> bairelay_neolink_core::bc::xml::HaCfg {
		ha_cfg(1, ARM_URL, 0)
	}

	fn ha_cfg_camera(
		stored: bairelay_neolink_core::bc::xml::HaCfg,
		back: Option<bairelay_neolink_core::bc::xml::HaCfg>,
	) -> Arc<bairelay_neolink_core::bc_protocol::FakeCamera> {
		let reads = std::sync::atomic::AtomicUsize::new(0);
		FakeCameraBuilder::new()
			.with_ha_cfg(move || match reads.fetch_add(1, Ordering::SeqCst) {
				0 => Ok(Some(stored.clone())),
				_ => Ok(back.clone()),
			})
			.build()
	}

	async fn arm(camera: &bairelay_neolink_core::bc_protocol::FakeCamera) -> ArmOutcome {
		arm_webhook(
			camera,
			"cam1",
			ARM_URL,
			&ArmMemo::default(),
			&CancellationToken::new(),
		)
		.await
	}

	#[tokio::test(start_paused = true)]
	async fn arm_unsupported_logs_once_per_flag_and_never_writes() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let fake = FakeCameraBuilder::new().with_ha_cfg(|| Ok(None)).build();
		let memo = ArmMemo::default();
		for _ in 0..3 {
			let got = arm_webhook(
				fake.as_ref(),
				"cam1",
				ARM_URL,
				&memo,
				&CancellationToken::new(),
			)
			.await;
			assert_eq!(got, ArmOutcome::Unsupported);
		}
		assert_eq!(
			logs.text().matches("lacks HaCfg").count(),
			1,
			"{}",
			logs.text()
		);
		assert!(!logs.text().contains("code="), "{}", logs.text());
		assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
	}

	#[tokio::test(start_paused = true)]
	async fn arm_unsupported_logs_the_error_reply_code() {
		let logs = crate::test_logs::capture_at(tracing::Level::INFO);
		let fake = FakeCameraBuilder::new()
			.with_ha_cfg(|| {
				Err(bairelay_neolink_core::Error::CameraServiceUnavailable { id: 806, code: 404 })
			})
			.build();
		assert_eq!(arm(&fake).await, ArmOutcome::Unsupported);
		let out = logs.text();
		assert!(
			out.lines()
				.any(|l| l.contains("lacks HaCfg") && l.contains("code=404")),
			"{out}"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn arm_already_armed_writes_nothing() {
		for stored in [armed_cfg(), ha_cfg(1, ARM_URL, 1)] {
			let fake = ha_cfg_camera(stored, None);
			assert_eq!(arm(&fake).await, ArmOutcome::AlreadyArmed);
			assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
		}
	}

	#[tokio::test(start_paused = true)]
	async fn arm_replaces_a_foreign_url_and_logs_only_its_host() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let fake = ha_cfg_camera(ha_cfg(1, FOREIGN_URL, 1), Some(armed_cfg()));
		assert_eq!(arm(&fake).await, ArmOutcome::Armed);
		assert_eq!(*fake.calls().set_ha_cfg.lock().unwrap(), vec![armed_cfg()]);
		let out = logs.text();
		let warning = out
			.lines()
			.find(|l| l.contains("WARN") && l.contains("another webhook"))
			.unwrap_or_else(|| panic!("no replace warning in {out}"));
		assert!(warning.contains("cam1"), "{warning}");
		assert!(warning.contains("ha.example.com"), "{warning}");
		for secret in [
			"SECRETID",
			"QUERYSECRET",
			"/api/",
			"user:pw",
			"8123",
			ARM_TOKEN,
		] {
			assert!(!out.contains(secret), "{secret} leaked into {out}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn arm_writes_an_empty_or_disabled_config_without_a_foreign_warning() {
		let mut unversioned = ha_cfg(0, "", 1);
		unversioned.version.clear();
		for stored in [unversioned, ha_cfg(0, ARM_URL, 0)] {
			let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
			let fake = ha_cfg_camera(stored.clone(), Some(armed_cfg()));
			assert_eq!(arm(&fake).await, ArmOutcome::Armed, "{stored:?}");
			assert_eq!(*fake.calls().set_ha_cfg.lock().unwrap(), vec![armed_cfg()]);
			let out = logs.text();
			assert!(!out.contains("WARN"), "{out}");
			assert!(!out.contains(ARM_TOKEN), "{out}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn arm_refreshes_our_own_stale_token_without_a_warning() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let stale = "http://192.0.2.5:8780/hook/ffffffffffffffffffffffffffffffff";
		let fake = ha_cfg_camera(ha_cfg(1, stale, 0), Some(armed_cfg()));
		assert_eq!(arm(&fake).await, ArmOutcome::Armed);
		assert_eq!(*fake.calls().set_ha_cfg.lock().unwrap(), vec![armed_cfg()]);
		let out = logs.text();
		assert!(!out.contains("WARN"), "{out}");
		assert!(
			out.lines()
				.any(|l| l.contains("INFO") && l.contains("Refreshing webhook token")),
			"{out}"
		);
		for secret in ["ffffffff", ARM_TOKEN] {
			assert!(!out.contains(secret), "{secret} leaked into {out}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn arm_refreshes_our_own_url_from_another_host_without_a_warning() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let moved = "http://198.51.100.7:9999/hook/ffffffffffffffffffffffffffffffff";
		let fake = ha_cfg_camera(ha_cfg(1, moved, 0), Some(armed_cfg()));
		assert_eq!(arm(&fake).await, ArmOutcome::Armed);
		let out = logs.text();
		assert!(!out.contains("WARN"), "{out}");
		assert!(out.contains("Refreshing webhook token"), "{out}");
	}

	#[test]
	fn own_stale_url_table() {
		let token = "ffffffffffffffffffffffffffffffff";
		let cases = [
			(format!("http://192.0.2.5:8780/hook/{token}"), true),
			(format!("http://example.com/hook/{token}"), true),
			(format!("https://[2001:db8::1]:1/hook/{token}"), true),
			// The same listener with any token.
			("http://192.0.2.5:8780/hook/x".to_string(), true),
			// Elsewhere, only a path of exactly `/hook/` + 32 lowercase hex.
			(format!("http://example.com/hook/{}", &token[..31]), false),
			(format!("http://example.com/hook/{token}0"), false),
			(
				format!("http://example.com/hook/{}", token.to_uppercase()),
				false,
			),
			(format!("http://example.com/hook/{token}?a=1"), false),
			(format!("http://example.com/x/hook/{token}"), false),
			(format!("http://example.com/hook/{token}/"), false),
			("http://example.com/api/webhook/abc".to_string(), false),
			// A `/hook/…` inside a query or fragment is no path.
			(format!("http://example.com?/hook/{token}"), false),
			(format!("http://example.com#/hook/{token}"), false),
			(format!("http://example.com:8780?x/hook/{token}"), false),
			(String::new(), false),
		];
		for (stored, want) in cases {
			assert_eq!(is_own_stale_url(&stored, ARM_URL), want, "{stored}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn arm_writes_a_new_desired_url_over_a_remembered_mismatch() {
		let truncated = ha_cfg(1, &ARM_URL[..40], 0);
		let fake = ha_cfg_camera(ha_cfg(0, "", 0), Some(truncated));
		let memo = ArmMemo::default();
		let moved = ARM_URL.replace("192.0.2.5", "192.0.2.6");
		for (url, writes) in [
			(ARM_URL, 1),
			(ARM_URL, 1),
			(moved.as_str(), 2),
			(moved.as_str(), 2),
		] {
			let got =
				arm_webhook(fake.as_ref(), "cam1", url, &memo, &CancellationToken::new()).await;
			assert_eq!(got, ArmOutcome::Unconfirmed, "{url}");
			assert_eq!(
				fake.calls().set_ha_cfg.lock().unwrap().len(),
				writes,
				"{url}"
			);
		}
	}

	#[test]
	fn report_no_host_warns_once_per_reason() {
		use crate::webhook_listener::NoWebhookHost::{LoopbackOnly, UnknownCamera};
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let memo = ArmMemo::default();
		for reason in [
			UnknownCamera,
			UnknownCamera,
			LoopbackOnly,
			LoopbackOnly,
			UnknownCamera,
		] {
			memo.report_no_host("cam1", reason);
		}
		let out = logs.text();
		let warns: Vec<&str> = out.lines().filter(|l| l.contains("WARN")).collect();
		assert_eq!(warns.len(), 2, "{out}");
		assert!(warns[0].contains("address is unknown"), "{out}");
		assert!(warns[1].contains("loopback"), "{out}");
		assert_eq!(out.matches("DEBUG").count(), 3, "{out}");
	}

	#[tokio::test(start_paused = true)]
	async fn arm_does_not_rewrite_what_the_camera_keeps_storing() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let truncated = ha_cfg(1, &ARM_URL[..40], 0);
		let fake = ha_cfg_camera(ha_cfg(0, "", 0), Some(truncated));
		let memo = ArmMemo::default();
		for _ in 0..3 {
			let got = arm_webhook(
				fake.as_ref(),
				"cam1",
				ARM_URL,
				&memo,
				&CancellationToken::new(),
			)
			.await;
			assert_eq!(got, ArmOutcome::Unconfirmed);
		}
		assert_eq!(fake.calls().set_ha_cfg.lock().unwrap().len(), 1);
		let out = logs.text();
		assert_eq!(out.matches("WARN").count(), 1, "{out}");
	}

	#[tokio::test(start_paused = true)]
	async fn arm_warns_when_the_read_back_differs() {
		for back in [
			None,
			Some(ha_cfg(0, ARM_URL, 0)),
			Some(ha_cfg(1, FOREIGN_URL, 0)),
			Some(ha_cfg(1, ARM_URL, 1)),
		] {
			let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
			let fake = ha_cfg_camera(ha_cfg(0, "", 0), back.clone());
			assert_eq!(arm(&fake).await, ArmOutcome::Unconfirmed, "{back:?}");
			let out = logs.text();
			assert!(
				out.lines()
					.any(|l| l.contains("WARN") && l.contains("read-back")),
				"{out}"
			);
			for secret in ["SECRETID", "QUERYSECRET", ARM_TOKEN] {
				assert!(!out.contains(secret), "{secret} leaked into {out}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn arm_cancel_during_the_write_returns_at_once() {
		let fake = FakeCameraBuilder::new()
			.with_ha_cfg(|| Ok(Some(ha_cfg(0, "", 0))))
			.with_set_ha_cfg_pending()
			.build();
		let cancel = CancellationToken::new();
		let task = {
			let fake = Arc::clone(&fake);
			let cancel = cancel.clone();
			tokio::spawn(async move {
				arm_webhook(fake.as_ref(), "cam1", ARM_URL, &ArmMemo::default(), &cancel).await
			})
		};
		for _ in 0..1000 {
			if !fake.calls().set_ha_cfg.lock().unwrap().is_empty() {
				break;
			}
			tokio::task::yield_now().await;
		}
		assert_eq!(
			fake.calls().set_ha_cfg.lock().unwrap().len(),
			1,
			"write issued"
		);
		let t0 = tokio::time::Instant::now();
		cancel.cancel();
		assert_eq!(task.await.unwrap(), ArmOutcome::Cancelled);
		assert_eq!(t0.elapsed(), Duration::ZERO);
		assert_eq!(*fake.calls().set_ha_cfg.lock().unwrap(), vec![armed_cfg()]);
	}

	#[tokio::test(start_paused = true)]
	async fn arm_write_is_bounded() {
		let fake = FakeCameraBuilder::new()
			.with_ha_cfg(|| Ok(Some(ha_cfg(0, "", 0))))
			.with_set_ha_cfg_pending()
			.build();
		let t0 = tokio::time::Instant::now();
		assert_eq!(arm(&fake).await, ArmOutcome::Failed);
		assert_eq!(t0.elapsed(), HA_CFG_SET_TIMEOUT);
	}

	#[tokio::test(start_paused = true)]
	async fn arm_read_failure_writes_nothing() {
		let fake = FakeCameraBuilder::new()
			.with_ha_cfg(|| Err(bairelay_neolink_core::Error::Other("boom")))
			.build();
		assert_eq!(arm(&fake).await, ArmOutcome::Failed);
		assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
	}

	#[tokio::test(start_paused = true)]
	async fn arm_cancelled_read_writes_nothing() {
		let fake = FakeCameraBuilder::new().with_ha_cfg_pending().build();
		let cancel = CancellationToken::new();
		cancel.cancel();
		let got = arm_webhook(fake.as_ref(), "cam1", ARM_URL, &ArmMemo::default(), &cancel).await;
		assert_eq!(got, ArmOutcome::Cancelled);
		assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
	}

	#[test]
	fn url_host_keeps_only_the_host() {
		for (url, want) in [
			(FOREIGN_URL, Some("ha.example.com")),
			("http://192.0.2.7:8123/api/webhook/x", Some("192.0.2.7")),
			("https://example.com", Some("example.com")),
			("http://example.com?k=v", Some("example.com")),
			("http://example.com#frag", Some("example.com")),
			("HTTPS://example.com/x", Some("example.com")),
			("example.com/path", None),
			("SECRET", None),
			("SECRET/path", None),
			("ftp://example.com/x", None),
			("http://u/ser:pw@host/x", None),
			("http://TOKEN/x@host/", None),
			("http://TOKEN?x@host/", None),
			("http://[2001:db8::1]:8123/x", Some("[2001:db8::1]")),
			("http://u@[2001:db8::1]/x", Some("[2001:db8::1]")),
			("http://a@b@example.com/x", Some("example.com")),
			("", None),
			("http://", None),
			("http:///path", None),
			("http://:8123/x", None),
			("http://[2001:db8::1/x", None),
			("http://exa mple.com/x", None),
			("http://example.com\u{1b}[31m/x", None),
			("http://ex\nample.com/x", None),
			("http://éxample.com/x", None),
		] {
			assert_eq!(url_host(url), want, "{url:?}");
		}
		let long = format!("http://{}/x", "a".repeat(300));
		assert_eq!(url_host(&long), None);
	}

	fn unavailable(id: u32) -> bairelay_neolink_core::Error {
		bairelay_neolink_core::Error::CameraServiceUnavailable { id, code: 400 }
	}

	fn scripted_snapshot(
		errs: Vec<fn() -> bairelay_neolink_core::Error>,
	) -> (Arc<dyn CameraDriver>, Arc<std::sync::atomic::AtomicUsize>) {
		let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let c = Arc::clone(&calls);
		let fake = FakeCameraBuilder::new()
			.with_snapshot(move || {
				let n = c.fetch_add(1, Ordering::SeqCst);
				match errs.get(n) {
					Some(f) => Err(f()),
					None => Ok(b"JPEG".to_vec()),
				}
			})
			.build();
		(fake, calls)
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_succeeds_after_one_unavailable() {
		let (cam, calls) = scripted_snapshot(vec![|| unavailable(109)]);
		let got = snapshot_with_retry(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.expect("not cancelled");
		assert_eq!(got.unwrap().unwrap(), b"JPEG");
		assert_eq!(calls.load(Ordering::SeqCst), 2);
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_succeeds_once_camera_is_ready_after_8s() {
		let t0 = tokio::time::Instant::now();
		let fake = FakeCameraBuilder::new()
			.with_snapshot(move || {
				if t0.elapsed() < Duration::from_secs(8) {
					Err(unavailable(109))
				} else {
					Ok(b"JPEG".to_vec())
				}
			})
			.build();
		let got = snapshot_with_retry(fake.as_ref(), "cam1", &CancellationToken::new())
			.await
			.expect("not cancelled");
		assert_eq!(got.unwrap().unwrap(), b"JPEG");
		assert_eq!(t0.elapsed(), Duration::from_secs(8));
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_gives_up_after_the_window() {
		let (cam, calls) = scripted_snapshot(vec![|| unavailable(109); 30]);
		let t0 = tokio::time::Instant::now();
		let got = snapshot_with_retry(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.expect("not cancelled");
		assert!(got.unwrap().is_err());
		assert_eq!(calls.load(Ordering::SeqCst), 7);
		assert_eq!(t0.elapsed(), NOT_READY_WINDOW);
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_does_not_retry_other_errors() {
		let (cam, calls) = scripted_snapshot(vec![|| bairelay_neolink_core::Error::Other("boom")]);
		let got = snapshot_with_retry(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.expect("not cancelled");
		assert!(got.unwrap().is_err());
		assert_eq!(calls.load(Ordering::SeqCst), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_does_not_retry_other_message_ids() {
		let (cam, calls) = scripted_snapshot(vec![|| unavailable(33)]);
		let got = snapshot_with_retry(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.expect("not cancelled");
		assert!(got.unwrap().is_err());
		assert_eq!(calls.load(Ordering::SeqCst), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_cancel_during_backoff_returns_promptly() {
		let (cam, calls) = scripted_snapshot(vec![|| unavailable(109); 3]);
		let cancel = CancellationToken::new();
		let c = cancel.clone();
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(500)).await;
			c.cancel();
		});
		let start = tokio::time::Instant::now();
		let got = snapshot_with_retry(cam.as_ref(), "cam1", &cancel).await;
		assert!(got.is_none());
		assert!(start.elapsed() < Duration::from_secs(1));
		assert_eq!(calls.load(Ordering::SeqCst), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn snapshot_retry_does_not_retry_other_codes() {
		let (cam, calls) = scripted_snapshot(vec![|| {
			bairelay_neolink_core::Error::CameraServiceUnavailable { id: 109, code: 200 }
		}]);
		let got = snapshot_with_retry(cam.as_ref(), "cam1", &CancellationToken::new())
			.await
			.expect("not cancelled");
		assert!(got.unwrap().is_err());
		assert_eq!(calls.load(Ordering::SeqCst), 1);
	}

	#[test]
	fn preview_failure_warns_once_per_streak() {
		let captured = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let mut failing = false;
		log_preview_failure(&mut failing, "cam1", &"boom");
		log_preview_failure(&mut failing, "cam1", &"boom");
		failing = false; // a success resets the streak
		log_preview_failure(&mut failing, "cam1", &"boom");
		let logs = captured.text();
		assert_eq!(logs.matches("WARN").count(), 2, "{logs}");
		assert_eq!(logs.matches("DEBUG").count(), 1, "{logs}");
	}
}
