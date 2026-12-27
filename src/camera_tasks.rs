//! Per-camera MQTT tasks. They end with the session, except `preview_poller`, which runs as long as
//! the camera's own loop.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use bairelay_neolink_core::bc::model::MSG_ID_BATTERY_INFO;
use bairelay_neolink_core::bc::xml::BatteryInfo;
use bairelay_neolink_core::bc_protocol::{
	AiObject as CoreAiObject, AiObjects, AlarmUpdate, CameraDriver, Error as CoreError,
	MotionStatus, VisitorEdge,
};

use bairelay_mqtt::control::IrMode;
use bairelay_mqtt::{AiObject, SharedMqttClient, StatusPublisher};

use crate::camera::ReconnectBackoff;
use crate::capabilities::CameraCapabilities;
#[cfg(test)]
use crate::capabilities::Presence;
use crate::preview_state::PreviewState;
use crate::status_cache::{SentPreview, StatusCache};
use crate::stream_source::MutexPoisonRecover as _;
use crate::wake_lock::{Linger, WakeLockCounter, WakeLockGuard};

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
	caps: CameraCapabilities,
	prev: Option<AiObjects>,
	next: AiObjects,
	seen_on: AiObjects,
) -> impl Iterator<Item = (AiObject, bool)> {
	CoreAiObject::ALL
		.into_iter()
		.filter(move |&o| prev.is_none_or(|p| p.contains(o) != next.contains(o)))
		.map(move |o| (o, mqtt_ai_object(o), next.contains(o)))
		.filter(move |&(core, object, detected)| {
			detected || seen_on.contains(core) || !caps.ai_object(object).is_absent()
		})
		.map(|(_, object, detected)| (object, detected))
}

/// Publishes every class while nothing is cached, else what differs from the cached set.
async fn publish_ai_objects(
	publisher: &StatusPublisher<'_>,
	cache: &StatusCache,
	caps: CameraCapabilities,
	seen_on: &mut AiObjects,
	next: AiObjects,
) {
	let _serial = cache.lock_ai_publish().await;
	let prev = cache.ai_objects();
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
	caps: CameraCapabilities,
) {
	{
		let _serial = cache.lock_ai_publish().await;
		if cache.motion() == Some(true) {
			let _ = publisher.publish_motion(false).await;
			cache.set_motion(false);
		}
	}
	// Every cached object was published `on`, so its `off` may go out even where `caps` retracts it.
	let mut seen_on = cache.ai_objects().unwrap_or_default();
	publish_ai_objects(publisher, cache, caps, &mut seen_on, AiObjects::default()).await;
}

/// Session start: clears a retained `on` that an earlier session or process left.
/// Returns the first `seen_on`.
async fn reset_ai_objects(
	publisher: &StatusPublisher<'_>,
	cache: &StatusCache,
	caps: CameraCapabilities,
) -> AiObjects {
	let mut seen_on = AiObjects::default();
	cache.clear_ai_objects();
	publish_ai_objects(publisher, cache, caps, &mut seen_on, AiObjects::default()).await;
	seen_on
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
			self.guard = Some(self.wake_lock.acquire(Linger::Event));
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
		if self.motion_until.take().is_some() {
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
			MotionStatus::Start => self.motion_start(),
			MotionStatus::Stop => self.motion_stop(),
			MotionStatus::NoChange => {}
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
	let _serial = status_cache.lock_ai_publish().await;
	if changed || status_cache.motion() != Some(on) {
		// Cached last: when the teardown aborts the publish, it still finds the `on` to clear.
		let _ = publisher.publish_motion(on).await;
		status_cache.set_motion(on);
	}
}

/// What one cmd 33 alarm stream has reported; `motion_on: None` is unknown.
#[derive(Debug, Default)]
pub(crate) struct AlarmReport {
	pub(crate) motion_on: Option<bool>,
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
	caps: CameraCapabilities,
	report: &mut AlarmReport,
	update: &AlarmUpdate,
) {
	match update.motion {
		MotionStatus::Start => {
			report_motion(
				camera_name,
				publisher,
				status_cache,
				&mut report.motion_on,
				true,
			)
			.await;
		}
		MotionStatus::Stop => {
			report_motion(
				camera_name,
				publisher,
				status_cache,
				&mut report.motion_on,
				false,
			)
			.await;
		}
		MotionStatus::NoChange => {}
	}
	if let Some(objects) = update.objects {
		tracing::debug!(camera = %camera_name, ?objects, "AI objects");
		publish_ai_objects(publisher, status_cache, caps, &mut report.seen_on, objects).await;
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
	missing_logged: Arc<AtomicBool>,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	// Reset only after `MOTION_STREAM_STABLE`: a stream that dies at once would retry every second.
	let mut backoff = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(60));
	let mut report = tokio::select! {
		_ = cancel.cancelled() => return,
		seen_on = reset_ai_objects(&publisher, &status_cache, caps) => AlarmReport {
			motion_on: None,
			seen_on,
		},
	};

	loop {
		let Some(subscribed) = cancellable(
			&cancel,
			Duration::from_secs(10),
			bc_camera.listen_on_motion(),
		)
		.await
		else {
			return;
		};
		let mut motion_data = match subscribed.unwrap_or_else(|e| Err(e.into())) {
			Ok(md) => md,
			Err(e @ CoreError::MissingAbility { .. }) => {
				// Retrying can't grant the ability.
				if !missing_logged.swap(true, Ordering::Relaxed) {
					tracing::warn!(
						camera = %camera_name,
						error = %e,
						"No motion, AI objects or doorbell presses: the model has none, or the camera account may not read them"
					);
				}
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
				result = motion_data.next_alarm_update() => {
					let update = match result {
						Ok(update) => visitor_edge.apply(update),
						Err(e) => {
							tracing::warn!(camera = %camera_name, error = %e, "Motion listener error");
							break;
						}
					};
					// First: the publishes can wait for the broker longer than the camera stays up.
					wake_hold.apply(&update);
					report_alarm_update(
						&camera_name,
						&publisher,
						&status_cache,
						caps,
						&mut report,
						&update,
					)
					.await;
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

/// Often enough for a battery camera that refuses for its first seconds: its session can be over
/// after 15 s.
const EARLY_POLL: Duration = Duration::from_secs(5);
const EARLY_POLLS: u32 = 4;

/// Up to [`EARLY_POLLS`] polls [`EARLY_POLL`] apart until the first answer, then one per `interval`.
pub(crate) struct PollTimer {
	interval: Duration,
	early_polls: u32,
	ticker: tokio::time::Interval,
}

impl PollTimer {
	pub(crate) fn new(interval: Duration) -> Self {
		Self {
			interval,
			early_polls: EARLY_POLLS,
			ticker: Self::ticker(interval.min(EARLY_POLL)),
		}
	}

	fn ticker(period: Duration) -> tokio::time::Interval {
		let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
		// Burst would fire the ticks missed during a 10 s timeout back to back and complete the
		// refusal streak within milliseconds.
		ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
		ticker
	}

	pub(crate) async fn tick(&mut self) {
		self.ticker.tick().await;
	}

	/// The interval counts from the first answer, which a waking camera gives after up to 12 s.
	pub(crate) fn polled(&mut self, answered: bool) {
		if self.early_polls == 0 {
			return;
		}
		self.early_polls = if answered { 0 } else { self.early_polls - 1 };
		if self.early_polls == 0 {
			self.ticker = Self::ticker(self.interval);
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
	let mut timer = PollTimer::new(Duration::from_millis(interval_ms));
	let mut consecutive_unsupported: u32 = 0;
	let mut ever_succeeded = false;

	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			_ = timer.tick() => {
				let Some(tick) =
					cancellable(&cancel, BATTERY_INFO_TIMEOUT, bc_camera.battery_info()).await
				else {
					break;
				};
				timer.polled(matches!(tick, Ok(Ok(_))));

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
						status_cache.set_battery_level(level);
						let _ = publisher.publish_battery_level(level).await;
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

/// Takes no wake lock: asks for snapshots only while something else keeps the camera connected.
/// Publishes when the picture or its caption changes.
pub async fn preview_poller(
	camera_name: String,
	camera: Arc<crate::camera::CameraHandle>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	preview_overlay_enabled: bool,
	cancel: CancellationToken,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	let status_cache = camera.status_cache();
	// For the start of a session and for the caption between sessions.
	let mut ticker = tokio::time::interval(Duration::from_secs(2));
	ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	let mut session_timer: Option<PollTimer> = None;
	let mut failing = false;

	loop {
		let mut due = tokio::select! {
			_ = cancel.cancelled() => break,
			_ = ticker.tick() => false,
			_ = async {
				match &mut session_timer {
					Some(timer) => timer.tick().await,
					None => std::future::pending().await,
				}
			} => true,
		};
		let mut fresh = false;
		if camera.state().is_connected()
			&& let Some(bc) = camera.bc_camera()
		{
			// The power source can become known in the middle of a session.
			let interval = camera.config().effective_preview_update(camera.power());
			let timer = session_timer.take().filter(|t| t.interval == interval);
			due |= timer.is_none();
			let timer = session_timer.insert(timer.unwrap_or_else(|| PollTimer::new(interval)));
			if !due {
				continue;
			}
			let Some(snapshot) = snapshot_with_retry(bc.as_ref(), &camera_name, &cancel).await
			else {
				break;
			};
			match snapshot {
				Ok(Ok(bytes)) => {
					failing = false;
					fresh = true;
					camera.set_preview_jpeg(bytes::Bytes::from(bytes));
				}
				// The end of the session broke it off.
				_ if !camera.state().is_connected() => {}
				Ok(Err(e)) => log_preview_failure(&mut failing, &camera_name, &e),
				Err(_) => log_preview_failure(&mut failing, &camera_name, &"timed out"),
			}
			timer.polled(fresh);
		} else {
			session_timer = None;
		}

		let mut sent = status_cache.lock_preview().await;
		let Some(jpeg) = camera.preview_jpeg() else {
			continue;
		};
		let state = if fresh || !preview_overlay_enabled {
			PreviewState::Live
		} else {
			camera.cached_preview_state()
		};
		// By address: `sent` keeps its picture alive, so a new one is somewhere else.
		if sent
			.as_ref()
			.is_some_and(|sent| sent.state == state && std::ptr::eq(&sent.jpeg[..], &jpeg[..]))
		{
			continue;
		}

		// Decodes and re-encodes the JPEG: too slow for a runtime worker.
		let render = {
			let jpeg = jpeg.clone();
			move || crate::preview_overlay::render(&jpeg, state)
		};
		let payload = match tokio::task::spawn_blocking(render).await {
			Ok(rendered) => rendered,
			Err(e) => {
				tracing::warn!(camera = %camera_name, error = %e, "preview overlay render failed");
				continue;
			}
		};

		if let Err(e) = publisher.publish_preview(&payload).await {
			tracing::warn!(
				camera = %camera_name,
				bytes = payload.len(),
				error = %e,
				"preview publish failed"
			);
			continue;
		}
		*sent = Some(SentPreview {
			jpeg,
			state,
			payload,
		});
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
	let mut timer = PollTimer::new(Duration::from_millis(interval_ms));

	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			_ = timer.tick() => {
				let request = bc_camera.is_floodlight_tasks_enabled();
				let Some(result) = cancellable(&cancel, Duration::from_secs(10), request).await else {
					break;
				};
				timer.polled(matches!(result, Ok(Ok(_))));
				match result {
					Ok(Ok(enabled)) => {
						tracing::debug!(camera = %camera_name, enabled, "Floodlight tasks");
						status_cache.set_floodlight_tasks(enabled);
						let _ = publisher.publish_floodlight_tasks_enabled(enabled).await;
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
			tracing::warn!(camera = %camera_name, error = %e, "Floodlight listener failed");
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
							status_cache.set_floodlight(on);
							let _ = publisher.publish_floodlight(on).await;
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
	let request = || bc_camera.get_pirstate();
	let Some(pir_state) = ask_until_answered(&camera_name, "PIR state", &cancel, request).await
	else {
		return;
	};
	let enabled = pir_state.enable == 1;
	tracing::debug!(camera = %camera_name, enabled, "PIR state");
	status_cache.set_pir(enabled);
	let _ = publisher.publish_pir(enabled).await;
}

/// Asks at once, 5, 10, 20, 40 s ... later and at last every 10 min. `None` when `cancel` fires or
/// the ability report of the login rules the request out.
pub(crate) async fn ask_until_answered<T, Fut>(
	camera: &str,
	what: &str,
	cancel: &CancellationToken,
	mut request: impl FnMut() -> Fut,
) -> Option<T>
where
	Fut: std::future::Future<Output = Result<T, CoreError>>,
{
	let started = tokio::time::Instant::now();
	loop {
		let reply = cancellable(cancel, Duration::from_secs(10), request()).await?;
		match reply.unwrap_or_else(|e| Err(e.into())) {
			Ok(answer) => return Some(answer),
			Err(e) => {
				tracing::debug!(camera = %camera, error = %e, "{what} query failed");
				if matches!(e, CoreError::MissingAbility { .. }) {
					return None;
				}
			}
		}
		let pause = started
			.elapsed()
			.clamp(EARLY_POLL, Duration::from_secs(600));
		if !crate::run_support::sleep_or_cancel(pause, cancel).await {
			return None;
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
/// Covers a read, the write and the read-back.
const HA_CFG_SET_TIMEOUT: Duration = Duration::from_secs(10);
/// How long after the first attempt a retry may still start.
const NOT_READY_WINDOW: Duration = Duration::from_secs(12);
const NOT_READY_BACKOFF: Duration = Duration::from_secs(2);
const SNAPSHOT_MSG_ID: u32 = 109;
const HA_CFG_MSG_ID: u32 = 806;
/// Reply code an Argus returns while it finishes waking ("not yet ready").
pub(crate) const NOT_READY_CODE: u16 = 400;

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
	cache.set_ir(mode);
	let _ = publisher.publish_ir(mode).await;
}

async fn publish_status_led(publisher: &StatusPublisher<'_>, cache: &StatusCache, on: bool) {
	cache.set_led(on);
	let _ = publisher.publish_led(on).await;
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum LedWrite {
	Ir(IrMode),
	Led(bool),
}

/// Reads the value back, as a camera may ignore a write and still answer OK. `false` when the camera
/// reports another value.
pub(crate) async fn publish_after_led_write(
	bc_camera: &dyn CameraDriver,
	publisher: &StatusPublisher<'_>,
	status_cache: &StatusCache,
	written: LedWrite,
) -> bool {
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
			mode == requested
		}
		LedWrite::Led(requested) => {
			let on = reread
				.as_ref()
				.and_then(|led| led_on_from_camera(&led.light_state))
				.unwrap_or(requested);
			publish_status_led(publisher, status_cache, on).await;
			on == requested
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
	cancel: CancellationToken,
) {
	let publisher = StatusPublisher::new(&mqtt, &topic_prefix, &camera_name);
	let request = || bc_camera.get_ledstate();
	let Some(led) = ask_until_answered(&camera_name, "LED state", &cancel, request).await else {
		return;
	};
	tracing::debug!(
		camera = %camera_name, ir = %led.state, status_led = %led.light_state,
		ir_leds = ?caps.ir_leds, status_led_hw = ?caps.status_led,
		"LED state"
	);
	if let Some(mode) = ir_mode_from_camera(&led.state).filter(|_| caps.ir_leds.is_present()) {
		publish_ir(&publisher, &status_cache, mode).await;
	}
	if let Some(on) = led_on_from_camera(&led.light_state).filter(|_| caps.status_led.is_present())
	{
		publish_status_led(&publisher, &status_cache, on).await;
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
	use crate::test_values::{fake_jpeg, led_state, preview_rows};
	use bairelay_mqtt::test_support::MockHandle;
	use bairelay_neolink_core::bc_protocol::{AiObject, CameraDriver, FakeCameraBuilder};
	use std::sync::atomic::{AtomicBool, Ordering};

	fn empty_cache() -> Arc<StatusCache> {
		Arc::new(StatusCache::default())
	}

	#[tokio::test(start_paused = true)]
	async fn battery_poller_publishes_level_on_success() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;

		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 101,
					..Default::default()
				})
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cache = empty_cache();
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let task = tokio::spawn(battery_poller(
			"cam1".to_string(),
			driver,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			Arc::clone(&cache),
			Some(Arc::new(AtomicBool::new(false))),
		));

		tokio::time::sleep(Duration::from_millis(100)).await;

		cancel.cancel();
		task.await.unwrap();

		let levels = mock.on("bairelay/cam1/status/battery_level");
		assert_eq!(levels.first(), Some(&(b"100".to_vec(), true)));
		assert_eq!(cache.battery_level(), Some(100));
	}

	#[tokio::test(start_paused = true)]
	async fn battery_poller_tolerates_transient_error_and_recovers() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;
		use std::sync::atomic::{AtomicU32, Ordering};

		let call = AtomicU32::new(0);
		let fake = FakeCameraBuilder::new()
			.with_battery_info(move || {
				if call.fetch_add(1, Ordering::AcqRel) == 0 {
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

		tokio::time::sleep(Duration::from_millis(100)).await;

		cancel.cancel();
		task.await.unwrap();

		let levels = mock.on("bairelay/cam1/status/battery_level");
		assert_eq!(levels.first(), Some(&(b"33".to_vec(), true)));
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
				reply: Arc::new(Bc::new(
					BcMeta {
						msg_id: MSG_ID_BATTERY_INFO,
						channel_id: 0,
						stream_type: 0,
						response_code: 200,
						msg_num: 0,
						class: 0x6414,
					},
					None,
					None,
				)),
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
				requested: "read",
				actual: "none",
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

	#[tokio::test(start_paused = true)]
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

	#[tokio::test(start_paused = true)]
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

		tokio::time::sleep(Duration::from_millis(300)).await;
		cancel.cancel();
		task.await.unwrap();

		assert_eq!(
			mock.on("bairelay/cam1/status/battery_level"),
			[(b"55".to_vec(), true)]
		);
		assert!(
			call.load(Ordering::Acquire) > BATTERY_MAX_UNSUPPORTED + 1,
			"test must actually drive more refusals than the streak limit"
		);
		assert!(
			!unsupported.load(Ordering::Acquire),
			"a camera that has answered once must never be latched as batteryless"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn floodlight_listener_publishes_on_event() {
		use bairelay_neolink_core::bc::xml::{FloodlightStatus, FloodlightStatusList};

		let (tx, rx) = tokio::sync::mpsc::channel::<FloodlightStatusList>(4);
		let cache = empty_cache();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(floodlight_listener(
			"cam1".to_string(),
			FakeCameraBuilder::new().with_floodlight_stream(rx).build(),
			mqtt,
			"bairelay".to_string(),
			CancellationToken::new(),
			Arc::clone(&cache),
		));

		for (status, on) in [(1, true), (0, false)] {
			tx.send(FloodlightStatusList {
				version: "1.1".to_string(),
				floodlight_status_list: vec![FloodlightStatus { status }],
			})
			.await
			.unwrap();
			settle().await;
			assert_eq!(cache.floodlight(), Some(on));
		}
		assert_eq!(
			mock.on("bairelay/cam1/status/floodlight"),
			[
				(br#"{"state":"on"}"#.to_vec(), true),
				(br#"{"state":"off"}"#.to_vec(), true)
			]
		);
		drop(tx);
		tokio::time::timeout(Duration::from_secs(1), task)
			.await
			.expect("a closed channel ends the listener")
			.unwrap();
	}

	#[tokio::test(start_paused = true)]
	async fn publish_pir_state_publishes_enabled() {
		use bairelay_neolink_core::bc::xml::RfAlarmCfg;

		// `None`: the ability report of the login has no PIR.
		for (enable, payload) in [(Some(1), Some("on")), (Some(0), Some("off")), (None, None)] {
			let fake = FakeCameraBuilder::new()
				.with_pirstate(move || {
					let enable = enable.ok_or_else(|| CoreError::MissingAbility {
						name: "rfAlarm".into(),
						requested: "read",
						actual: "none",
					})?;
					Ok(RfAlarmCfg {
						enable,
						..Default::default()
					})
				})
				.build();
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let cache = empty_cache();
			let task = publish_pir_state(
				"cam1".to_string(),
				fake,
				mqtt,
				"bairelay".to_string(),
				Arc::clone(&cache),
				CancellationToken::new(),
			);
			tokio::time::timeout(Duration::from_secs(3600), task)
				.await
				.expect("asked once");
			let want: Vec<_> = payload.map(|p| (p.into(), true)).into_iter().collect();
			assert_eq!(mock.on("bairelay/cam1/status/pir"), want);
			assert_eq!(cache.pir(), enable.map(|enable| enable == 1));
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_preview_is_published_when_the_picture_or_its_caption_changes() {
		use crate::camera::{CameraHandle, CameraState};
		use crate::config::test_helpers::minimal_camera_config;
		use crate::preview_overlay::render;
		use PreviewState::{Connecting, Sleeping};

		for overlay in [true, false] {
			let cancel = CancellationToken::new();
			let mut config = minimal_camera_config("cam");
			config.power = Some(crate::config::PowerSource::Battery);
			config.mqtt.preview_update = Some(2_000);
			let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));
			let (old, new) = (fake_jpeg(32, 32), fake_jpeg(48, 32));
			let refuses = Arc::new(AtomicBool::new(true));
			let fake = FakeCameraBuilder::new()
				.with_snapshot({
					let (new, refuses) = (new.to_vec(), Arc::clone(&refuses));
					move || match refuses.load(Ordering::SeqCst) {
						true => Err(CoreError::Other("refused")),
						false => Ok(new.clone()),
					}
				})
				.build();
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let task = tokio::spawn(preview_poller(
				"cam".to_string(),
				Arc::clone(&handle),
				mqtt,
				"bairelay".to_string(),
				overlay,
				cancel.clone(),
			));

			let mut seen = 0;
			let mut published_in_a_minute = async |step: &str, want: &[&bytes::Bytes]| {
				tokio::time::sleep(Duration::from_secs(60)).await;
				let mut rows = Vec::new();
				for picture in want {
					rows.extend(preview_rows(picture).await);
				}
				let got = mock.on("bairelay/cam/status/preview").split_off(seen);
				assert!(got == rows, "overlay {overlay}, {step}: {} rows", got.len());
				seen += got.len();
			};
			let captioned = |jpeg, state| match overlay {
				true => vec![render(jpeg, state)],
				false => Vec::new(),
			};

			// Between two ticks.
			tokio::time::sleep(Duration::from_secs(1)).await;
			published_in_a_minute("no picture", &[]).await;
			handle.set_preview_jpeg(old.clone());
			let first = if overlay {
				render(&old, Sleeping)
			} else {
				old.clone()
			};
			published_in_a_minute("asleep", &[&first]).await;
			let wake = handle.wake_lock().acquire(Linger::Viewer);
			let waking = captioned(&old, Connecting);
			published_in_a_minute("waking", &Vec::from_iter(&waking)).await;
			handle.set_driver_for_test(fake);
			published_in_a_minute("connected, no picture", &[]).await;
			refuses.store(false, Ordering::SeqCst);
			published_in_a_minute("connected", &[&new; 30]).await;
			refuses.store(true, Ordering::SeqCst);
			let refused = captioned(&new, Connecting);
			published_in_a_minute("refused", &Vec::from_iter(&refused)).await;
			drop(wake);
			handle.set_state_for_test(CameraState::Disconnected);
			let asleep = captioned(&new, Sleeping);
			published_in_a_minute("asleep again", &Vec::from_iter(&asleep)).await;

			cancel.cancel();
			task.await.unwrap();
		}
	}

	#[tokio::test(start_paused = true)]
	async fn previews_come_early_in_a_session_and_then_as_the_power_source_allows() {
		use crate::camera::CameraHandle;
		use crate::camera::CameraState::{self, Connected, Connecting, Disconnected};
		use crate::config::PowerSource::{self, Battery, Mains};
		use crate::config::test_helpers::minimal_camera_config;
		use crate::power::Evidence;
		use std::sync::Mutex;

		struct Row {
			name: &'static str,
			power: Option<PowerSource>,
			preview_update: Option<u64>,
			/// Seconds in which the camera answers 400.
			waking: std::ops::Range<u64>,
			states: [(CameraState, u64); 3],
			/// The `battery` field of a Support reply that comes after the first state.
			late_support: Option<u32>,
			/// Seconds at which the camera sent a picture.
			pictures: Vec<u64>,
		}
		let every = |step, from, to| (from..=to).step_by(step);
		let base = || Row {
			name: "battery, connected",
			power: Some(Battery),
			preview_update: None,
			waking: 0..0,
			states: [(Connected, 25), (Connected, 25), (Connected, 25)],
			late_support: None,
			pictures: vec![0, 30, 60],
		};
		let rows = [
			Row {
				name: "battery, asleep",
				states: [(Disconnected, 25), (Disconnected, 25), (Disconnected, 25)],
				pictures: vec![],
				..base()
			},
			Row {
				name: "battery, waking",
				waking: 5..11,
				states: [(Connecting, 5), (Connected, 75), (Disconnected, 60)],
				pictures: vec![12, 42, 72],
				..base()
			},
			Row {
				name: "battery, waking, set to 2 s",
				preview_update: Some(2_000),
				waking: 5..11,
				states: [(Connecting, 5), (Connected, 20), (Disconnected, 60)],
				pictures: every(2, 12, 24).collect(),
				..base()
			},
			Row {
				name: "battery, two sessions",
				states: [(Connected, 35), (Disconnected, 10), (Connected, 30)],
				pictures: vec![0, 30, 46],
				..base()
			},
			Row {
				name: "battery, set to 5 s",
				preview_update: Some(5_000),
				pictures: every(5, 0, 74).collect(),
				..base()
			},
			Row {
				name: "mains",
				power: Some(Mains),
				pictures: every(2, 0, 74).collect(),
				..base()
			},
			Row {
				name: "mains, link dropped",
				power: Some(Mains),
				states: [(Connected, 31), (Disconnected, 14), (Connected, 30)],
				pictures: every(2, 0, 30).chain(every(2, 46, 74)).collect(),
				..base()
			},
			Row {
				name: "power unknown",
				power: None,
				..base()
			},
			Row {
				name: "power unknown, then mains",
				power: None,
				late_support: Some(0),
				pictures: [0].into_iter().chain(every(2, 26, 74)).collect(),
				..base()
			},
			base(),
		];
		for row in rows {
			let cancel = CancellationToken::new();
			let mut config = minimal_camera_config("cam");
			config.power = row.power;
			config.mqtt.preview_update = row.preview_update;
			let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));
			let start = tokio::time::Instant::now();
			let pictures = Arc::new(Mutex::new(Vec::new()));
			let fake = FakeCameraBuilder::new()
				.with_snapshot({
					let pictures = Arc::clone(&pictures);
					move || {
						let at = start.elapsed().as_secs();
						if row.waking.contains(&at) {
							return Err(CoreError::CameraServiceUnavailable {
								id: SNAPSHOT_MSG_ID,
								code: NOT_READY_CODE,
							});
						}
						pictures.lock().unwrap().push(at);
						Ok(vec![0xFF, 0xD8])
					}
				})
				.build();
			handle.set_driver_for_test(fake);
			handle.set_state_for_test(row.states[0].0);
			let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
			let task = tokio::spawn(preview_poller(
				"cam".to_string(),
				Arc::clone(&handle),
				mqtt,
				"bairelay".to_string(),
				true,
				cancel.clone(),
			));
			for (state, secs) in row.states {
				handle.set_state_for_test(state);
				tokio::time::sleep(Duration::from_secs(secs)).await;
				if let Some(battery) = row.late_support {
					handle.record_power(Evidence::SupportBattery(battery));
				}
			}
			assert_eq!(*pictures.lock().unwrap(), row.pictures, "{}", row.name);
			assert_eq!(handle.wake_lock().count(), 0, "{}", row.name);
			cancel.cancel();
			task.await.unwrap();
		}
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
					bairelay_neolink_core::bc_protocol::MotionData::test_new(rx),
				);
			}
			let fake = builder.build();
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let wake_lock = WakeLockCounter::new(Duration::from_secs(45));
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
				Arc::default(),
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
			self.mock
				.on(&format!("bairelay/cam1/status/{suffix}"))
				.into_iter()
				.map(|(p, r)| (String::from_utf8(p).unwrap(), r))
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

		rig.send(MotionStatus::NoChange, objects(&[AiObject::Person]), false)
			.await;
		assert_eq!(rig.ai_rows()[5..], pairs(&[("person", "on")])[..]);
		assert_eq!(rig.cache.ai_objects(), objects(&[AiObject::Person]));

		rig.send(
			MotionStatus::NoChange,
			objects(&[AiObject::Person, AiObject::Vehicle]),
			false,
		)
		.await;
		assert_eq!(rig.ai_rows()[6..], pairs(&[("vehicle", "on")])[..]);

		rig.send(MotionStatus::NoChange, None, false).await;
		rig.send(MotionStatus::NoChange, objects(&[]), false).await;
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
	async fn motion_listener_publishes_behind_the_replay() {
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

		let guard = held.lock_ai_publish().await;
		rig.send(MotionStatus::Start, None, false).await;
		assert!(rig.rows("motion").is_empty(), "motion waits for the lock");
		assert_eq!(rig.wake_lock.count(), 1, "the wake hold does not");
		drop(guard);
		settle().await;
		assert_eq!(rig.rows("motion"), [("on".to_string(), true)]);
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

	#[tokio::test(start_paused = true)]
	async fn motion_listener_skips_retracted_ai_off_until_seen_on() {
		use Presence::{Absent, Present, Unknown};
		let no_doorbell = [("person", "off"), ("vehicle", "off"), ("animal", "off")];
		for (ai, doorbell, reset, object, name) in [
			(Present, Absent, &no_doorbell[..], AiObject::Face, "face"),
			(Absent, Unknown, &[][..], AiObject::Vehicle, "vehicle"),
		] {
			let caps = CameraCapabilities {
				ai,
				doorbell,
				..Default::default()
			};
			let rig = AlarmRig::spawn_with_caps(Duration::from_secs(30), caps);
			settle().await;
			let mut want = pairs(reset);
			assert_eq!(rig.ai_rows(), want, "{name}: reset at the start");

			rig.send(MotionStatus::NoChange, objects(&[]), false).await;
			assert_eq!(rig.ai_rows(), want, "{name}: an unchanged set");

			rig.send(MotionStatus::NoChange, objects(&[object]), false)
				.await;
			rig.send(MotionStatus::NoChange, objects(&[]), false).await;
			want.extend(pairs(&[(name, "on"), (name, "off")]));
			assert_eq!(rig.ai_rows(), want, "{name}: detected");
			rig.stop().await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_releases_wake_hold_when_stop_never_arrives() {
		let rig = AlarmRig::spawn_with(
			Duration::from_secs(30),
			CameraCapabilities::default(),
			empty_cache(),
		);
		rig.send(MotionStatus::Start, None, false).await;
		assert_eq!(rig.wake_lock.count(), 1);
		let almost = MOTION_START_TIMEOUT - Duration::from_secs(1);
		tokio::time::sleep(almost).await;
		rig.send(MotionStatus::Start, None, false).await;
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
		let caps = CameraCapabilities::default();

		let replay = cache.lock_ai_publish().await;
		let clear = clear_alarm_state(&publisher, &cache, caps);
		let waited = tokio::time::timeout(Duration::from_millis(1), clear).await;
		assert!(waited.is_err() && mock.published().is_empty());
		drop(replay);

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
	async fn motion_listener_doorbell_press_publishes_and_holds_wake_lock() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		let pressed = tokio::time::Instant::now();
		rig.send(MotionStatus::NoChange, None, true).await;
		assert_eq!(rig.rows("doorbell"), vec![("press".to_string(), false)]);
		assert!(rig.rows("motion").is_empty());
		assert_eq!(rig.wake_lock.count(), 1, "press must acquire the wake lock");

		tokio::time::sleep(Duration::from_secs(15)).await;
		rig.send(MotionStatus::Stop, None, false).await;
		tokio::time::sleep(Duration::from_secs(14)).await;
		assert_eq!(rig.wake_lock.count(), 1, "held through the hold window");
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert_eq!(
			rig.wake_lock.idle_deadline(),
			Some(pressed + Duration::from_secs(35)),
			"a Stop without motion does not extend the hold"
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_doorbell_press_never_shortens_active_motion() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(MotionStatus::Start, None, false).await;
		rig.send(MotionStatus::NoChange, None, true).await;
		tokio::time::sleep(Duration::from_secs(45)).await;
		assert_eq!(rig.wake_lock.count(), 1, "motion still active");

		rig.send(MotionStatus::Stop, None, false).await;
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
			rig.queue_update(classify_alarm(status, Some(ai_type)))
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
		rig.send(MotionStatus::NoChange, None, true).await;
		rig.send(MotionStatus::NoChange, None, true).await;
		assert_eq!(rig.rows("doorbell").len(), 1, "held: one press");
		rig.fail_stream().await;
		tokio::time::sleep(crate::status_cache::DOORBELL_PRESS_DEDUPE_WINDOW).await;
		rig.send(MotionStatus::NoChange, None, true).await;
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
		rig.send(MotionStatus::NoChange, None, true).await;
		rig.send(MotionStatus::NoChange, None, true).await;
		assert!(rig.rows("doorbell").is_empty(), "the held visitor state");
		rig.send(MotionStatus::NoChange, None, false).await;
		rig.send(MotionStatus::NoChange, None, true).await;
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
			rig.send(MotionStatus::NoChange, None, true).await;
			assert_eq!(rig.rows("doorbell").len(), 1, "{window:?}");
			rig.stop().await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_doorbell_press_extends_post_motion_hold() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(MotionStatus::Start, None, false).await;
		rig.send(MotionStatus::Stop, None, false).await;
		tokio::time::sleep(Duration::from_secs(20)).await;
		rig.send(MotionStatus::NoChange, None, true).await;

		tokio::time::sleep(Duration::from_secs(15)).await;
		assert_eq!(rig.wake_lock.count(), 1, "press re-armed the hold");
		tokio::time::sleep(Duration::from_secs(16)).await;
		assert_eq!(rig.wake_lock.count(), 0);
		assert_eq!(rig.rows("doorbell").len(), 1);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_publishes_each_motion_transition() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(MotionStatus::Start, objects(&[]), false).await;
		rig.send(MotionStatus::Start, objects(&[AiObject::Person]), false)
			.await;
		rig.send(MotionStatus::Stop, None, false).await;
		rig.send(MotionStatus::Stop, None, false).await;
		rig.send(MotionStatus::Start, None, false).await;

		let on = ("on".to_string(), true);
		let off = ("off".to_string(), true);
		assert_eq!(rig.rows("motion"), vec![on.clone(), off, on]);
		assert_eq!(rig.cache.motion(), Some(true));
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_repeated_start_keeps_wake_hold() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.send(MotionStatus::Start, None, false).await;
		rig.send(MotionStatus::Stop, None, false).await;
		tokio::time::sleep(Duration::from_secs(20)).await;
		rig.send(MotionStatus::Start, None, false).await;
		rig.send(MotionStatus::Start, None, false).await;
		tokio::time::sleep(MOTION_START_TIMEOUT - Duration::from_secs(10)).await;
		assert_eq!(rig.wake_lock.count(), 1, "motion active again");

		rig.send(MotionStatus::Stop, None, false).await;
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

		rig.send(MotionStatus::Start, None, false).await;
		rig.cache.set_motion(false);
		rig.send(MotionStatus::Start, None, false).await;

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

		rig.send(MotionStatus::Start, None, false).await;
		rig.fail_stream().await;
		rig.send(MotionStatus::Start, None, false).await;

		let on = ("on".to_string(), true);
		assert_eq!(rig.rows("motion"), vec![on.clone(), on]);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_handles_start_buffered_ahead_of_press() {
		let rig = AlarmRig::spawn(Duration::from_secs(30));

		rig.queue(MotionStatus::Start, None, false).await;
		rig.queue(MotionStatus::NoChange, None, true).await;
		settle().await;

		assert_eq!(rig.rows("motion"), vec![("on".to_string(), true)]);
		assert_eq!(rig.cache.motion(), Some(true));
		assert_eq!(rig.rows("doorbell").len(), 1);
		assert_eq!(rig.wake_lock.count(), 1);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_retries_after_subscribe_error() {
		let subscribes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let count = Arc::clone(&subscribes);
		let fake = FakeCameraBuilder::new()
			.with_motion_stream_error(move || {
				count.fetch_add(1, Ordering::SeqCst);
				bairelay_neolink_core::bc_protocol::Error::Other("scripted subscribe failure")
			})
			.build();

		let cancel = CancellationToken::new();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(motion_listener(
			"cam-retry".to_string(),
			fake,
			mqtt,
			"bairelay".to_string(),
			crate::wake_lock::WakeLockCounter::new(Duration::from_secs(45)),
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
			Arc::default(),
		));

		// At 0, 1, 3 and 7 s.
		tokio::time::sleep(Duration::from_secs(10)).await;
		assert_eq!(subscribes.load(Ordering::SeqCst), 4);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_subscribes_again_when_no_answer_comes() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let cancel = CancellationToken::new();
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			FakeCameraBuilder::new()
				.with_motion_stream_pending()
				.build(),
			mqtt,
			"bairelay".to_string(),
			WakeLockCounter::new(Duration::from_secs(45)),
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
			Arc::default(),
		));
		// Subscribes at 0, 11 and 23 s, each for 10 s. The third is in flight.
		tokio::time::sleep(Duration::from_secs(25)).await;
		let text = logs.text();
		assert_eq!(
			text.matches("Failed to start motion listener").count(),
			2,
			"{text}"
		);
		let cancelled = tokio::time::Instant::now();
		cancel.cancel();
		task.await.unwrap();
		assert_eq!(cancelled.elapsed(), Duration::ZERO);
	}

	#[tokio::test(start_paused = true)]
	async fn motion_listener_returns_on_missing_ability() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let missing_logged = Arc::new(AtomicBool::new(false));
		for _session in 0..2 {
			let fake = FakeCameraBuilder::new()
				.with_motion_stream_error(|| {
					bairelay_neolink_core::bc_protocol::Error::MissingAbility {
						name: "alarm".into(),
						requested: "read",
						actual: "none",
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
					WakeLockCounter::new(Duration::from_secs(45)),
					CancellationToken::new(),
					Duration::from_secs(30),
					empty_cache(),
					CameraCapabilities::default(),
					None,
					Arc::clone(&missing_logged),
				),
			)
			.await
			.expect("MissingAbility must end the listener");
		}
		assert_eq!(logs.text().lines().count(), 1, "{}", logs.text());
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
			builder = builder
				.with_motion_stream(bairelay_neolink_core::bc_protocol::MotionData::test_new(rx));
		}
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let cancel = CancellationToken::new();
		let task = tokio::spawn(motion_listener(
			"cam1".to_string(),
			builder.build(),
			mqtt,
			"bairelay".to_string(),
			WakeLockCounter::new(Duration::from_secs(45)),
			cancel.clone(),
			Duration::from_secs(30),
			empty_cache(),
			CameraCapabilities::default(),
			None,
			Arc::default(),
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
				match counted.fetch_add(1, Ordering::SeqCst) {
					0 => Err(CoreError::Other("tasks refused")),
					_ => Ok(true),
				}
			})
			.build();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cache = empty_cache();
		let cancel = CancellationToken::new();
		let task = tokio::spawn(floodlight_poller(
			"cam1".to_string(),
			fake,
			mqtt,
			"bairelay".to_string(),
			1_000,
			cancel.clone(),
			Arc::clone(&cache),
		));
		tokio::time::sleep(Duration::from_millis(500)).await;
		assert_eq!(polls.load(Ordering::SeqCst), 0);
		tokio::time::sleep(Duration::from_millis(1_600)).await;
		assert_eq!(polls.load(Ordering::SeqCst), 2, "an error does not end it");
		assert_eq!(
			mock.on("bairelay/cam1/status/floodlight_tasks"),
			[(b"on".to_vec(), true)]
		);
		assert_eq!(cache.floodlight_tasks(), Some(true));
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test(start_paused = true)]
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

	#[tokio::test(start_paused = true)]
	async fn battery_poller_timeout_branch_logs_and_continues() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let fake = FakeCameraBuilder::new().with_battery_info_pending().build();
		let cancel = CancellationToken::new();
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let task = tokio::spawn(battery_poller(
			"cam-bt".to_string(),
			fake,
			mqtt,
			"bairelay".to_string(),
			20,
			cancel.clone(),
			empty_cache(),
			None,
		));
		// Two polls that wait 10 s each. The third is in flight.
		tokio::time::sleep(Duration::from_secs(25)).await;
		cancel.cancel();
		task.await.unwrap();
		let text = logs.text();
		assert_eq!(text.matches("Battery poll timed out").count(), 2, "{text}");
		assert!(mock.published().is_empty());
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

	#[tokio::test(start_paused = true)]
	async fn a_snapshot_warns_unless_the_end_of_the_session_broke_it_off() {
		use crate::camera::{CameraHandle, CameraState};
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc_protocol::Error;

		for (after, warnings) in [(CameraState::Connected, 1), (CameraState::Disconnected, 0)] {
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			let cancel = CancellationToken::new();
			let config = minimal_camera_config("cam");
			let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));
			let session = Arc::downgrade(&handle);
			let camera = FakeCameraBuilder::new().with_snapshot(move || {
				session.upgrade().unwrap().set_state_for_test(after);
				Err(Error::DroppedConnection)
			});
			handle.set_driver_for_test(camera.build());
			let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
			let poller = tokio::spawn(preview_poller(
				"cam".to_string(),
				Arc::clone(&handle),
				mqtt,
				"bairelay".to_string(),
				false,
				cancel.clone(),
			));
			tokio::time::sleep(Duration::from_secs(1)).await;
			cancel.cancel();
			poller.await.unwrap();
			let logs = logs.text();
			assert_eq!(logs.matches("WARN").count(), warnings, "{after:?}: {logs}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn session_tasks_abandon_a_request_in_flight_on_cancel() {
		use crate::camera::CameraHandle;
		use crate::config::test_helpers::minimal_camera_config;
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam1"),
			cancel.clone(),
			None,
		));
		let fake = FakeCameraBuilder::new()
			.with_snapshot_pending()
			.with_battery_info_pending()
			.with_is_floodlight_tasks_enabled_pending()
			.with_pirstate_pending()
			.with_ledstate_pending()
			.build();
		handle.set_driver_for_test(Arc::clone(&fake) as Arc<dyn CameraDriver>);
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let name = || "cam1".to_string();
		let prefix = || "bairelay".to_string();
		let tasks = [
			(
				"preview",
				tokio::spawn(preview_poller(
					name(),
					Arc::clone(&handle),
					mqtt.clone(),
					prefix(),
					true,
					cancel.clone(),
				)),
			),
			(
				"battery",
				tokio::spawn(battery_poller(
					name(),
					Arc::clone(&fake) as Arc<dyn CameraDriver>,
					mqtt.clone(),
					prefix(),
					10,
					cancel.clone(),
					empty_cache(),
					None,
				)),
			),
			(
				"floodlight",
				tokio::spawn(floodlight_poller(
					name(),
					Arc::clone(&fake) as Arc<dyn CameraDriver>,
					mqtt.clone(),
					prefix(),
					10,
					cancel.clone(),
					empty_cache(),
				)),
			),
			(
				"PIR",
				tokio::spawn(publish_pir_state(
					name(),
					Arc::clone(&fake) as Arc<dyn CameraDriver>,
					mqtt.clone(),
					prefix(),
					empty_cache(),
					cancel.clone(),
				)),
			),
			(
				"LED",
				tokio::spawn(publish_led_state(
					name(),
					fake,
					mqtt,
					prefix(),
					empty_cache(),
					caps(true, true),
					cancel.clone(),
				)),
			),
		];
		// Every request is in flight now.
		tokio::time::sleep(Duration::from_millis(100)).await;
		let cancelled = tokio::time::Instant::now();
		cancel.cancel();
		for (name, task) in tasks {
			task.await.unwrap();
			assert_eq!(cancelled.elapsed(), Duration::ZERO, "{name}");
		}
	}

	fn caps(status_led: bool, ir_leds: bool) -> CameraCapabilities {
		CameraCapabilities {
			status_led: Presence::from_signal(Some(status_led)),
			ir_leds: Presence::from_signal(Some(ir_leds)),
			..Default::default()
		}
	}

	#[tokio::test]
	async fn publish_led_state_publishes_known_values_of_present_hardware() {
		// Reply `state` and `lightState`, hardware: `status/ir`, `status/led`, and both cached.
		for (reply, hardware, ir, led, cached) in [
			(
				("open", "close"),
				caps(true, true),
				Some("on"),
				Some("off"),
				(Some(IrMode::On), Some(false)),
			),
			(
				("close", "close"),
				caps(true, false),
				None,
				Some("off"),
				(None, Some(false)),
			),
			(
				("auto", "open"),
				caps(false, true),
				Some("auto"),
				None,
				(Some(IrMode::Auto), None),
			),
			(
				("dusk", "open"),
				caps(true, true),
				None,
				Some("on"),
				(None, Some(true)),
			),
		] {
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
				hardware,
				CancellationToken::new(),
			)
			.await;
			for (topic, want) in [("ir", ir), ("led", led)] {
				let want: Vec<_> = want.map(|p| (p.into(), true)).into_iter().collect();
				let got = mock.on(&format!("bairelay/cam1/status/{topic}"));
				assert_eq!(got, want, "{reply:?}: status/{topic}");
			}
			assert_eq!((cache.ir(), cache.led()), cached, "{reply:?}");
		}
	}

	fn ha_cfg_sample() -> bairelay_neolink_core::bc::xml::HaCfg {
		bairelay_neolink_core::bc::xml::HaCfg {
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
	async fn ha_cfg_support_without_an_answer_is_an_error() {
		let pending =
			|| FakeCameraBuilder::new().with_ha_cfg_pending().build() as Arc<dyn CameraDriver>;
		let (broken, reads) = scripted_ha_cfg(vec![|| bairelay_neolink_core::Error::Other("boom")]);
		let live = CancellationToken::new();
		let cancelled = CancellationToken::new();
		cancelled.cancel();
		for (camera, cancel, want) in [
			(broken, &live, "boom"),
			(pending(), &live, "timed out"),
			(pending(), &cancelled, "cancelled"),
		] {
			let err = ha_cfg_support(camera.as_ref(), "cam1", cancel)
				.await
				.unwrap_err();
			assert!(format!("{err:#}").contains(want), "{want}: {err:#}");
		}
		assert_eq!(reads.load(Ordering::SeqCst), 1, "not a refusal: no retry");
	}

	const ARM_TOKEN: &str = "0123456789abcdef0123456789abcdef";
	const ARM_URL: &str = "http://192.0.2.5:8780/hook/0123456789abcdef0123456789abcdef";
	const FOREIGN_URL: &str =
		"http://user:pw@ha.example.com:8123/api/webhook/SECRETID?key=QUERYSECRET";

	fn ha_cfg(enable: u8, url: &str, verify_cert: u8) -> bairelay_neolink_core::bc::xml::HaCfg {
		bairelay_neolink_core::bc::xml::HaCfg {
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
		for stored in [ha_cfg(0, "", 1), ha_cfg(0, ARM_URL, 0)] {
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

	#[test]
	fn own_stale_url_table() {
		let token = "0123456789abcdefffffffffffffffff";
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
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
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
			let out = logs.text();
			assert_eq!(out.matches("read-back").count(), writes, "{url}: {out}");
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
		let errors: [fn() -> bairelay_neolink_core::Error; 3] = [
			|| bairelay_neolink_core::Error::Other("boom"),
			|| unavailable(33),
			|| bairelay_neolink_core::Error::CameraServiceUnavailable { id: 109, code: 200 },
		];
		for error in errors {
			let (cam, calls) = scripted_snapshot(vec![error]);
			let got = snapshot_with_retry(cam.as_ref(), "cam1", &CancellationToken::new())
				.await
				.expect("not cancelled");
			assert!(got.unwrap().is_err(), "{:?}", error());
			assert_eq!(calls.load(Ordering::SeqCst), 1, "{:?}", error());
		}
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
