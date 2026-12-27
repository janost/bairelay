use bytes::Bytes;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use bairelay_neolink_core::bc::xml::DeviceInfo;
use bairelay_neolink_core::bc_protocol::{
	BcCamera, BcCameraOpt, CameraDriver, ErrorClass, NOT_READY_CODE, SEARCH_PORTS, SessionPath,
};
use bairelay_neolink_core::cloud::CloudLogin;
use bairelay_rtsp::log_limited;
use bairelay_rtsp::provider::StreamError;
use bairelay_rtsp::url::StreamKind as RtspStreamKind;

use crate::audio_presence::AudioPresence;
use crate::bcmedia_dump::BcMediaDumpConfig;
use crate::camera_tasks;
use crate::capabilities::{CameraCapabilities, Presence};
use crate::config::{CameraConfig, Power};
use crate::grace_period::GracePeriod;
use crate::locks::{MutexPoisonRecover as _, RwLockPoisonRecover as _};
use crate::preview_state::PreviewState;
use crate::status_cache::{Setting, StatusCache};
use crate::stream_source::{SourceTuning, StallBudget, StallGuard, StreamSource};
use crate::wake_lock::{Linger, WakeLockCounter};
use crate::webhook_listener::WebhookTarget;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CameraState {
	Disconnected,
	Connecting,
	Connected,
}

impl CameraState {
	pub fn is_disconnected(&self) -> bool {
		matches!(self, CameraState::Disconnected)
	}

	pub fn is_connected(&self) -> bool {
		matches!(self, CameraState::Connected)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeepaliveTickOutcome {
	Ok,
	Failed,
	/// The connection itself is gone; retrying the probe can't help.
	Dead,
}

pub(crate) fn classify_keepalive_tick<T>(
	outcome: std::result::Result<
		std::result::Result<T, bairelay_neolink_core::Error>,
		tokio::time::error::Elapsed,
	>,
) -> KeepaliveTickOutcome {
	use bairelay_neolink_core::Error as E;
	match outcome {
		Ok(Ok(_)) => KeepaliveTickOutcome::Ok,
		Ok(Err(
			E::DroppedConnection | E::TokioBcSendError | E::CameraTerminate | E::RelayTerminate,
		)) => KeepaliveTickOutcome::Dead,
		Ok(Err(_)) | Err(_) => KeepaliveTickOutcome::Failed,
	}
}

/// Returns the new count of failures and whether the loop must stop.
pub(crate) fn advance_keepalive_counter(
	consecutive_failures: u32,
	outcome: KeepaliveTickOutcome,
	max_failures: u32,
) -> (u32, bool) {
	match outcome {
		KeepaliveTickOutcome::Ok => (0, false),
		KeepaliveTickOutcome::Failed => {
			let next = consecutive_failures.saturating_add(1);
			(next, next >= max_failures)
		}
		KeepaliveTickOutcome::Dead => (consecutive_failures.saturating_add(1), true),
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionEnd {
	/// The session token fired: shutdown, grace period or watchdog.
	Requested,
	Lost,
	/// The camera answers over TCP too, and the next session uses that.
	Moved,
}

pub struct CameraHandle {
	config: CameraConfig,
	/// Only for `discovery = "cloud"`.
	cloud: Option<CloudLogin>,
	cancel: CancellationToken,
	wake_lock: WakeLockCounter,
	state: watch::Sender<CameraState>,
	/// See [`Self::try_now`].
	try_now: Notify,
	bc_camera: std::sync::RwLock<Option<Arc<dyn CameraDriver>>>,
	/// The same camera as `bc_camera`: `StreamSource::start` needs the concrete type.
	bc_camera_concrete: std::sync::RwLock<Option<Arc<BcCamera>>>,
	mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
	topic_prefix: String,
	/// Child of `cancel`, `None` between sessions: a late request cannot end the next session.
	session_cancel: Mutex<Option<CancellationToken>>,
	stream_sources: std::sync::RwLock<HashMap<RtspStreamKind, Arc<StreamSource>>>,
	/// Held while a source starts or stops: cameras respond badly to overlapping `start_video`
	/// commands.
	stream_source_create_lock: tokio::sync::Mutex<()>,
	/// The last snapshot, published while the camera sleeps.
	preview_jpeg: RwLock<Option<Bytes>>,
	bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	audio_presence: Mutex<HashMap<RtspStreamKind, Arc<RwLock<AudioPresence>>>>,
	/// `None` until a `<Support>` reply has arrived.
	capabilities: std::sync::RwLock<Option<CameraCapabilities>>,
	/// `(id, name)`, `None` until the first answer. A failed query keeps the last list.
	preset_cache: std::sync::RwLock<Option<Vec<(u8, String)>>>,
	/// `None` without `[mqtt.discovery]`.
	discovery_publisher: Option<bairelay_mqtt::DiscoveryPublisher>,
	/// Last published MQTT status values, sent again on every ConnAck.
	status_cache: Arc<StatusCache>,
	/// A warning says already that the camera offers no motion.
	missing_motion_logged: Arc<AtomicBool>,
	/// A warning says already that the camera does not name its power source.
	unknown_power_logged: AtomicBool,
	/// One session of this process has reached `Connected`. Before that the loop never parks.
	was_connected: AtomicBool,
	/// Why the last try gave no session. A session clears it.
	last_failure: Mutex<Option<String>>,
	/// Kept across sessions. Read it through [`Self::power`], where the config wins.
	detected_power: Mutex<Power>,
	/// [`Self::tune_streams`] sets it before the first stream starts.
	stream_tuning: watch::Sender<SourceTuning>,
	stall_budget: Arc<StallBudget>,
	stream_prune_grace_secs: Option<u64>,
	/// Only ever `try_lock`: the camera answers a second talk with 422, and the core's retry would
	/// stop the first clip.
	talk_lock: tokio::sync::Mutex<()>,
	/// Counts wake edges: the hold of one edge clears `motion` only if no later edge has come.
	push_seq: AtomicU64,
	/// From the last session over TCP or local discovery; other sessions leave it alone.
	camera_ip: std::sync::RwLock<Option<IpAddr>>,
	/// The token in `/hook/<token>`, new in every process. `None` without `webhook = true`.
	webhook_token: Option<String>,
	webhook_target: Option<WebhookTarget>,
	webhook_memo: camera_tasks::ArmMemo,
}

impl CameraHandle {
	pub fn new(
		config: CameraConfig,
		parent_cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
	) -> Self {
		Self::with_bcmedia_dump_and_prefix(
			config,
			None,
			parent_cancel,
			mqtt_client,
			"bairelay".to_string(),
			None,
		)
	}

	pub fn with_bcmedia_dump_and_prefix(
		config: CameraConfig,
		cloud: Option<CloudLogin>,
		parent_cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
		topic_prefix: String,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	) -> Self {
		let webhook_token = config
			.webhook
			.then(bairelay_neolink_core::ha_webhook::random_hex_token);
		let viewer_linger = crate::config::resolve_idle_disconnect_timeout(&config);
		Self {
			config,
			cloud,
			cancel: parent_cancel.child_token(),
			wake_lock: WakeLockCounter::new(viewer_linger),
			state: watch::Sender::new(CameraState::Disconnected),
			try_now: Notify::new(),
			bc_camera: std::sync::RwLock::new(None),
			bc_camera_concrete: std::sync::RwLock::new(None),
			mqtt_client,
			topic_prefix,
			session_cancel: Mutex::new(None),
			stream_sources: std::sync::RwLock::new(HashMap::new()),
			stream_source_create_lock: tokio::sync::Mutex::new(()),
			preview_jpeg: RwLock::new(None),
			bcmedia_dump,
			audio_presence: Mutex::default(),
			capabilities: std::sync::RwLock::new(None),
			preset_cache: std::sync::RwLock::new(None),
			discovery_publisher: None,
			status_cache: Arc::new(StatusCache::default()),
			missing_motion_logged: Arc::default(),
			unknown_power_logged: AtomicBool::new(false),
			was_connected: AtomicBool::new(false),
			last_failure: Mutex::new(None),
			detected_power: Mutex::new(Power::Unknown),
			stream_tuning: watch::Sender::default(),
			stall_budget: Arc::new(StallBudget::default()),
			stream_prune_grace_secs: None,
			talk_lock: tokio::sync::Mutex::new(()),
			push_seq: AtomicU64::new(0),
			camera_ip: std::sync::RwLock::new(None),
			webhook_token,
			webhook_target: None,
			webhook_memo: camera_tasks::ArmMemo::default(),
		}
	}

	#[must_use]
	pub fn with_webhook_target(mut self, target: WebhookTarget) -> Self {
		self.webhook_target = Some(target);
		self
	}

	#[must_use]
	pub fn with_stream_prune_grace(mut self, secs: Option<u64>) -> Self {
		self.stream_prune_grace_secs = secs;
		self
	}

	#[must_use]
	pub fn with_discovery_publisher(
		mut self,
		publisher: bairelay_mqtt::DiscoveryPublisher,
	) -> Self {
		self.discovery_publisher = Some(publisher);
		self
	}

	pub fn preview_jpeg(&self) -> Option<Bytes> {
		self.preview_jpeg.read_recover().clone()
	}

	pub fn set_preview_jpeg(&self, jpeg: Bytes) {
		*self.preview_jpeg.write_recover() = Some(jpeg);
	}

	/// For a picture from an earlier moment. `Sleeping` only if the connect loop waits for a wake lock.
	pub(crate) fn cached_preview_state(&self) -> PreviewState {
		if self.state().is_disconnected() && self.idle_disconnect() && self.wake_lock.is_idle() {
			PreviewState::Sleeping
		} else {
			PreviewState::Connecting
		}
	}

	pub fn audio_presence(&self, kind: RtspStreamKind) -> Arc<RwLock<AudioPresence>> {
		Arc::clone(self.audio_presence.lock_recover().entry(kind).or_default())
	}

	/// `None` until the camera has answered `<Support>`.
	pub fn capabilities(&self) -> Option<CameraCapabilities> {
		let probed = *self.capabilities.read_recover();
		probed.map(|probed| self.with_power(probed))
	}

	pub fn capabilities_or_unknown(&self) -> CameraCapabilities {
		let probed = *self.capabilities.read_recover();
		self.with_power(probed.unwrap_or_default())
	}

	/// On each read: the power source can become known after the probe.
	fn with_power(&self, probed: CameraCapabilities) -> CameraCapabilities {
		CameraCapabilities {
			battery: match self.power() {
				Power::Battery => Presence::Present,
				Power::Mains => Presence::Absent,
				Power::Unknown => Presence::Unknown,
			},
			idle_disconnect: self.idle_disconnect(),
			..probed
		}
	}

	pub fn preset_cache(&self) -> Option<Vec<(u8, String)>> {
		self.preset_cache.read_recover().clone()
	}

	/// A changed list sends the discovery again: the `select` of Home Assistant shows it. The
	/// published preset is cleared first, unless the new list has it in the same place.
	pub async fn store_presets(&self, answer: bairelay_neolink_core::bc::xml::PtzPreset) {
		let presets: Vec<(u8, String)> = answer
			.preset_list
			.preset
			.into_iter()
			.filter_map(|preset| preset.name.map(|n| (preset.id, n)))
			.collect();
		let known = self.preset_cache();
		if known.as_ref() == Some(&presets) {
			return;
		}
		// The command that woke the camera may have moved it a moment ago.
		let shown = self.status_cache.ptz_preset();
		let mut known = known.iter().flatten();
		let still_there =
			known.any(|preset| Some(&preset.1) == shown.as_ref() && presets.contains(preset));
		*self.preset_cache.write_recover() = Some(presets);
		if !still_there {
			self.status_cache.set_ptz_preset("");
			if let Some(mqtt) = &self.mqtt_client {
				let publisher = bairelay_mqtt::StatusPublisher::new(
					mqtt,
					&self.topic_prefix,
					&self.config.name,
				);
				let _ = publisher.publish_ptz_preset("").await;
			}
		}
		self.announce().await;
	}

	/// Ignores case: some firmwares change it between reboots.
	pub fn preset_id_for_name(&self, name: &str) -> Option<u8> {
		let cache = self.preset_cache.read_recover();
		cache
			.iter()
			.flatten()
			.find(|(_, n)| n.eq_ignore_ascii_case(name))
			.map(|(id, _)| *id)
	}

	pub fn preset_name_for_id(&self, preset_id: u8) -> Option<String> {
		let cache = self.preset_cache.read_recover();
		cache
			.iter()
			.flatten()
			.find(|(id, _)| *id == preset_id)
			.map(|(_, n)| n.clone())
	}

	/// Does nothing without a publisher or before the capabilities are known. Safe to repeat.
	pub async fn publish_discovery(&self) -> Result<(), bairelay_mqtt::MqttError> {
		let Some(publisher) = self.discovery_publisher.as_ref() else {
			return Ok(());
		};
		let Some(caps) = self.capabilities() else {
			return Ok(());
		};
		let flags = bairelay_mqtt::CameraEnableFlags::from(&self.config.mqtt);
		let presets = self.preset_cache();
		publisher
			.publish(&self.config.name, caps, &flags, presets.as_deref())
			.await
	}

	pub fn talk_lock(&self) -> &tokio::sync::Mutex<()> {
		&self.talk_lock
	}

	pub fn status_cache(&self) -> Arc<StatusCache> {
		Arc::clone(&self.status_cache)
	}

	pub fn camera_ip(&self) -> Option<IpAddr> {
		*self.camera_ip.read_recover()
	}

	/// The camera's configured `address` when it is an IP literal.
	pub fn configured_ip(&self) -> Option<IpAddr> {
		use crate::bc_opts::{AddressHost, parse_address};
		match parse_address(self.config.address.as_deref()?).ok()?.host {
			AddressHost::Ip(ip) => Some(ip),
			AddressHost::Name(_) => None,
		}
	}

	/// By the address of its last direct session or by the configured one.
	pub fn is_at(&self, ip: IpAddr) -> bool {
		[self.camera_ip(), self.configured_ip()]
			.into_iter()
			.flatten()
			.any(|own| own.to_canonical() == ip.to_canonical())
	}

	pub fn webhook_token(&self) -> Option<&str> {
		self.webhook_token.as_deref()
	}

	/// How long after a press a new session takes the camera's `visitor` state for the same press:
	/// a webhook press can come well before the session that it wakes.
	fn held_press_window(&self) -> Option<Duration> {
		self.webhook_token.as_ref()?;
		self.webhook_target.as_ref().map(WebhookTarget::hold)
	}

	#[cfg(test)]
	pub(crate) fn webhook_target(&self) -> Option<&WebhookTarget> {
		self.webhook_target.as_ref()
	}

	#[cfg(test)]
	pub(crate) fn set_state_for_test(&self, state: CameraState) {
		self.set_state(state);
	}

	#[cfg(test)]
	pub(crate) fn set_camera_ip_for_test(&self, ip: IpAddr) {
		*self.camera_ip.write_recover() = Some(ip);
	}

	pub fn push_seq(&self) -> &AtomicU64 {
		&self.push_seq
	}

	/// The `power` setting, else what detection has found.
	pub fn power(&self) -> Power {
		self.config
			.effective_power(*self.detected_power.lock_recover())
	}

	/// Also when the power source is found while streams run.
	fn tune_streams(&self) {
		self.stream_tuning.send_modify(|tuning| {
			// In here, so that the last caller has read the latest power source.
			let power = self.power();
			let (gap_threshold, stall_timeout) = if self.config.effective_bridge_gaps(power) {
				let gap_threshold = Duration::from_secs_f64(self.config.pause.gap_threshold_secs);
				(gap_threshold, Duration::from_secs(60))
			} else {
				(Duration::MAX, Duration::from_secs(30))
			};
			*tuning = SourceTuning {
				gap_threshold,
				stream_latency: Duration::from_millis(
					self.config.effective_stream_latency_ms(power).into(),
				),
				idle_grace: self.stream_prune_grace(),
				stall: StallGuard {
					timeout: stall_timeout,
					budget: Arc::clone(&self.stall_budget),
				},
			};
		});
	}

	pub(crate) fn stream_prune_grace(&self) -> Duration {
		self.stream_prune_grace_secs
			.map_or(self.power().timeouts().prune_grace, Duration::from_secs)
	}

	pub fn idle_disconnect(&self) -> bool {
		self.config.effective_idle_disconnect(self.power())
	}

	/// On mains it drops the cached battery level, so that a broker reconnect cannot publish it again
	/// after discovery has dropped the entity.
	pub(crate) fn record_power(&self, evidence: crate::power::Evidence) {
		let (earlier, detected) = {
			let mut detected = self.detected_power.lock_recover();
			let earlier = *detected;
			*detected = evidence.fold(earlier);
			(earlier, *detected)
		};
		let power = self.power();
		if power == Power::Mains {
			self.status_cache.clear_battery_level();
		}
		if power == Power::Unknown
			&& evidence != crate::power::Evidence::SupportFailed
			&& !self.unknown_power_logged.swap(true, Ordering::Relaxed)
		{
			tracing::warn!(
				camera = %self.config.name,
				"The camera does not name its power source; set power = \"battery\", so that it sleeps and shows its battery level, or power = \"mains\""
			);
		}
		if detected == earlier {
			return;
		}
		self.tune_streams();
		match (power, detected) {
			(Power::Mains, Power::Battery) => tracing::warn!(
				camera = %self.config.name,
				"power = \"mains\" is set, but the camera reports a battery; it never goes to sleep unless idle_disconnect = true"
			),
			(Power::Battery, Power::Mains) => tracing::warn!(
				camera = %self.config.name,
				"power = \"battery\" is set, but the camera reports mains power; it is disconnected while nobody uses it and then reports no motion, unless idle_disconnect = false"
			),
			_ => {}
		}
	}

	/// For a broker that has lost its retained messages.
	pub async fn republish_cached_status(&self) -> Result<(), bairelay_mqtt::MqttError> {
		let Some(ref mqtt) = self.mqtt_client else {
			return Ok(());
		};
		let publisher =
			bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
		publisher
			.publish_connection(self.state().is_connected())
			.await?;
		if let Some(level) = self.status_cache.battery_level() {
			publisher.publish_battery_level(level).await?;
		}
		if let Some(on) = self.status_cache.floodlight() {
			publisher.publish_floodlight(on).await?;
		}
		if let Some(enabled) = self.status_cache.floodlight_tasks() {
			publisher.publish_floodlight_tasks_enabled(enabled).await?;
		}
		if let Some(enabled) = self.status_cache.pir() {
			publisher.publish_pir(enabled).await?;
		}
		if let Some(mode) = self.status_cache.ir() {
			publisher.publish_ir(mode).await?;
		}
		if let Some(on) = self.status_cache.led() {
			publisher.publish_led(on).await?;
		}
		if let Some(sent) = self.status_cache.lock_preview().await.as_ref() {
			publisher.publish_preview(&sent.payload).await?;
		}
		if let Some(name) = self.status_cache.ptz_preset() {
			publisher.publish_ptz_preset(&name).await?;
		}
		let _serial = self.status_cache.lock_ai_publish().await;
		if let Some(motion) = self.status_cache.motion() {
			publisher.publish_motion(motion).await?;
		}
		let caps = self.capabilities_or_unknown();
		if let Some(objects) = self.status_cache.ai_objects() {
			let replay = camera_tasks::ai_object_publishes(caps, None, objects, Default::default());
			for (object, detected) in replay {
				publisher.publish_ai_object(object, detected).await?;
			}
		}
		Ok(())
	}

	pub fn state(&self) -> CameraState {
		*self.state.borrow()
	}

	/// `None` once the camera's task is cancelled, or at `deadline`; a deadline in the past still finds
	/// a connected camera.
	pub async fn wait_connected(
		&self,
		deadline: tokio::time::Instant,
	) -> Option<Arc<dyn CameraDriver>> {
		let mut state = self.state.subscribe();
		tokio::select! {
			biased;
			_ = self.cancel.cancelled() => return None,
			connected = tokio::time::timeout_at(deadline, state.wait_for(CameraState::is_connected)) => {
				connected.ok()?.ok()?;
			}
		}
		self.bc_camera()
	}

	pub fn wake_lock(&self) -> &WakeLockCounter {
		&self.wake_lock
	}

	/// Ends a pause of the connect loop, or the one after the try that is running, but none after a
	/// refused login. Take the wake lock first.
	pub(crate) fn try_now(&self) {
		// Not `notify_one`: its permit would shorten a later pause.
		self.try_now.notify_waiters();
	}

	pub fn name(&self) -> &str {
		&self.config.name
	}

	pub fn topic_prefix(&self) -> &str {
		&self.topic_prefix
	}

	pub fn config(&self) -> &CameraConfig {
		&self.config
	}

	pub fn cancel_token(&self) -> &CancellationToken {
		&self.cancel
	}

	pub fn bc_camera(&self) -> Option<Arc<dyn CameraDriver>> {
		self.bc_camera.read_recover().clone()
	}

	pub fn request_disconnect(&self) {
		if let Some(session) = self.session_cancel.lock_recover().as_ref() {
			session.cancel();
		}
	}

	fn begin_session(&self) -> CancellationToken {
		let session = self.cancel.child_token();
		*self.session_cancel.lock_recover() = Some(session.clone());
		session
	}

	#[cfg(test)]
	pub(crate) fn begin_session_for_test(&self) -> CancellationToken {
		self.begin_session()
	}

	fn set_state(&self, new: CameraState) {
		self.state.send_replace(new);
	}

	/// Starts the stream on the first call. Waits for `Connected` before that.
	pub async fn stream_source(
		&self,
		kind: RtspStreamKind,
	) -> Result<Arc<StreamSource>, StreamError> {
		let max_wait = self.power().timeouts().wait_connected;
		let deadline = tokio::time::Instant::now() + max_wait;
		if self.wait_connected(deadline).await.is_none() {
			return Err(StreamError::Unavailable(if self.cancel.is_cancelled() {
				"camera task shutting down".to_string()
			} else {
				let why = self.last_failure.lock_recover().clone();
				format!(
					"camera '{}' did not reach Connected state within {}s{}",
					self.config.name,
					max_wait.as_secs(),
					why.map_or(String::new(), |why| format!("; the last try: {why}"))
				)
			}));
		}

		if let Some(source) = self.live_stream_source(kind) {
			return Ok(source);
		}

		// One `start_video` per stream: a second caller waits here and finds the first's source.
		let _create_guard = self.stream_source_create_lock.lock().await;

		if let Some(source) = self.live_stream_source(kind) {
			return Ok(source);
		}

		// Wait for the dead reader: its stop must not overlap the new `start_video`.
		let dead = self.stream_sources.write_recover().remove(&kind);
		if let Some(dead) = dead {
			tracing::debug!(camera = %self.config.name, stream = ?kind, "Replacing a stream source whose reader exited");
			self.await_stream_source_stop(kind, &dead).await;
		}

		// The session may have ended while this call waited for the lock.
		if self.cancel.is_cancelled() || self.state() != CameraState::Connected {
			return Err(StreamError::Unavailable(format!(
				"camera '{}' is no longer in Connected state",
				self.config.name
			)));
		}

		let camera = self
			.bc_camera_concrete
			.read_recover()
			.clone()
			.ok_or_else(|| {
				StreamError::Unavailable(format!(
					"camera '{}' is not currently connected",
					self.config.name
				))
			})?;

		self.tune_streams();
		let source = StreamSource::start(
			camera,
			self.config.name.clone(),
			kind,
			self.bcmedia_dump.clone(),
			self.audio_presence(kind),
			self.stream_tuning.subscribe(),
		);

		{
			let mut guard = self.stream_sources.write_recover();
			guard.insert(kind, Arc::clone(&source));
		}
		Ok(source)
	}

	fn live_stream_source(&self, kind: RtspStreamKind) -> Option<Arc<StreamSource>> {
		self.stream_sources
			.read_recover()
			.get(&kind)
			.filter(|s| s.is_alive())
			.cloned()
	}

	async fn await_stream_source_stop(&self, kind: RtspStreamKind, source: &StreamSource) {
		if let Err(e) = source.stop_and_wait(Self::STREAM_SOURCE_STOP_TIMEOUT).await {
			tracing::warn!(
				camera = %self.config.name,
				stream = ?kind,
				error = %e,
				"stream-source reader did not exit within budget; detached (still holds Arc<BcCamera> until it observes cancel)",
			);
		}
	}

	/// Waits for the readers: a detached one keeps its `Arc<BcCamera>` and races the next session.
	async fn stop_all_stream_sources(&self) {
		// Keeps a SETUP that is past its state check from inserting a source after the drain.
		let _create_guard = self.stream_source_create_lock.lock().await;
		let drained: Vec<_> = self.stream_sources.write_recover().drain().collect();
		// Not one after the other: a silent camera takes 2 s for each.
		let stops = drained
			.iter()
			.map(|(kind, source)| self.await_stream_source_stop(*kind, source));
		futures::future::join_all(stops).await;
	}

	pub(crate) async fn connect_options(&self) -> anyhow::Result<BcCameraOpt> {
		crate::bc_opts::build_bc_opts_resolved(&self.config, self.power(), self.cloud.as_ref())
			.await
	}

	/// The string is the device type from the login reply. A cancel ends it within a second.
	async fn try_connect(&self) -> Result<(Arc<BcCamera>, Option<String>), ConnectFailure> {
		let mut found = false;
		let connect = async {
			let search = async { crate::bc_opts::connect(&self.connect_options().await?).await };
			let Some(camera) = self.cancel.run_until_cancelled(search).await else {
				anyhow::bail!("cancelled");
			};
			let camera = camera?;
			found = true;
			let device_info = self.login(&camera).await?;
			Ok((Arc::new(camera), device_info.device_type))
		};
		connect
			.await
			.map_err(|error| ConnectFailure { error, found })
	}

	/// A camera that is still waking up accepts the login and refuses the question after it for some
	/// seconds: a cancel in that time needs the logout too.
	async fn login(&self, camera: &BcCamera) -> anyhow::Result<DeviceInfo> {
		let login = crate::bc_opts::login(camera, &self.config);
		if let Some(done) = self.cancel.run_until_cancelled(login).await {
			return done;
		}
		let _ = camera.logout().await;
		anyhow::bail!("cancelled")
	}

	async fn keepalive_loop(
		&self,
		camera: &dyn CameraDriver,
		session: &CancellationToken,
	) -> SessionEnd {
		let mut interval = tokio::time::interval(Self::KEEPALIVE_INTERVAL);
		let mut consecutive_failures: u32 = 0;

		loop {
			let raw = tokio::select! {
				biased;
				_ = session.cancelled() => {
					tracing::debug!(camera = %self.config.name, "Session cancelled (shutdown, grace period or watchdog)");
					return SessionEnd::Requested;
				}
				raw = async {
					interval.tick().await;
					tokio::time::timeout(Self::KEEPALIVE_PROBE_TIMEOUT, camera.keepalive_probe()).await
				} => raw,
			};
			let error = match &raw {
				Ok(Ok(_)) => None,
				Ok(Err(e)) => Some(e.to_string()),
				Err(_) => Some("no answer in time".to_string()),
			}
			.map(tracing::field::display);
			let outcome = classify_keepalive_tick(raw);
			let (next, should_break) = advance_keepalive_counter(
				consecutive_failures,
				outcome,
				Self::KEEPALIVE_MAX_FAILURES,
			);
			consecutive_failures = next;
			if outcome == KeepaliveTickOutcome::Failed {
				tracing::debug!(
					camera = %self.config.name,
					failures = consecutive_failures,
					error,
					"Keepalive probe failed",
				);
			}
			if outcome == KeepaliveTickOutcome::Dead {
				tracing::warn!(camera = %self.config.name, error, "Keepalive: connection lost, disconnecting");
				return SessionEnd::Lost;
			}
			if should_break {
				tracing::warn!(
					camera = %self.config.name,
					error,
					"Keepalive failed {} times, disconnecting",
					Self::KEEPALIVE_MAX_FAILURES,
				);
				return SessionEnd::Lost;
			}
		}
	}

	/// As neolink. Well below the idle time after which a battery camera sleeps.
	pub(crate) const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
	/// Must stay below the interval. An Argus usually answers `get_linktype` within 200 ms.
	pub(crate) const KEEPALIVE_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
	/// More than the 2 s that a stream waits for the reply to its stop.
	const STREAM_SOURCE_STOP_TIMEOUT: Duration = Duration::from_secs(7);
	const SUPPORT_RETRY: Duration = Duration::from_secs(30);
	/// The pause before a mains camera is asked at its `address` again.
	const TCP_RETRY: Duration = Duration::from_secs(600);
	pub(crate) const KEEPALIVE_MAX_FAILURES: u32 = 5;

	/// Only tests leave `concrete` out: then there are no streams and no logout. `device_type` comes
	/// from the login and helps to detect a doorbell.
	async fn run_connected_session(
		self: &Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		concrete: Option<Arc<BcCamera>>,
		device_type: Option<&str>,
	) -> SessionEnd {
		// The grace period starts when the session tasks run, also if whoever woke the camera has given
		// up while it was connecting.
		let setup_hold = self.wake_lock.acquire(Linger::Command);
		// Before `Connected`, so that the watchdog always finds a session to cancel.
		let session = self.begin_session();
		// From the start: a UDP session ends after 14 s without an answer, and the login can have used
		// 12 of them.
		let probes = self.keepalive_loop(&*driver, &session);
		tokio::pin!(probes);
		let mut ended = None;
		// First: the power source decides the defaults of the streams that start once `Connected`.
		let support = tokio::select! {
			biased;
			support = driver.get_support() => Some(support),
			end = &mut probes => {
				ended = Some(end);
				None
			}
		};
		if let Some(Err(e)) = &support {
			tracing::warn!(
				camera = %self.config.name,
				error = %e,
				"Support request failed, asking again; power = \"battery\" or power = \"mains\" avoids the wait for the power source",
			);
		}
		let evidence = match &support {
			Some(support) => Some(
				crate::power::detect(&*driver, support.as_ref().ok(), self.config.channel_id).await,
			),
			None => None,
		};
		let searched_as = self.power();
		if let Some(evidence) = evidence {
			self.record_power(evidence);
		}
		let path_to_leave = self.path_to_leave(searched_as, &*driver);
		if let Some(path) = path_to_leave {
			let end = tokio::select! {
				end = &mut probes => Some(end),
				answers = self.answers_over_tcp(path, &*driver, false) => answers.then_some(SessionEnd::Moved),
			};
			if let Some(end) = end {
				*self.session_cancel.lock_recover() = None;
				session.cancel();
				self.teardown_session_tasks(Default::default(), concrete, end)
					.await;
				return end;
			}
		}
		// Before `Connected`: a waiting SETUP reads `bc_camera_concrete` at once.
		*self.bc_camera.write_recover() = Some(Arc::clone(&driver));
		*self.bc_camera_concrete.write_recover() = concrete.clone();
		if let Some(ip) = driver.camera_ip() {
			*self.camera_ip.write_recover() = Some(ip);
		}
		self.set_state(CameraState::Connected);
		self.was_connected.store(true, Ordering::Release);
		*self.last_failure.lock_recover() = None;
		self.log_connected(
			evidence,
			device_type,
			driver.session_path(),
			driver.camera_ip(),
		);

		if let Some(ref mqtt) = self.mqtt_client {
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			if let Err(e) = publisher.publish_connection(true).await {
				tracing::warn!(camera = %self.config.name, error = %e, "Failed to publish connected status");
			}
		}

		if let Some(Ok(support)) = &support {
			self.probe_capabilities(&*driver, support, device_type)
				.await;
		}

		let mut tasks = self.spawn_session_tasks(&driver, &session).await;
		if let Some(Err(_)) = support {
			let repeat = Arc::clone(self).repeat_support(
				Arc::clone(&driver),
				device_type.map(str::to_string),
				session.clone(),
			);
			tasks.spawn(repeat.in_current_span());
		}
		if let Some(path) = path_to_leave {
			let (handle, driver) = (Arc::clone(self), Arc::clone(&driver));
			let session = session.clone();
			let ask_again = async move { handle.move_to_tcp(path, &*driver, &session, true).await };
			tasks.spawn(ask_again.in_current_span());
		}
		drop(setup_hold);

		let end = match ended {
			Some(end) => end,
			None => probes.await,
		};

		// Before the teardown, which can take seconds: the watchdog and new SETUPs look at this.
		*self.session_cancel.lock_recover() = None;
		self.set_state(CameraState::Disconnected);
		*self.bc_camera.write_recover() = None;
		*self.bc_camera_concrete.write_recover() = None;

		session.cancel();
		self.teardown_session_tasks(tasks, concrete, end).await;
		end
	}

	/// The way of a session that was searched for before the camera was known to be on mains. Without
	/// an idle timeout it would stay on Reolink's relay until the link drops.
	fn path_to_leave(&self, searched_as: Power, driver: &dyn CameraDriver) -> Option<SessionPath> {
		let first_known = searched_as == Power::Unknown
			&& crate::bc_opts::prefers_tcp(&self.config, self.power());
		driver
			.session_path()
			.filter(|path| first_known && *path != SessionPath::Tcp)
	}

	/// Asked before such a session ends: the next search does not go through Reolink's servers, so
	/// it may not find the camera again. A repeated refusal is logged at debug.
	async fn answers_over_tcp(
		&self,
		path: SessionPath,
		driver: &dyn CameraDriver,
		refused_before: bool,
	) -> bool {
		let at_address = CameraConfig {
			uid: None,
			..self.config.clone()
		};
		let options = crate::bc_opts::build_bc_opts_resolved(&at_address, self.power(), None);
		let answer = async { anyhow::Ok(driver.check_tcp(&options.await?).await?) };
		match answer.await {
			Ok(()) => {
				tracing::info!(
					camera = %self.config.name,
					path = %path.as_str(),
					"The camera is on mains power and answers at its address: connecting again over TCP"
				);
				true
			}
			Err(e) => {
				log_limited!(
					(!refused_before).then_some(0),
					warn,
					camera = %self.config.name,
					path = %path.as_str(),
					error = %format!("{e:#}"),
					"The camera is on mains power, but does not answer at its address: it stays on this path and is asked again every 10 minutes while nobody uses it, and later searches leave out Reolink's servers; correct `address` or remove it"
				);
				false
			}
		}
	}

	/// Ends a session that viewers can use already, so it waits until nobody does. `refused`: the
	/// camera has just been asked.
	async fn move_to_tcp(
		&self,
		path: SessionPath,
		driver: &dyn CameraDriver,
		session: &CancellationToken,
		mut refused: bool,
	) {
		let ask = async {
			loop {
				if refused {
					tokio::time::sleep(Self::TCP_RETRY).await;
				}
				self.wake_lock.wait_for_idle().await;
				refused = !self.answers_over_tcp(path, driver, refused).await;
				if !refused && self.wake_lock.is_idle() {
					return;
				}
			}
		};
		if session.run_until_cancelled(ask).await.is_some() {
			session.cancel();
		}
	}

	fn log_connected(
		&self,
		evidence: Option<crate::power::Evidence>,
		device_type: Option<&str>,
		path: Option<SessionPath>,
		camera_ip: Option<IpAddr>,
	) {
		use crate::config::PowerSource;
		let configured = !matches!(self.config.power, None | Some(PowerSource::Auto));
		let support_battery = evidence.and_then(crate::power::Evidence::support_battery);
		let power_reason = evidence.filter(|_| support_battery.is_none());
		tracing::info!(
			camera = %self.config.name,
			power = %self.power().as_str(),
			power_from = %if configured { "configured" } else { "detected" },
			support_battery,
			power_reason = power_reason.map(tracing::field::display),
			device_type = device_type.map(tracing::field::display),
			path = path
				.map(SessionPath::as_str)
				.map(tracing::field::display),
			camera_ip = camera_ip.map(tracing::field::display),
			"Connected"
		);
	}

	/// For a session that started without a `<Support>` reply: catches up on what depends on it.
	async fn repeat_support(
		self: Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		device_type: Option<String>,
		session: CancellationToken,
	) {
		let mut timer = camera_tasks::PollTimer::new(Self::SUPPORT_RETRY);
		let support = loop {
			tokio::select! {
				_ = session.cancelled() => return,
				_ = timer.tick() => {}
			}
			match session.run_until_cancelled(driver.get_support()).await {
				None => return,
				Some(Ok(support)) => break support,
				Some(Err(e)) => {
					tracing::debug!(camera = %self.config.name, error = %e, "Support request failed again");
					timer.polled(false);
				}
			}
		};
		let watched = self.idle_disconnect();
		let searched_as = self.power();
		let polled = searched_as == Power::Battery;
		let evidence = crate::power::detect(&*driver, Some(&support), self.config.channel_id).await;
		self.record_power(evidence);
		let support_battery = evidence.support_battery();
		tracing::info!(
			camera = %self.config.name,
			power = %self.power().as_str(),
			support_battery,
			power_reason = support_battery.is_none().then(|| tracing::field::display(evidence)),
			"The camera answered the Support request"
		);
		let known = self.capabilities();
		self.probe_capabilities(&*driver, &support, device_type.as_deref())
			.await;
		// Together: a camera that never answers must not keep itself awake.
		tokio::join!(
			async {
				// Else `spawn_session_tasks` has asked already.
				if self.capabilities() != known {
					Arc::clone(&self)
						.ask_known_hardware(Arc::clone(&driver), session.clone())
						.await;
				}
			},
			async {
				if !polled {
					Arc::clone(&self)
						.poll_battery(Arc::clone(&driver), session.clone())
						.await;
				}
			},
			async {
				if !watched && self.idle_disconnect() {
					// Its setup ends only here: the requests above need as long as in any session.
					drop(self.wake_lock.acquire(Linger::Command));
					Arc::clone(&self).watch_grace_period(session.clone()).await;
				}
			},
			async {
				if let Some(path) = self.path_to_leave(searched_as, &*driver) {
					self.move_to_tcp(path, &*driver, &session, false).await;
				}
			}
		);
	}

	async fn probe_capabilities(
		&self,
		driver: &dyn CameraDriver,
		support: &bairelay_neolink_core::bc::xml::Support,
		device_type: Option<&str>,
	) {
		let caps = crate::capabilities::camera_capabilities(
			driver,
			support,
			self.config.channel_id,
			device_type,
		)
		.await;
		// Drop the cached values, so that a broker reconnect cannot publish them after discovery has
		// dropped the entities.
		if caps.status_led.is_absent() {
			self.status_cache.clear_led();
		}
		if caps.ir_leds.is_absent() {
			self.status_cache.clear_ir();
		}
		// Under one lock, so that the replay on reconnect sees both changes or neither.
		{
			let _ai_serial = self.status_cache.lock_ai_publish().await;
			if caps.ai.is_absent() {
				self.status_cache.clear_ai_objects();
			}
			*self.capabilities.write_recover() = Some(caps);
		}

		self.announce().await;
	}

	async fn announce(&self) {
		if let Err(e) = self.publish_discovery().await {
			tracing::warn!(
				camera = %self.config.name,
				error = %e,
				"Failed to publish HA discovery payloads; will retry on next ConnAck"
			);
		}
	}

	async fn spawn_session_tasks(
		self: &Arc<Self>,
		driver: &Arc<dyn CameraDriver>,
		session_cancel: &CancellationToken,
	) -> tokio::task::JoinSet<()> {
		let mut tasks = tokio::task::JoinSet::new();

		// Spawned: its round trips must not hold up the tasks below.
		if self.webhook_token.is_some() && self.webhook_target.is_some() {
			let webhook = Arc::clone(self).arm_webhook(Arc::clone(driver), session_cancel.clone());
			tasks.spawn(webhook.in_current_span());
		}

		if let Some(ref mqtt) = self.mqtt_client {
			let caps = self.capabilities_or_unknown();
			if self.config.mqtt.enable_motion {
				let motion = camera_tasks::motion_listener(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.wake_lock.clone(),
					session_cancel.clone(),
					Duration::from_secs_f64(self.config.motion_wake_hold_secs),
					self.status_cache(),
					caps,
					self.held_press_window(),
					Arc::clone(&self.missing_motion_logged),
				);
				tasks.spawn(motion.in_current_span());
			}
			let battery = Arc::clone(self).poll_battery(Arc::clone(driver), session_cancel.clone());
			tasks.spawn(battery.in_current_span());
			if self.config.mqtt.enable_floodlight {
				let floodlight_tasks = camera_tasks::floodlight_poller(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.config.mqtt.floodlight_update,
					session_cancel.clone(),
					self.status_cache(),
				);
				tasks.spawn(floodlight_tasks.in_current_span());
				let floodlight = camera_tasks::floodlight_listener(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					session_cancel.clone(),
					self.status_cache(),
				);
				tasks.spawn(floodlight.in_current_span());
			}
			if self.config.mqtt.enable_pir {
				let pir = camera_tasks::publish_pir_state(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.status_cache(),
					session_cancel.clone(),
				);
				tasks.spawn(pir.in_current_span());
			}
			// Spawned, so that a silent camera does not hold up the grace-period task.
			let hardware =
				Arc::clone(self).ask_known_hardware(Arc::clone(driver), session_cancel.clone());
			tasks.spawn(hardware.in_current_span());
		}

		if self.idle_disconnect() {
			tasks.spawn(Arc::clone(self).watch_grace_period(session_cancel.clone()));
		}

		tasks
	}

	/// Returns at once unless the camera is known to run on a battery: others refuse every poll.
	async fn poll_battery(
		self: Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		session: CancellationToken,
	) {
		let Some(ref mqtt) = self.mqtt_client else {
			return;
		};
		if self.config.mqtt.enable_battery && self.power() == Power::Battery {
			camera_tasks::battery_poller(
				self.config.name.clone(),
				driver,
				mqtt.clone(),
				self.topic_prefix.clone(),
				self.config.mqtt.battery_update,
				session,
				self.status_cache(),
			)
			.await;
		}
	}

	/// Asks for what only a camera with the hardware answers: LED states and presets.
	async fn ask_known_hardware(
		self: Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		session: CancellationToken,
	) {
		tokio::join!(
			self.publish_led_state(Arc::clone(&driver), session.clone()),
			self.read_presets(&*driver, &session),
		);
	}

	async fn read_presets(&self, driver: &dyn CameraDriver, session: &CancellationToken) {
		// Cameras without PTZ answer this with invalid XML.
		if self.mqtt_client.is_none()
			|| !self
				.capabilities()
				.is_some_and(|caps| caps.ptz.is_present())
		{
			return;
		}
		let request = || driver.get_ptz_preset();
		let name = &self.config.name;
		let answer = camera_tasks::ask_until_answered(name, "PTZ preset", session, request).await;
		if let Some((answer, asked)) = answer
			&& let Some(_held) = self.status_cache.lock_read(Setting::Presets, asked).await
		{
			self.store_presets(answer).await;
		}
	}

	async fn publish_led_state(&self, driver: Arc<dyn CameraDriver>, session: CancellationToken) {
		let Some(ref mqtt) = self.mqtt_client else {
			return;
		};
		let caps = self.capabilities_or_unknown();
		// Confirmed hardware only: otherwise the reply can hold placeholder values.
		if caps.status_led.is_present() || caps.ir_leds.is_present() {
			camera_tasks::publish_led_state(
				self.config.name.clone(),
				driver,
				mqtt.clone(),
				self.topic_prefix.clone(),
				self.status_cache(),
				caps,
				session,
			)
			.await;
		}
	}

	async fn watch_grace_period(self: Arc<Self>, session: CancellationToken) {
		let gp = GracePeriod::new(self.wake_lock.clone());
		grace_period_watch(gp, session, self.config.name.clone()).await;
	}

	async fn arm_webhook(
		self: Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		cancel: CancellationToken,
	) {
		let (Some(token), Some(target)) = (self.webhook_token(), self.webhook_target.as_ref())
		else {
			return;
		};
		let started = tokio::time::Instant::now();
		loop {
			let url = match target.url(self.camera_ip().or(self.configured_ip()), token) {
				Ok(url) => url,
				Err(reason) => {
					self.webhook_memo.report_no_host(&self.config.name, reason);
					return;
				}
			};
			let outcome = camera_tasks::arm_webhook(
				&*driver,
				&self.config.name,
				&url,
				&self.webhook_memo,
				&cancel,
			)
			.await;
			// The token in the address is new in each process: a doorbell that keeps the old one
			// cannot report a press while it sleeps.
			if outcome != camera_tasks::ArmOutcome::Failed
				|| !camera_tasks::pause_since(started, &cancel).await
			{
				return;
			}
		}
	}

	/// Expects a cancelled session token and a state other than `Connected`.
	async fn teardown_session_tasks(
		self: &Arc<Self>,
		mut tasks: tokio::task::JoinSet<()>,
		concrete: Option<Arc<BcCamera>>,
		end: SessionEnd,
	) {
		let drain_deadline = tokio::time::sleep(Duration::from_secs(2));
		tokio::pin!(drain_deadline);
		loop {
			tokio::select! {
				result = tasks.join_next() => {
					if result.is_none() { break; } // All done
				}
				_ = &mut drain_deadline => {
					tracing::debug!(camera = %self.config.name, "Aborting remaining session tasks");
					tasks.abort_all();
					while tasks.join_next().await.is_some() {}
					break;
				}
			}
		}

		// The listeners are gone, so what turns a light or motion off never arrives.
		if let Some(ref mqtt) = self.mqtt_client {
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			if self.status_cache.floodlight() == Some(true) {
				self.status_cache.set_floodlight(false);
				let _ = publisher.publish_floodlight(false).await;
			}
			if self.config.mqtt.enable_motion {
				let caps = self.capabilities_or_unknown();
				camera_tasks::clear_alarm_state(&publisher, &self.status_cache, caps).await;
			}
		}

		// While the camera is still there: the readers stop its streams.
		self.stop_all_stream_sources().await;

		if let Some(cam) = concrete {
			match cam.logout().await {
				Ok(()) => tracing::debug!(camera = %self.config.name, "Logged out"),
				Err(e) => {
					tracing::debug!(camera = %self.config.name, error = %e, "Logout failed")
				}
			}
			// Others can still hold the camera, such as a snapshot in flight.
			let _ = cam.shutdown().await;
		}

		let reason = match end {
			SessionEnd::Lost => "connection lost",
			SessionEnd::Requested if self.cancel.is_cancelled() => "shutdown",
			SessionEnd::Requested => "not in use",
			SessionEnd::Moved => "moving to TCP",
		};
		tracing::info!(camera = %self.config.name, reason, "Disconnected");

		if let Some(ref mqtt) = self.mqtt_client {
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			if let Err(e) = publisher.publish_connection(false).await {
				tracing::warn!(camera = %self.config.name, error = %e, "Failed to publish disconnected status");
			}
		}
	}

	pub async fn run(self: &Arc<Self>) {
		self.run_with(|| self.try_connect()).await;
	}

	/// Tests replace [`Self::try_connect`].
	async fn run_with<F>(self: &Arc<Self>, connect: impl Fn() -> F)
	where
		F: Future<Output = Result<(Arc<BcCamera>, Option<String>), ConnectFailure>>,
	{
		if let Some(ref mqtt) = self.mqtt_client {
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			let _ = publisher.publish_connection(false).await;
			let _ = publisher.publish_motion_unknown().await;
		}

		// For the camera's lifetime, not the session's: the caption must change while it sleeps.
		let preview_task = if let Some(ref mqtt) = self.mqtt_client {
			if self.config.mqtt.enable_preview {
				let preview = camera_tasks::preview_poller(
					self.config.name.clone(),
					Arc::clone(self),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.config.pause.preview_overlay,
					self.cancel.clone(),
				);
				Some(tokio::spawn(preview.in_current_span()))
			} else {
				None
			}
		} else {
			None
		};

		let mut policy = ReconnectPolicy::new();
		// The log says already, at info or above, that the camera is woken or away.
		let mut announced = false;

		loop {
			if self.cancel.is_cancelled() {
				break;
			}

			// The startup wake gives up after 30 s. After a power cut the camera may come later, and
			// until its first session nothing is known about it.
			let may_sleep = self.was_connected.load(Ordering::Acquire) || policy.gave_up;
			if may_sleep && self.idle_disconnect() && self.wake_lock.is_idle() {
				tracing::debug!(camera = %self.config.name, "Letting the camera sleep until a client, a command or a motion event needs it");
				tokio::select! {
					_ = self.cancel.cancelled() => break,
					_ = self.wake_lock.wait_for_acquire() => {
						policy.woken();
						tracing::info!(camera = %self.config.name, "Waking the camera");
						announced = true;
					}
				}
			}

			self.set_state(CameraState::Connecting);
			if std::mem::replace(&mut announced, true) {
				tracing::debug!(camera = %self.config.name, "Connecting...");
			} else {
				tracing::info!(camera = %self.config.name, "Connecting...");
			}

			let mut woken_at = None;
			let connecting = connect();
			tokio::pin!(connecting);
			let connecting = async {
				loop {
					tokio::select! {
						result = &mut connecting => break result,
						_ = self.try_now.notified() => woken_at = Some(tokio::time::Instant::now()),
					}
				}
			};
			let (delay, refused) = match connecting.await {
				Ok((camera, device_type)) => {
					let driver: Arc<dyn CameraDriver> =
						Arc::clone(&camera) as Arc<dyn CameraDriver>;
					let started = tokio::time::Instant::now();
					let end = self
						.run_connected_session(
							driver,
							Some(Arc::clone(&camera)),
							device_type.as_deref(),
						)
						.await;
					announced = false;
					(policy.after_session(end, started.elapsed()), false)
				}
				Err(_) if self.cancel.is_cancelled() => break,
				Err(ConnectFailure { error: e, found }) => {
					*self.last_failure.lock_recover() = Some(format!("{e:#}"));
					self.set_state(CameraState::Disconnected);
					let had_given_up = policy.gave_up;
					// After a session, or once it is parked, a camera is woken only while it is needed.
					let wakes_for_nothing = is_not_reached(&e)
						&& self.power() != Power::Mains
						&& !self.was_connected.load(Ordering::Acquire)
						&& !(policy.gave_up && self.idle_disconnect());
					let quick_tries = if self.power() == Power::Battery || self.idle_disconnect() {
						NO_LOGIN_TRIES
					} else {
						UNKNOWN_POWER_TRIES
					};
					let mut delay = if wakes_for_nothing {
						policy.after_not_reached(quick_tries)
					} else {
						policy.after_connect_error(&e, found)
					};
					let refused = is_login_failure(&e);
					let awake = woken_at.is_some_and(|at| at.elapsed() < STAYS_AWAKE);
					if awake && !refused && policy.try_early(delay) {
						delay = Duration::ZERO;
					}
					if refused {
						tracing::error!(
							camera = %self.config.name,
							error = %format!("{:#}", e),
							retry_in_secs = delay.as_secs(),
							"Login refused; a long pause before the next try"
						);
					} else {
						let no_uid = self.power() == Power::Battery && self.config.uid.is_none();
						let hint = if policy.not_reached == quick_tries {
							format!(
								": each try can wake the camera, so the pauses now grow to 30 min; check that it has power and that no firewall drops its packets to the UDP ports {} to {} here; through Reolink's servers `discovery = \"relay\"` needs no open port",
								SEARCH_PORTS.start(),
								SEARCH_PORTS.end()
							)
						} else if no_uid {
							": a sleeping battery camera can only be woken through its uid; set `uid` in the config".to_string()
						} else {
							String::new()
						};
						tracing::warn!(
							camera = %self.config.name,
							error = %format!("{e:#}"),
							retry_in_secs = delay.as_secs(),
							"Connection failed{hint}"
						);
					}
					if policy.gave_up
						&& !had_given_up
						&& !self.was_connected.load(Ordering::Acquire)
						&& self.idle_disconnect()
					{
						tracing::warn!(
							camera = %self.config.name,
							"No login so far; the camera is left asleep until a viewer, a command or a push needs it"
						);
					}
					(delay, refused)
				}
			};

			let go_on = if refused {
				// To its end: more tries can lock the account.
				crate::run_support::sleep_or_cancel(delay, &self.cancel).await
			} else {
				self.pause(delay, &mut policy).await
			};
			if !go_on {
				break;
			}
		}

		// A cancel during `try_connect` leaves the loop with `Connecting`.
		self.set_state(CameraState::Disconnected);

		self.stop_all_stream_sources().await;

		// Bounded, because the task may still wait for the broker.
		if let Some(task) = preview_task {
			let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
		}
	}

	/// [`Self::try_now`] can end it early. `false` once the camera's task is cancelled.
	async fn pause(&self, delay: Duration, policy: &mut ReconnectPolicy) -> bool {
		let slept = crate::run_support::sleep_or_cancel(delay, &self.cancel);
		tokio::pin!(slept);
		loop {
			tokio::select! {
				slept = &mut slept => return slept,
				_ = self.try_now.notified() => {
					if policy.try_early(delay) {
						return true;
					}
				}
			}
		}
	}
}

/// Also ends with the session: otherwise the teardown would wait its full 2 s for this timer.
async fn grace_period_watch(gp: GracePeriod, session_cancel: CancellationToken, camera: String) {
	tokio::select! {
		_ = gp.run() => {
			tracing::debug!(camera = %camera, "Grace period expired, disconnecting");
			session_cancel.cancel();
		}
		_ = session_cancel.cancelled() => {}
	}
}

/// A try that gave no session.
struct ConnectFailure {
	error: anyhow::Error,
	/// The camera was reached, so the try has woken it.
	found: bool,
}

fn is_login_failure(err: &anyhow::Error) -> bool {
	err.chain()
		.filter_map(|cause| cause.downcast_ref::<bairelay_neolink_core::Error>())
		.any(|e| e.class() == ErrorClass::LoginRefused)
}

/// A server took the request to wake the camera, but no way to it worked.
fn is_not_reached(err: &anyhow::Error) -> bool {
	use bairelay_neolink_core::Error::CameraNotReached;
	err.chain()
		.any(|cause| matches!(cause.downcast_ref(), Some(CameraNotReached(_))))
}

pub struct ReconnectBackoff {
	initial: Duration,
	max: Duration,
	current: Duration,
}

impl ReconnectBackoff {
	pub fn new(initial: Duration, max: Duration) -> Self {
		Self {
			initial,
			max,
			current: initial,
		}
	}

	pub fn next_delay(&mut self) -> Duration {
		let delay = self.current;
		self.current = (self.current * 2).min(self.max);
		delay
	}

	pub fn reset(&mut self) {
		self.current = self.initial;
	}

	/// Returns `false` when `cancel` fired first.
	pub async fn sleep_with_cancel(&mut self, cancel: &CancellationToken) -> bool {
		let delay = self.next_delay();
		crate::run_support::sleep_or_cancel(delay, cancel).await
	}
}

/// A session that lasted this long restarts the connect ladder.
pub(crate) const STABLE_SESSION_UPTIME: Duration = Duration::from_secs(60);

/// After a 400, with pauses of 2 to 10 s: an Argus is ready 6 to 20 s after it woke. Four of them fit
/// into the 30 s of a use. The fifth outlasts it: the camera is parked, and no long pause follows.
const NOT_READY_TRIES: u32 = 5;

/// Tries that wake the camera without a login. A camera that starts slowly after a power cut needs
/// more than one.
const NO_LOGIN_TRIES: u32 = 5;

/// The same with an unknown power source. They take about 15 min, so that a mains camera that starts
/// late after a power cut is found as soon as it is there.
const UNKNOWN_POWER_TRIES: u32 = 15;

/// While motion goes on, a push can come every few seconds, and each would start the quick tries again.
const EARLY_TRY_INTERVAL: Duration = Duration::from_secs(30);

/// A battery camera may sleep again this long after a push, a webhook call or a wakeup command.
const STAYS_AWAKE: Duration = Duration::from_secs(30);

/// Login failures climb their own ladder of 5 to 30 min: more tries can lock the account, and
/// corrected credentials must work without a restart.
pub(crate) struct ReconnectPolicy {
	connect: ReconnectBackoff,
	login: ReconnectBackoff,
	/// As long as `login`, see [`Self::after_not_reached`].
	only_woken: ReconnectBackoff,
	/// Since the last session or [`Self::woken`].
	not_ready: u32,
	no_login: u32,
	/// In a row.
	not_reached: u32,
	/// More tries would wake a battery camera for nothing.
	gave_up: bool,
	/// Before this time no wake ends a pause.
	no_early_try_before: tokio::time::Instant,
}

impl ReconnectPolicy {
	pub(crate) fn new() -> Self {
		let long =
			|| ReconnectBackoff::new(Duration::from_secs(5 * 60), Duration::from_secs(30 * 60));
		Self {
			connect: ReconnectBackoff::new(Duration::from_secs(2), Duration::from_secs(60)),
			login: long(),
			only_woken: long(),
			not_ready: 0,
			no_login: 0,
			not_reached: 0,
			gave_up: false,
			no_early_try_before: tokio::time::Instant::now(),
		}
	}

	/// The camera is woken or says that it is awake: it can refuse again while it wakes up, and
	/// a try each minute could miss the time that it stays awake.
	fn woken(&mut self) {
		self.connect.reset();
		self.not_ready = 0;
		self.no_early_try_before = tokio::time::Instant::now() + EARLY_TRY_INTERVAL;
	}

	/// Whether a wake ends the pause `delay`.
	fn try_early(&mut self, delay: Duration) -> bool {
		if tokio::time::Instant::now() < self.no_early_try_before {
			return false;
		}
		self.woken();
		// After a 400 or a mere wake. Pushes would otherwise climb to 30 min within some minutes.
		if delay >= self.login.initial {
			let climbed = if self.not_reached > 0 {
				&mut self.only_woken
			} else {
				&mut self.login
			};
			climbed.current = delay;
		}
		true
	}

	/// A session lost within [`STABLE_SESSION_UPTIME`] climbs the ladder, so that a camera that
	/// drops right after the login is not tried every 2 s.
	pub(crate) fn after_session(&mut self, end: SessionEnd, uptime: Duration) -> Duration {
		self.login.reset();
		self.not_ready = 0;
		self.no_login = 0;
		self.not_reached = 0;
		self.gave_up = false;
		if end != SessionEnd::Lost || uptime >= STABLE_SESSION_UPTIME {
			self.connect.reset();
		}
		self.connect.next_delay()
	}

	pub(crate) fn after_connect_error(&mut self, err: &anyhow::Error, found: bool) -> Duration {
		use bairelay_neolink_core::Error as CoreError;
		self.not_reached = 0;
		let not_ready = err.chain().any(|cause| {
			matches!(
				cause.downcast_ref(),
				Some(CoreError::CameraLoginFail {
					code: Some(NOT_READY_CODE),
					..
				})
			)
		});
		if not_ready && self.not_ready < NOT_READY_TRIES {
			self.not_ready += 1;
			return Duration::from_secs(2 * u64::from(self.not_ready));
		}
		let refused = not_ready || is_login_failure(err);
		if found {
			self.no_login += 1;
			self.gave_up |= refused || self.no_login >= NO_LOGIN_TRIES;
		}
		if refused {
			self.login.next_delay()
		} else {
			self.connect.next_delay()
		}
	}

	/// For a camera with a battery, or that may have one: each such try can wake it for nothing.
	fn after_not_reached(&mut self, quick_tries: u32) -> Duration {
		self.not_reached += 1;
		if self.not_reached < quick_tries {
			self.only_woken.reset();
			return self.connect.next_delay();
		}
		self.only_woken.next_delay()
	}
}

#[cfg(test)]
impl CameraHandle {
	pub(crate) fn set_capabilities_for_test(&self, caps: CameraCapabilities) {
		*self.capabilities.write_recover() = Some(caps);
	}

	pub(crate) fn set_preset_cache_for_test(&self, presets: Vec<(u8, String)>) {
		*self.preset_cache.write_recover() = Some(presets);
	}

	pub(crate) fn insert_stream_source_for_test(
		&self,
		kind: RtspStreamKind,
		source: Arc<StreamSource>,
	) {
		self.stream_sources.write_recover().insert(kind, source);
	}

	pub(crate) fn has_stream_source_for_test(&self, kind: RtspStreamKind) -> bool {
		self.stream_sources.read_recover().contains_key(&kind)
	}

	/// `bc_camera_concrete` stays `None`, so `stream_source` cannot start a stream.
	pub(crate) fn set_driver_for_test(&self, driver: Arc<dyn CameraDriver>) {
		*self.bc_camera.write_recover() = Some(driver);
		self.set_state(CameraState::Connected);
	}

	pub(crate) async fn run_connected_session_for_test(
		self: &Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		device_type: Option<&str>,
	) {
		self.run_connected_session(driver, None, device_type).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::config::PowerSource::{self, Battery, Mains};
	use crate::config::test_helpers::minimal_camera_config;
	use bairelay_mqtt::SharedMqttClient;
	use bairelay_neolink_core::bc::xml::{LinkType, Support, SupportItem};
	use bairelay_neolink_core::bc_protocol::{AiObject, Error, FakeCamera, FakeCameraBuilder};

	fn test_camera(
		mqtt: Option<SharedMqttClient>,
		edit: impl FnOnce(&mut CameraConfig),
	) -> Arc<CameraHandle> {
		let mut config = minimal_camera_config("cam");
		edit(&mut config);
		Arc::new(CameraHandle::new(config, CancellationToken::new(), mqtt))
	}

	/// Its keepalive fails, so the session ends on its own.
	fn short_session_camera(
		builder: FakeCameraBuilder,
		support: impl Fn() -> Support + Send + Sync + 'static,
	) -> Arc<FakeCamera> {
		builder
			.with_support(move || Ok(support()))
			.with_linktype(|| Err(Error::Other("link fail")))
			.build()
	}

	async fn run_short_session(handle: &Arc<CameraHandle>, driver: Arc<dyn CameraDriver>) {
		tokio::time::timeout(
			Duration::from_secs(30),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("session must exit after keepalive failures");
	}

	#[tokio::test]
	async fn grace_period_watch_exits_on_session_cancel() {
		let lock = WakeLockCounter::new(Duration::from_secs(45));
		let _held = lock.acquire(Linger::Viewer);
		let gp = GracePeriod::new(lock.clone());
		let session_cancel = CancellationToken::new();
		let watch = tokio::spawn(grace_period_watch(gp, session_cancel.clone(), "cam".into()));
		session_cancel.cancel();
		tokio::time::timeout(Duration::from_millis(500), watch)
			.await
			.expect("watcher must exit on session cancel")
			.unwrap();
	}

	#[test]
	fn an_old_picture_is_sleeping_only_while_the_connect_loop_waits() {
		use CameraState::{Connected, Connecting, Disconnected};
		type Row = (Option<PowerSource>, CameraState, bool, PreviewState);
		let rows: [Row; 6] = [
			(Some(Battery), Disconnected, false, PreviewState::Sleeping),
			(Some(Battery), Disconnected, true, PreviewState::Connecting),
			(Some(Battery), Connecting, false, PreviewState::Connecting),
			(Some(Battery), Connected, false, PreviewState::Connecting),
			(Some(Mains), Disconnected, false, PreviewState::Connecting),
			(None, Disconnected, false, PreviewState::Connecting),
		];
		for (power, state, in_use, want) in rows {
			let handle = test_camera(None, |config| config.power = power);
			handle.set_state_for_test(state);
			let _lock = in_use.then(|| handle.wake_lock().acquire(Linger::Viewer));
			let got = handle.cached_preview_state();
			assert_eq!(got, want, "{power:?} {state:?} in use {in_use}");
		}
	}

	type ProbeResult = std::result::Result<
		std::result::Result<(), bairelay_neolink_core::Error>,
		tokio::time::error::Elapsed,
	>;

	#[test]
	fn a_keepalive_reply_resets_counts_or_ends_the_session() {
		use bairelay_neolink_core::Error as E;
		for (reply, failures, want) in [
			(Ok(()), 4, (0, false)),
			(Err(E::Other("reset")), 3, (4, false)),
			(Err(E::Other("reset")), 4, (5, true)),
			(Err(E::DroppedConnection), 0, (1, true)),
			(Err(E::TokioBcSendError), 0, (1, true)),
			(Err(E::CameraTerminate), 0, (1, true)),
			(Err(E::RelayTerminate), 0, (1, true)),
		] {
			let row = format!("{reply:?} after {failures} failures");
			let outcome = classify_keepalive_tick(Ok(reply));
			assert_eq!(
				advance_keepalive_counter(failures, outcome, 5),
				want,
				"{row}"
			);
		}
	}

	#[test]
	fn classify_timeout_is_failed() {
		// `Elapsed` has no public constructor.
		let raw: ProbeResult = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap()
			.block_on(async {
				tokio::time::timeout(
					Duration::from_millis(0),
					futures::future::pending::<std::result::Result<(), bairelay_neolink_core::Error>>(
					),
				)
				.await
			});
		assert_eq!(classify_keepalive_tick(raw), KeepaliveTickOutcome::Failed);
	}

	#[tokio::test(start_paused = true)]
	async fn keepalive_loop_ends_after_five_failures_in_a_row_or_a_dead_link() {
		for (dead_link, intervals, why) in [
			(false, 9, "error=Other error: no answer"),
			(true, 0, "error=Dropped connection"),
		] {
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			let probes = std::sync::atomic::AtomicU32::new(0);
			let fake = FakeCameraBuilder::new()
				.with_linktype(move || match probes.fetch_add(1, Ordering::Relaxed) {
					_ if dead_link => Err(Error::DroppedConnection),
					4 => Ok(LinkType::default()),
					_ => Err(Error::Other("no answer")),
				})
				.build();
			let handle = test_camera(None, |_| {});
			let started = tokio::time::Instant::now();
			let end = handle
				.keepalive_loop(&*fake, &CancellationToken::new())
				.await;
			assert_eq!(end, SessionEnd::Lost);
			assert_eq!(
				started.elapsed(),
				intervals * CameraHandle::KEEPALIVE_INTERVAL
			);
			assert!(logs.text().contains(why), "{}", logs.text());
		}
	}

	#[test]
	fn is_login_failure_is_a_refusal_not_a_lost_connection() {
		use anyhow::Context;
		use bairelay_neolink_core::Error as CoreError;
		let wrapped = Err::<(), _>(CoreError::AuthFailed).context("connect");
		for (error, want) in [
			(CoreError::AuthFailed.into(), true),
			(wrapped.unwrap_err(), true),
			(refused_login(None), true),
			(refused_login(Some(401)), true),
			(refused_login(Some(500)), true),
			(refused_login(Some(400)), false),
			(CoreError::CloudRefused("8200".into()).into(), true),
			(CoreError::CloudRateLimited("429".into()).into(), true),
			(CoreError::Cloud("503".into()).into(), false),
			(CoreError::DroppedConnection.into(), false),
		] {
			let error: anyhow::Error = error;
			assert_eq!(is_login_failure(&error), want, "{error:?}");
		}
	}

	const MIN: Duration = Duration::from_secs(60);

	fn refused_login(code: Option<u16>) -> anyhow::Error {
		bairelay_neolink_core::Error::CameraLoginFail { code, hint: "" }.into()
	}

	fn not_reached() -> anyhow::Error {
		bairelay_neolink_core::Error::CameraNotReached("udp-relay: no answer".into()).into()
	}

	#[test]
	fn the_pauses_after_a_failed_connect() {
		use bairelay_neolink_core::Error as CoreError;
		/// The error of a try, by its number.
		type Tries = fn(usize) -> anyhow::Error;
		let rows: [(&str, Tries, &[u64]); 8] = [
			(
				"battery asleep",
				|_| CoreError::CameraNotFound("no answer in time".into()).into(),
				&[2, 4, 8, 16, 32, 60, 60],
			),
			(
				"battery waking, found at the seventh try",
				|i| match i {
					0..6 => CoreError::CameraNotFound("no answer in time".into()).into(),
					_ => refused_login(Some(400)),
				},
				&[2, 4, 8, 16, 32, 60, 2, 4, 6, 8],
			),
			(
				"mains connected, wrong password",
				|_| refused_login(Some(401)),
				&[300, 600, 1200, 1800, 1800],
			),
			(
				"mains with a dropped link",
				|_| CoreError::DroppedConnection.into(),
				&[2, 4, 8, 16, 32, 60],
			),
			(
				"power unknown, never ready",
				|_| refused_login(Some(400)),
				&[2, 4, 6, 8, 10, 300, 600, 1200, 1800],
			),
			(
				"power unknown, never ready, not found at each second try",
				|i| match i % 2 {
					0 => refused_login(Some(400)),
					_ => CoreError::DroppedConnection.into(),
				},
				&[2, 2, 4, 4, 6, 8, 8, 16, 10, 32, 300, 60, 600],
			),
			(
				"battery woken but not reached, then no server, then reached once",
				|i| match i {
					7 => CoreError::CameraNotFound("no answer in time".into()).into(),
					13 => CoreError::DroppedConnection.into(),
					_ => not_reached(),
				},
				&[
					2, 4, 8, 16, 300, 600, 1200, 32, 60, 60, 60, 60, 300, 60, 60, 60, 60, 60, 300,
				],
			),
			(
				"battery that must stay connected, wrong password, not reached in between",
				|i| match i {
					0 | 1 | 9 => refused_login(Some(401)),
					_ => not_reached(),
				},
				&[
					300, 600, 2, 4, 8, 16, 300, 600, 1200, 1200, 32, 60, 60, 60, 300,
				],
			),
		];
		for (row, error, want) in rows {
			let mut p = ReconnectPolicy::new();
			for (i, secs) in want.iter().enumerate() {
				let error = error(i);
				let pause = if is_not_reached(&error) {
					p.after_not_reached(NO_LOGIN_TRIES)
				} else {
					p.after_connect_error(&error, true)
				};
				assert_eq!(pause.as_secs(), *secs, "{row}, try {i}");
			}
		}
	}

	#[test]
	fn a_pause_that_a_wake_ends_does_not_climb_a_long_ladder() {
		let mut p = ReconnectPolicy::new();
		let mut pauses = vec![];
		for _ in 0..2 {
			for _ in 0..NOT_READY_TRIES {
				p.after_connect_error(&refused_login(Some(400)), true);
			}
			let pause = p.after_connect_error(&refused_login(Some(400)), true);
			pauses.push(pause);
			p.try_early(pause);
		}
		assert_eq!(pauses, [5 * MIN, 5 * MIN]);

		let mut p = ReconnectPolicy::new();
		let mut pauses = vec![];
		for i in 0..8 {
			let pause = p.after_not_reached(NO_LOGIN_TRIES);
			pauses.push(pause.as_secs());
			if i == 5 {
				p.try_early(pause);
			}
		}
		assert_eq!(pauses, [2, 4, 8, 16, 300, 600, 600, 1200]);
	}

	#[test]
	fn login_failures_climb_the_long_ladder_without_touching_connect() {
		let mut p = ReconnectPolicy::new();
		p.after_connect_error(&refused_login(Some(401)), true);
		let lost = anyhow::anyhow!("Connection timed out");
		assert_eq!(p.after_connect_error(&lost, true), Duration::from_secs(2));
	}

	#[test]
	fn a_session_restarts_the_login_ladder_and_the_counts() {
		let mut p = ReconnectPolicy::new();
		let refused = refused_login(Some(401));
		p.after_connect_error(&refused, true);
		p.after_connect_error(&refused, true);
		for _ in 0..NOT_READY_TRIES {
			p.after_connect_error(&refused_login(Some(400)), true);
		}
		for _ in 0..NO_LOGIN_TRIES {
			p.after_not_reached(NO_LOGIN_TRIES);
		}
		p.after_session(SessionEnd::Requested, Duration::ZERO);
		assert!(p.after_not_reached(NO_LOGIN_TRIES) < 5 * MIN);
		assert_eq!(
			p.after_connect_error(&refused_login(Some(400)), true)
				.as_secs(),
			2
		);
		assert_eq!(p.after_connect_error(&refused, true), 5 * MIN);
	}

	#[test]
	fn short_lost_sessions_escalate_the_connect_ladder() {
		let mut p = ReconnectPolicy::new();
		let short = Duration::from_secs(5);
		let delays: Vec<_> = (0..4)
			.map(|_| p.after_session(SessionEnd::Lost, short))
			.collect();
		let secs = |n: u64| Duration::from_secs(n);
		assert_eq!(delays, [secs(2), secs(4), secs(8), secs(16)]);
	}

	#[test]
	fn stable_or_requested_sessions_restart_the_connect_ladder() {
		let mut p = ReconnectPolicy::new();
		let lost = anyhow::anyhow!("Connection timed out");
		for _ in 0..3 {
			p.after_connect_error(&lost, true);
		}
		let floor = Duration::from_secs(2);
		assert_eq!(
			p.after_session(SessionEnd::Lost, STABLE_SESSION_UPTIME),
			floor
		);
		p.after_connect_error(&lost, true);
		assert_eq!(
			p.after_session(SessionEnd::Requested, Duration::ZERO),
			floor
		);
	}

	#[tokio::test(start_paused = true)]
	async fn run_parks_until_the_wake_lock_is_taken() {
		for (name, power, reached_before, parks) in [
			("battery camera that sleeps", Some(Battery), true, true),
			(
				"battery camera that no attempt has reached yet",
				Some(Battery),
				false,
				false,
			),
			(
				"mains camera that is not reachable",
				Some(Mains),
				false,
				false,
			),
			("mains camera with a dropped link", Some(Mains), true, false),
			("power unknown", None, true, false),
		] {
			let handle = test_camera(None, |config| {
				config.address = Some("127.0.0.1:1".to_string());
				config.power = power;
			});
			if reached_before {
				let camera = FakeCameraBuilder::new()
					.with_support(|| Err(Error::Other("refused")))
					.with_linktype(|| Err(Error::DroppedConnection))
					.build();
				handle.run_connected_session_for_test(camera, None).await;
			}
			let startup_wake = handle.wake_lock().acquire(Linger::Viewer);
			let mut state = handle.state.subscribe();
			let run = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move { handle.run().await }
			});
			tokio::time::sleep(Duration::from_secs(30)).await;
			drop(startup_wake);

			tokio::time::sleep(Duration::from_secs(60)).await;
			state.mark_unchanged();
			tokio::time::sleep(Duration::from_secs(600)).await;
			assert_eq!(!state.has_changed().unwrap(), parks, "{name}");

			if parks {
				let _lock = handle.wake_lock().acquire(Linger::Viewer);
				tokio::time::timeout(
					Duration::from_secs(5),
					state.wait_for(|state| *state == CameraState::Connecting),
				)
				.await
				.unwrap_or_else(|_| panic!("{name}: a wake lock must start a connect"))
				.unwrap();
			}
			handle.cancel_token().cancel();
			run.await.unwrap();
		}
	}

	/// Of a try, by its number.
	type Failure = fn(usize) -> ConnectFailure;
	const NOT_FOUND: Failure = |_| ConnectFailure {
		error: bairelay_neolink_core::Error::CameraNotFound("no answer in time".into()).into(),
		found: false,
	};
	const NOT_REACHED: Failure = |_| ConnectFailure {
		error: not_reached().context("connect failed"),
		found: false,
	};
	const NOT_READY: Failure = |_| ConnectFailure {
		error: refused_login(Some(400)),
		found: true,
	};
	const REFUSED: Failure = |_| ConnectFailure {
		error: refused_login(Some(401)),
		found: true,
	};
	const CLOUD_REFUSED: Failure = |_| ConnectFailure {
		error: bairelay_neolink_core::Error::CloudRefused("8200".into()).into(),
		found: false,
	};
	const SILENT: Failure = |_| ConnectFailure {
		error: bairelay_neolink_core::Error::BcUdpTimeout.into(),
		found: true,
	};

	/// Starts the connect loop and the 30 s of the startup wake. Collects when each try came, in
	/// seconds after the start.
	fn run_without_success(
		config: &CameraConfig,
		mqtt: &SharedMqttClient,
		try_secs: u64,
		failure: Failure,
	) -> (
		Arc<CameraHandle>,
		Arc<Mutex<Vec<u64>>>,
		tokio::task::JoinHandle<()>,
	) {
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config.clone(), cancel, Some(mqtt.clone()));
		let handle = Arc::new(handle);
		let started = tokio::time::Instant::now();
		let tries = Arc::new(Mutex::new(Vec::new()));
		let run = {
			let (handle, tries) = (Arc::clone(&handle), Arc::clone(&tries));
			tokio::spawn(async move {
				let connect = || {
					let mut tries = tries.lock_recover();
					let number = tries.len();
					tries.push(started.elapsed().as_secs());
					async move {
						tokio::time::sleep(Duration::from_secs(try_secs)).await;
						Err(failure(number))
					}
				};
				handle.run_with(connect).await;
			})
		};
		let startup_wake = handle.wake_lock().acquire(Linger::Viewer);
		tokio::spawn(async move {
			tokio::time::sleep(Duration::from_secs(30)).await;
			drop(startup_wake);
		});
		(handle, tries, run)
	}

	/// The camera never lets bairelay in. The startup wake needs it for 30 s, nobody after that.
	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_battery_camera_without_a_login_is_left_asleep_until_somebody_needs_it() {
		const HOUR: Duration = Duration::from_secs(3600);
		struct Row {
			name: &'static str,
			power: Option<PowerSource>,
			idle_disconnect: Option<bool>,
			had_session: bool,
			failure: Failure,
			/// The first tries, in seconds after the start.
			tries: &'static [u64],
			slows_down: bool,
			then_asleep: bool,
			/// While somebody needs it for 30 s.
			later_tries: usize,
			next_use: Duration,
		}
		let base = Row {
			name: "battery, wrong password",
			power: Some(Battery),
			idle_disconnect: None,
			had_session: false,
			failure: REFUSED,
			tries: &[0],
			slows_down: false,
			then_asleep: true,
			later_tries: 1,
			next_use: HOUR,
		};
		let rows = [
			Row {
				name: "battery asleep, not found",
				failure: NOT_FOUND,
				tries: &[0, 2, 6, 14, 30, 62, 122],
				then_asleep: false,
				..base
			},
			Row {
				name: "battery asleep, woken but not reached",
				failure: NOT_REACHED,
				tries: &[0, 2, 6, 14, 30, 330, 930, 2130],
				slows_down: true,
				then_asleep: false,
				..base
			},
			Row {
				name: "battery, wrong password, later woken but not reached",
				failure: |try_number| match try_number {
					0 => REFUSED(0),
					_ => NOT_REACHED(try_number),
				},
				later_tries: 4,
				..base
			},
			Row {
				name: "power unknown, woken but not reached",
				power: None,
				failure: NOT_REACHED,
				tries: &[
					0, 2, 6, 14, 30, 62, 122, 182, 242, 302, 362, 422, 482, 542, 602, 902, 1502,
					2702,
				],
				slows_down: true,
				then_asleep: false,
				..base
			},
			Row {
				name: "idle_disconnect = true, woken but not reached",
				power: None,
				idle_disconnect: Some(true),
				failure: NOT_REACHED,
				tries: &[0, 2, 6, 14, 30, 330, 930, 2130],
				slows_down: true,
				then_asleep: false,
				..base
			},
			Row {
				name: "power unknown after a session, woken but not reached",
				power: None,
				had_session: true,
				failure: NOT_REACHED,
				tries: &[0, 2, 6, 14, 30, 62, 122],
				then_asleep: false,
				..base
			},
			Row {
				name: "mains, known to the server but not reached",
				power: Some(Mains),
				failure: NOT_REACHED,
				tries: &[0, 2, 6, 14, 30, 62, 122],
				then_asleep: false,
				..base
			},
			Row {
				name: "battery waking, never ready",
				failure: NOT_READY,
				tries: &[0, 2, 6, 12, 20, 30],
				later_tries: 5,
				next_use: Duration::from_secs(60),
				..base
			},
			Row {
				name: "battery that does not answer the login",
				failure: SILENT,
				tries: &[0, 2, 6, 14, 30],
				later_tries: 4,
				..base
			},
			Row {
				name: "battery, Reolink refuses the account",
				failure: CLOUD_REFUSED,
				tries: &[0, 300, 900, 2100],
				then_asleep: false,
				..base
			},
			Row {
				name: "idle_disconnect = true, wrong password",
				power: None,
				idle_disconnect: Some(true),
				..base
			},
			Row {
				name: "battery that must stay connected, wrong password",
				idle_disconnect: Some(false),
				tries: &[0, 300, 900, 2100],
				then_asleep: false,
				..base
			},
			Row {
				name: "mains, wrong password",
				power: Some(Mains),
				tries: &[0, 300, 900, 2100],
				then_asleep: false,
				..base
			},
			Row {
				name: "mains with a dropped link",
				power: Some(Mains),
				failure: SILENT,
				tries: &[0, 2, 6, 14, 30, 62, 122],
				then_asleep: false,
				..base
			},
			Row {
				name: "power unknown, wrong password",
				power: None,
				tries: &[0, 300, 900, 2100],
				then_asleep: false,
				..base
			},
			Row {
				name: "power unknown, no answer to the login",
				power: None,
				failure: SILENT,
				tries: &[0, 2, 6, 14, 30, 62, 122],
				then_asleep: false,
				..base
			},
			base,
		];
		for row in rows {
			let name = row.name;
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			let mut config = minimal_camera_config("cam");
			config.power = row.power;
			config.idle_disconnect = row.idle_disconnect;
			config.mqtt.enable_preview = false;
			let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
			let start = || run_without_success(&config, &mqtt, 0, row.failure);
			let (handle, tries, run) = start();
			handle
				.was_connected
				.store(row.had_session, Ordering::Release);
			tokio::time::sleep(HOUR).await;
			let seen = tries.lock_recover().clone();
			assert!(seen.starts_with(row.tries), "{name}: {seen:?}");
			tokio::time::sleep(HOUR).await;
			let later = tries.lock_recover().len() - row.tries.len();
			assert_eq!(later == 0, row.then_asleep, "{name}: {later} later tries");
			for who in ["viewer", "LED command", "PIR push", "doorbell press"] {
				if row.then_asleep {
					let before = tries.lock_recover().len();
					need_camera(who, &handle, &mqtt);
					tokio::time::sleep(Duration::from_secs(1)).await;
					assert_eq!(tries.lock_recover().len(), before + 1, "{name}: {who}");
					tokio::time::sleep(row.next_use).await;
					let later = tries.lock_recover().len() - before;
					assert_eq!(later, row.later_tries, "{name}: {who}");
				}
			}
			if row.slows_down {
				let before = tries.lock_recover().len();
				let viewer = handle.stream_source(RtspStreamKind::Main).await;
				let why = viewer.err().expect("no session").to_string();
				assert!(why.contains("but it was not reached"), "{name}: {why}");
				assert_eq!(tries.lock_recover().len(), before, "{name}: viewer");
			}
			let logs = logs.text();
			for (warning, shown) in [
				("is left asleep", row.then_asleep),
				("pauses now grow", row.slows_down),
			] {
				let times = logs.matches(warning).count();
				assert_eq!(times, usize::from(shown), "{name}, {warning}: {logs}");
			}
			handle.cancel_token().cancel();
			run.await.unwrap();

			let (handle, tries, run) = start();
			tokio::time::sleep(Duration::from_secs(1)).await;
			assert_eq!(*tries.lock_recover(), [0], "{name}: after a restart");
			handle.cancel_token().cancel();
			run.await.unwrap();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_sign_of_life_ends_the_pause_before_the_next_try() {
		type Row = (
			&'static str,
			Option<PowerSource>,
			// How long a try takes, in seconds.
			u64,
			Failure,
			// In milliseconds after the start.
			&'static [(u64, &'static str)],
			// In seconds, until 190 s.
			&'static [u64],
		);
		let rows: [Row; 16] = [
			(
				"battery asleep, push",
				Some(Battery),
				0,
				NOT_FOUND,
				&[(150_000, "PIR push")],
				&[0, 2, 6, 14, 30, 62, 122, 150, 152, 156, 164, 180],
			),
			(
				"battery asleep, a viewer and a command do not say that it is awake",
				Some(Battery),
				0,
				NOT_FOUND,
				&[(140_000, "viewer"), (150_000, "LED command")],
				&[0, 2, 6, 14, 30, 62, 122, 182],
			),
			(
				"battery woken but not reached, two pushes within 30 s",
				Some(Battery),
				0,
				NOT_REACHED,
				&[(150_000, "PIR push"), (175_000, "PIR push")],
				&[0, 2, 6, 14, 30, 150],
			),
			(
				"battery waking, never ready, doorbell pressed twice",
				Some(Battery),
				0,
				NOT_READY,
				&[(150_000, "doorbell press"), (160_000, "doorbell press")],
				&[0, 2, 6, 12, 20, 30, 150, 152, 156, 162, 170, 180],
			),
			(
				"battery waking, never ready, wakeup command",
				Some(Battery),
				0,
				NOT_READY,
				&[(150_000, "wakeup command")],
				&[0, 2, 6, 12, 20, 30, 150, 152, 156, 162, 170, 180],
			),
			(
				"mains with a dropped link, two pushes within a second",
				Some(Mains),
				0,
				SILENT,
				&[(150_000, "PIR push"), (150_500, "PIR push")],
				&[0, 2, 6, 14, 30, 62, 122, 150, 152, 156, 164, 180],
			),
			(
				"mains with a dropped link, wakeup command",
				Some(Mains),
				0,
				SILENT,
				&[(150_000, "wakeup command")],
				&[0, 2, 6, 14, 30, 62, 122, 150, 152, 156, 164, 180],
			),
			(
				"power unknown, not found, push",
				None,
				0,
				NOT_FOUND,
				&[(150_000, "PIR push")],
				&[0, 2, 6, 14, 30, 62, 122, 150, 152, 156, 164, 180],
			),
			(
				"battery, wrong password",
				Some(Battery),
				0,
				REFUSED,
				&[
					(60_000, "PIR push"),
					(100_000, "doorbell press"),
					(140_000, "wakeup command"),
				],
				&[0],
			),
			(
				"power unknown, wrong password",
				None,
				0,
				REFUSED,
				&[(60_000, "PIR push")],
				&[0],
			),
			(
				"battery asleep, push during a search",
				Some(Battery),
				20,
				NOT_FOUND,
				&[(120_000, "PIR push")],
				&[0, 22, 46, 74, 110, 130, 152, 176],
			),
			(
				"battery asleep, pushes 37 s and 21 s before the end of a search",
				Some(Battery),
				45,
				NOT_FOUND,
				&[(55_000, "PIR push"), (120_000, "PIR push")],
				&[0, 47, 96, 141, 188],
			),
			(
				"battery waking, never ready, doorbell pressed during the last quick try",
				Some(Battery),
				3,
				NOT_READY,
				&[(46_000, "doorbell press")],
				&[0, 5, 12, 21, 32, 45, 48, 53, 60, 69],
			),
			(
				"mains with a dropped link, a push in each of three tries",
				Some(Mains),
				20,
				SILENT,
				&[
					(120_000, "PIR push"),
					(140_000, "PIR push"),
					(165_000, "PIR push"),
				],
				&[0, 22, 46, 74, 110, 130, 152, 172],
			),
			(
				"power unknown, wakeup command during a search",
				None,
				20,
				NOT_FOUND,
				&[(120_000, "wakeup command")],
				&[0, 22, 46, 74, 110, 130, 152, 176],
			),
			(
				"battery, wrong password, push during the login",
				Some(Battery),
				20,
				REFUSED,
				&[(10_000, "PIR push")],
				&[0],
			),
		];
		for (name, power, try_secs, failure, wakes, want) in rows {
			let mut config = minimal_camera_config("cam");
			config.power = power;
			config.mqtt.enable_preview = false;
			let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
			let start = tokio::time::Instant::now();
			let (handle, tries, run) = run_without_success(&config, &mqtt, try_secs, failure);
			for &(at, who) in wakes {
				tokio::time::sleep_until(start + Duration::from_millis(at)).await;
				need_camera(who, &handle, &mqtt);
			}
			tokio::time::sleep_until(start + Duration::from_secs(190)).await;
			assert_eq!(*tries.lock_recover(), want, "{name}");
			handle.cancel_token().cancel();
			run.await.unwrap();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_push_during_a_session_does_not_shorten_the_pause_after_it() {
		use bairelay_neolink_core::bc::model::{MSG_ID_GET_SUPPORT, MSG_ID_PING};
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;

		let mut seen = vec![];
		for push in [true, false] {
			let logs = crate::test_logs::capture_at(tracing::Level::INFO);
			let handle = test_camera(None, |config| config.power = Some(Mains));
			let tries = Arc::new(Mutex::new(vec![]));
			let run = {
				let (handle, tries) = (Arc::clone(&handle), Arc::clone(&tries));
				tokio::spawn(async move {
					let started = tokio::time::Instant::now();
					let connect = || {
						let mut tries = tries.lock_recover();
						tries.push(started.elapsed());
						let first = tries.len() == 1;
						async move {
							if !first {
								return Err(SILENT(1));
							}
							// The link breaks at the third probe, after 10 s.
							let mock = MockConnection::new();
							let mock = mock.expect_msg(MSG_ID_GET_SUPPORT).reply_none();
							let mock = mock.expect_msg(MSG_ID_PING).reply_ok();
							let mock = mock.expect_msg(MSG_ID_PING).reply_ok();
							let camera = mock.camera(&[]).await;
							Ok((Arc::new(camera), None))
						}
					};
					handle.run_with(connect).await;
				})
			};
			tokio::time::sleep(Duration::from_secs(5)).await;
			if push {
				let cancel = handle.cancel_token();
				crate::wake_events::spawn_wake_hold(Arc::clone(&handle), EVENT_HOLD, cancel);
			}
			tokio::time::sleep(Duration::from_secs(60)).await;
			handle.cancel_token().cancel();
			run.await.unwrap();
			seen.push(tries.lock_recover().clone());
			let logs = logs.text();
			let connecting = logs.matches("Connecting...").count();
			assert_eq!(connecting, 2, "at the start and after the session: {logs}");
			assert!(logs.contains(r#"reason="connection lost""#), "{logs}");
		}
		assert!(seen[1].len() > 1, "{seen:?}");
		assert_eq!(seen[0], seen[1]);
	}

	#[tokio::test]
	async fn run_publishes_initial_disconnected_status_when_mqtt_present() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let handle = test_camera(Some(mqtt), |config| config.idle_disconnect = Some(true));

		let run_handle = {
			let h = Arc::clone(&handle);
			tokio::spawn(async move { h.run().await })
		};

		let saw_init = tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				let rows = mock.published();
				let has_conn = rows
					.iter()
					.any(|(t, p, _)| t == "bairelay/cam/status" && p == b"disconnected");
				if has_conn {
					return true;
				}
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.unwrap_or(false);

		handle.cancel_token().cancel();
		let _ = tokio::time::timeout(Duration::from_secs(5), run_handle).await;
		assert!(
			saw_init,
			"initial disconnected publish must land on connection topic; observed: {:?}",
			mock.published_topics()
		);
	}

	#[tokio::test]
	async fn run_waits_after_a_failed_connect_and_exits_on_cancel() {
		let logs = crate::test_logs::capture_at(tracing::Level::INFO);
		let handle = test_camera(None, |config| {
			config.idle_disconnect = Some(false);
			config.power = Some(Battery);
			config.address = Some("127.0.0.1:1".to_string());
		});
		let run = tokio::spawn({
			let handle = Arc::clone(&handle);
			async move { handle.run().await }
		});

		// The refused connect is over by now, and the loop sleeps its 2 s.
		tokio::time::sleep(Duration::from_millis(500)).await;
		assert_eq!(handle.state(), CameraState::Disconnected);
		assert_eq!(handle.cached_preview_state(), PreviewState::Connecting);
		handle.cancel_token().cancel();
		tokio::time::timeout(Duration::from_secs(1), run)
			.await
			.expect("cancel must end the wait")
			.unwrap();
		assert_eq!(handle.state(), CameraState::Disconnected);
		let text = logs.text();
		assert_eq!(text.matches("Connecting...").count(), 1, "{text}");
		let failed =
			"Connection failed: a sleeping battery camera can only be woken through its uid";
		assert_eq!(text.matches(failed).count(), 1, "{text}");
	}

	#[tokio::test]
	async fn run_cancelled_mid_connect_still_ends_disconnected() {
		let camera = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let handle = test_camera(None, |config| {
			config.idle_disconnect = Some(false);
			config.address = Some(camera.local_addr().unwrap().to_string());
		});
		let run = tokio::spawn({
			let handle = Arc::clone(&handle);
			async move { handle.run().await }
		});

		// Never answered, so that the login stays in flight.
		let _socket = camera.accept().await.unwrap();
		assert_eq!(handle.state(), CameraState::Connecting);
		handle.cancel_token().cancel();
		tokio::time::timeout(Duration::from_secs(1), run)
			.await
			.expect("cancel must break an in-flight connect")
			.unwrap();
		assert_eq!(handle.state(), CameraState::Disconnected);
	}

	#[tokio::test]
	async fn a_failed_try_tells_whether_it_reached_the_camera() {
		use tokio::io::{AsyncReadExt, AsyncWriteExt};

		// An answer of the login message without a body: enough for the search, not for the login.
		const ANSWER: [u8; 24] = [
			0xf0, 0xde, 0xbc, 0x0a, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 200, 0, 0x14, 0x64, 0, 0,
			0, 0,
		];
		let camera = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let reached = camera.local_addr().unwrap().to_string();
		tokio::spawn(async move {
			while let Ok((mut socket, _)) = camera.accept().await {
				let _ = socket.read_u8().await;
				let _ = socket.write_all(&ANSWER).await;
				let _ = socket.shutdown().await;
				let _ = socket.read_to_end(&mut Vec::new()).await;
			}
		});
		for (address, found) in [(reached, true), ("127.0.0.1:1".to_string(), false)] {
			let handle = test_camera(None, |config| config.address = Some(address));
			let failure = handle.try_connect().await.err().expect("no login");
			assert_eq!(failure.found, found, "{:#}", failure.error);
		}
	}

	#[test]
	fn request_disconnect_between_sessions_does_not_end_the_next() {
		let handle = test_camera(None, |_| {});
		handle.request_disconnect();
		let session = handle.begin_session_for_test();
		assert!(!session.is_cancelled());

		handle.request_disconnect();
		assert!(session.is_cancelled());
	}

	/// The clear comes before the select: a command that waits for the list can move in between.
	#[tokio::test]
	async fn a_new_list_clears_the_published_preset_unless_it_is_still_there() {
		use bairelay_neolink_core::bc::xml::{Preset, PresetList, PtzPreset};
		use futures::FutureExt;
		let answer = |names: &[&str]| {
			let preset = |(id, name): (u8, &&str)| Preset {
				id,
				name: Some(name.to_string()),
				..Default::default()
			};
			PtzPreset {
				preset_list: PresetList {
					preset: (1..).zip(names).map(preset).collect(),
				},
				..Default::default()
			}
		};
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let publisher = bairelay_mqtt::DiscoveryPublisher::new(
			mqtt.clone(),
			"bairelay".to_string(),
			"homeassistant".to_string(),
			[bairelay_mqtt::discovery::Feature::PtPreset].into(),
			"test".to_string(),
		);
		let config = minimal_camera_config("cam");
		let handle = CameraHandle::new(config, CancellationToken::new(), Some(mqtt))
			.with_discovery_publisher(publisher);
		handle.set_capabilities_for_test(CameraCapabilities {
			ptz: crate::capabilities::Presence::Present,
			..Default::default()
		});
		// `None` is the config of the select.
		let mut seen = 0;
		for (list, sent) in [
			(&["Home"][..], &[Some(""), None][..]),
			(&["Home"], &[]),
			(&["Home", "Gate"], &[None]),
			(&["Gate", "Home"], &[Some(""), None]),
		] {
			handle.store_presets(answer(list)).await;
			let published = mock.published();
			let new = published[seen..].iter().filter_map(|(topic, payload, _)| {
				if topic == "homeassistant/select/bairelay_cam_preset/config" {
					return Some(None);
				}
				let state = topic == "bairelay/cam/status/ptz/preset";
				state.then(|| Some(str::from_utf8(payload).unwrap()))
			});
			assert_eq!(new.collect::<Vec<_>>(), sent, "{list:?}");
			seen = published.len();
			let shown = handle.status_cache().ptz_preset();
			let cleared = sent.contains(&Some(""));
			assert_eq!(shown.as_deref(), Some(if cleared { "" } else { "Home" }));
			handle.status_cache().set_ptz_preset("Home");
		}

		// The fake saves a preset while the question of the session is on its way.
		let cache = handle.status_cache();
		let fake = FakeCameraBuilder::new().with_ptz_preset(move || {
			drop(cache.lock_written(Setting::Presets).now_or_never());
			Ok(answer(&["Home"]))
		});
		let known = handle.preset_cache();
		let session = CancellationToken::new();
		handle.read_presets(&*fake.build(), &session).await;
		assert_eq!(handle.preset_cache(), known);
	}

	#[tokio::test]
	async fn discovery_publishes_once_the_capabilities_are_known() {
		use bairelay_mqtt::discovery::Feature;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let publisher = bairelay_mqtt::DiscoveryPublisher::new(
			mqtt,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.into(),
			"test".to_string(),
		);
		let mut config = minimal_camera_config("cam");
		config.mqtt.enable_preview = false;
		let handle = CameraHandle::new(config, CancellationToken::new(), None)
			.with_discovery_publisher(publisher);
		handle.publish_discovery().await.expect("publish ok");
		assert_eq!(mock.published(), [], "capabilities unknown");

		handle.set_capabilities_for_test(CameraCapabilities::default());
		handle.publish_discovery().await.expect("publish ok");
		let published = mock.published();
		let deleted = published
			.iter()
			.filter(|(_, payload, _)| payload.is_empty());
		assert_eq!(
			deleted
				.map(|(topic, ..)| topic.as_str())
				.collect::<Vec<_>>(),
			[
				"homeassistant/light/bairelay_cam_floodlight/config",
				"homeassistant/switch/bairelay_cam_floodlight_tasks/config",
				"homeassistant/camera/bairelay_cam_camera/config",
				"homeassistant/switch/bairelay_cam_pir/config",
			],
			"floodlight and PIR are off by default"
		);
	}

	#[tokio::test]
	async fn stream_source_returns_unavailable_when_cancelled() {
		let handle = test_camera(None, |_| {});
		handle.cancel_token().cancel();

		let err = handle
			.stream_source(RtspStreamKind::Main)
			.await
			.err()
			.expect("cancelled → Unavailable");
		assert!(matches!(err, StreamError::Unavailable(_)));
	}

	/// It answers neither the two stops, which wait 2 s, nor the logout, which waits 1 s.
	#[tokio::test(start_paused = true)]
	async fn the_end_of_a_session_with_a_silent_camera_closes_the_connection() {
		use bairelay_neolink_core::bc::model::*;
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;

		let mut mock = MockConnection::new();
		for msg_id in [
			MSG_ID_VIDEO,
			MSG_ID_VIDEO,
			MSG_ID_VIDEO_STOP,
			MSG_ID_VIDEO_STOP,
			MSG_ID_LOGOUT,
			MSG_ID_PING,
		] {
			mock = mock.expect_msg(msg_id).reply_none();
		}
		let camera = Arc::new(mock.camera(&[]).await);
		let driver = FakeCameraBuilder::new()
			.with_support(|| Ok(Default::default()))
			.with_linktype(|| Ok(Default::default()))
			.build();
		let handle = test_camera(None, |_| {});
		let session = {
			let (handle, camera) = (Arc::clone(&handle), Arc::clone(&camera));
			tokio::spawn(async move {
				handle
					.run_connected_session(driver, Some(camera), None)
					.await
			})
		};
		for kind in [RtspStreamKind::Main, RtspStreamKind::Sub] {
			handle.stream_source(kind).await.expect("a stream");
		}
		tokio::time::sleep(Duration::from_secs(1)).await;

		let end = tokio::time::Instant::now();
		handle.request_disconnect();
		tokio::time::sleep(Duration::from_millis(1)).await;
		assert_eq!(handle.state(), CameraState::Disconnected);
		assert!(handle.bc_camera().is_none(), "a late command must wait");
		session.await.unwrap();
		assert_eq!(end.elapsed().as_secs(), 2 + 1);

		// This test still holds the camera, as a snapshot in flight does.
		let late = tokio::time::timeout(Duration::from_secs(1), camera.get_linktype());
		assert!(late.await.expect("the connection is open").is_err());
	}

	#[tokio::test]
	async fn stream_source_fast_path_returns_preregistered_source() {
		use crate::stream_source::StreamSource;

		let handle = test_camera(None, |_| {});
		handle.set_driver_for_test(FakeCameraBuilder::new().build());

		let source = StreamSource::start_inert_for_test();
		handle.insert_stream_source_for_test(RtspStreamKind::Main, Arc::clone(&source));

		let got = handle
			.stream_source(RtspStreamKind::Main)
			.await
			.expect("preregistered source returned");
		assert!(Arc::ptr_eq(&got, &source));
	}

	#[tokio::test(start_paused = true)]
	async fn a_stream_without_viewers_ends_after_the_grace_of_its_camera() {
		use bairelay_neolink_core::bc::model::MSG_ID_VIDEO;
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;

		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let handle = test_camera(None, |config| config.power = Some(Battery));
		let connection = MockConnection::new().expect_msg(MSG_ID_VIDEO).reply_none();
		let camera = connection.camera(&[]).await;
		let camera = Arc::new(camera);
		*handle.bc_camera_concrete.write_recover() = Some(Arc::clone(&camera));
		handle.set_driver_for_test(camera);
		let sound = bairelay_rtsp::sdp::AudioParams {
			codec: bairelay_rtsp::codec::AudioCodec::G711Ulaw,
			sample_rate: 8_000,
			channels: 1,
			asc_hex: None,
		};
		*handle.audio_presence(RtspStreamKind::Main).write_recover() =
			AudioPresence::Present(sound.clone());

		let source = handle.stream_source(RtspStreamKind::Main).await.unwrap();
		assert_eq!(source.sdp_params().audio, Some(sound));
		let sub = handle.audio_presence(RtspStreamKind::Sub);
		assert_eq!(*sub.read_recover(), AudioPresence::Unknown);
		assert!(source.await_audio().await);
		tokio::time::sleep(Duration::from_secs(9)).await;
		assert!(source.is_alive());
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert!(!source.is_alive());
		let logs = logs.text();
		let end = logs.lines().find(|l| l.contains("no viewer for 10s"));
		assert!(
			end.unwrap().contains("camera{name=cam stream=Main}"),
			"{logs}"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_cancel_after_the_camera_accepted_the_login_logs_out() {
		use bairelay_neolink_core::bc::model::{MSG_ID_ABILITY_INFO, MSG_ID_LOGIN, MSG_ID_LOGOUT};
		use bairelay_neolink_core::bc::xml::{BcXml, Encryption};
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;

		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_xml(BcXml {
				encryption: Some(Encryption::default()),
				..Default::default()
			})
			.expect_msg(MSG_ID_LOGIN)
			.reply_xml(BcXml {
				device_info: Some(DeviceInfo::default()),
				..Default::default()
			})
			.expect_msg(MSG_ID_ABILITY_INFO)
			.reply_err(400)
			.expect_msg(MSG_ID_LOGOUT)
			.reply_ok()
			.build()
			.await;
		let script = mock.script();
		let camera = Arc::new(BcCamera::from_mock_connection(mock).await);
		let handle = test_camera(None, |_| {});
		let logged_out = std::cell::Cell::new(false);
		let connect = async || {
			let login = handle.login(&camera).await;
			logged_out.set(login.is_err());
			match login {
				Ok(info) => Ok((Arc::clone(&camera), info.device_type)),
				Err(error) => Err(ConnectFailure { error, found: true }),
			}
		};
		let stop = async {
			tokio::time::sleep(Duration::from_secs(1)).await;
			handle.cancel_token().cancel();
		};
		tokio::join!(handle.run_with(connect), stop);
		assert!(logged_out.get(), "the loop dropped the try");
		script.finished().await;
	}

	/// The camera is stopped once, and starts again for the next viewer. The viewers do not wait for
	/// its reply to the stop.
	#[tokio::test(start_paused = true)]
	async fn a_stream_without_video_ends_and_can_start_again() {
		use bairelay_neolink_core::bc::model::{MSG_ID_VIDEO, MSG_ID_VIDEO_STOP};
		use bairelay_neolink_core::bc_protocol::connection::mock::{
			MockConnection, reply_err_code,
		};
		use tokio::sync::broadcast::error::RecvError;

		for (power, bridge_gaps, start_reply, link_lost_after, ends_after) in [
			(Battery, None, Some(200), None, 60),
			(Battery, None, None, None, 60),
			(Battery, Some(false), None, None, 30),
			// A battery camera that is still waking up. The refusal is passed on after the stop.
			(Battery, None, Some(400), None, 2),
			(PowerSource::Auto, None, Some(200), None, 60),
			(Mains, None, Some(200), None, 30),
			(Mains, Some(true), Some(200), None, 60),
			(Mains, None, Some(200), Some(5), 5),
		] {
			let row = format!("{power:?}, {bridge_gaps:?}, {start_reply:?}, {link_lost_after:?}");
			let handle = test_camera(None, |config| {
				config.power = Some(power);
				config.pause.bridge_gaps = bridge_gaps;
			});
			let mut connection = MockConnection::new()
				.expect_msg(MSG_ID_VIDEO)
				.reply_with_many(move |req| {
					let reply = start_reply.map(|code| reply_err_code(req, code));
					reply.into_iter().collect()
				});
			if link_lost_after.is_none() {
				connection = connection
					.expect_msg(MSG_ID_VIDEO_STOP)
					.reply_none()
					.expect_msg(MSG_ID_VIDEO)
					.reply_none();
			}
			let mut connection = connection.build().await;
			let script = connection.script();
			let camera = Arc::new(BcCamera::from_mock_connection(connection).await);
			*handle.bc_camera_concrete.write_recover() = Some(Arc::clone(&camera));
			handle.set_driver_for_test(Arc::clone(&camera) as _);

			let source = handle.stream_source(RtspStreamKind::Main).await.unwrap();
			let mut viewer = source.subscribe();
			let started = tokio::time::Instant::now();
			if let Some(secs) = link_lost_after {
				tokio::time::sleep(Duration::from_secs(secs)).await;
				// The mock closes the connection at a request that it does not expect.
				let _ = camera.get_linktype().await;
			}
			let end = tokio::time::timeout(Duration::from_secs(100), viewer.recv()).await;
			assert_eq!(end.unwrap().unwrap_err(), RecvError::Closed, "{row}");
			assert_eq!(started.elapsed().as_secs(), ends_after, "{row}");
			handle.stream_source(RtspStreamKind::Main).await.unwrap();
			script.finished().await;
		}
	}

	/// The call fails only because the fake has no concrete `BcCamera`.
	#[tokio::test]
	async fn stream_source_replaces_a_dead_source() {
		use crate::stream_source::StreamSource;
		use tokio::sync::broadcast::error::TryRecvError;

		let handle = test_camera(None, |_| {});
		handle.set_driver_for_test(FakeCameraBuilder::new().build());
		let dead = StreamSource::start_inert_for_test();
		let mut frames = dead.subscribe();
		dead.stop();
		handle.insert_stream_source_for_test(RtspStreamKind::Main, dead);

		let err = handle
			.stream_source(RtspStreamKind::Main)
			.await
			.err()
			.expect("a dead source must not be returned");
		assert!(
			matches!(err, StreamError::Unavailable(ref msg) if msg.contains("not currently connected")),
			"got {err:?}"
		);
		assert!(!handle.has_stream_source_for_test(RtspStreamKind::Main));
		// The reader drops its sender when it exits.
		let frames = frames.try_recv();
		assert!(matches!(frames, Err(TryRecvError::Closed)), "{frames:?}");
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_covers_full_lifecycle() {
		use bairelay_neolink_core::bc::xml::{FloodlightStatusList, RfAlarmCfg};

		let mut config = minimal_camera_config("cam-sess");
		config.mqtt.enable_motion = true;
		config.mqtt.enable_battery = true;
		config.mqtt.enable_floodlight = true;
		config.mqtt.enable_pir = true;
		config.mqtt.battery_update = 60_000;
		config.mqtt.floodlight_update = 60_000;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		// The closed floodlight channel ends its listener.
		type MotionItem = std::result::Result<
			bairelay_neolink_core::bc_protocol::AlarmUpdate,
			bairelay_neolink_core::bc_protocol::Error,
		>;
		let (_motion_tx, motion_rx) = tokio::sync::mpsc::channel::<MotionItem>(1);
		let motion_data = bairelay_neolink_core::bc_protocol::MotionData::test_new(motion_rx);
		let (fl_tx, fl_rx) = tokio::sync::mpsc::channel::<FloodlightStatusList>(1);
		drop(fl_tx); // close → listener returns

		let fake = FakeCameraBuilder::new()
			.with_motion_stream(motion_data)
			.with_floodlight_stream(fl_rx)
			.with_battery_info(|| {
				Ok(bairelay_neolink_core::bc::xml::BatteryInfo {
					battery_percent: 42,
					..Default::default()
				})
			})
			.with_is_floodlight_tasks_enabled(|| Ok(false))
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			// As on an Argus: a status LED, and an IR `state` that is only a placeholder.
			.with_ledstate(|| {
				Ok(bairelay_neolink_core::bc::xml::LedState {
					state: "close".into(),
					light_state: "close".into(),
				})
			})
			.with_support(|| {
				Ok(Support {
					ptz_mode: Some("pt".to_string()),
					items: vec![SupportItem {
						chn_id: 0,
						led_ctrl: Some(0x4047),
						..Default::default()
					}],
					..Default::default()
				})
			})
			.with_ptz_preset(|| Ok(bairelay_neolink_core::bc::xml::PtzPreset::default()))
			.with_linktype(|| Err(Error::Other("link fail")))
			.build();
		let driver: Arc<dyn CameraDriver> = fake.clone();

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::with_bcmedia_dump_and_prefix(
			config,
			None,
			cancel,
			Some(mqtt),
			"cams".to_string(),
			None,
		));
		// Its Stop never arrives, so the teardown must clear it.
		handle.status_cache().set_motion(true);
		for kind in [RtspStreamKind::Main, RtspStreamKind::Sub] {
			handle.insert_stream_source_for_test(kind, StreamSource::start_inert_for_test());
		}

		run_short_session(&handle, driver).await;

		assert_eq!(handle.state(), CameraState::Disconnected);
		assert!(handle.bc_camera().is_none());
		for kind in [RtspStreamKind::Main, RtspStreamKind::Sub] {
			assert!(!handle.has_stream_source_for_test(kind), "{kind:?}");
		}

		let caps = handle.capabilities().expect("caps populated from fake");
		assert!(caps.ptz.is_present());

		let pubs = mock.published();
		let conn_on = pubs
			.iter()
			.any(|(t, p, _)| t == "cams/cam-sess/status" && p == b"connected");
		let conn_off = pubs
			.iter()
			.any(|(t, p, _)| t == "cams/cam-sess/status" && p == b"disconnected");
		assert!(
			conn_on,
			"publish_connection(true) must land; topics: {:?}",
			mock.published_topics()
		);
		assert!(conn_off, "publish_connection(false) must land at teardown");
		assert!(
			pubs.iter()
				.any(|(t, p, r)| t == "cams/cam-sess/status/motion" && p == b"off" && *r),
			"teardown must clear retained motion"
		);

		let pir_published = pubs.iter().any(|(t, _, _)| t == "cams/cam-sess/status/pir");
		assert!(
			pir_published,
			"enable_pir = true must trigger a status/pir publish"
		);

		let has = |topic: &str, payload: &[u8]| {
			pubs.iter()
				.any(|(t, p, r)| t == topic && p == payload && *r)
		};
		assert!(has("cams/cam-sess/status/led", b"off"), "status/led=off");
		assert!(
			!pubs.iter().any(|(t, _, _)| t == "cams/cam-sess/status/ir"),
			"no IR LEDs → no status/ir"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_new_state_is_cached_before_its_publish_waits_for_the_broker() {
		use crate::capabilities::Presence::Present;
		use bairelay_neolink_core::bc::xml::{
			BatteryInfo, FloodlightStatus, FloodlightStatusList, RfAlarmCfg,
		};

		let (light, light_rx) = tokio::sync::mpsc::channel(1);
		let fake: Arc<dyn CameraDriver> = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 42,
					..Default::default()
				})
			})
			.with_is_floodlight_tasks_enabled(|| Ok(true))
			.with_floodlight_stream(light_rx)
			.with_pirstate(|| {
				Ok(RfAlarmCfg {
					enable: 1,
					..Default::default()
				})
			})
			.with_ledstate(|| Ok(crate::test_values::led_state("open", "open")))
			.build();
		let mqtt = bairelay_mqtt::test_support::stalled_client();
		let handle = test_camera(Some(mqtt), |config| {
			config.power = Some(Battery);
			config.mqtt.enable_motion = false;
			config.mqtt.enable_floodlight = true;
			config.mqtt.enable_pir = true;
		});
		handle.set_capabilities_for_test(CameraCapabilities {
			status_led: Present,
			ir_leds: Present,
			..Default::default()
		});
		let _tasks = handle
			.spawn_session_tasks(&fake, &CancellationToken::new())
			.await;
		let on = FloodlightStatusList {
			version: "1.1".to_string(),
			floodlight_status_list: vec![FloodlightStatus { status: 1 }],
		};
		light.send(on).await.unwrap();

		let cache = handle.status_cache();
		tokio::time::sleep(Duration::from_secs(5)).await;
		assert_eq!(cache.battery_level(), Some(42));
		assert_eq!(cache.floodlight(), Some(true));
		assert_eq!(cache.floodlight_tasks(), Some(true));
		assert_eq!(cache.pir(), Some(true));
		assert_eq!(cache.ir(), Some(bairelay_mqtt::control::IrMode::On));
		// Its turn comes when the publish of the IR mode has given up.
		tokio::time::sleep(Duration::from_secs(6)).await;
		assert_eq!(cache.led(), Some(true));
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_battery_camera_is_polled_until_it_answers() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let polls = std::sync::atomic::AtomicU32::new(0);
		let builder = FakeCameraBuilder::new()
			.with_battery_info(move || {
				if polls.fetch_add(1, Ordering::Relaxed) < 5 {
					return Err(camera_tasks::battery_refused());
				}
				Ok(bairelay_neolink_core::bc::xml::BatteryInfo {
					battery_percent: 42,
					..Default::default()
				})
			})
			.with_ledstate(|| Ok(bairelay_neolink_core::bc::xml::LedState::default()));
		let handle = test_camera(Some(mqtt), |config| {
			config.power = Some(Battery);
			config.mqtt.enable_battery = true;
			config.mqtt.battery_update = 10;
		});
		assert!(
			handle.capabilities_or_unknown().idle_disconnect,
			"a sleeping battery camera stays available in HA"
		);

		run_short_session(&handle, short_session_camera(builder, Support::default)).await;

		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t.ends_with("status/battery_level") && p == b"42")
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_session_asks_again_until_the_camera_answers() {
		use bairelay_neolink_core::bc::xml::{
			BatteryInfo, LedState, Preset, PresetList, PtzPreset, RfAlarmCfg,
		};
		use std::sync::atomic::AtomicU32;

		const HOUR: Duration = Duration::from_secs(3600);
		struct Row {
			name: &'static str,
			battery: Option<u32>,
			/// Until then every request is refused with 400.
			ready_after: Duration,
			link_drops: bool,
			/// Requests in one hour and ten seconds: battery and floodlight, polled once an hour, then
			/// PIR, LED and presets.
			asked: [u32; 5],
			session: Option<Duration>,
		}
		let base = Row {
			name: "battery camera, asleep after its session",
			battery: Some(3),
			ready_after: Duration::ZERO,
			link_drops: false,
			asked: [1, 1, 1, 1, 1],
			session: Some(Duration::from_secs(15)),
		};
		let rows = [
			Row {
				name: "waking battery camera",
				ready_after: Duration::from_secs(8),
				asked: [2, 2, 5, 3, 3],
				..base
			},
			Row {
				name: "mains camera",
				battery: Some(0),
				asked: [0, 2, 1, 1, 1],
				session: None,
				..base
			},
			Row {
				name: "mains camera with a dropped link",
				battery: Some(0),
				link_drops: true,
				asked: [0, 1, 1, 1, 1],
				session: Some(Duration::from_secs(20)),
				..base
			},
			Row {
				name: "power unknown, never an answer",
				battery: None,
				ready_after: Duration::MAX,
				asked: [0, 4, 70, 13, 13],
				session: None,
				..base
			},
			base,
		];
		for row in rows {
			let name = row.name;
			let mut config = minimal_camera_config("cam");
			config.mqtt.enable_motion = false;
			config.mqtt.battery_update = 3_600_000;
			config.mqtt.enable_floodlight = true;
			config.mqtt.floodlight_update = 3_600_000;
			config.mqtt.enable_pir = true;
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let discovery = bairelay_mqtt::DiscoveryPublisher::new(
				mqtt.clone(),
				"bairelay".to_string(),
				"homeassistant".to_string(),
				[bairelay_mqtt::discovery::Feature::PtPreset].into(),
				"test".to_string(),
			);
			let handle = Arc::new(
				CameraHandle::new(config, CancellationToken::new(), Some(mqtt))
					.with_discovery_publisher(discovery),
			);
			// Whoever woke the camera gave up more than a grace period before it answered.
			drop(handle.wake_lock().acquire(Linger::Viewer));
			tokio::time::sleep(Duration::from_secs(60)).await;

			let started = tokio::time::Instant::now();
			let asked = Arc::new([const { AtomicU32::new(0) }; 5]);
			let answer = |request: usize| {
				let asked = Arc::clone(&asked);
				move || {
					asked[request].fetch_add(1, Ordering::Relaxed);
					if started.elapsed() < row.ready_after {
						return Err(camera_tasks::battery_refused());
					}
					Ok(())
				}
			};
			let (battery, floodlight) = (answer(0), answer(1));
			let (pir, led, presets) = (answer(2), answer(3), answer(4));
			let driver: Arc<dyn CameraDriver> = FakeCameraBuilder::new()
				.with_support(move || {
					Ok(Support {
						items: vec![SupportItem {
							battery: row.battery,
							led_ctrl: Some(1),
							..Default::default()
						}],
						ptz_mode: Some("pt".into()),
						..Default::default()
					})
				})
				.with_battery_info(move || battery().map(|()| BatteryInfo::default()))
				.with_is_floodlight_tasks_enabled(move || floodlight().map(|()| true))
				.with_pirstate(move || pir().map(|()| RfAlarmCfg::default()))
				.with_ledstate(move || {
					led().map(|()| LedState {
						light_state: "open".into(),
						..Default::default()
					})
				})
				.with_ptz_preset(move || {
					presets().map(|()| PtzPreset {
						preset_list: PresetList {
							preset: vec![Preset {
								id: 1,
								name: Some("Gate".into()),
								..Default::default()
							}],
						},
						..Default::default()
					})
				})
				.with_floodlight_stream_error(|| Error::Other("not scripted"))
				.with_linktype(move || {
					if row.link_drops {
						return Err(Error::Other("link fail"));
					}
					Ok(LinkType::default())
				})
				.build();
			let session = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move {
					handle.run_connected_session_for_test(driver, None).await;
					started.elapsed()
				}
			});
			tokio::time::sleep(HOUR + Duration::from_secs(10)).await;

			let asked = asked.each_ref().map(|n| n.load(Ordering::Relaxed));
			assert_eq!(asked, row.asked, "{name}");
			assert_eq!(session.is_finished(), row.session.is_some(), "{name}");
			if let Some(lasted) = row.session {
				assert_eq!(session.await.unwrap(), lasted, "{name}");
			}
			let answers = row.ready_after < HOUR;
			// An empty payload deletes a retained topic.
			let mut published = mock.published();
			published.retain(|(_, payload, _)| !payload.is_empty());
			for (topic, want) in [
				(
					"bairelay/cam/status/battery_level",
					handle.power() == Power::Battery,
				),
				("bairelay/cam/status/pir", answers),
				("bairelay/cam/status/led", answers),
				("homeassistant/select/bairelay_cam_preset/config", answers),
			] {
				let count = published.iter().filter(|(t, _, _)| t == topic).count();
				assert_eq!(count, usize::from(want), "{name}: {topic}");
			}
			handle.cancel_token().cancel();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_failed_support_request_is_repeated_during_the_session() {
		use bairelay_neolink_core::bc::xml::LedState;
		use std::sync::atomic::AtomicUsize;

		struct Row {
			name: &'static str,
			known: Power,
			failures: usize,
			battery: u32,
			link_drops: bool,
			led_refused: bool,
			/// After ten minutes. `asked` counts the Support requests.
			ended: bool,
			power: Power,
			asked: usize,
		}
		let base = Row {
			name: "waking battery camera",
			known: Power::Unknown,
			failures: 1,
			battery: 3,
			link_drops: false,
			led_refused: false,
			ended: true,
			power: Power::Battery,
			asked: 2,
		};
		let rows = [
			Row {
				name: "battery camera that slept before and refuses for 5 s",
				known: Power::Battery,
				failures: 2,
				asked: 3,
				..base
			},
			Row {
				name: "battery camera of unknown power that refuses for 15 s",
				failures: 4,
				asked: 5,
				..base
			},
			Row {
				name: "battery camera that slept before and never tells its LED state",
				known: Power::Battery,
				led_refused: true,
				..base
			},
			Row {
				name: "mains camera",
				battery: 0,
				ended: false,
				power: Power::Mains,
				..base
			},
			Row {
				name: "mains camera with a dropped link",
				battery: 0,
				link_drops: true,
				power: Power::Mains,
				..base
			},
			Row {
				name: "power never known",
				failures: usize::MAX,
				ended: false,
				power: Power::Unknown,
				asked: 24,
				..base
			},
			base,
		];
		for row in rows {
			let logs = crate::test_logs::capture_at(tracing::Level::INFO);
			let name = row.name;
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let handle = test_camera(Some(mqtt), |config| {
				config.mqtt.enable_motion = false;
				config.mqtt.battery_update = 3_600_000;
				config.mqtt.enable_floodlight = false;
				config.mqtt.enable_pir = false;
			});
			*handle.detected_power.lock_recover() = row.known;
			// A stream that runs from the start.
			handle.tune_streams();

			let asked = Arc::new(AtomicUsize::new(0));
			let count = Arc::clone(&asked);
			let driver: Arc<dyn CameraDriver> = FakeCameraBuilder::new()
				.with_support(move || {
					if count.fetch_add(1, Ordering::Relaxed) < row.failures {
						return Err(Error::CameraServiceUnavailable { id: 199, code: 400 });
					}
					Ok(Support {
						items: vec![SupportItem {
							battery: Some(row.battery),
							led_ctrl: Some(1),
							..Default::default()
						}],
						..Default::default()
					})
				})
				.with_ledstate(move || {
					if row.led_refused {
						return Err(Error::CameraServiceUnavailable { id: 208, code: 400 });
					}
					Ok(LedState {
						light_state: "open".into(),
						..Default::default()
					})
				})
				.with_linktype(move || {
					if row.link_drops {
						return Err(Error::Other("link fail"));
					}
					Ok(LinkType::default())
				})
				.with_battery_info(|| Ok(Default::default()))
				.build();
			let session = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move { handle.run_connected_session_for_test(driver, None).await }
			});
			tokio::time::sleep(Duration::from_secs(595)).await;
			let levels = mock.on("bairelay/cam/status/battery_level").len();
			assert_eq!(levels, usize::from(row.power == Power::Battery), "{name}");

			assert_eq!(session.is_finished(), row.ended, "{name}: session ended");
			assert_eq!(handle.power(), row.power, "{name}");
			let latency = handle.stream_tuning.borrow().stream_latency.as_millis();
			let mains = row.power == Power::Mains;
			assert_eq!(latency, if mains { 200 } else { 1_500 }, "{name}");
			assert_eq!(asked.load(Ordering::Relaxed), row.asked, "{name}: requests");
			let answered = row.power != Power::Unknown;
			assert_eq!(handle.capabilities().is_some(), answered, "{name}");
			let shown = format!(
				"power={} support_battery={}",
				row.power.as_str(),
				row.battery
			);
			assert_eq!(logs.text().contains(&shown), answered, "{name}");
			let advice = "does not name its power source";
			assert!(
				!logs.text().contains(advice),
				"{name}: only an answer says so"
			);
			assert_eq!(
				mock.published_topics()
					.iter()
					.any(|t| t == "bairelay/cam/status/led"),
				answered && !row.led_refused,
				"{name}: status/led"
			);
			session.abort();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn the_first_detection_of_mains_moves_a_session_to_tcp_if_the_address_answers() {
		use crate::config::DiscoveryMethod;
		use SessionPath::{Local, Relay, Tcp};
		use std::sync::atomic::AtomicUsize;

		#[derive(Clone, Copy, PartialEq)]
		enum Address {
			Answers,
			Refuses,
			/// Refuses for so many seconds, then answers
			AnswersAfter(u64),
			/// For longer than a UDP session lives without an answer from the camera
			Silent,
			/// The check panics.
			NotAsked,
			Unset,
		}
		use Address::*;

		#[derive(Clone, Copy, Debug, PartialEq)]
		enum End {
			BeforeConnected,
			/// After so many seconds
			Later(u64),
			LinkDrops,
			Stays,
		}

		struct Row {
			name: &'static str,
			known: Power,
			configured: Option<PowerSource>,
			discovery: DiscoveryMethod,
			address: Address,
			/// The first requests that get a 400
			refused: usize,
			/// From and to which second somebody watches
			watched: [u64; 2],
			battery: Option<u32>,
			path: SessionPath,
			end: End,
		}
		let base = Row {
			name: "mains over the relay",
			known: Power::Unknown,
			configured: None,
			discovery: DiscoveryMethod::Relay,
			address: Answers,
			refused: 0,
			watched: [0, 60],
			battery: Some(0),
			path: Relay,
			end: End::BeforeConnected,
		};
		let stays = Row {
			address: NotAsked,
			end: End::Stays,
			..base
		};
		let rows = [
			Row {
				name: "local UDP session",
				path: Local,
				..base
			},
			Row {
				name: "cloud camera",
				discovery: DiscoveryMethod::Cloud,
				..base
			},
			Row {
				name: "address refuses",
				address: Refuses,
				..stays
			},
			Row {
				name: "address refuses, cloud camera",
				discovery: DiscoveryMethod::Cloud,
				address: Refuses,
				..stays
			},
			Row {
				name: "address is silent",
				address: Silent,
				..stays
			},
			Row {
				name: "address answers late",
				address: AnswersAfter(900),
				end: End::Later(1_203),
				..base
			},
			Row {
				name: "address answers late, somebody watches",
				address: AnswersAfter(900),
				watched: [500, 1_500],
				end: End::Later(1_501),
				..base
			},
			Row {
				name: "400 at first, address answers late",
				refused: 1,
				address: AnswersAfter(900),
				watched: [0, 0],
				end: End::Later(1_208),
				..base
			},
			Row {
				name: "address refuses, the link drops",
				address: Refuses,
				end: End::LinkDrops,
				..base
			},
			Row {
				name: "400 at first, nobody watches",
				refused: 1,
				watched: [0, 0],
				end: End::Later(7),
				..base
			},
			Row {
				name: "400 at first, somebody comes during the check",
				refused: 1,
				watched: [6, 100],
				end: End::Later(102),
				..base
			},
			Row {
				name: "400 at first, somebody watches",
				refused: 1,
				end: End::Later(62),
				..base
			},
			Row {
				name: "400 at first, address refuses",
				refused: 1,
				watched: [0, 0],
				address: Refuses,
				..stays
			},
			Row {
				name: "over TCP",
				path: Tcp,
				..stays
			},
			Row {
				name: "no address",
				address: Unset,
				..stays
			},
			Row {
				name: "mains by the config",
				configured: Some(Mains),
				..stays
			},
			Row {
				name: "mains since an earlier session",
				known: Power::Mains,
				..stays
			},
			Row {
				name: "mains, but battery in an earlier session",
				known: Power::Battery,
				..stays
			},
			Row {
				name: "battery",
				battery: Some(3),
				..stays
			},
			Row {
				name: "battery, 400 at first",
				refused: 1,
				battery: Some(3),
				..stays
			},
			Row {
				name: "power not told",
				battery: None,
				..stays
			},
			base,
		];
		for row in rows {
			let name = row.name;
			let handle = test_camera(None, |config| {
				config.power = row.configured;
				config.idle_disconnect = Some(false);
				config.discovery = row.discovery;
				config.uid = Some("9527000TESTCAM00".into());
				config.address = (row.address != Unset).then(|| "192.0.2.7".into());
			});
			*handle.detected_power.lock_recover() = row.known;

			let (asked, probes) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
			let checks = Arc::new(AtomicUsize::new(0));
			let began = tokio::time::Instant::now();
			let mut fake = FakeCameraBuilder::new()
				.with_session_path(row.path)
				.with_support(move || {
					if asked.fetch_add(1, Ordering::Relaxed) < row.refused {
						return Err(Error::CameraServiceUnavailable { id: 199, code: 400 });
					}
					Ok(Support {
						items: vec![SupportItem {
							battery: row.battery,
							..Default::default()
						}],
						..Default::default()
					})
				})
				.with_linktype({
					let probes = Arc::clone(&probes);
					move || {
						let earlier = probes.fetch_add(1, Ordering::Relaxed);
						if row.end == End::LinkDrops && earlier == 150 {
							return Err(Error::DroppedConnection);
						}
						Ok(Default::default())
					}
				});
			let check = Duration::from_secs(match row.address {
				Answers => 2,
				AnswersAfter(_) => 1,
				Silent => 12,
				_ => 0,
			});
			if !matches!(row.address, NotAsked | Unset) {
				let checks = Arc::clone(&checks);
				fake = fake.with_check_tcp(check, move |options| {
					checks.fetch_add(1, Ordering::Relaxed);
					assert_eq!(options.addrs, ["192.0.2.7".parse::<IpAddr>().unwrap()]);
					assert_eq!(options.uid, None, "{name}: could answer on another way");
					match row.address {
						Answers => Ok(()),
						AnswersAfter(secs) if began.elapsed().as_secs() >= secs => Ok(()),
						_ => Err(Error::CameraNotFound("192.0.2.7:9000: why".into())),
					}
				});
			}
			let driver: Arc<dyn CameraDriver> = fake.build();
			let start = || {
				let (handle, driver) = (Arc::clone(&handle), Arc::clone(&driver));
				tokio::spawn(async move { handle.run_connected_session(driver, None, None).await })
			};

			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			let wake_lock = handle.wake_lock().clone();
			let viewer = tokio::spawn(async move {
				let [comes, leaves] = row.watched.map(|at| began + Duration::from_secs(at));
				tokio::time::sleep_until(comes).await;
				let _held = wake_lock.acquire(Linger::Viewer);
				tokio::time::sleep_until(leaves).await;
			});
			let mut session = start();
			let mut state = handle.state.subscribe();
			let early = tokio::select! {
				_ = state.wait_for(CameraState::is_connected) => None,
				end = &mut session => Some(end.unwrap()),
			};
			let end = if let Some(end) = early {
				assert_eq!(end, SessionEnd::Moved, "{name}");
				End::BeforeConnected
			} else {
				let probed = probes.load(Ordering::Relaxed);
				assert!(
					probed >= began.elapsed().as_secs() as usize / 5,
					"{name}: {probed}"
				);
				let ended = tokio::time::timeout(Duration::from_secs(2_000), &mut session).await;
				match ended.map(Result::unwrap) {
					Err(_) => End::Stays,
					Ok(SessionEnd::Requested) => End::Later(began.elapsed().as_secs()),
					Ok(SessionEnd::Lost) => End::LinkDrops,
					Ok(SessionEnd::Moved) => panic!("{name}: moved while connected"),
				}
			};
			assert_eq!(end, row.end, "{name}");
			let warned = logs
				.text()
				.matches("does not answer at its address")
				.count();
			let fails = matches!(row.address, Refuses | Silent | AnswersAfter(_));
			assert_eq!(warned, usize::from(fails), "{name}: {}", logs.text());
			drop(logs);

			let checked = checks.load(Ordering::Relaxed);
			assert!(checked <= 4, "{name}: asked {checked} times");

			if end != End::Stays {
				session = start();
				tokio::time::sleep(Duration::from_secs(1_300)).await;
				assert!(handle.state().is_connected(), "{name}: ended again");
				assert_eq!(
					checks.load(Ordering::Relaxed),
					checked,
					"{name}: asked again"
				);
			}
			session.abort();
			viewer.abort();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_detects_power_and_keeps_it() {
		let logs = crate::test_logs::capture_at(tracing::Level::INFO);
		let handle = test_camera(None, |_| {});
		assert_eq!(handle.power(), Power::Unknown);
		assert_eq!(
			handle.capabilities_or_unknown().battery,
			crate::capabilities::Presence::Unknown,
			"a battery entity of an earlier run stays, a new one does not come"
		);

		let support = move || Support {
			items: vec![SupportItem {
				battery: Some(0),
				..Default::default()
			}],
			..Default::default()
		};
		let mains = short_session_camera(FakeCameraBuilder::new(), support);
		handle.run_connected_session_for_test(mains, None).await;
		assert_eq!(handle.power(), Power::Mains);
		assert!(!handle.idle_disconnect());
		assert_eq!(
			handle.capabilities_or_unknown().battery,
			Presence::Absent,
			"mains retracts the battery entity"
		);
		let text = logs.text();
		assert!(
			text.contains("Connected camera=cam power=mains power_from=detected support_battery=0"),
			"{text}"
		);

		let failing = FakeCameraBuilder::new()
			.with_support(|| Err(Error::Other("support refused")))
			.with_linktype(|| Err(Error::Other("link fail")))
			.build();
		handle.run_connected_session_for_test(failing, None).await;
		assert_eq!(handle.power(), Power::Mains, "a failed probe keeps mains");
		assert!(
			logs.text()
				.contains("power=mains power_from=detected power_reason=Support request failed"),
			"{}",
			logs.text()
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_doubtful_power_source_is_logged_once() {
		for (power, battery, connected, warning) in [
			(
				Some(Mains),
				Some(3),
				"power=mains power_from=configured support_battery=3",
				Some("the camera reports a battery"),
			),
			(
				Some(Battery),
				Some(0),
				"power=battery power_from=configured support_battery=0",
				Some("the camera reports mains power"),
			),
			(
				Some(Battery),
				Some(3),
				"power=battery power_from=configured support_battery=3",
				None,
			),
			(
				Some(Battery),
				None,
				"power=battery power_from=configured power_reason=",
				None,
			),
			(
				None,
				None,
				"power=unknown power_from=detected power_reason=",
				Some("does not name its power source"),
			),
		] {
			let logs = crate::test_logs::capture_at(tracing::Level::INFO);
			let handle = test_camera(None, |config| config.power = power);
			for _session in 0..2 {
				let camera = FakeCameraBuilder::new()
					.with_support(move || {
						Ok(Support {
							items: vec![SupportItem {
								battery,
								..Default::default()
							}],
							..Default::default()
						})
					})
					.with_linktype(|| Err(Error::DroppedConnection))
					.build();
				handle.run_connected_session_for_test(camera, None).await;
			}
			let text = logs.text();
			assert_eq!(text.matches(connected).count(), 2, "{text}");
			let warnings = text.lines().filter(|line| line.contains("WARN"));
			let warnings: Vec<_> = warnings
				.filter(|line| !line.contains("Keepalive"))
				.collect();
			assert_eq!(warnings.len(), usize::from(warning.is_some()), "{text}");
			assert!(warning.is_none_or(|w| warnings[0].contains(w)), "{text}");
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_detects_ai_and_doorbell_presence() {
		use crate::capabilities::Presence;

		let run = |ai_type: u32, doorbell_version: u32| async move {
			let support = move || Support {
				items: vec![SupportItem {
					chn_id: 0,
					ai_type: Some(ai_type),
					doorbell_version: Some(doorbell_version),
					..Default::default()
				}],
				..Default::default()
			};
			let fake = short_session_camera(FakeCameraBuilder::new(), support);
			let handle = test_camera(None, |_| {});
			handle
				.status_cache()
				.set_ai_objects([AiObject::Person].into_iter().collect());
			run_short_session(&handle, fake).await;
			handle
		};

		let handle = run(1, 1).await;
		let caps = handle.capabilities().expect("caps populated");
		assert_eq!(
			(caps.ai, caps.doorbell),
			(Presence::Present, Presence::Present)
		);
		assert!(handle.status_cache().ai_objects().is_some());

		let handle = run(0, 0).await;
		let caps = handle.capabilities().expect("caps populated");
		assert_eq!(
			(caps.ai, caps.doorbell),
			(Presence::Absent, Presence::Absent)
		);
		assert_eq!(handle.status_cache().ai_objects(), None);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_clears_ai_cache_under_publish_lock() {
		let probed = Arc::new(AtomicBool::new(false));
		let fake = FakeCameraBuilder::new()
			.with_support({
				let probed = Arc::clone(&probed);
				move || {
					probed.store(true, Ordering::SeqCst);
					Ok(Support {
						items: vec![SupportItem {
							chn_id: 0,
							ai_type: Some(0),
							..Default::default()
						}],
						..Default::default()
					})
				}
			})
			.with_linktype(|| Err(Error::Other("link fail")))
			.build();
		let handle = test_camera(None, |_| {});
		let cache = handle.status_cache();
		cache.set_ai_objects([AiObject::Person].into_iter().collect());
		let guard = cache.lock_ai_publish().await;
		let session = tokio::spawn({
			let handle = Arc::clone(&handle);
			async move { handle.run_connected_session_for_test(fake, None).await }
		});
		tokio::time::timeout(Duration::from_secs(1), async {
			while !probed.load(Ordering::SeqCst) {
				tokio::time::sleep(Duration::from_millis(1)).await;
			}
		})
		.await
		.expect("precondition: session probes support");
		tokio::time::sleep(Duration::from_millis(100)).await;
		assert!(
			handle.capabilities().is_none(),
			"caps wait on the AI publish lock"
		);
		assert!(
			cache.ai_objects().is_some(),
			"AI cache clear waits on the AI publish lock"
		);

		drop(guard);
		tokio::time::timeout(Duration::from_secs(30), session)
			.await
			.expect("session must exit")
			.unwrap();
		assert_eq!(
			handle.capabilities().map(|c| c.ai),
			Some(crate::capabilities::Presence::Absent)
		);
		assert_eq!(cache.ai_objects(), None, "Absent AI clears the cache");
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_threads_device_type_to_doorbell_presence() {
		use crate::capabilities::Presence;

		let run = |device_type: Option<&'static str>| async move {
			let support = move || Support {
				items: vec![SupportItem::default()],
				..Default::default()
			};
			let fake = short_session_camera(FakeCameraBuilder::new(), support);
			let handle = test_camera(None, |_| {});
			tokio::time::timeout(
				Duration::from_secs(30),
				handle.run_connected_session_for_test(fake, device_type),
			)
			.await
			.expect("session must exit");
			handle.capabilities().expect("caps populated").doorbell
		};

		assert_eq!(run(Some("Video Doorbell")).await, Presence::Present);
		assert_eq!(run(None).await, Presence::Absent);
	}

	#[tokio::test(start_paused = true)]
	async fn an_idle_session_ends_after_the_grace_period_without_a_wake_lock() {
		for (lock_held, ends) in [(false, true), (true, false)] {
			let fake = FakeCameraBuilder::new()
				.with_support(|| Ok(Support::default()))
				.with_linktype(|| Ok(LinkType::default()))
				.build();
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let handle = test_camera(Some(mqtt), |config| {
				config.idle_disconnect = Some(true);
				config.idle_disconnect_timeout_secs = Some(1.0);
				config.mqtt.enable_motion = false;
			});
			handle.status_cache().set_floodlight(true);
			let _lock = lock_held.then(|| handle.wake_lock().acquire(Linger::Viewer));
			let logs = crate::test_logs::capture_at(tracing::Level::INFO);
			let session = tokio::time::timeout(
				Duration::from_secs(120),
				handle.run_connected_session_for_test(fake, None),
			);
			assert_eq!(session.await.is_ok(), ends, "wake lock held: {lock_held}");
			let logs = logs.text();
			assert_eq!(logs.contains(r#"reason="not in use""#), ends, "{logs}");
			let light = mock.on("bairelay/cam/status/floodlight");
			let off = (br#"{"state":"off"}"#.to_vec(), true);
			assert_eq!(light, vec![off; ends.into()], "wake lock held: {lock_held}");
		}
	}

	const EVENT_HOLD: Duration = Duration::from_secs(30);

	/// Returns at once: what needs the camera holds it from a task.
	fn need_camera(what: &str, handle: &Arc<CameraHandle>, mqtt: &SharedMqttClient) {
		use crate::mqtt_dispatch::{Request, dispatch_control};
		use crate::wake_events::{push_edge, spawn_wake_hold};
		use bairelay_mqtt::control::ControlCommand;

		let handle = Arc::clone(handle);
		let cancel = handle.cancel_token().clone();
		let camera = handle.name().to_string();
		let cameras = HashMap::from([(camera.clone(), Arc::clone(&handle))]);
		let command = match what {
			"battery query" => ControlCommand::QueryBattery,
			"LED command" => ControlCommand::Led { state: true },
			"wakeup command" => ControlCommand::Wakeup { minutes: 1 },
			"PIR push" => {
				push_edge(handle, Some(mqtt), "p", EVENT_HOLD, &cancel);
				return;
			}
			"doorbell press" => return spawn_wake_hold(handle, EVENT_HOLD, &cancel),
			"viewer" => {
				use bairelay_rtsp::provider::StreamProvider as _;
				let provider = crate::camera_provider::CameraProvider::new(Arc::new(cameras));
				tokio::spawn(async move {
					let _ = provider
						.subscribe(
							&camera,
							RtspStreamKind::Main,
							None,
							std::net::Ipv4Addr::LOCALHOST.into(),
						)
						.await;
				});
				return;
			}
			other => panic!("{other}"),
		};
		let request = Request {
			camera,
			topic: "p/command".to_string(),
			cmd: command,
			arrived: tokio::time::Instant::now(),
		};
		let mqtt = mqtt.clone();
		tokio::spawn(async move { dispatch_control(request, &cameras, &mqtt, "p").await });
	}

	/// In seconds from the use to the end of the session, 2 of them for the connect.
	#[tokio::test(start_paused = true)]
	async fn each_use_keeps_a_battery_camera_awake_for_its_own_time() {
		use bairelay_neolink_core::bc::xml::BatteryInfo;

		for (name, awake) in [
			("battery query", 17),
			("LED command", 17),
			("PIR push", 35),
			("doorbell press", 35),
			("viewer for 60 s", 105),
		] {
			let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
			let handle = test_camera(Some(mqtt.clone()), |config| {
				config.power = Some(Battery);
				config.mqtt.enable_motion = false;
			});
			let used = tokio::time::Instant::now();
			if name == "viewer for 60 s" {
				let guard = handle.wake_lock().acquire(Linger::Viewer);
				tokio::spawn(async move {
					tokio::time::sleep(Duration::from_secs(60)).await;
					drop(guard);
				});
			} else {
				need_camera(name, &handle, &mqtt);
			}
			handle.wake_lock().wait_for_acquire().await;
			tokio::time::sleep(Duration::from_secs(2)).await;
			let fake = FakeCameraBuilder::new()
				.with_support(|| Ok(Support::default()))
				.with_battery_info(|| Ok(BatteryInfo::default()))
				.with_linktype(|| Ok(LinkType::default()))
				.build();
			handle.run_connected_session_for_test(fake, None).await;
			assert_eq!(used.elapsed().as_secs(), awake, "{name}");
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn disconnect_preempts_a_stalled_session_setup() {
		let driver: Arc<dyn CameraDriver> = FakeCameraBuilder::new()
			.with_support_lasting(Duration::MAX)
			.with_linktype(|| Ok(LinkType::default()))
			.build();
		let handle = test_camera(None, |_| {});

		let started = tokio::time::Instant::now();
		let requester = {
			let handle = Arc::clone(&handle);
			tokio::spawn(async move {
				tokio::time::sleep(Duration::from_secs(1)).await;
				handle.request_disconnect();
			})
		};
		tokio::time::timeout(
			Duration::from_secs(60),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("a stalled setup request held the session");
		requester.await.unwrap();

		assert_eq!(started.elapsed(), Duration::from_secs(1));
		assert_eq!(handle.state(), CameraState::Disconnected);
	}

	/// The login can have used 12 of the 14 s that a UDP session lives without an answer.
	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_session_is_probed_from_its_start() {
		struct Row {
			name: &'static str,
			battery: Option<u32>,
			/// Seconds without an answer to `<Support>`
			silent: u64,
			/// From this second on the probes fail with this error.
			fails: Option<(u64, fn() -> Error)>,
			/// Seconds of the probes in half a minute
			probed: &'static [u64],
			ended: Option<u64>,
		}
		const REFUSED: fn() -> Error = || Error::CameraServiceUnavailable { id: 93, code: 400 };
		let rows = [
			Row {
				name: "battery asleep, its UDP session ends",
				battery: Some(3),
				silent: 4,
				fails: Some((4, || Error::DroppedConnection)),
				probed: &[0, 5],
				ended: Some(5),
			},
			Row {
				name: "battery waking",
				battery: Some(3),
				silent: 0,
				fails: Some((0, REFUSED)),
				probed: &[0, 5, 10],
				ended: Some(15),
			},
			Row {
				name: "mains connected",
				battery: Some(0),
				silent: 0,
				fails: None,
				probed: &[0, 5, 10, 15, 20, 25],
				ended: None,
			},
			Row {
				name: "mains with a dropped link",
				battery: Some(0),
				silent: 10,
				fails: Some((0, || Error::Other("no answer"))),
				probed: &[0, 5, 10, 15, 20],
				ended: Some(20),
			},
			Row {
				name: "power unknown, silent",
				battery: None,
				silent: 10,
				fails: None,
				probed: &[0, 5, 10, 15, 20, 25],
				ended: None,
			},
		];
		for row in rows {
			let name = row.name;
			let handle = test_camera(None, |_| {});
			let started = tokio::time::Instant::now();
			let probed = Arc::new(Mutex::new(Vec::new()));
			let driver: Arc<dyn CameraDriver> = FakeCameraBuilder::new()
				.with_support_lasting(Duration::from_secs(row.silent))
				.with_support(move || match row.silent {
					0 => Ok(Support {
						items: vec![SupportItem {
							battery: row.battery,
							..Default::default()
						}],
						..Default::default()
					}),
					_ => Err(Error::Other("no answer")),
				})
				.with_linktype({
					let probed = Arc::clone(&probed);
					move || {
						let now = started.elapsed().as_secs();
						probed.lock_recover().push(now);
						match row.fails {
							Some((from, error)) if now >= from => Err(error()),
							_ => Ok(LinkType::default()),
						}
					}
				})
				.build();
			let session = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move {
					handle.run_connected_session_for_test(driver, None).await;
					started.elapsed().as_secs()
				}
			});
			tokio::time::sleep(Duration::from_secs(29)).await;
			assert_eq!(*probed.lock_recover(), row.probed, "{name}");
			assert_eq!(session.is_finished(), row.ended.is_some(), "{name}");
			if let Some(ended) = row.ended {
				assert_eq!(session.await.unwrap(), ended, "{name}");
			}
			handle.cancel_token().cancel();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_records_the_last_direct_camera_ip() {
		let handle = test_camera(None, |_| {});
		assert_eq!(handle.camera_ip(), None);

		let first: IpAddr = "192.0.2.10".parse().unwrap();
		let second: IpAddr = "192.0.2.11".parse().unwrap();
		for (ip, want) in [
			(Some(first), Some(first)),
			(None, Some(first)),
			(Some(second), Some(second)),
		] {
			let mut builder = FakeCameraBuilder::new();
			if let Some(ip) = ip {
				builder = builder.with_camera_ip(ip);
			}
			run_short_session(&handle, short_session_camera(builder, Support::default)).await;
			assert_eq!(handle.camera_ip(), want, "after a session with {ip:?}");
		}
	}

	fn webhook_handle(opt_in: bool, bind: &str) -> Arc<CameraHandle> {
		webhook_handle_at(opt_in, bind, "cam1.example.com:9000")
	}

	fn webhook_handle_at(opt_in: bool, bind: &str, address: &str) -> Arc<CameraHandle> {
		let mut config = minimal_camera_config("cam1");
		config.webhook = opt_in;
		config.address = Some(address.into());
		let block = crate::config::WebhookConfig {
			enable: true,
			webhook_addr: Some(bind.parse().unwrap()),
			..Default::default()
		};
		let target = WebhookTarget::from_config(&block, IpAddr::from([0; 4])).unwrap();
		Arc::new(
			CameraHandle::new(config, CancellationToken::new(), None).with_webhook_target(target),
		)
	}

	fn counted_ha_cfg(
		cfg: Option<bairelay_neolink_core::bc::xml::HaCfg>,
	) -> (
		Arc<std::sync::atomic::AtomicUsize>,
		impl Fn() -> Result<Option<bairelay_neolink_core::bc::xml::HaCfg>, bairelay_neolink_core::Error>
		+ Send
		+ Sync
		+ 'static,
	) {
		let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let counter = Arc::clone(&reads);
		(reads, move || {
			counter.fetch_add(1, Ordering::SeqCst);
			Ok(cfg.clone())
		})
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_arms_an_opted_in_webhook() {
		use bairelay_neolink_core::bc::xml::HaCfg;

		let handle = webhook_handle(true, "192.0.2.5");
		let url = format!(
			"http://192.0.2.5:{}/hook/{}",
			crate::config::DEFAULT_WEBHOOK_PORT,
			handle.webhook_token().unwrap()
		);
		let want = HaCfg {
			enable: 1,
			url,
			verify_cert: 0,
		};
		let back = want.clone();
		let reads = std::sync::atomic::AtomicUsize::new(0);
		let builder = FakeCameraBuilder::new().with_ha_cfg(move || {
			match reads.fetch_add(1, Ordering::SeqCst) {
				0 => Ok(Some(HaCfg::default())),
				_ => Ok(Some(back.clone())),
			}
		});
		let fake = short_session_camera(builder, Support::default);
		run_short_session(&handle, fake.clone()).await;
		assert_eq!(*fake.calls().set_ha_cfg.lock().unwrap(), vec![want]);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_webhook_is_armed_later_when_the_camera_does_not_answer_at_once() {
		use bairelay_neolink_core::bc::xml::HaCfg;
		use std::sync::atomic::AtomicUsize;

		const HOUR: Duration = Duration::from_secs(3600);
		type Answer = fn(usize, u64) -> Result<Option<HaCfg>, Error>;
		let lost: Answer = |_, _| Err(Error::Other("no answer"));
		struct Row {
			name: &'static str,
			battery: Option<u32>,
			/// By the number of the read and the second; `None` is the address that was written.
			answer: Answer,
			link_drops: bool,
			reads: usize,
			writes: usize,
			session_secs: Option<u64>,
			warnings: usize,
		}
		let rows = [
			Row {
				name: "battery camera, asleep after its session",
				battery: Some(3),
				answer: lost,
				link_drops: false,
				reads: 3,
				writes: 0,
				session_secs: Some(15),
				warnings: 1,
			},
			Row {
				name: "waking battery camera",
				battery: Some(3),
				answer: |read, secs| match (read, secs) {
					(_, ..8) => Err(Error::CameraServiceUnavailable { id: 806, code: 400 }),
					(4, _) => Ok(Some(HaCfg::default())),
					_ => Ok(None),
				},
				link_drops: false,
				reads: 6,
				writes: 1,
				session_secs: Some(15),
				warnings: 0,
			},
			Row {
				name: "mains camera that loses one request",
				battery: Some(0),
				answer: |read, _| match read {
					0 => Err(Error::Other("no answer")),
					1 => Ok(Some(HaCfg::default())),
					_ => Ok(None),
				},
				link_drops: false,
				reads: 3,
				writes: 1,
				session_secs: None,
				warnings: 1,
			},
			Row {
				name: "mains camera that never answers",
				battery: Some(0),
				answer: lost,
				link_drops: false,
				reads: 13,
				writes: 0,
				session_secs: None,
				warnings: 1,
			},
			Row {
				name: "mains camera with a dropped link",
				battery: Some(0),
				answer: lost,
				link_drops: true,
				reads: 3,
				writes: 0,
				session_secs: Some(15),
				warnings: 1,
			},
			Row {
				name: "power unknown, the answer to the write is lost",
				battery: None,
				answer: |read, _| match read {
					0 => Ok(Some(HaCfg::default())),
					1 => Err(Error::Other("no answer")),
					_ => Ok(None),
				},
				link_drops: false,
				reads: 3,
				writes: 1,
				session_secs: None,
				warnings: 1,
			},
		];
		for row in rows {
			let name = row.name;
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			let handle = webhook_handle(true, "192.0.2.5");
			let written = HaCfg {
				enable: 1,
				url: format!(
					"http://192.0.2.5:{}/hook/{}",
					crate::config::DEFAULT_WEBHOOK_PORT,
					handle.webhook_token().unwrap()
				),
				verify_cert: 0,
			};
			let started = tokio::time::Instant::now();
			let reads = Arc::new(AtomicUsize::new(0));
			let count = Arc::clone(&reads);
			let fake = FakeCameraBuilder::new()
				.with_support(move || {
					Ok(Support {
						items: vec![SupportItem {
							battery: row.battery,
							..Default::default()
						}],
						..Default::default()
					})
				})
				.with_linktype(move || {
					if row.link_drops && started.elapsed().as_secs() > 12 {
						return Err(Error::DroppedConnection);
					}
					Ok(LinkType::default())
				})
				.with_ha_cfg(move || {
					let read = count.fetch_add(1, Ordering::SeqCst);
					let answer = (row.answer)(read, started.elapsed().as_secs())?;
					Ok(answer.or_else(|| Some(written.clone())))
				})
				.build();
			let session = tokio::spawn({
				let (handle, driver) = (Arc::clone(&handle), Arc::clone(&fake));
				async move {
					handle.run_connected_session_for_test(driver, None).await;
					started.elapsed().as_secs()
				}
			});
			tokio::time::sleep(HOUR).await;

			assert_eq!(reads.load(Ordering::SeqCst), row.reads, "{name}: reads");
			let writes = fake.calls().set_ha_cfg.lock().unwrap().len();
			assert_eq!(writes, row.writes, "{name}: writes");
			assert_eq!(session.is_finished(), row.session_secs.is_some(), "{name}");
			if let Some(secs) = row.session_secs {
				assert_eq!(session.await.unwrap(), secs, "{name}: session");
			}
			let warnings = logs.text().matches("Webhook not armed").count();
			assert_eq!(warnings, row.warnings, "{name}: {}", logs.text());
			handle.cancel_token().cancel();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_arms_a_literal_ip_camera_on_a_wildcard_bind() {
		use bairelay_neolink_core::bc::xml::HaCfg;

		let handle = webhook_handle_at(true, "0.0.0.0", "127.0.0.1:9000");
		assert_eq!(handle.camera_ip(), None);
		let url = format!(
			"http://127.0.0.1:{}/hook/{}",
			crate::config::DEFAULT_WEBHOOK_PORT,
			handle.webhook_token().unwrap()
		);
		let (_, read) = counted_ha_cfg(Some(HaCfg::default()));
		let builder = FakeCameraBuilder::new().with_ha_cfg(read);
		let fake = short_session_camera(builder, Support::default);
		run_short_session(&handle, fake.clone()).await;
		let written = fake.calls().set_ha_cfg.lock().unwrap().clone();
		assert_eq!(written.len(), 1, "{written:?}");
		assert_eq!(written[0].url, url);
	}

	#[test]
	fn held_press_window_is_the_webhook_hold_for_opted_in_cameras() {
		let hold =
			Duration::from_secs_f64(crate::config::WebhookConfig::default().motion_wake_hold_secs);
		assert_eq!(
			webhook_handle(true, "192.0.2.5").held_press_window(),
			Some(hold)
		);
		assert_eq!(webhook_handle(false, "192.0.2.5").held_press_window(), None);
		let plain = test_camera(None, |_| {});
		assert_eq!(plain.held_press_window(), None);
	}

	#[test]
	fn configured_ip_is_the_literal_address_only() {
		let ip_of = |address: Option<&str>| {
			let camera = test_camera(None, |config| config.address = address.map(str::to_string));
			camera.configured_ip()
		};
		assert_eq!(
			ip_of(Some("192.0.2.10:9000")),
			Some(IpAddr::from([192, 0, 2, 10]))
		);
		assert_eq!(
			ip_of(Some("192.0.2.10")),
			Some(IpAddr::from([192, 0, 2, 10]))
		);
		assert_eq!(
			ip_of(Some("[2001:db8::10]:9000")),
			"2001:db8::10".parse().ok()
		);
		assert_eq!(ip_of(Some("cam1.example.com:9000")), None);
		assert_eq!(ip_of(None), None);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_never_touches_a_camera_without_webhook() {
		let handle = webhook_handle(false, "192.0.2.5");
		let (reads, read) = counted_ha_cfg(Some(Default::default()));
		let builder = FakeCameraBuilder::new().with_ha_cfg(read);
		let fake = short_session_camera(builder, Support::default);
		run_short_session(&handle, fake.clone()).await;
		assert_eq!(reads.load(Ordering::SeqCst), 0);
		assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
	}

	/// The skip warns on the first session only; later ones log at debug.
	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_skips_arming_without_a_reachable_host() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let handle = webhook_handle(true, "0.0.0.0");
		let (reads, read) = counted_ha_cfg(Some(Default::default()));
		let read = Arc::new(read);
		for _ in 0..3 {
			let read = Arc::clone(&read);
			let builder = FakeCameraBuilder::new().with_ha_cfg(move || read());
			let fake = short_session_camera(builder, Support::default);
			run_short_session(&handle, fake.clone()).await;
			assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
		}
		assert_eq!(reads.load(Ordering::SeqCst), 0);
		let out = logs.text();
		let skips: Vec<&str> = out
			.lines()
			.filter(|l| l.contains("Webhook not armed"))
			.collect();
		assert_eq!(skips.len(), 3, "{out}");
		assert!(
			skips[0].contains("WARN") && skips[0].contains("cam1"),
			"{out}"
		);
		assert!(skips[0].contains("webhook_advertise"), "{out}");
		assert!(skips[1..].iter().all(|l| l.contains("DEBUG")), "{out}");
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn missing_ha_cfg_logs_once_across_sessions() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let handle = webhook_handle(true, "192.0.2.5");
		let (reads, read) = counted_ha_cfg(None);
		let read = Arc::new(read);
		for _ in 0..3 {
			let read = Arc::clone(&read);
			let builder = FakeCameraBuilder::new().with_ha_cfg(move || read());
			let fake = short_session_camera(builder, Support::default);
			run_short_session(&handle, fake.clone()).await;
			assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
		}
		assert_eq!(reads.load(Ordering::SeqCst), 3);
		let out = logs.text();
		assert_eq!(out.matches("lacks HaCfg").count(), 1, "{out}");
	}

	#[tokio::test]
	async fn republish_cached_status_emits_each_set_field_as_retained() {
		use crate::status_cache::SentPreview;
		use bairelay_mqtt::control::IrMode;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cam = test_camera(Some(mqtt), |_| {});
		let cache = cam.status_cache();
		cache.set_battery_level(73);
		cache.set_motion(true);
		cache.set_floodlight(false);
		cache.set_floodlight_tasks(true);
		cache.set_pir(false);
		cache.set_ir(IrMode::Auto);
		cache.set_led(true);
		cache.set_ptz_preset("Home");
		cache.set_ai_objects([AiObject::Vehicle].into_iter().collect());
		*cache.lock_preview().await = Some(SentPreview {
			jpeg: "camera".into(),
			state: PreviewState::Sleeping,
			payload: "captioned".into(),
		});

		cam.republish_cached_status().await.unwrap();

		let mut published = mock.published();
		published.sort();
		let want = [
			("status", "disconnected"),
			("status/ai/animal", "off"),
			("status/ai/face", "off"),
			("status/ai/package", "off"),
			("status/ai/person", "off"),
			("status/ai/vehicle", "on"),
			("status/battery_level", "73"),
			("status/floodlight", r#"{"state":"off"}"#),
			("status/floodlight_tasks", "on"),
			("status/ir", "auto"),
			("status/led", "on"),
			("status/motion", "on"),
			("status/pir", "off"),
			("status/preview", "Y2FwdGlvbmVk"),
			("status/ptz/preset", "Home"),
		]
		.map(|(topic, payload)| {
			let topic = format!("bairelay/cam/{topic}");
			(topic, payload.as_bytes().to_vec(), true)
		});
		assert_eq!(published, want);
	}

	/// A cached `on` is replayed all the same: it proves that the camera has the object.
	#[tokio::test]
	async fn republish_cached_status_skips_retracted_ai_off() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cam = test_camera(Some(mqtt), |_| {});
		cam.set_capabilities_for_test(CameraCapabilities {
			ai: Presence::Present,
			doorbell: Presence::Absent,
			..Default::default()
		});
		cam.status_cache()
			.set_ai_objects([AiObject::Package].into_iter().collect());

		cam.republish_cached_status()
			.await
			.expect("republish must succeed");

		let ai: Vec<(String, Vec<u8>)> = mock
			.published()
			.into_iter()
			.filter(|(t, _, _)| t.starts_with("bairelay/cam/status/ai/"))
			.map(|(t, p, _)| (t, p))
			.collect();
		let row = |object: &str, payload: &[u8]| {
			(format!("bairelay/cam/status/ai/{object}"), payload.to_vec())
		};
		assert_eq!(
			ai,
			vec![
				row("person", b"off"),
				row("vehicle", b"off"),
				row("animal", b"off"),
				row("package", b"on"),
			]
		);
	}

	#[tokio::test(start_paused = true)]
	async fn republish_cached_status_reads_ai_cache_under_publish_lock() {
		use bairelay_neolink_core::bc_protocol::AiObjects;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cam = test_camera(Some(mqtt), |_| {});
		let cache = cam.status_cache();
		cache.set_ai_objects([AiObject::Vehicle].into_iter().collect());

		let guard = cache.lock_ai_publish().await;
		let replay = tokio::spawn({
			let cam = Arc::clone(&cam);
			async move { cam.republish_cached_status().await }
		});
		tokio::time::sleep(Duration::from_millis(1)).await;
		assert!(!replay.is_finished(), "replay waits on the AI lock");
		cache.set_ai_objects(AiObjects::default());
		drop(guard);
		tokio::time::timeout(Duration::from_secs(1), replay)
			.await
			.expect("replay must finish once the lock is free")
			.unwrap()
			.expect("republish must succeed");

		let ai: Vec<(String, Vec<u8>)> = mock
			.published()
			.into_iter()
			.filter(|(t, _, _)| t.starts_with("bairelay/cam/status/ai/"))
			.map(|(t, p, _)| (t, p))
			.collect();
		assert_eq!(ai.len(), 5, "{ai:?}");
		assert!(
			ai.iter().all(|(_, p)| p == b"off"),
			"stale on replayed: {ai:?}"
		);
	}

	#[tokio::test]
	async fn republish_cached_status_sends_only_the_connection_when_cache_empty() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cam = test_camera(Some(mqtt), |_| {});

		cam.republish_cached_status()
			.await
			.expect("empty-cache republish must succeed");

		let connection = (
			"bairelay/cam/status".to_string(),
			b"disconnected".to_vec(),
			true,
		);
		assert_eq!(mock.published(), [connection]);
	}
}
