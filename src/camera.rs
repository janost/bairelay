use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use bairelay_neolink_core::bc_protocol::{BcCamera, CameraDriver};
use bairelay_rtsp::buffer::LastFrameBuffer;
use bairelay_rtsp::provider::StreamError;
use bairelay_rtsp::url::StreamKind as RtspStreamKind;

use crate::audio_presence::AudioPresence;
use crate::bcmedia_dump::BcMediaDumpConfig;
use crate::camera_tasks;
use crate::capabilities::CameraCapabilities;
use crate::config::{CameraConfig, Power};
use crate::grace_period::GracePeriod;
use crate::preview_state::PreviewState;
use crate::status_cache::StatusCache;
use crate::stream_source::{
	MutexPoisonRecover as _, RwLockPoisonRecover as _, SourceTuning, StallBudget, StallGuard,
	StreamSource,
};
use crate::wake_lock::WakeLockCounter;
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

	pub fn is_connecting(&self) -> bool {
		matches!(self, CameraState::Connecting)
	}

	pub fn is_connected(&self) -> bool {
		matches!(self, CameraState::Connected)
	}
}

/// `last_own_write` tells the aggregator's own downgrade from a `Connecting` that the connect loop
/// wrote: only the first goes back to `Live` when the bridging ends.
fn aggregate_preview_state(
	current: PreviewState,
	any_bridging: bool,
	last_own_write: Option<PreviewState>,
) -> PreviewState {
	match (current, any_bridging, last_own_write) {
		(PreviewState::Sleeping, _, _) => PreviewState::Sleeping,
		(PreviewState::Live, true, _) => PreviewState::Connecting,
		(PreviewState::Live, false, _) => PreviewState::Live,
		(PreviewState::Connecting, false, Some(PreviewState::Connecting)) => PreviewState::Live,
		(PreviewState::Connecting, _, _) => PreviewState::Connecting,
	}
}

/// `Sleeping` only if the next iteration parks, so that a reconnect does not flash SLEEPING.
fn post_keepalive_preview_state(idle_disconnect: bool, wake_lock_idle: bool) -> PreviewState {
	if idle_disconnect && wake_lock_idle {
		PreviewState::Sleeping
	} else {
		PreviewState::Connecting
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
			E::DroppedConnection
			| E::ConnectionShutdown
			| E::TimeoutDisconnected
			| E::TokioBcSendError
			| E::CameraTerminate
			| E::RelayTerminate,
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
}

pub struct CameraHandle {
	config: CameraConfig,
	cancel: CancellationToken,
	wake_lock: WakeLockCounter,
	state: Arc<RwLock<CameraState>>,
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
	/// One for all streams of the camera. It outlives the sources.
	last_frame_main: Arc<LastFrameBuffer>,
	bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	audio_presence: Arc<RwLock<AudioPresence>>,
	/// `None` until a `<Support>` reply has arrived.
	capabilities: std::sync::RwLock<Option<CameraCapabilities>>,
	/// `(id, name)`. A failed query keeps the last list.
	preset_cache: std::sync::RwLock<Vec<(u8, String)>>,
	/// `None` without `[mqtt.discovery]`.
	discovery_publisher: Option<bairelay_mqtt::DiscoveryPublisher>,
	preview_state_tx: Arc<watch::Sender<PreviewState>>,
	preview_state_rx: watch::Receiver<PreviewState>,
	/// Last published MQTT status values, sent again on every ConnAck.
	status_cache: Arc<StatusCache>,
	/// The camera has refused `battery_info` too often. Kept until restart, so that a wake does not
	/// probe again.
	battery_unsupported: Arc<AtomicBool>,
	/// Kept across sessions. Read it through [`Self::power`], where the config wins.
	detected_power: Mutex<Power>,
	stall_budget: Arc<StallBudget>,
	/// `control/ir` and `control/led` both rewrite the camera's whole `<LedState>`.
	led_write_lock: tokio::sync::Mutex<()>,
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
	/// `stream_prune_grace_secs`: the least that the idle disconnect may wait. Zero sets no limit.
	prune_grace: Duration,
}

impl CameraHandle {
	pub fn new(
		config: CameraConfig,
		parent_cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
	) -> Self {
		Self::with_bcmedia_dump(config, parent_cancel, mqtt_client, None)
	}

	pub fn with_bcmedia_dump(
		config: CameraConfig,
		parent_cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	) -> Self {
		Self::with_bcmedia_dump_and_prefix(
			config,
			parent_cancel,
			mqtt_client,
			"bairelay".to_string(),
			bcmedia_dump,
		)
	}

	pub fn with_bcmedia_dump_and_prefix(
		config: CameraConfig,
		parent_cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
		topic_prefix: String,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	) -> Self {
		let (preview_state_tx, preview_state_rx) = watch::channel(PreviewState::Sleeping);
		let preview_state_tx = Arc::new(preview_state_tx);
		let webhook_token = config
			.webhook
			.then(bairelay_neolink_core::ha_webhook::random_hex_token);
		Self {
			config,
			cancel: parent_cancel.child_token(),
			wake_lock: WakeLockCounter::new(),
			state: Arc::new(RwLock::new(CameraState::Disconnected)),
			bc_camera: std::sync::RwLock::new(None),
			bc_camera_concrete: std::sync::RwLock::new(None),
			mqtt_client,
			topic_prefix,
			session_cancel: Mutex::new(None),
			stream_sources: std::sync::RwLock::new(HashMap::new()),
			stream_source_create_lock: tokio::sync::Mutex::new(()),
			last_frame_main: Arc::new(LastFrameBuffer::new()),
			bcmedia_dump,
			audio_presence: Arc::new(RwLock::new(AudioPresence::Unknown)),
			capabilities: std::sync::RwLock::new(None),
			preset_cache: std::sync::RwLock::new(Vec::new()),
			discovery_publisher: None,
			preview_state_tx,
			preview_state_rx,
			status_cache: Arc::new(StatusCache::default()),
			battery_unsupported: Arc::new(AtomicBool::new(false)),
			detected_power: Mutex::new(Power::Unknown),
			stall_budget: Arc::new(StallBudget::default()),
			led_write_lock: tokio::sync::Mutex::new(()),
			talk_lock: tokio::sync::Mutex::new(()),
			push_seq: AtomicU64::new(0),
			camera_ip: std::sync::RwLock::new(None),
			webhook_token,
			webhook_target: None,
			webhook_memo: camera_tasks::ArmMemo::default(),
			prune_grace: Duration::ZERO,
		}
	}

	#[must_use]
	pub fn with_webhook_target(mut self, target: WebhookTarget) -> Self {
		self.webhook_target = Some(target);
		self
	}

	#[must_use]
	pub fn with_prune_grace(mut self, prune_grace: Duration) -> Self {
		self.prune_grace = prune_grace;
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

	pub fn last_frame_main(&self) -> Arc<LastFrameBuffer> {
		Arc::clone(&self.last_frame_main)
	}

	pub fn audio_presence(&self) -> Arc<RwLock<AudioPresence>> {
		Arc::clone(&self.audio_presence)
	}

	pub fn capabilities(&self) -> Option<CameraCapabilities> {
		*self.capabilities.read_recover()
	}

	pub fn preset_cache(&self) -> Vec<(u8, String)> {
		self.preset_cache.read_recover().clone()
	}

	#[doc(hidden)]
	pub fn set_preset_cache_for_test(&self, presets: Vec<(u8, String)>) {
		*self.preset_cache.write_recover() = presets;
	}

	pub fn replace_preset_cache(&self, presets: Vec<(u8, String)>) {
		*self.preset_cache.write_recover() = presets;
	}

	/// Ignores case: some firmwares change it between reboots.
	pub fn preset_id_for_name(&self, name: &str) -> Option<u8> {
		let cache = self.preset_cache.read_recover();
		cache
			.iter()
			.find(|(_, n)| n.eq_ignore_ascii_case(name))
			.map(|(id, _)| *id)
	}

	pub fn preset_name_for_id(&self, preset_id: u8) -> Option<String> {
		let cache = self.preset_cache.read_recover();
		cache
			.iter()
			.find(|(id, _)| *id == preset_id)
			.map(|(_, n)| n.clone())
	}

	pub fn preview_state_rx(&self) -> watch::Receiver<PreviewState> {
		self.preview_state_rx.clone()
	}

	pub(crate) fn set_preview_state(&self, s: PreviewState) {
		let _ = self.preview_state_tx.send(s);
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
			.publish(
				&self.config.name,
				self.config.address.as_deref(),
				self.config.uid.as_deref(),
				self.discovery_view(caps),
				&flags,
				&presets,
			)
			.await
	}

	#[doc(hidden)]
	pub fn set_capabilities_for_test(&self, caps: CameraCapabilities) {
		*self.capabilities.write_recover() = Some(caps);
	}

	pub fn led_write_lock(&self) -> &tokio::sync::Mutex<()> {
		&self.led_write_lock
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

	pub fn battery_unsupported(&self) -> bool {
		self.battery_unsupported.load(Ordering::Acquire)
	}

	/// The `power` setting, else what detection has found.
	pub fn power(&self) -> Power {
		self.config
			.effective_power(*self.detected_power.lock_recover())
	}

	pub fn idle_disconnect(&self) -> bool {
		self.config.effective_idle_disconnect(self.power())
	}

	/// On mains it drops the cached battery level, so that a broker reconnect cannot publish it again
	/// after discovery has dropped the entity.
	fn record_power(&self, evidence: crate::power::Evidence) {
		{
			let mut detected = self.detected_power.lock_recover();
			*detected = evidence.fold(*detected);
		}
		if self.power() == Power::Mains {
			self.status_cache.clear_battery_level();
		}
	}

	fn discovery_view(
		&self,
		caps: CameraCapabilities,
	) -> bairelay_mqtt::discovery::CameraCapabilitiesView {
		let mut view: bairelay_mqtt::discovery::CameraCapabilitiesView = caps.into();
		view.battery = match self.power() {
			Power::Battery => crate::capabilities::Presence::Present,
			Power::Mains => crate::capabilities::Presence::Absent,
			Power::Unknown => crate::capabilities::Presence::Unknown,
		};
		view.idle_disconnect = self.idle_disconnect();
		view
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
		if let Some(motion) = self.status_cache.motion() {
			publisher.publish_motion(motion).await?;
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
		let _ai_serial = self.status_cache.lock_ai_publish().await;
		let caps = self.capabilities().unwrap_or_default().into();
		if let Some(objects) = self.status_cache.ai_objects() {
			let replay = camera_tasks::ai_object_publishes(caps, None, objects, Default::default());
			for (object, detected) in replay {
				publisher.publish_ai_object(object, detected).await?;
			}
		}
		Ok(())
	}

	/// Waits for running [`Self::publish_discovery`] calls; later ones do nothing. One seal covers
	/// all cameras.
	pub async fn seal_discovery(&self) {
		if let Some(publisher) = self.discovery_publisher.as_ref() {
			publisher.seal().await;
		}
	}

	pub async fn unpublish_discovery(&self) -> Result<(), bairelay_mqtt::MqttError> {
		let Some(publisher) = self.discovery_publisher.as_ref() else {
			return Ok(());
		};
		let Some(caps) = self.capabilities() else {
			return Ok(());
		};
		let flags = bairelay_mqtt::CameraEnableFlags::from(&self.config.mqtt);
		let presets = self.preset_cache();
		publisher
			.unpublish(
				&self.config.name,
				self.config.address.as_deref(),
				self.config.uid.as_deref(),
				self.discovery_view(caps),
				&flags,
				&presets,
			)
			.await
	}

	pub fn state(&self) -> CameraState {
		*self.state.read_recover()
	}

	pub fn wake_lock(&self) -> &WakeLockCounter {
		&self.wake_lock
	}

	pub fn is_cancelled(&self) -> bool {
		self.cancel.is_cancelled()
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
		*self.state.write_recover() = new;
	}

	/// Starts the stream on the first call. Waits for `Connected` before that.
	pub async fn stream_source(
		&self,
		kind: RtspStreamKind,
	) -> Result<Arc<StreamSource>, StreamError> {
		// Poll for Connected state. Scope guards tightly so no RwLock
		// guard is held across `.await` (clippy::await_holding_lock).
		const POLL_INTERVAL: Duration = Duration::from_millis(100);
		let max_wait = self.power().timeouts().wait_connected;
		let deadline = tokio::time::Instant::now() + max_wait;
		loop {
			if self.cancel.is_cancelled() {
				return Err(StreamError::Unavailable(
					"camera task shutting down".to_string(),
				));
			}
			if self.state() == CameraState::Connected {
				break;
			}
			if tokio::time::Instant::now() >= deadline {
				return Err(StreamError::Unavailable(format!(
					"camera '{}' did not reach Connected state within {}s",
					self.config.name,
					max_wait.as_secs()
				)));
			}
			tokio::time::sleep(POLL_INTERVAL).await;
		}

		if let Some(source) = self.live_stream_source(kind) {
			return Ok(source);
		}

		// One `start_video` per stream: a second caller waits here and finds the first's source.
		let _create_guard = self.stream_source_create_lock.lock().await;

		if let Some(source) = self.live_stream_source(kind) {
			return Ok(source);
		}

		// Wait for the dead reader: its `stop_video` must not overlap the new `start_video`.
		let dead = self.stream_sources.write_recover().remove(&kind);
		if let Some(dead) = dead {
			tracing::info!(camera = %self.config.name, stream = ?kind, "Replacing a stream source whose reader exited");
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

		// Without replays a silent camera would leave clients hanging, hence the stall restart.
		let power = self.power();
		let bridge_gaps = self.config.effective_bridge_gaps(power);
		let tuning = SourceTuning {
			gap_threshold: if bridge_gaps {
				Duration::from_secs_f64(self.config.pause.gap_threshold_secs)
			} else {
				Duration::MAX
			},
			stream_latency: Duration::from_millis(
				self.config.effective_stream_latency_ms(power).into(),
			),
			start_video_timeout: power.timeouts().start_video,
			stall: (!bridge_gaps).then(|| StallGuard {
				timeout: crate::stream_source::MEDIA_STALL_TIMEOUT,
				budget: Arc::clone(&self.stall_budget),
			}),
		};
		let source = StreamSource::start(
			camera,
			self.config.name.clone(),
			kind,
			Arc::clone(&self.last_frame_main),
			self.bcmedia_dump.clone(),
			self.audio_presence(),
			tuning,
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

	/// Also drops sources whose reader has exited. Holds the create lock until the pruned readers
	/// are gone, so that a new `start_video` cannot overlap their `stop_video`.
	pub(crate) async fn prune_idle_stream_sources_at(&self, now: Instant, grace: Duration) {
		let _create_guard = self.stream_source_create_lock.lock().await;
		let mut pruned = Vec::new();
		self.stream_sources.write_recover().retain(|&kind, source| {
			let expired = !source.is_alive() || {
				let mut marker = source.last_idle_since.lock_recover();
				if source.subscribers() > 0 {
					*marker = None;
					false
				} else {
					let since = *marker.get_or_insert(now);
					now.saturating_duration_since(since) >= grace
				}
			};
			if expired {
				pruned.push((kind, Arc::clone(source)));
			}
			!expired
		});
		for (kind, source) in pruned {
			self.await_stream_source_stop(kind, &source).await;
		}
	}

	pub(crate) fn any_stream_source_bridging(&self) -> bool {
		let guard = self.stream_sources.read_recover();
		guard
			.values()
			.any(|s| s.gap_state() == crate::stream_source::GapState::Bridging)
	}

	/// Waits for the readers: a detached one keeps its `Arc<BcCamera>` and races the next session.
	async fn stop_all_stream_sources(&self) {
		// Keeps a SETUP that is past its state check from inserting a source after the drain.
		let _create_guard = self.stream_source_create_lock.lock().await;
		let drained: Vec<(RtspStreamKind, Arc<StreamSource>)> =
			self.stream_sources.write_recover().drain().collect();
		for (kind, source) in drained {
			self.await_stream_source_stop(kind, &source).await;
		}
	}

	/// The string is the device type from the login reply.
	async fn try_connect(&self) -> anyhow::Result<(Arc<BcCamera>, Option<String>)> {
		let opts = crate::bc_opts::build_bc_opts_resolved(&self.config, self.power()).await?;
		let max_enc = crate::bc_opts::max_encryption(&self.config);
		let camera = BcCamera::new(&opts).await?;
		let device_info = camera.login_with_maxenc(max_enc).await?;

		Ok((Arc::new(camera), device_info.device_type))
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
					tracing::info!(camera = %self.config.name, "Session cancelled (shutdown, grace period or watchdog)");
					return SessionEnd::Requested;
				}
				raw = async {
					interval.tick().await;
					tokio::time::timeout(Self::KEEPALIVE_PROBE_TIMEOUT, camera.keepalive_probe()).await
				} => raw,
			};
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
					"Keepalive probe failed",
				);
			}
			if outcome == KeepaliveTickOutcome::Dead {
				tracing::warn!(camera = %self.config.name, "Keepalive: connection lost, disconnecting");
				return SessionEnd::Lost;
			}
			if should_break {
				tracing::warn!(
					camera = %self.config.name,
					"Keepalive failed {} times, disconnecting",
					Self::KEEPALIVE_MAX_FAILURES,
				);
				return SessionEnd::Lost;
			}
		}
	}

	/// Above the ~80 s that discovery needs for its 5 retries with backoff: it only ends a real hang.
	const CONNECT_TIMEOUT: Duration = Duration::from_secs(100);
	/// As neolink. Well below the idle time after which a battery camera sleeps.
	pub(crate) const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);
	/// Must stay below the interval. An Argus usually answers `get_linktype` within 200 ms.
	pub(crate) const KEEPALIVE_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
	const LOGOUT_TIMEOUT: Duration = Duration::from_secs(5);
	/// More than the reader's own `STOP_VIDEO_TIMEOUT` of 5 s.
	const STREAM_SOURCE_STOP_TIMEOUT: Duration = Duration::from_secs(7);
	const SETUP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
	const SUPPORT_RETRY: Duration = Duration::from_secs(30);
	pub(crate) const KEEPALIVE_MAX_FAILURES: u32 = 5;

	/// `concrete` is `None` in tests: no streams and no logout. `device_type` comes from the login
	/// and helps to detect a doorbell.
	async fn run_connected_session(
		self: &Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		concrete: Option<Arc<BcCamera>>,
		device_type: Option<&str>,
	) -> SessionEnd {
		// Before `Connected`, so that the watchdog always finds a session to cancel.
		let session = self.begin_session();
		// First: the power source decides the defaults of the streams that start once `Connected`.
		let support = self.fetch_support(&*driver, &session).await;
		if let Some(Err(e)) = &support {
			tracing::warn!(
				camera = %self.config.name,
				error = %e,
				"Support request failed, asking again every {} s; power = \"battery\" or power = \"mains\" avoids the wait for the power source",
				Self::SUPPORT_RETRY.as_secs(),
			);
		}
		let evidence = match &support {
			Some(support) => Some(
				crate::power::detect(&*driver, support.as_ref().ok(), self.config.channel_id).await,
			),
			None => None,
		};
		if let Some(evidence) = evidence {
			self.record_power(evidence);
		}
		// Before `Connected`: a waiting SETUP reads `bc_camera_concrete` at once.
		*self.bc_camera.write_recover() = Some(Arc::clone(&driver));
		*self.bc_camera_concrete.write_recover() = concrete.clone();
		if let Some(ip) = driver.camera_ip() {
			*self.camera_ip.write_recover() = Some(ip);
		}
		self.set_state(CameraState::Connected);
		self.set_preview_state(PreviewState::Live);
		self.log_connected(
			evidence,
			device_type,
			concrete.as_ref().and_then(|c| c.session_path()),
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
			self.probe_capabilities(&*driver, support, device_type, &session)
				.await;
		}

		let mut tasks = self.spawn_session_tasks(&driver, &session).await;
		if let Some(Err(_)) = support {
			tasks.spawn(Arc::clone(self).repeat_support(
				Arc::clone(&driver),
				device_type.map(str::to_string),
				session.clone(),
			));
		}

		let end = self.keepalive_loop(&*driver, &session).await;

		// Before the teardown, which can take seconds: the watchdog and new SETUPs look at this.
		*self.session_cancel.lock_recover() = None;
		self.set_state(CameraState::Disconnected);

		self.set_preview_state(post_keepalive_preview_state(
			self.idle_disconnect(),
			self.wake_lock.is_idle(),
		));

		session.cancel();
		self.teardown_session_tasks(tasks, concrete).await;
		end
	}

	fn log_connected(
		&self,
		evidence: Option<crate::power::Evidence>,
		device_type: Option<&str>,
		path: Option<bairelay_neolink_core::bc_protocol::SessionPath>,
		camera_ip: Option<IpAddr>,
	) {
		use crate::config::PowerSource;
		use crate::power::Evidence;
		let configured = !matches!(self.config.power, None | Some(PowerSource::Auto));
		let (support_battery, power_reason) = match evidence {
			_ if configured => (None, None),
			Some(Evidence::SupportBattery(n)) => (Some(n), None),
			Some(e) => (None, Some(e)),
			None => (None, None),
		};
		tracing::info!(
			camera = %self.config.name,
			power = %self.power().as_str(),
			power_from = %if configured { "configured" } else { "detected" },
			support_battery,
			power_reason = power_reason.map(tracing::field::display),
			device_type = device_type.map(tracing::field::display),
			path = path
				.map(bairelay_neolink_core::bc_protocol::SessionPath::as_str)
				.map(tracing::field::display),
			camera_ip = camera_ip.map(tracing::field::display),
			"Connected"
		);
	}

	/// `None`: the session ended first.
	async fn fetch_support(
		&self,
		driver: &dyn CameraDriver,
		session: &CancellationToken,
	) -> Option<anyhow::Result<bairelay_neolink_core::bc::xml::Support>> {
		let reply =
			camera_tasks::cancellable(session, Self::SETUP_REQUEST_TIMEOUT, driver.get_support())
				.await?;
		Some(match reply {
			Ok(support) => support.map_err(Into::into),
			Err(_) => Err(anyhow::anyhow!("no answer in time")),
		})
	}

	/// For a session that started without a `<Support>` reply: catches up on what depends on it.
	async fn repeat_support(
		self: Arc<Self>,
		driver: Arc<dyn CameraDriver>,
		device_type: Option<String>,
		session: CancellationToken,
	) {
		let support = loop {
			if !crate::run_support::sleep_or_cancel(Self::SUPPORT_RETRY, &session).await {
				return;
			}
			match self.fetch_support(&*driver, &session).await {
				None => return,
				Some(Ok(support)) => break support,
				Some(Err(e)) => {
					tracing::debug!(camera = %self.config.name, error = %e, "Support request failed again");
				}
			}
		};
		let watched = self.idle_disconnect();
		self.record_power(
			crate::power::detect(&*driver, Some(&support), self.config.channel_id).await,
		);
		self.probe_capabilities(&*driver, &support, device_type.as_deref(), &session)
			.await;
		Arc::clone(&self).publish_led_state(driver).await;
		if !watched && self.idle_disconnect() {
			self.watch_grace_period(session).await;
		}
	}

	async fn probe_capabilities(
		&self,
		driver: &dyn CameraDriver,
		support: &bairelay_neolink_core::bc::xml::Support,
		device_type: Option<&str>,
		session: &CancellationToken,
	) {
		let caps = crate::capabilities::camera_capabilities(
			driver,
			support,
			self.config.channel_id,
			device_type,
		)
		.await;
		let has_ptz = caps.has_ptz;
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

		// Cameras without PTZ answer this with invalid XML.
		if has_ptz {
			match camera_tasks::cancellable(
				session,
				Self::SETUP_REQUEST_TIMEOUT,
				driver.get_ptz_preset(),
			)
			.await
			{
				None => return,
				Some(Err(_)) => {
					tracing::debug!(camera = %self.config.name, "get_ptz_preset timed out; leaving preset cache empty");
				}
				Some(Ok(Ok(p))) => {
					let presets: Vec<(u8, String)> = p
						.preset_list
						.preset
						.into_iter()
						.filter_map(|preset| preset.name.map(|n| (preset.id, n)))
						.collect();
					*self.preset_cache.write_recover() = presets;
				}
				Some(Ok(Err(e))) => {
					tracing::debug!(
						camera = %self.config.name,
						error = %e,
						"get_ptz_preset failed; leaving preset cache empty"
					);
				}
			}
		}

		if let Err(e) = self.publish_discovery().await {
			tracing::warn!(
				camera = %self.config.name,
				error = %e,
				"Failed to publish HA discovery payloads post-connect; will retry on next ConnAck"
			);
		}
	}

	async fn spawn_session_tasks(
		self: &Arc<Self>,
		driver: &Arc<dyn CameraDriver>,
		session_cancel: &CancellationToken,
	) -> tokio::task::JoinSet<()> {
		let mut tasks = tokio::task::JoinSet::new();

		{
			let handle = Arc::clone(self);
			let cancel = session_cancel.clone();
			tasks.spawn(async move {
				aggregate_preview_state_loop(handle, cancel).await;
			});
		}

		// Spawned: its round trips must not hold up the tasks below.
		if self.webhook_token.is_some() && self.webhook_target.is_some() {
			tasks.spawn(Arc::clone(self).arm_webhook(Arc::clone(driver), session_cancel.clone()));
		}

		if let Some(ref mqtt) = self.mqtt_client {
			let caps = self.capabilities().unwrap_or_default();
			if self.config.mqtt.enable_motion {
				tasks.spawn(camera_tasks::motion_listener(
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
				));
			}
			// The verdict holds until restart, unless the camera is known to run on battery.
			let known_battery = self.power() == Power::Battery;
			if self.config.mqtt.enable_battery
				&& (known_battery || !self.battery_unsupported())
				&& self.power() != Power::Mains
			{
				tasks.spawn(camera_tasks::battery_poller(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.config.mqtt.battery_update,
					session_cancel.clone(),
					self.status_cache(),
					(!known_battery).then(|| Arc::clone(&self.battery_unsupported)),
				));
			}
			if self.config.mqtt.enable_floodlight {
				tasks.spawn(camera_tasks::floodlight_poller(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.config.mqtt.floodlight_update,
					session_cancel.clone(),
					self.status_cache(),
				));
				tasks.spawn(camera_tasks::floodlight_listener(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					session_cancel.clone(),
					self.status_cache(),
				));
			}
			if self.config.mqtt.enable_pir {
				tasks.spawn(camera_tasks::publish_pir_state(
					self.config.name.clone(),
					Arc::clone(driver),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.status_cache(),
					session_cancel.clone(),
				));
			}
			// Spawned, so that a silent camera does not hold up the grace-period task.
			tasks.spawn(Arc::clone(self).publish_led_state(Arc::clone(driver)));
		}

		if self.idle_disconnect() {
			tasks.spawn(Arc::clone(self).watch_grace_period(session_cancel.clone()));
		}

		tasks
	}

	async fn publish_led_state(self: Arc<Self>, driver: Arc<dyn CameraDriver>) {
		let Some(ref mqtt) = self.mqtt_client else {
			return;
		};
		let caps = self.capabilities().unwrap_or_default();
		// Confirmed hardware only: otherwise the reply can hold placeholder values.
		if caps.status_led.is_present() || caps.ir_leds.is_present() {
			camera_tasks::publish_led_state(
				self.config.name.clone(),
				driver,
				mqtt.clone(),
				self.topic_prefix.clone(),
				self.status_cache(),
				caps,
			)
			.await;
		}
	}

	async fn watch_grace_period(self: Arc<Self>, session: CancellationToken) {
		let grace = crate::config::resolve_idle_disconnect_timeout(&self.config, self.prune_grace);
		let gp = GracePeriod::new(self.wake_lock.clone(), grace);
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
		let url = match target.url(self.camera_ip().or(self.configured_ip()), token) {
			Ok(url) => url,
			Err(reason) => {
				self.webhook_memo.report_no_host(&self.config.name, reason);
				return;
			}
		};
		camera_tasks::arm_webhook(
			&*driver,
			&self.config.name,
			&url,
			&self.webhook_memo,
			&cancel,
		)
		.await;
	}

	/// Expects a cancelled session token and a state other than `Connected`.
	async fn teardown_session_tasks(
		self: &Arc<Self>,
		mut tasks: tokio::task::JoinSet<()>,
		concrete: Option<Arc<BcCamera>>,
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

		// The motion listener is gone, so a pending Stop never arrives.
		if let Some(ref mqtt) = self.mqtt_client
			&& self.config.mqtt.enable_motion
		{
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			let caps = self.capabilities().unwrap_or_default().into();
			camera_tasks::clear_alarm_state(&publisher, &self.status_cache, caps).await;
		}

		// While the camera is still there: the readers send `stop_video`.
		self.stop_all_stream_sources().await;

		if let Some(ref cam) = concrete {
			match tokio::time::timeout(Self::LOGOUT_TIMEOUT, cam.logout()).await {
				Ok(Ok(())) => tracing::debug!(camera = %self.config.name, "Logged out"),
				Ok(Err(e)) => {
					tracing::debug!(camera = %self.config.name, error = %e, "Logout failed")
				}
				Err(_) => tracing::debug!(camera = %self.config.name, "Logout timed out, dropping"),
			}
		}

		*self.bc_camera.write_recover() = None;
		*self.bc_camera_concrete.write_recover() = None;

		drop(concrete);

		tracing::info!(camera = %self.config.name, "Disconnected");

		if let Some(ref mqtt) = self.mqtt_client {
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			if let Err(e) = publisher.publish_connection(false).await {
				tracing::warn!(camera = %self.config.name, error = %e, "Failed to publish disconnected status");
			}
		}
	}

	pub async fn run(self: &Arc<Self>) {
		if let Some(ref mqtt) = self.mqtt_client {
			let publisher =
				bairelay_mqtt::StatusPublisher::new(mqtt, &self.topic_prefix, &self.config.name);
			let _ = publisher.publish_connection(false).await;
			let _ = publisher.publish_motion_unknown().await;
		}

		// For the camera's lifetime, not the session's: the caption must change while it sleeps.
		let preview_task = if let Some(ref mqtt) = self.mqtt_client {
			if self.config.mqtt.enable_preview {
				Some(tokio::spawn(camera_tasks::preview_poller(
					self.config.name.clone(),
					Arc::clone(self),
					Arc::clone(&self.last_frame_main),
					mqtt.clone(),
					self.topic_prefix.clone(),
					self.config.mqtt.preview_update,
					self.preview_state_rx(),
					self.config.pause.preview_overlay,
					self.cancel.clone(),
				)))
			} else {
				None
			}
		} else {
			None
		};

		let mut policy = ReconnectPolicy::new();

		loop {
			if self.cancel.is_cancelled() {
				break;
			}

			// Before the first detection an unset `idle_disconnect` is off, so a battery camera
			// connects once at startup and parks from then on.
			if self.idle_disconnect() && self.wake_lock.is_idle() {
				self.set_preview_state(PreviewState::Sleeping);
				tracing::info!(camera = %self.config.name, "Idle disconnect enabled, waiting for wake lock...");
				tokio::select! {
					_ = self.cancel.cancelled() => break,
					_ = self.wake_lock.wait_for_acquire() => {
						tracing::info!(camera = %self.config.name, "Wake lock acquired, connecting...");
					}
				}
			}

			self.set_state(CameraState::Connecting);
			self.set_preview_state(PreviewState::Connecting);
			tracing::info!(camera = %self.config.name, "Connecting...");

			let connect_result = tokio::select! {
				_ = self.cancel.cancelled() => break,
				result = tokio::time::timeout(Self::CONNECT_TIMEOUT, self.try_connect()) => {
					match result {
						Ok(r) => r,
						Err(_) => {
							tracing::warn!(camera = %self.config.name, "Connection timed out ({}s)", Self::CONNECT_TIMEOUT.as_secs());
							Err(anyhow::anyhow!("Connection timed out"))
						}
					}
				}
			};
			let delay = match connect_result {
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
					policy.after_session(end, started.elapsed())
				}
				Err(e) => {
					self.set_state(CameraState::Disconnected);
					let login_failure = is_login_failure(&e);
					let delay = policy.after_connect_error(login_failure);
					if login_failure {
						tracing::error!(
							camera = %self.config.name,
							error = %format!("{:#}", e),
							retry_in_secs = delay.as_secs(),
							"Authentication failed, check credentials; retrying after a long backoff"
						);
					} else {
						tracing::warn!(camera = %self.config.name, error = %e, "Connection failed");
					}
					delay
				}
			};

			if !crate::run_support::sleep_or_cancel(delay, &self.cancel).await {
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
}

/// Also ends with the session: otherwise the teardown would wait its full 2 s for this timer.
async fn grace_period_watch(gp: GracePeriod, session_cancel: CancellationToken, camera: String) {
	tokio::select! {
		_ = gp.run() => {
			tracing::info!(camera = %camera, "Grace period expired, disconnecting");
			session_cancel.cancel();
		}
		_ = session_cancel.cancelled() => {}
	}
}

async fn aggregate_preview_state_loop(
	handle: Arc<CameraHandle>,
	session_cancel: CancellationToken,
) {
	let mut ticker = tokio::time::interval(Duration::from_millis(200));
	ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	ticker.tick().await;
	let mut last_write: Option<PreviewState> = None;
	loop {
		tokio::select! {
			_ = session_cancel.cancelled() => break,
			_ = ticker.tick() => {
				let current = *handle.preview_state_rx.borrow();
				let any_bridging = handle.any_stream_source_bridging();
				let next = aggregate_preview_state(current, any_bridging, last_write);
				if next != current {
					handle.set_preview_state(next);
					last_write = Some(next);
				} else if matches!(current, PreviewState::Sleeping)
					|| (matches!(current, PreviewState::Connecting)
						&& last_write != Some(PreviewState::Connecting))
				{
					// Not ours: the connect loop wrote this state.
					last_write = None;
				}
			}
		}
	}
}

/// The text match catches errors that lost their type on the way. A missed one would retry bad
/// credentials every few seconds.
fn is_login_failure(err: &anyhow::Error) -> bool {
	use bairelay_neolink_core::Error as CoreError;
	for cause in err.chain() {
		if let Some(core) = cause.downcast_ref::<CoreError>()
			&& matches!(
				core,
				CoreError::AuthFailed | CoreError::CameraLoginFail | CoreError::CloudRefused(_)
			) {
			return true;
		}
	}
	let msg = format!("{:?}", err);
	msg.contains("AuthFailed")
		|| msg.contains("CameraLoginFail")
		|| msg.contains("Credential error")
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
const STABLE_SESSION_UPTIME: Duration = Duration::from_secs(60);

/// Login failures climb their own ladder of 5 to 30 min: more tries can lock the account, and
/// corrected credentials must work without a restart.
pub(crate) struct ReconnectPolicy {
	connect: ReconnectBackoff,
	login: ReconnectBackoff,
}

impl ReconnectPolicy {
	pub(crate) fn new() -> Self {
		Self {
			connect: ReconnectBackoff::new(Duration::from_secs(2), Duration::from_secs(60)),
			login: ReconnectBackoff::new(Duration::from_secs(5 * 60), Duration::from_secs(30 * 60)),
		}
	}

	/// A session lost within [`STABLE_SESSION_UPTIME`] climbs the ladder, so that a camera that
	/// drops right after the login is not tried every 2 s.
	pub(crate) fn after_session(&mut self, end: SessionEnd, uptime: Duration) -> Duration {
		self.login.reset();
		if end == SessionEnd::Requested || uptime >= STABLE_SESSION_UPTIME {
			self.connect.reset();
		}
		self.connect.next_delay()
	}

	pub(crate) fn after_connect_error(&mut self, login_failure: bool) -> Duration {
		if login_failure {
			self.login.next_delay()
		} else {
			self.connect.next_delay()
		}
	}
}

#[cfg(test)]
impl CameraHandle {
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

	pub(crate) fn subscribe_stream_for_test(
		&self,
		kind: RtspStreamKind,
	) -> tokio::sync::broadcast::Receiver<bairelay_rtsp::provider::Frame> {
		let guard = self.stream_sources.read_recover();
		guard
			.get(&kind)
			.expect("stream source present for test")
			.subscribe_for_test()
	}

	/// `bc_camera_concrete` stays `None`, so `stream_source` cannot start a stream.
	#[allow(dead_code)] // used by upcoming mqtt_dispatch tests in this phase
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

	#[tokio::test]
	async fn grace_period_watch_exits_on_session_cancel() {
		let lock = WakeLockCounter::new();
		let _held = lock.acquire();
		let gp = GracePeriod::new(lock.clone(), Duration::from_secs(45));
		let session_cancel = CancellationToken::new();
		let watch = tokio::spawn(grace_period_watch(gp, session_cancel.clone(), "cam".into()));
		session_cancel.cancel();
		tokio::time::timeout(Duration::from_millis(500), watch)
			.await
			.expect("watcher must exit on session cancel")
			.unwrap();
	}

	#[test]
	fn new_camera_handle_has_audio_presence_unknown() {
		use crate::audio_presence::AudioPresence;
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let config = minimal_camera_config("cam");
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config, cancel, None);
		let presence = *handle.audio_presence().read().expect("presence lock");
		assert_eq!(presence, AudioPresence::Unknown);
	}

	#[test]
	fn capabilities_defaults_to_none() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let config = minimal_camera_config("cam");
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config, cancel, None);
		assert!(handle.capabilities().is_none());
	}

	#[test]
	fn capabilities_cached_after_set() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let config = minimal_camera_config("cam");
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config, cancel, None);
		handle.set_capabilities_for_test(CameraCapabilities {
			has_ptz: true,
			status_led: bairelay_mqtt::discovery::Presence::Present,
			ir_leds: bairelay_mqtt::discovery::Presence::Present,
			..Default::default()
		});
		let caps = handle.capabilities().expect("caps populated");
		assert!(caps.has_ptz);
	}

	#[test]
	fn camera_handle_initial_preview_state_is_sleeping() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::preview_state::PreviewState;
		use tokio_util::sync::CancellationToken;

		let config = minimal_camera_config("cam");
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config, cancel, None);
		let rx = handle.preview_state_rx();
		assert_eq!(*rx.borrow(), PreviewState::Sleeping);
	}

	#[tokio::test]
	async fn preview_state_transitions_to_connecting_during_connect() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::preview_state::PreviewState;
		use tokio_util::sync::CancellationToken;

		// Port 1 refuses at once, and with an IP address there is no discovery.
		let mut config = minimal_camera_config("cam");
		config.address = Some("127.0.0.1:1".to_string());
		// Otherwise the loop parks.
		config.idle_disconnect = Some(false);

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));
		let mut rx = handle.preview_state_rx();
		assert_eq!(*rx.borrow_and_update(), PreviewState::Sleeping);

		let run_handle = {
			let h = Arc::clone(&handle);
			tokio::spawn(async move { h.run().await })
		};

		let saw_connecting = tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				if *rx.borrow_and_update() == PreviewState::Connecting {
					return true;
				}
				if rx.changed().await.is_err() {
					return false;
				}
			}
		})
		.await
		.unwrap_or(false);

		cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_secs(5), run_handle).await;

		assert!(
			saw_connecting,
			"preview state never transitioned to Connecting"
		);
	}

	#[test]
	fn aggregate_preview_state_live_downgrades_on_bridging() {
		assert_eq!(
			aggregate_preview_state(PreviewState::Live, true, None),
			PreviewState::Connecting
		);
		assert_eq!(
			aggregate_preview_state(PreviewState::Live, false, None),
			PreviewState::Live
		);
	}

	#[test]
	fn aggregate_preview_state_sleeping_never_changes() {
		assert_eq!(
			aggregate_preview_state(PreviewState::Sleeping, true, None),
			PreviewState::Sleeping
		);
		assert_eq!(
			aggregate_preview_state(PreviewState::Sleeping, false, None),
			PreviewState::Sleeping
		);
		assert_eq!(
			aggregate_preview_state(PreviewState::Sleeping, true, Some(PreviewState::Connecting)),
			PreviewState::Sleeping
		);
	}

	#[test]
	fn aggregate_upgrades_from_own_downgrade_when_bridging_clears() {
		assert_eq!(
			aggregate_preview_state(
				PreviewState::Connecting,
				false,
				Some(PreviewState::Connecting)
			),
			PreviewState::Live,
		);
	}

	#[test]
	fn aggregate_stays_connecting_on_connect_loop_owned() {
		assert_eq!(
			aggregate_preview_state(PreviewState::Connecting, false, None),
			PreviewState::Connecting,
		);
		assert_eq!(
			aggregate_preview_state(PreviewState::Connecting, true, None),
			PreviewState::Connecting,
		);
	}

	#[test]
	fn aggregate_stays_connecting_when_bridging_still_active() {
		assert_eq!(
			aggregate_preview_state(
				PreviewState::Connecting,
				true,
				Some(PreviewState::Connecting)
			),
			PreviewState::Connecting,
		);
	}

	#[test]
	fn post_keepalive_sleeping_only_when_idle_disconnect_and_wake_lock_idle() {
		assert_eq!(
			post_keepalive_preview_state(true, true),
			PreviewState::Sleeping,
		);
	}

	#[test]
	fn post_keepalive_connecting_when_wake_lock_held() {
		assert_eq!(
			post_keepalive_preview_state(true, false),
			PreviewState::Connecting,
		);
	}

	#[test]
	fn post_keepalive_connecting_when_idle_disconnect_disabled() {
		assert_eq!(
			post_keepalive_preview_state(false, true),
			PreviewState::Connecting,
		);
		assert_eq!(
			post_keepalive_preview_state(false, false),
			PreviewState::Connecting,
		);
	}

	type ProbeResult = std::result::Result<
		std::result::Result<(), bairelay_neolink_core::Error>,
		tokio::time::error::Elapsed,
	>;

	#[test]
	fn classify_ok_reply_is_ok() {
		let raw: ProbeResult = Ok(Ok(()));
		assert_eq!(classify_keepalive_tick(raw), KeepaliveTickOutcome::Ok);
	}

	#[test]
	fn classify_other_err_is_failed() {
		let raw: ProbeResult = Ok(Err(bairelay_neolink_core::Error::Other("reset")));
		assert_eq!(classify_keepalive_tick(raw), KeepaliveTickOutcome::Failed);
	}

	#[test]
	fn classify_dead_connection_breaks_at_once() {
		use bairelay_neolink_core::Error as E;
		for e in [
			E::DroppedConnection,
			E::CameraTerminate,
			E::TokioBcSendError,
		] {
			let outcome = classify_keepalive_tick::<()>(Ok(Err(e)));
			assert_eq!(outcome, KeepaliveTickOutcome::Dead);
			assert_eq!(advance_keepalive_counter(0, outcome, 5), (1, true));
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

	#[test]
	fn advance_ok_resets_counter() {
		assert_eq!(
			advance_keepalive_counter(4, KeepaliveTickOutcome::Ok, 5),
			(0, false),
		);
	}

	#[test]
	fn advance_failed_increments_and_does_not_break_below_max() {
		assert_eq!(
			advance_keepalive_counter(3, KeepaliveTickOutcome::Failed, 5),
			(4, false),
		);
	}

	#[test]
	fn advance_failed_breaks_at_max() {
		assert_eq!(
			advance_keepalive_counter(4, KeepaliveTickOutcome::Failed, 5),
			(5, true),
		);
	}

	#[test]
	fn advance_saturates_on_overflow() {
		assert_eq!(
			advance_keepalive_counter(u32::MAX, KeepaliveTickOutcome::Failed, 5),
			(u32::MAX, true),
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn keepalive_cadence_drives_one_probe_per_interval() {
		let mut interval = tokio::time::interval(CameraHandle::KEEPALIVE_INTERVAL);
		let t0 = tokio::time::Instant::now();
		interval.tick().await;
		let t1 = tokio::time::Instant::now();
		tokio::time::advance(CameraHandle::KEEPALIVE_INTERVAL).await;
		interval.tick().await;
		let t2 = tokio::time::Instant::now();
		assert_eq!(t1.duration_since(t0), Duration::ZERO);
		assert_eq!(t2.duration_since(t1), CameraHandle::KEEPALIVE_INTERVAL);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn keepalive_counter_breaks_after_max_consecutive_failures() {
		let mut failures: u32 = 0;
		let mut broke_on: Option<u32> = None;
		for i in 1..=(CameraHandle::KEEPALIVE_MAX_FAILURES + 2) {
			let (next, should_break) = advance_keepalive_counter(
				failures,
				KeepaliveTickOutcome::Failed,
				CameraHandle::KEEPALIVE_MAX_FAILURES,
			);
			failures = next;
			if should_break {
				broke_on = Some(i);
				break;
			}
		}
		assert_eq!(broke_on, Some(CameraHandle::KEEPALIVE_MAX_FAILURES));
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn keepalive_counter_resets_after_single_ok_tick() {
		let mut failures: u32 = 0;
		for _ in 0..4 {
			let (next, should_break) = advance_keepalive_counter(
				failures,
				KeepaliveTickOutcome::Failed,
				CameraHandle::KEEPALIVE_MAX_FAILURES,
			);
			assert!(!should_break);
			failures = next;
		}
		assert_eq!(failures, 4);
		let (next, should_break) = advance_keepalive_counter(
			failures,
			KeepaliveTickOutcome::Ok,
			CameraHandle::KEEPALIVE_MAX_FAILURES,
		);
		assert_eq!(next, 0);
		assert!(!should_break);
	}

	#[test]
	fn is_login_failure_recognises_typed_auth_failed() {
		let e: anyhow::Error = bairelay_neolink_core::Error::AuthFailed.into();
		assert!(is_login_failure(&e));
	}

	#[test]
	fn is_login_failure_recognises_typed_refusals() {
		use bairelay_neolink_core::Error as CoreError;
		for e in [
			CoreError::CameraLoginFail,
			CoreError::CloudRefused("8200".into()),
		] {
			assert!(is_login_failure(&e.clone().into()), "{e:?}");
		}
		assert!(!is_login_failure(&CoreError::Cloud("503".into()).into()));
	}

	#[test]
	fn is_login_failure_recognises_typed_auth_failed_through_context() {
		use anyhow::Context;
		let e: anyhow::Result<()> = Err(bairelay_neolink_core::Error::AuthFailed.into());
		let wrapped = e.context("connect_with_retry").unwrap_err();
		assert!(is_login_failure(&wrapped));
	}

	#[test]
	fn is_login_failure_recognises_auth_fail() {
		let e: anyhow::Error = anyhow::anyhow!("remote reported AuthFailed for cam-alpha");
		assert!(is_login_failure(&e));
	}

	#[test]
	fn is_login_failure_recognises_camera_login_fail() {
		let e: anyhow::Error = anyhow::anyhow!("CameraLoginFail on port 9000");
		assert!(is_login_failure(&e));
	}

	#[test]
	fn is_login_failure_recognises_credential_error() {
		let e: anyhow::Error = anyhow::anyhow!("Credential error: invalid password hash");
		assert!(is_login_failure(&e));
	}

	#[test]
	fn is_login_failure_rejects_generic_io() {
		let e: anyhow::Error = anyhow::anyhow!("connection reset by peer during initial handshake");
		assert!(!is_login_failure(&e));
	}

	#[test]
	fn reconnect_backoff_starts_at_initial_and_doubles() {
		let mut b = ReconnectBackoff::new(Duration::from_millis(100), Duration::from_millis(400));
		assert_eq!(b.next_delay(), Duration::from_millis(100));
		assert_eq!(b.next_delay(), Duration::from_millis(200));
		assert_eq!(b.next_delay(), Duration::from_millis(400));
		assert_eq!(b.next_delay(), Duration::from_millis(400));
	}

	const MIN: Duration = Duration::from_secs(60);

	#[test]
	fn login_failures_climb_the_long_ladder_without_touching_connect() {
		let mut p = ReconnectPolicy::new();
		let login: Vec<_> = (0..5).map(|_| p.after_connect_error(true)).collect();
		assert_eq!(login, [5 * MIN, 10 * MIN, 20 * MIN, 30 * MIN, 30 * MIN]);
		assert_eq!(p.after_connect_error(false), Duration::from_secs(2));
	}

	#[test]
	fn a_session_restarts_the_login_ladder() {
		let mut p = ReconnectPolicy::new();
		p.after_connect_error(true);
		p.after_connect_error(true);
		p.after_session(SessionEnd::Requested, Duration::ZERO);
		assert_eq!(p.after_connect_error(true), 5 * MIN);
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
		for _ in 0..3 {
			p.after_connect_error(false);
		}
		let floor = Duration::from_secs(2);
		assert_eq!(
			p.after_session(SessionEnd::Lost, STABLE_SESSION_UPTIME),
			floor
		);
		p.after_connect_error(false);
		assert_eq!(
			p.after_session(SessionEnd::Requested, Duration::ZERO),
			floor
		);
	}

	#[test]
	fn reconnect_backoff_resets_to_initial() {
		let mut b = ReconnectBackoff::new(Duration::from_millis(50), Duration::from_secs(1));
		let _ = b.next_delay();
		let _ = b.next_delay();
		b.reset();
		assert_eq!(b.next_delay(), Duration::from_millis(50));
	}

	#[tokio::test]
	async fn aggregator_upgrades_back_to_live_when_gap_clears() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::preview_state::PreviewState;
		use crate::stream_source::{GapState, StreamSource};

		let config = minimal_camera_config("cam");
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel, None));

		handle.set_preview_state(PreviewState::Live);
		let mut rx = handle.preview_state_rx();
		assert_eq!(*rx.borrow_and_update(), PreviewState::Live);

		let source = StreamSource::start_inert_for_test();
		handle.insert_stream_source_for_test(RtspStreamKind::Main, Arc::clone(&source));
		source.set_gap_state_for_test(GapState::Bridging);

		let session_cancel = CancellationToken::new();
		let loop_handle = {
			let h = Arc::clone(&handle);
			let c = session_cancel.clone();
			tokio::spawn(async move { aggregate_preview_state_loop(h, c).await })
		};

		let saw_downgrade = tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				if *rx.borrow_and_update() == PreviewState::Connecting {
					return true;
				}
				if rx.changed().await.is_err() {
					return false;
				}
			}
		})
		.await
		.unwrap_or(false);
		assert!(
			saw_downgrade,
			"aggregator never downgraded Live → Connecting while Bridging"
		);

		source.set_gap_state_for_test(GapState::Live);

		let saw_upgrade = tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				if *rx.borrow_and_update() == PreviewState::Live {
					return true;
				}
				if rx.changed().await.is_err() {
					return false;
				}
			}
		})
		.await
		.unwrap_or(false);

		session_cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_secs(5), loop_handle).await;

		assert!(
			saw_upgrade,
			"aggregator never upgraded Connecting → Live after gap cleared"
		);
	}

	#[tokio::test]
	async fn run_parks_in_sleeping_when_idle_disconnect_and_no_wake_lock() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::preview_state::PreviewState;
		use tokio_util::sync::CancellationToken;

		let mut config = minimal_camera_config("cam-park");
		config.idle_disconnect = Some(true);
		// Loopback, in case the loop does not park.
		config.address = Some("127.0.0.1:1".to_string());

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));
		let mut rx = handle.preview_state_rx();

		let run_handle = {
			let h = Arc::clone(&handle);
			tokio::spawn(async move { h.run().await })
		};

		let saw_sleeping = tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				if *rx.borrow_and_update() == PreviewState::Sleeping {
					return true;
				}
				if rx.changed().await.is_err() {
					return false;
				}
			}
		})
		.await
		.unwrap_or(false);

		cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_secs(5), run_handle).await;

		assert!(saw_sleeping, "idle_disconnect loop must flip to Sleeping");
	}

	#[tokio::test]
	async fn run_publishes_initial_disconnected_status_when_mqtt_present() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let mut config = minimal_camera_config("cam-init");
		config.idle_disconnect = Some(true);
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel.clone(), Some(mqtt)));

		let run_handle = {
			let h = Arc::clone(&handle);
			tokio::spawn(async move { h.run().await })
		};

		let saw_init = tokio::time::timeout(Duration::from_secs(2), async {
			loop {
				let rows = mock.published();
				let has_conn = rows
					.iter()
					.any(|(t, p, _)| t == "bairelay/cam-init/status" && p == b"disconnected");
				if has_conn {
					return true;
				}
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.unwrap_or(false);

		cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_secs(5), run_handle).await;
		assert!(
			saw_init,
			"initial disconnected publish must land on connection topic; observed: {:?}",
			mock.published_topics()
		);
	}

	#[tokio::test]
	async fn run_backoffs_after_connect_failure_then_exits_on_cancel() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let mut config = minimal_camera_config("cam-fail");
		config.idle_disconnect = Some(false);
		config.address = Some("127.0.0.1:1".to_string());

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));

		let run_handle = {
			let h = Arc::clone(&handle);
			tokio::spawn(async move { h.run().await })
		};

		// The refused connect is over by now, and the loop sleeps its 2 s.
		tokio::time::sleep(Duration::from_millis(500)).await;
		cancel.cancel();
		let join_outcome = tokio::time::timeout(Duration::from_secs(10), run_handle).await;
		let join_result = join_outcome.expect("run() did not exit within 10 s after cancel");
		join_result.expect("run() task panicked");
		assert_eq!(handle.state(), CameraState::Disconnected);
	}

	#[tokio::test]
	async fn run_cancelled_mid_connect_still_ends_disconnected() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let mut config = minimal_camera_config("cam-midconnect");
		config.idle_disconnect = Some(false);
		// TEST-NET-1 drops packets, so that the connect stays in flight.
		config.address = Some("192.0.2.1:9000".to_string());

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel.clone(), None));

		let run_handle = {
			let h = Arc::clone(&handle);
			tokio::spawn(async move { h.run().await })
		};

		tokio::time::sleep(Duration::from_millis(200)).await;
		cancel.cancel();

		tokio::time::timeout(Duration::from_secs(10), run_handle)
			.await
			.expect("cancel must break an in-flight connect, not wait for CONNECT_TIMEOUT")
			.expect("run() task panicked");

		assert_eq!(handle.state(), CameraState::Disconnected);
	}

	#[test]
	fn simple_accessors_reflect_initial_state() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let config = minimal_camera_config("cam-acc");
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config, cancel, None);
		assert_eq!(handle.name(), "cam-acc");
		assert_eq!(handle.topic_prefix(), "bairelay");
		assert_eq!(handle.state(), CameraState::Disconnected);
		assert!(!handle.is_cancelled());
		assert!(handle.bc_camera().is_none());
		assert_eq!(handle.config().name, "cam-acc");
		assert!(!handle.cancel_token().is_cancelled());
	}

	#[test]
	fn request_disconnect_between_sessions_does_not_end_the_next() {
		use crate::config::test_helpers::minimal_camera_config;

		let handle = CameraHandle::new(
			minimal_camera_config("cam-rd"),
			CancellationToken::new(),
			None,
		);
		handle.request_disconnect();
		let session = handle.begin_session_for_test();
		assert!(!session.is_cancelled());

		handle.request_disconnect();
		assert!(session.is_cancelled());
	}

	#[test]
	fn with_bcmedia_dump_and_prefix_preserves_prefix() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let cancel = CancellationToken::new();
		let handle = CameraHandle::with_bcmedia_dump_and_prefix(
			minimal_camera_config("cam-x"),
			cancel,
			None,
			"neolink".to_string(),
			None,
		);
		assert_eq!(handle.topic_prefix(), "neolink");
	}

	#[test]
	fn last_frame_main_returns_clonable_arc() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(minimal_camera_config("cam-lfm"), cancel, None);
		let a = handle.last_frame_main();
		let b = handle.last_frame_main();
		assert!(Arc::ptr_eq(&a, &b));
	}

	#[test]
	fn camera_state_variant_predicates_are_exclusive() {
		assert!(CameraState::Disconnected.is_disconnected());
		assert!(!CameraState::Disconnected.is_connecting());
		assert!(!CameraState::Disconnected.is_connected());
		assert!(CameraState::Connecting.is_connecting());
		assert!(!CameraState::Connecting.is_disconnected());
		assert!(CameraState::Connected.is_connected());
		assert!(!CameraState::Connected.is_connecting());
	}

	#[tokio::test]
	async fn discovery_no_publisher_noop_ok() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(minimal_camera_config("cam-np"), cancel, None);
		handle.publish_discovery().await.expect("ok noop");
		handle.unpublish_discovery().await.expect("ok noop");
	}

	#[tokio::test]
	async fn discovery_caps_none_noop_ok() {
		use crate::config::test_helpers::minimal_camera_config;
		use std::collections::HashSet;
		use tokio_util::sync::CancellationToken;

		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let publisher = bairelay_mqtt::DiscoveryPublisher::new(
			mqtt,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			HashSet::new(),
			"test".to_string(),
		);
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(minimal_camera_config("cam-nc"), cancel, None)
			.with_discovery_publisher(publisher);
		handle
			.publish_discovery()
			.await
			.expect("ok noop on None caps");
		handle
			.unpublish_discovery()
			.await
			.expect("ok noop on None caps");
	}

	#[tokio::test]
	async fn discovery_publishes_and_unpublishes_with_caps() {
		use crate::config::test_helpers::minimal_camera_config;
		use std::collections::HashSet;
		use tokio_util::sync::CancellationToken;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let mut features = HashSet::new();
		features.insert(bairelay_mqtt::discovery::Feature::Camera);
		features.insert(bairelay_mqtt::discovery::Feature::Motion);
		let publisher = bairelay_mqtt::DiscoveryPublisher::new(
			mqtt,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features,
			"test".to_string(),
		);
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(minimal_camera_config("cam-dp"), cancel, None)
			.with_discovery_publisher(publisher);
		handle.set_capabilities_for_test(CameraCapabilities {
			has_ptz: true,
			status_led: bairelay_mqtt::discovery::Presence::Present,
			ir_leds: bairelay_mqtt::discovery::Presence::Present,
			..Default::default()
		});

		let before = mock.published().len();
		handle.publish_discovery().await.expect("publish ok");
		let after_pub = mock.published().len();
		assert!(
			after_pub > before,
			"publish_discovery must emit retained payloads; before={before} after={after_pub}"
		);

		handle.unpublish_discovery().await.expect("unpublish ok");
		let after_unpub = mock.published().len();
		assert!(
			after_unpub > after_pub,
			"unpublish_discovery must emit retained-empty payloads; after_pub={after_pub} after_unpub={after_unpub}"
		);
	}

	#[tokio::test]
	async fn stream_source_returns_unavailable_when_cancelled() {
		use crate::config::test_helpers::minimal_camera_config;
		use tokio_util::sync::CancellationToken;

		let parent = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-sc"),
			parent.clone(),
			None,
		));
		parent.cancel();

		let err = handle
			.stream_source(RtspStreamKind::Main)
			.await
			.err()
			.expect("cancelled → Unavailable");
		assert!(matches!(err, StreamError::Unavailable(_)));
	}

	#[tokio::test]
	async fn stream_source_returns_unavailable_without_concrete_bc() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
		use tokio_util::sync::CancellationToken;

		let fake = FakeCameraBuilder::new().build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-nc2"),
			cancel,
			None,
		));
		handle.set_driver_for_test(driver);

		let err = handle
			.stream_source(RtspStreamKind::Main)
			.await
			.err()
			.expect("no concrete → Unavailable");
		assert!(
			matches!(err, StreamError::Unavailable(ref msg) if msg.contains("not currently connected")),
			"got {err:?}"
		);
	}

	#[tokio::test]
	async fn stop_all_stream_sources_clears_registry() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::stream_source::StreamSource;
		use bairelay_rtsp::url::StreamKind;
		use tokio_util::sync::CancellationToken;

		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(minimal_camera_config("cam-stop"), cancel, None);
		handle
			.insert_stream_source_for_test(StreamKind::Main, StreamSource::start_inert_for_test());
		handle.insert_stream_source_for_test(StreamKind::Sub, StreamSource::start_inert_for_test());
		assert!(handle.has_stream_source_for_test(StreamKind::Main));
		assert!(handle.has_stream_source_for_test(StreamKind::Sub));

		handle.stop_all_stream_sources().await;

		assert!(!handle.has_stream_source_for_test(StreamKind::Main));
		assert!(!handle.has_stream_source_for_test(StreamKind::Sub));
	}

	#[tokio::test]
	async fn stream_source_fast_path_returns_preregistered_source() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::stream_source::StreamSource;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
		use tokio_util::sync::CancellationToken;

		let fake = FakeCameraBuilder::new().build();
		let driver: Arc<dyn CameraDriver> = fake;
		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-fast"),
			cancel,
			None,
		));
		handle.set_driver_for_test(driver);

		let source = StreamSource::start_inert_for_test();
		handle.insert_stream_source_for_test(RtspStreamKind::Main, Arc::clone(&source));

		let got = handle
			.stream_source(RtspStreamKind::Main)
			.await
			.expect("preregistered source returned");
		assert!(Arc::ptr_eq(&got, &source));
	}

	/// The call fails only because the fake has no concrete `BcCamera`.
	#[tokio::test]
	async fn stream_source_replaces_a_dead_source() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::stream_source::StreamSource;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-dead"),
			CancellationToken::new(),
			None,
		));
		handle.set_driver_for_test(FakeCameraBuilder::new().build());
		let dead = StreamSource::start_inert_for_test();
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
	}

	#[test]
	fn is_login_failure_rejects_timeout_style_error() {
		let e: anyhow::Error =
			anyhow::anyhow!("deadline elapsed while waiting for handshake reply");
		assert!(!is_login_failure(&e));
	}

	#[test]
	fn aggregate_connecting_with_own_downgrade_but_still_bridging_holds() {
		assert_eq!(
			aggregate_preview_state(
				PreviewState::Connecting,
				true,
				Some(PreviewState::Connecting)
			),
			PreviewState::Connecting,
		);
	}

	#[test]
	fn aggregate_live_with_own_downgrade_bookkeeping_irrelevant() {
		assert_eq!(
			aggregate_preview_state(PreviewState::Live, false, Some(PreviewState::Live)),
			PreviewState::Live,
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_covers_full_lifecycle() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::{FloodlightStatusList, RfAlarmCfg, Support};
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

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
			bairelay_neolink_core::bc_protocol::MotionStatus,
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
					..Default::default()
				})
			})
			.with_support(|| {
				Ok(Support {
					ptz_mode: Some("pt".to_string()),
					items: vec![bairelay_neolink_core::bc::xml::SupportItem {
						chn_id: 0,
						led_ctrl: Some(0x4047),
						..Default::default()
					}],
					..Default::default()
				})
			})
			.with_ptz_preset(|| Ok(bairelay_neolink_core::bc::xml::PtzPreset::default()))
			.with_linktype(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"scripted link fail",
				))
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake.clone();

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::with_bcmedia_dump_and_prefix(
			config,
			cancel,
			Some(mqtt),
			"bairelay".to_string(),
			None,
		));
		// Its Stop never arrives, so the teardown must clear it.
		handle.status_cache().set_motion(true);

		tokio::time::timeout(
			Duration::from_secs(30),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("session must exit after MAX_FAILURES consecutive keepalive errors");

		assert_eq!(handle.state(), CameraState::Disconnected);
		assert!(handle.bc_camera().is_none());

		let caps = handle.capabilities().expect("caps populated from fake");
		assert!(caps.has_ptz);

		let pubs = mock.published();
		let conn_on = pubs
			.iter()
			.any(|(t, p, _)| t == "bairelay/cam-sess/status" && p == b"connected");
		let conn_off = pubs
			.iter()
			.any(|(t, p, _)| t == "bairelay/cam-sess/status" && p == b"disconnected");
		assert!(
			conn_on,
			"publish_connection(true) must land; topics: {:?}",
			mock.published_topics()
		);
		assert!(conn_off, "publish_connection(false) must land at teardown");
		assert!(
			pubs.iter()
				.any(|(t, p, r)| t == "bairelay/cam-sess/status/motion" && p == b"off" && *r),
			"teardown must clear retained motion"
		);

		let pir_published = pubs
			.iter()
			.any(|(t, _, _)| t == "bairelay/cam-sess/status/pir");
		assert!(
			pir_published,
			"enable_pir = true must trigger a status/pir publish"
		);

		let has = |topic: &str, payload: &[u8]| {
			pubs.iter()
				.any(|(t, p, r)| t == topic && p == payload && *r)
		};
		assert!(
			has("bairelay/cam-sess/status/led", b"off"),
			"status/led=off"
		);
		assert!(
			!pubs
				.iter()
				.any(|(t, _, _)| t == "bairelay/cam-sess/status/ir"),
			"no IR LEDs → no status/ir"
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn battery_poller_not_respawned_once_camera_is_known_batteryless() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let mut config = minimal_camera_config("cam-nobat");
		config.mqtt.enable_battery = true;
		config.mqtt.battery_update = 10;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let fake = FakeCameraBuilder::new()
			// battery_info deliberately unset — a spawned poller panics.
			.with_support(|| Ok(bairelay_neolink_core::bc::xml::Support::default()))
			.with_ledstate(|| Ok(bairelay_neolink_core::bc::xml::LedState::default()))
			.with_linktype(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"scripted link fail",
				))
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake.clone();

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::with_bcmedia_dump_and_prefix(
			config,
			cancel,
			Some(mqtt),
			"bairelay".to_string(),
			None,
		));

		handle.battery_unsupported.store(true, Ordering::Release);
		assert!(handle.battery_unsupported());

		tokio::time::timeout(
			Duration::from_secs(30),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("session must exit; a respawned battery poller would have panicked");

		assert!(
			!mock
				.published_topics()
				.iter()
				.any(|t| t.contains("battery_level")),
			"a camera known to have no battery must never publish a level"
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn battery_latch_does_not_apply_to_a_known_battery_camera() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};

		let mut config = minimal_camera_config("cam-bat");
		config.power = Some(crate::config::PowerSource::Battery);
		config.mqtt.enable_battery = true;
		config.mqtt.battery_update = 10;
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();

		let polls = std::sync::atomic::AtomicU32::new(0);
		let driver: Arc<dyn CameraDriver> = FakeCameraBuilder::new()
			.with_battery_info(move || {
				if polls.fetch_add(1, Ordering::Relaxed) < 5 {
					return Err(camera_tasks::battery_refused());
				}
				Ok(bairelay_neolink_core::bc::xml::BatteryInfo {
					battery_percent: 42,
					..Default::default()
				})
			})
			.with_support(|| Ok(bairelay_neolink_core::bc::xml::Support::default()))
			.with_ledstate(|| Ok(bairelay_neolink_core::bc::xml::LedState::default()))
			.with_linktype(|| Err(Error::Other("scripted link fail")))
			.build();
		let handle = Arc::new(CameraHandle::with_bcmedia_dump_and_prefix(
			config,
			CancellationToken::new(),
			Some(mqtt),
			"bairelay".to_string(),
			None,
		));
		handle.battery_unsupported.store(true, Ordering::Release);
		assert!(
			handle
				.discovery_view(CameraCapabilities::default())
				.idle_disconnect,
			"a sleeping battery camera stays available in HA"
		);

		tokio::time::timeout(
			Duration::from_secs(30),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("session ends");

		assert!(
			mock.published()
				.iter()
				.any(|(t, p, _)| t.ends_with("status/battery_level") && p == b"42")
		);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_failed_support_request_is_repeated_during_the_session() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::{LedState, LinkType, Support, SupportItem};
		use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};
		use std::sync::atomic::AtomicUsize;

		struct Row {
			name: &'static str,
			known: Power,
			failures: usize,
			battery: u32,
			link_drops: bool,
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
			ended: true,
			power: Power::Battery,
			asked: 2,
		};
		let rows = [
			Row {
				name: "battery camera that slept before",
				known: Power::Battery,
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
				power: Power::Unknown,
				asked: 1,
				..base
			},
			Row {
				name: "power never known",
				failures: usize::MAX,
				ended: false,
				power: Power::Unknown,
				asked: 20,
				..base
			},
			base,
		];
		for row in rows {
			let name = row.name;
			let mut config = minimal_camera_config("cam");
			config.mqtt.enable_motion = false;
			config.mqtt.enable_battery = false;
			config.mqtt.enable_floodlight = false;
			config.mqtt.enable_pir = false;
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let handle = Arc::new(CameraHandle::new(
				config,
				CancellationToken::new(),
				Some(mqtt),
			));
			*handle.detected_power.lock_recover() = row.known;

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
				.with_ledstate(|| {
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
				.build();
			let session = tokio::spawn({
				let handle = Arc::clone(&handle);
				async move { handle.run_connected_session_for_test(driver, None).await }
			});
			tokio::time::sleep(Duration::from_secs(595)).await;

			assert_eq!(session.is_finished(), row.ended, "{name}: session ended");
			assert_eq!(handle.power(), row.power, "{name}");
			assert_eq!(asked.load(Ordering::Relaxed), row.asked, "{name}: requests");
			let answered = row.power != Power::Unknown;
			assert_eq!(handle.capabilities().is_some(), answered, "{name}");
			assert_eq!(
				mock.published_topics()
					.iter()
					.any(|t| t == "bairelay/cam/status/led"),
				answered,
				"{name}: status/led"
			);
			session.abort();
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_detects_power_and_keeps_it() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::{Support, SupportItem};
		use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};

		let logs = crate::test_logs::capture_at(tracing::Level::INFO);
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam"),
			CancellationToken::new(),
			None,
		));
		assert_eq!(handle.power(), Power::Unknown);

		let mains = FakeCameraBuilder::new()
			.with_support(|| {
				Ok(Support {
					items: vec![SupportItem {
						battery: Some(0),
						..Default::default()
					}],
					..Default::default()
				})
			})
			.with_linktype(|| Err(Error::Other("link fail")))
			.build();
		handle.run_connected_session_for_test(mains, None).await;
		assert_eq!(handle.power(), Power::Mains);
		assert!(!handle.idle_disconnect());
		assert_eq!(
			handle.discovery_view(CameraCapabilities::default()).battery,
			crate::capabilities::Presence::Absent,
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
	async fn run_connected_session_detects_ai_and_doorbell_presence() {
		use crate::capabilities::Presence;
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::{Support, SupportItem};
		use bairelay_neolink_core::bc_protocol::{AiObject, FakeCameraBuilder};

		let run = |ai_type: u32, doorbell_version: u32| async move {
			let fake = FakeCameraBuilder::new()
				.with_support(move || {
					Ok(Support {
						items: vec![SupportItem {
							chn_id: 0,
							ai_type: Some(ai_type),
							doorbell_version: Some(doorbell_version),
							..Default::default()
						}],
						..Default::default()
					})
				})
				.with_linktype(|| {
					Err(bairelay_neolink_core::bc_protocol::Error::Other(
						"link fail",
					))
				})
				.build();
			let handle = Arc::new(CameraHandle::new(
				minimal_camera_config("front_door"),
				CancellationToken::new(),
				None,
			));
			handle
				.status_cache()
				.set_ai_objects([AiObject::Person].into_iter().collect());
			tokio::time::timeout(
				Duration::from_secs(30),
				handle.run_connected_session_for_test(fake, None),
			)
			.await
			.expect("session must exit");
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
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::{Support, SupportItem};
		use bairelay_neolink_core::bc_protocol::{AiObject, FakeCameraBuilder};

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
			.with_linktype(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"link fail",
				))
			})
			.build();
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("front_door"),
			CancellationToken::new(),
			None,
		));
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
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::{Support, SupportItem};
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let run = |device_type: Option<&'static str>| async move {
			let fake = FakeCameraBuilder::new()
				.with_support(|| {
					Ok(Support {
						items: vec![SupportItem {
							chn_id: 0,
							doorbell_version: None,
							..Default::default()
						}],
						..Default::default()
					})
				})
				.with_linktype(|| {
					Err(bairelay_neolink_core::bc_protocol::Error::Other(
						"link fail",
					))
				})
				.build();
			let handle = Arc::new(CameraHandle::new(
				minimal_camera_config("cam1"),
				CancellationToken::new(),
				None,
			));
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

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn run_connected_session_idle_disconnect_grace_path() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::Support;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let mut config = minimal_camera_config("cam-idle");
		config.idle_disconnect = Some(true);
		config.idle_disconnect_timeout_secs = Some(1.0);

		let fake = FakeCameraBuilder::new()
			.with_support(|| Ok(Support::default()))
			.with_linktype(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"link fail",
				))
			})
			.build();
		let driver: Arc<dyn CameraDriver> = fake;

		let cancel = CancellationToken::new();
		let handle = Arc::new(CameraHandle::new(config, cancel, None));

		tokio::time::timeout(
			Duration::from_secs(30),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("grace period path must exit");

		assert_eq!(handle.state(), CameraState::Disconnected);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn disconnect_preempts_a_stalled_session_setup() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::Support;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let fake = FakeCameraBuilder::new()
			.with_support(|| {
				Ok(Support {
					ptz_mode: Some("pt".to_string()),
					..Default::default()
				})
			})
			.with_ptz_preset_pending()
			.build();
		let driver: Arc<dyn CameraDriver> = fake;
		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam-stall"),
			CancellationToken::new(),
			None,
		));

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

		assert!(
			started.elapsed() < CameraHandle::SETUP_REQUEST_TIMEOUT,
			"session held for {:?}",
			started.elapsed()
		);
		assert_eq!(handle.state(), CameraState::Disconnected);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_records_the_last_direct_camera_ip() {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc::xml::Support;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let handle = Arc::new(CameraHandle::new(
			minimal_camera_config("cam1"),
			CancellationToken::new(),
			None,
		));
		assert_eq!(handle.camera_ip(), None);

		let first: IpAddr = "192.0.2.10".parse().unwrap();
		let second: IpAddr = "192.0.2.11".parse().unwrap();
		for (ip, want) in [
			(Some(first), Some(first)),
			(None, Some(first)),
			(Some(second), Some(second)),
		] {
			let mut builder = FakeCameraBuilder::new()
				.with_support(|| Ok(Support::default()))
				.with_linktype(|| {
					Err(bairelay_neolink_core::bc_protocol::Error::Other(
						"link fail",
					))
				});
			if let Some(ip) = ip {
				builder = builder.with_camera_ip(ip);
			}
			let driver: Arc<dyn CameraDriver> = builder.build();
			tokio::time::timeout(
				Duration::from_secs(30),
				handle.run_connected_session_for_test(driver, None),
			)
			.await
			.expect("session must exit after keepalive failures");
			assert_eq!(handle.camera_ip(), want, "after a session with {ip:?}");
		}
	}

	/// Its keepalive fails, so the session ends on its own.
	fn short_session_camera(
		builder: bairelay_neolink_core::bc_protocol::FakeCameraBuilder,
	) -> Arc<bairelay_neolink_core::bc_protocol::FakeCamera> {
		builder
			.with_support(|| Ok(bairelay_neolink_core::bc::xml::Support::default()))
			.with_linktype(|| {
				Err(bairelay_neolink_core::bc_protocol::Error::Other(
					"link fail",
				))
			})
			.build()
	}

	fn webhook_handle(opt_in: bool, bind: &str) -> Arc<CameraHandle> {
		webhook_handle_at(opt_in, bind, "cam1.example.com:9000")
	}

	fn webhook_handle_at(opt_in: bool, bind: &str, address: &str) -> Arc<CameraHandle> {
		let mut config = crate::config::test_helpers::minimal_camera_config("cam1");
		config.webhook = opt_in;
		config.address = Some(address.into());
		let block = crate::config::WebhookConfig {
			enable: true,
			webhook_addr: Some(bind.to_string()),
			..Default::default()
		};
		let target = WebhookTarget::from_config(&block, "0.0.0.0").unwrap();
		Arc::new(
			CameraHandle::new(config, CancellationToken::new(), None).with_webhook_target(target),
		)
	}

	async fn run_short_session(handle: &Arc<CameraHandle>, driver: Arc<dyn CameraDriver>) {
		tokio::time::timeout(
			Duration::from_secs(30),
			handle.run_connected_session_for_test(driver, None),
		)
		.await
		.expect("session must exit after keepalive failures");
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
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let handle = webhook_handle(true, "192.0.2.5");
		let url = format!(
			"http://192.0.2.5:{}/hook/{}",
			crate::config::DEFAULT_WEBHOOK_PORT,
			handle.webhook_token().unwrap()
		);
		let want = HaCfg {
			version: "1.1".into(),
			enable: 1,
			url,
			verify_cert: 0,
		};
		let back = want.clone();
		let reads = std::sync::atomic::AtomicUsize::new(0);
		let fake = short_session_camera(FakeCameraBuilder::new().with_ha_cfg(move || {
			match reads.fetch_add(1, Ordering::SeqCst) {
				0 => Ok(Some(HaCfg::default())),
				_ => Ok(Some(back.clone())),
			}
		}));
		run_short_session(&handle, Arc::clone(&fake) as Arc<dyn CameraDriver>).await;
		assert_eq!(*fake.calls().set_ha_cfg.lock().unwrap(), vec![want]);
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_arms_a_literal_ip_camera_on_a_wildcard_bind() {
		use bairelay_neolink_core::bc::xml::HaCfg;
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let handle = webhook_handle_at(true, "0.0.0.0", "127.0.0.1:9000");
		assert_eq!(handle.camera_ip(), None);
		let url = format!(
			"http://127.0.0.1:{}/hook/{}",
			crate::config::DEFAULT_WEBHOOK_PORT,
			handle.webhook_token().unwrap()
		);
		let (_, read) = counted_ha_cfg(Some(HaCfg::default()));
		let fake = short_session_camera(FakeCameraBuilder::new().with_ha_cfg(read));
		run_short_session(&handle, Arc::clone(&fake) as Arc<dyn CameraDriver>).await;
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
		let config = crate::config::test_helpers::minimal_camera_config("cam1");
		let plain = CameraHandle::new(config, CancellationToken::new(), None);
		assert_eq!(plain.held_press_window(), None);
	}

	#[test]
	fn configured_ip_is_the_literal_address_only() {
		let ip_of = |address: Option<&str>| {
			let mut config = crate::config::test_helpers::minimal_camera_config("cam1");
			config.address = address.map(str::to_string);
			CameraHandle::new(config, CancellationToken::new(), None).configured_ip()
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
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let handle = webhook_handle(false, "192.0.2.5");
		let (reads, read) = counted_ha_cfg(Some(Default::default()));
		let fake = short_session_camera(FakeCameraBuilder::new().with_ha_cfg(read));
		run_short_session(&handle, Arc::clone(&fake) as Arc<dyn CameraDriver>).await;
		assert_eq!(reads.load(Ordering::SeqCst), 0);
		assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
	}

	/// The skip warns on the first session only; later ones log at debug.
	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn connected_session_skips_arming_without_a_reachable_host() {
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let handle = webhook_handle(true, "0.0.0.0");
		let (reads, read) = counted_ha_cfg(Some(Default::default()));
		let read = Arc::new(read);
		for _ in 0..3 {
			let read = Arc::clone(&read);
			let fake = short_session_camera(FakeCameraBuilder::new().with_ha_cfg(move || read()));
			run_short_session(&handle, Arc::clone(&fake) as Arc<dyn CameraDriver>).await;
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
		use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let handle = webhook_handle(true, "192.0.2.5");
		let (reads, read) = counted_ha_cfg(None);
		let read = Arc::new(read);
		for _ in 0..3 {
			let read = Arc::clone(&read);
			let fake = short_session_camera(FakeCameraBuilder::new().with_ha_cfg(move || read()));
			run_short_session(&handle, Arc::clone(&fake) as Arc<dyn CameraDriver>).await;
			assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
		}
		assert_eq!(reads.load(Ordering::SeqCst), 3);
		let out = logs.text();
		assert_eq!(out.matches("lacks HaCfg").count(), 1, "{out}");
	}

	#[tokio::test]
	async fn any_stream_source_bridging_reflects_registry() {
		use crate::config::test_helpers::minimal_camera_config;
		use crate::stream_source::StreamSource;

		let config = minimal_camera_config("cam");
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(config, cancel, None);

		assert!(!handle.any_stream_source_bridging());

		let source = StreamSource::start_inert_for_test();
		handle.insert_stream_source_for_test(RtspStreamKind::Main, Arc::clone(&source));
		assert!(!handle.any_stream_source_bridging());

		source.set_gap_state_for_test(crate::stream_source::GapState::Bridging);
		assert!(handle.any_stream_source_bridging());

		source.set_gap_state_for_test(crate::stream_source::GapState::Live);
		assert!(!handle.any_stream_source_bridging());
	}
}

#[cfg(test)]
mod prune_grace_tests {
	use super::*;
	use crate::config::test_helpers::minimal_camera_config;
	use crate::stream_source::StreamSource;
	use bairelay_rtsp::url::StreamKind;
	use std::time::{Duration, Instant};

	const GRACE: Duration = Duration::from_secs(60);

	fn new_handle() -> Arc<CameraHandle> {
		let config = minimal_camera_config("prune-test-cam");
		let cancel = CancellationToken::new();
		Arc::new(CameraHandle::new(config, cancel, None))
	}

	fn insert_inert_source(handle: &CameraHandle, kind: StreamKind) -> Arc<StreamSource> {
		let source = StreamSource::start_inert_for_test();
		handle.insert_stream_source_for_test(kind, Arc::clone(&source));
		source
	}

	#[tokio::test]
	async fn prune_with_zero_grace_drops_idle_source_on_first_sweep() {
		let handle = new_handle();
		let source = insert_inert_source(&handle, StreamKind::Main);
		let rx = source.subscribe_for_test();
		drop(rx);

		handle
			.prune_idle_stream_sources_at(Instant::now(), Duration::ZERO)
			.await;
		assert!(!handle.has_stream_source_for_test(StreamKind::Main));
	}

	#[tokio::test]
	async fn prune_retains_source_within_grace_window() {
		let handle = new_handle();
		let source = insert_inert_source(&handle, StreamKind::Main);
		let rx = source.subscribe_for_test();

		drop(rx);

		let t0 = Instant::now();
		handle.prune_idle_stream_sources_at(t0, GRACE).await;
		assert!(handle.has_stream_source_for_test(StreamKind::Main));

		handle
			.prune_idle_stream_sources_at(t0 + Duration::from_secs(30), GRACE)
			.await;
		assert!(handle.has_stream_source_for_test(StreamKind::Main));
	}

	#[tokio::test]
	async fn prune_drops_source_after_grace_expires() {
		let handle = new_handle();
		let source = insert_inert_source(&handle, StreamKind::Main);
		let rx = source.subscribe_for_test();
		drop(rx);

		let t0 = Instant::now();
		handle.prune_idle_stream_sources_at(t0, GRACE).await;
		handle
			.prune_idle_stream_sources_at(t0 + Duration::from_secs(61), GRACE)
			.await;
		assert!(!handle.has_stream_source_for_test(StreamKind::Main));
	}

	/// The channel closes when the reader drops its sender, so `Closed` proves that it has exited.
	#[tokio::test]
	async fn prune_drops_a_dead_source_and_awaits_its_reader() {
		let handle = new_handle();
		let source = insert_inert_source(&handle, StreamKind::Main);
		let mut rx = source.subscribe_for_test();
		source.stop();

		handle
			.prune_idle_stream_sources_at(Instant::now(), GRACE)
			.await;
		assert!(!handle.has_stream_source_for_test(StreamKind::Main));
		assert!(matches!(
			rx.try_recv(),
			Err(tokio::sync::broadcast::error::TryRecvError::Closed)
		));
	}

	#[tokio::test]
	async fn prune_resets_idle_marker_on_new_subscriber() {
		let handle = new_handle();
		let source = insert_inert_source(&handle, StreamKind::Main);
		let rx = source.subscribe_for_test();
		drop(rx);

		let t0 = Instant::now();
		handle.prune_idle_stream_sources_at(t0, GRACE).await;

		let rx2 = handle.subscribe_stream_for_test(StreamKind::Main);

		handle
			.prune_idle_stream_sources_at(t0 + Duration::from_secs(30), GRACE)
			.await;
		assert!(handle.has_stream_source_for_test(StreamKind::Main));

		// The grace starts again here, not at `t0`.
		drop(rx2);
		let t1 = t0 + Duration::from_secs(30);
		handle.prune_idle_stream_sources_at(t1, GRACE).await;
		handle
			.prune_idle_stream_sources_at(t1 + Duration::from_secs(59), GRACE)
			.await;
		assert!(handle.has_stream_source_for_test(StreamKind::Main));
		handle
			.prune_idle_stream_sources_at(t1 + Duration::from_secs(61), GRACE)
			.await;
		assert!(!handle.has_stream_source_for_test(StreamKind::Main));
	}
}
