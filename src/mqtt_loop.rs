use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bairelay_mqtt::{
	ConnectionError, Event, MqttEventLoop, Packet, SharedMqttClient, StatusPublisher,
	client::{BRIDGE_OFFLINE, BRIDGE_ONLINE},
	parse_control_message, topics,
};
use tokio_util::sync::CancellationToken;

use crate::camera::CameraHandle;
use crate::config::Config;
use crate::mqtt_dispatch::dispatch_control;

pub fn resolve_topic_prefix(config: &Config) -> String {
	config
		.mqtt
		.as_ref()
		.map(|m| m.topic_prefix.clone())
		.unwrap_or_else(|| "bairelay".to_string())
}

pub fn build_rtsp_users(config: &Config) -> Vec<bairelay_rtsp::rtsp::auth::UserCred> {
	config
		.users
		.iter()
		.map(|u| bairelay_rtsp::rtsp::auth::UserCred {
			name: u.name.clone(),
			password: u.pass.clone(),
		})
		.collect()
}

/// Loads the TLS files, so a bad certificate fails here and not at the first broker connect.
pub fn build_broker_config(config: &Config) -> anyhow::Result<Option<bairelay_mqtt::MqttConfig>> {
	let Some(mqtt_config) = config.mqtt.as_ref() else {
		return Ok(None);
	};
	let client_auth = mqtt_config
		.client_auth
		.as_ref()
		.map(|(cert, key)| (cert.as_str(), key.as_str()));
	let tls =
		crate::tls_load::load_mqtt_tls(mqtt_config.tls, mqtt_config.ca.as_deref(), client_auth)?;
	let (ca, client_auth) = match tls {
		Some(tls) => (Some(tls.ca_pem), tls.client_auth),
		None => (None, None),
	};
	Ok(Some(bairelay_mqtt::MqttConfig {
		broker_addr: mqtt_config.broker_addr.clone(),
		port: mqtt_config.port,
		credentials: mqtt_config.credentials.clone(),
		ca,
		client_auth: client_auth
			.map(|(cert_pem, key_pem)| bairelay_mqtt::ClientAuth { cert_pem, key_pem }),
	}))
}

/// Discovery configs stay retained: without them Home Assistant would drop each entity and its
/// settings on every restart.
pub async fn publish_shutdown_fanout(
	camera_names: &[String],
	cameras: &HashMap<String, Arc<CameraHandle>>,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	for cam in cameras.values() {
		cam.seal_discovery().await;
	}
	for name in camera_names {
		let publisher = StatusPublisher::new(mqtt, topic_prefix, name);
		let _ = publisher.publish_connection(false).await;
	}
}

pub const SHUTDOWN_FANOUT_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub enum EventAction<'a> {
	Publish {
		topic: &'a str,
		payload: &'a [u8],
		/// A replayed retained message, not a live one.
		retain: bool,
	},
	ConnAck,
	LogError,
	Ignore,
}

pub fn classify_event<'a, E>(event: &'a Result<Event, E>) -> EventAction<'a> {
	match event {
		Ok(Event::Incoming(Packet::Publish(msg))) => EventAction::Publish {
			topic: &msg.topic,
			payload: &msg.payload,
			retain: msg.retain,
		},
		Ok(Event::Incoming(Packet::ConnAck(_))) => EventAction::ConnAck,
		Err(_) => EventAction::LogError,
		Ok(_) => EventAction::Ignore,
	}
}

/// The broker replays retained messages on every subscribe: a retained `control/reboot` would reboot
/// the camera on every reconnect.
#[derive(Debug, Default)]
pub struct RetainedFilter {
	warned: std::collections::HashSet<String>,
}

impl RetainedFilter {
	pub fn admit(&mut self, topic: &str, retain: bool) -> bool {
		if !retain {
			return true;
		}
		if !self.warned.contains(topic) {
			self.warned.insert(topic.to_string());
			tracing::warn!(
				topic = %topic,
				"Ignoring retained MQTT control message; clear it on the broker (publish an empty retained payload)"
			);
		}
		false
	}

	#[cfg(test)]
	fn warned_topics(&self) -> usize {
		self.warned.len()
	}
}

/// `rumqttc::EventLoop::poll()` retries without a pause: a missing broker gives hundreds of errors per
/// second.
#[derive(Debug)]
pub struct MqttBackoff {
	consecutive: u32,
	last_logged_at: Option<std::time::Instant>,
	relog_period: Duration,
}

impl Default for MqttBackoff {
	fn default() -> Self {
		Self::new()
	}
}

impl MqttBackoff {
	pub const RELOG_PERIOD: Duration = Duration::from_secs(60);

	pub fn new() -> Self {
		Self {
			consecutive: 0,
			last_logged_at: None,
			relog_period: Self::RELOG_PERIOD,
		}
	}

	pub fn record_error(&mut self, _msg: &str) -> (Duration, bool) {
		self.record_error_at(_msg, tokio::time::Instant::now().into_std())
	}

	pub fn record_error_at(&mut self, _msg: &str, now: std::time::Instant) -> (Duration, bool) {
		// Not keyed on the text: a flapping broker alternates between errors.
		let should_log = self
			.last_logged_at
			.is_none_or(|t| now.duration_since(t) >= self.relog_period);
		if should_log {
			self.last_logged_at = Some(now);
		}
		// 1, 2, 4, 8, 16, 30, 30, ... s
		let exp = self.consecutive.min(5);
		let raw = 1u64 << exp;
		let delay = Duration::from_secs(raw.min(30));
		self.consecutive = self.consecutive.saturating_add(1);
		(delay, should_log)
	}

	pub fn reset(&mut self) {
		self.consecutive = 0;
		self.last_logged_at = None;
	}
}

pub async fn handle_connack(
	cameras: &HashMap<String, Arc<CameraHandle>>,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	tracing::info!("MQTT broker connected");
	if let Err(e) = mqtt.subscribe(&topics::bridge_status(topic_prefix)).await {
		tracing::warn!(error = %e, "Failed to subscribe to the bridge status");
	}
	// Sleeping cameras too, for their wakeup commands. One warning for all failures: a bad broker fails
	// every camera the same way.
	let mut subscribe_failures: Vec<String> = Vec::new();
	for name in cameras.keys() {
		tracing::debug!(camera = %name, "Subscribing to MQTT topics");
		if let Err(e) = mqtt.subscribe_all(topic_prefix, name).await {
			if subscribe_failures.is_empty() {
				tracing::warn!(camera = %name, error = %e, "Failed to subscribe");
			}
			subscribe_failures.push(name.clone());
		}
	}
	if subscribe_failures.len() > 1 {
		tracing::warn!(
			count = subscribe_failures.len(),
			cameras = ?subscribe_failures,
			"Failed to subscribe additional cameras after the first failure (suppressed for log brevity)"
		);
	}
	// A camera without caps publishes after its first connect; a payload before that would lack PTZ.
	for (name, cam) in cameras.iter() {
		if cam.capabilities().is_none() {
			continue;
		}
		if let Err(e) = cam.publish_discovery().await {
			tracing::warn!(
				camera = %name,
				error = %e,
				"Failed to re-publish HA discovery on ConnAck"
			);
		}
	}

	for (name, cam) in cameras.iter() {
		if let Err(e) = cam.republish_cached_status().await {
			tracing::warn!(
				camera = %name,
				error = %e,
				"Failed to re-publish cached MQTT status on ConnAck"
			);
		}
	}
}

pub trait EventSource {
	type Error: std::fmt::Display;
	fn poll(&mut self) -> impl std::future::Future<Output = Result<Event, Self::Error>> + Send;
}

impl EventSource for MqttEventLoop {
	type Error = Box<ConnectionError>;
	fn poll(&mut self) -> impl std::future::Future<Output = Result<Event, Self::Error>> + Send {
		MqttEventLoop::poll(self)
	}
}

/// Runs beside the loop: its publishes wait on slots that only the loop's `poll` drains. Once `stop`
/// fires, no run starts and one in flight ends.
pub(crate) struct ConnAckTask {
	run: Option<tokio::task::JoinHandle<()>>,
	stop: CancellationToken,
}

impl ConnAckTask {
	pub(crate) fn new(stop: CancellationToken) -> Self {
		Self { run: None, stop }
	}

	pub(crate) fn restart(
		&mut self,
		cameras: &Arc<HashMap<String, Arc<CameraHandle>>>,
		mqtt: &SharedMqttClient,
		topic_prefix: &str,
	) {
		self.abort();
		if self.stop.is_cancelled() {
			tracing::debug!("MQTT ConnAck during shutdown; skipping resubscribe and republish");
			return;
		}
		let (cameras, mqtt, prefix) = (Arc::clone(cameras), mqtt.clone(), topic_prefix.to_string());
		let stop = self.stop.clone();
		self.run = Some(tokio::spawn(async move {
			// Biased: one poll of `handle_connack` can run it whole, even after `stop` fired.
			tokio::select! {
				biased;
				_ = stop.cancelled() => {}
				_ = handle_connack(&cameras, &mqtt, &prefix) => {}
			}
		}));
	}

	pub(crate) fn abort(&mut self) {
		if let Some(task) = self.run.take() {
			task.abort();
		}
	}
}

impl Drop for ConnAckTask {
	fn drop(&mut self) {
		self.abort();
	}
}

/// Only `offline` leads here, so two bridges on one prefix do not answer each other for ever.
async fn take_bridge_status_back(mqtt: SharedMqttClient, topic: String) {
	tracing::warn!(
		topic = %topic,
		"The bridge status turned offline while bairelay is connected; setting it back to online. If this repeats, another bairelay on this broker uses the same topic_prefix"
	);
	if let Err(e) = mqtt
		.publish_retained(&topic, BRIDGE_ONLINE.as_bytes())
		.await
	{
		tracing::warn!(topic = %topic, error = %e, "Failed to set the bridge status back to online");
	}
}

/// `shutdown` only stops ConnAck handling and the bridge status repair: the loop polls until
/// `cancel`, so the cameras' last publishes still reach the broker.
pub async fn run_event_loop<S: EventSource>(
	mut event_loop: S,
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	cancel: CancellationToken,
	shutdown: CancellationToken,
) {
	let mut backoff = MqttBackoff::new();
	let bridge_status = topics::bridge_status(&topic_prefix);
	let mut connack = ConnAckTask::new(shutdown.clone());
	let mut retained = RetainedFilter::default();
	loop {
		tokio::select! {
			_ = cancel.cancelled() => break,
			event = event_loop.poll() => {
				match classify_event(&event) {
					EventAction::Publish { topic, payload, retain } => {
						backoff.reset();
						if topic == bridge_status {
							if payload == BRIDGE_OFFLINE.as_bytes() && !shutdown.is_cancelled() {
								tokio::spawn(take_bridge_status_back(mqtt.clone(), bridge_status.clone()));
							}
							continue;
						}
						if !retained.admit(topic, retain) {
							continue;
						}
						let payload_str = String::from_utf8_lossy(payload);
						tracing::debug!(topic = %topic, payload = %payload_str, "MQTT message received");
						if let Some(cmd) = parse_control_message(&topic_prefix, topic, payload) {
							let cameras = Arc::clone(&cameras);
							let mqtt = mqtt.clone();
							let prefix = topic_prefix.clone();
							tokio::spawn(async move {
								dispatch_control(cmd, &cameras, &mqtt, &prefix).await;
							});
						}
					}
					EventAction::ConnAck => {
						backoff.reset();
						connack.restart(&cameras, &mqtt, &topic_prefix);
					}
					EventAction::LogError => {
						if let Err(ref e) = event {
							let msg = e.to_string();
							let (delay, should_log) = backoff.record_error(&msg);
							if should_log {
								tracing::warn!(error = %msg, "MQTT event loop error; retrying with backoff");
							}
							if !crate::run_support::sleep_or_cancel(delay, &cancel).await {
								break;
							}
						}
					}
					EventAction::Ignore => {}
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_mqtt::{ConnAck, ConnectReturnCode, Publish, QoS};

	fn connack_event() -> Result<Event, &'static str> {
		Ok(Event::Incoming(Packet::ConnAck(ConnAck {
			session_present: false,
			code: ConnectReturnCode::Success,
		})))
	}

	fn publish_event() -> Result<Event, &'static str> {
		Ok(Event::Incoming(Packet::Publish(Publish::new(
			"bairelay/cam/control/reboot",
			QoS::AtLeastOnce,
			"1",
		))))
	}

	fn pingresp_event() -> Result<Event, &'static str> {
		Ok(Event::Incoming(Packet::PingResp))
	}

	#[test]
	fn classify_publish_returns_publish_action() {
		let ev = publish_event();
		match classify_event(&ev) {
			EventAction::Publish {
				topic,
				payload,
				retain,
			} => {
				assert_eq!(topic, "bairelay/cam/control/reboot");
				assert_eq!(payload, b"1");
				assert!(!retain);
			}
			_ => panic!("expected Publish action"),
		}
	}

	#[test]
	fn classify_publish_carries_retain_flag() {
		let mut msg = Publish::new("bairelay/cam/control/reboot", QoS::AtLeastOnce, "1");
		msg.retain = true;
		let ev: Result<Event, &'static str> = Ok(Event::Incoming(Packet::Publish(msg)));
		assert!(matches!(
			classify_event(&ev),
			EventAction::Publish { retain: true, .. }
		));
	}

	#[test]
	fn retained_filter_drops_retained_and_warns_once_per_topic() {
		let mut f = RetainedFilter::default();
		assert!(f.admit("bairelay/cam/control/reboot", false));
		assert!(!f.admit("bairelay/cam/control/reboot", true));
		assert!(!f.admit("bairelay/cam/control/reboot", true));
		assert!(!f.admit("bairelay/cam/control/siren", true));
		assert_eq!(f.warned_topics(), 2);
	}

	#[test]
	fn classify_connack_returns_connack_action() {
		let ev = connack_event();
		assert!(matches!(classify_event(&ev), EventAction::ConnAck));
	}

	#[test]
	fn classify_error_returns_log_error() {
		let ev: Result<Event, &'static str> = Err("broker disconnected");
		assert!(matches!(classify_event(&ev), EventAction::LogError));
	}

	#[test]
	fn classify_other_packet_returns_ignore() {
		let ev = pingresp_event();
		assert!(matches!(classify_event(&ev), EventAction::Ignore));

		let ev: Result<Event, &'static str> = Ok(Event::Outgoing(bairelay_mqtt::Outgoing::PingReq));
		assert!(matches!(classify_event(&ev), EventAction::Ignore));
	}

	#[test]
	fn mqtt_backoff_first_error_logs_and_starts_at_one_second() {
		let mut bo = MqttBackoff::new();
		let (delay, log) = bo.record_error("Connection refused");
		assert_eq!(delay, Duration::from_secs(1));
		assert!(log, "first occurrence must log");
	}

	#[test]
	fn mqtt_backoff_consecutive_same_error_suppresses_log() {
		let mut bo = MqttBackoff::new();
		let t0 = std::time::Instant::now();
		bo.record_error_at("Connection refused", t0);
		let (_, log) = bo.record_error_at("Connection refused", t0 + Duration::from_secs(1));
		assert!(!log, "identical repeat within relog window must suppress");
	}

	#[test]
	fn mqtt_backoff_delay_is_exponential_then_capped() {
		let mut bo = MqttBackoff::new();
		let t0 = std::time::Instant::now();
		let mut delays = Vec::new();
		for _ in 0..8 {
			let (d, _) = bo.record_error_at("err", t0);
			delays.push(d.as_secs());
		}
		assert_eq!(delays, vec![1, 2, 4, 8, 16, 30, 30, 30]);
	}

	#[test]
	fn mqtt_backoff_alternating_messages_stay_suppressed() {
		let mut bo = MqttBackoff::new();
		let t0 = std::time::Instant::now();
		bo.record_error_at("Connection refused", t0);
		let (_, log_a) = bo.record_error_at("Broken pipe", t0 + Duration::from_secs(1));
		let (_, log_b) = bo.record_error_at("Connection refused", t0 + Duration::from_secs(2));
		let (_, log_c) = bo.record_error_at("Broken pipe", t0 + Duration::from_secs(3));
		assert!(
			!log_a && !log_b && !log_c,
			"alternating messages within the relog window must stay quiet (got {log_a},{log_b},{log_c})"
		);
	}

	#[test]
	fn mqtt_backoff_relog_after_period_even_for_same_message() {
		let mut bo = MqttBackoff::new();
		let t0 = std::time::Instant::now();
		bo.record_error_at("Connection refused", t0);
		let after = t0 + MqttBackoff::RELOG_PERIOD + Duration::from_secs(1);
		let (_, log) = bo.record_error_at("Connection refused", after);
		assert!(log, "stale window must relog even when message identical");
	}

	#[test]
	fn mqtt_backoff_reset_restores_first_error_behaviour() {
		let mut bo = MqttBackoff::new();
		let t0 = std::time::Instant::now();
		for _ in 0..3 {
			bo.record_error_at("Connection refused", t0);
		}
		bo.reset();
		let (delay, log) = bo.record_error_at("Connection refused", t0);
		assert_eq!(
			delay,
			Duration::from_secs(1),
			"reset must restart the ladder"
		);
		assert!(log, "reset must clear the suppression cache");
	}

	#[tokio::test]
	async fn handle_connack_with_empty_cameras_is_noop() {
		let (mqtt, _mock) = bairelay_mqtt::test_support::mock_client();
		let cameras: HashMap<String, Arc<CameraHandle>> = HashMap::new();
		handle_connack(&cameras, &mqtt, "bairelay").await;
	}

	use crate::config::{Config, MqttServerConfig, UserConfig};

	#[test]
	fn resolve_topic_prefix_defaults_when_mqtt_absent() {
		let cfg = Config::default();
		assert_eq!(resolve_topic_prefix(&cfg), "bairelay");
	}

	#[test]
	fn resolve_topic_prefix_honours_configured_value() {
		let cfg = Config {
			mqtt: Some(MqttServerConfig {
				broker_addr: "localhost".into(),
				port: 1883,
				credentials: None,
				tls: None,
				ca: None,
				client_auth: None,
				topic_prefix: "neolink".into(),
				discovery: None,
			}),
			..Config::default()
		};
		assert_eq!(resolve_topic_prefix(&cfg), "neolink");
	}

	#[test]
	fn build_rtsp_users_maps_each_entry() {
		let cfg = Config {
			users: vec![
				UserConfig {
					name: "alice".into(),
					pass: "apw".into(),
				},
				UserConfig {
					name: "bob".into(),
					pass: "bpw".into(),
				},
			],
			..Config::default()
		};
		let out = build_rtsp_users(&cfg);
		assert_eq!(out.len(), 2);
		assert_eq!(out[0].name, "alice");
		assert_eq!(out[0].password, "apw");
		assert_eq!(out[1].name, "bob");
		assert_eq!(out[1].password, "bpw");
	}

	#[test]
	fn build_rtsp_users_empty_when_config_has_no_users() {
		let cfg = Config::default();
		assert!(build_rtsp_users(&cfg).is_empty());
	}

	#[test]
	fn build_broker_config_returns_none_when_mqtt_absent() {
		assert!(build_broker_config(&Config::default()).unwrap().is_none());
	}

	fn mqtt_cfg(ca: Option<String>, client_auth: Option<(String, String)>) -> Config {
		Config {
			mqtt: Some(MqttServerConfig {
				broker_addr: "mqtt.example.com".into(),
				port: 8883,
				credentials: Some(("u".into(), "p".into())),
				tls: None,
				ca,
				client_auth,
				topic_prefix: "bairelay".into(),
				discovery: None,
			}),
			..Config::default()
		}
	}

	#[test]
	fn build_broker_config_maps_each_field() {
		let b = build_broker_config(&mqtt_cfg(None, None))
			.unwrap()
			.expect("Some");
		assert_eq!(b.broker_addr, "mqtt.example.com");
		assert_eq!(b.port, 8883);
		assert_eq!(b.credentials.as_ref().unwrap().0, "u");
		assert_eq!(b.credentials.as_ref().unwrap().1, "p");
		assert!(b.ca.is_none());
		assert!(b.client_auth.is_none());
	}

	#[test]
	fn build_broker_config_loads_ca_and_client_auth_from_files() {
		let pki = crate::tls_load::test_pki::Pki::generate();
		let dir = tempfile::tempdir().unwrap();
		let path = |name: &str, body: &str| {
			let p = dir.path().join(name);
			std::fs::write(&p, body).unwrap();
			p.to_string_lossy().into_owned()
		};
		let cfg = mqtt_cfg(
			Some(path("ca.pem", &pki.ca_pem)),
			Some((
				path("client.pem", &pki.client_cert_pem),
				path("client.key", &pki.client_key_pem),
			)),
		);
		let b = build_broker_config(&cfg).unwrap().expect("Some");
		assert_eq!(b.ca.as_deref(), Some(pki.ca_pem.as_str()));
		let auth = b.client_auth.expect("client_auth wired through");
		assert_eq!(auth.cert_pem, pki.client_cert_pem);
		assert_eq!(auth.key_pem, pki.client_key_pem);
	}

	#[test]
	fn build_broker_config_rejects_unreadable_ca_path() {
		let cfg = mqtt_cfg(Some("/nonexistent/broker-ca.pem".into()), None);
		let err = build_broker_config(&cfg)
			.expect_err("must fail")
			.to_string();
		assert!(err.contains("/nonexistent/broker-ca.pem"), "got: {err}");
	}

	#[test]
	fn shutdown_fanout_timeout_is_two_seconds() {
		assert_eq!(SHUTDOWN_FANOUT_TIMEOUT, Duration::from_secs(2));
	}

	#[tokio::test]
	async fn publish_shutdown_fanout_is_noop_on_empty_input() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cameras: HashMap<String, Arc<CameraHandle>> = HashMap::new();
		publish_shutdown_fanout(&[], &cameras, &mqtt, "bairelay").await;
		assert_eq!(mock.count(), 0);
	}

	#[tokio::test]
	async fn publish_shutdown_fanout_publishes_one_disconnect_per_camera_name() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cameras: HashMap<String, Arc<CameraHandle>> = HashMap::new();
		publish_shutdown_fanout(
			&["cam-a".to_string(), "cam-b".to_string()],
			&cameras,
			&mqtt,
			"bairelay",
		)
		.await;
		assert!(mock.count() >= 2, "expected at least 2 publishes");
	}

	#[tokio::test]
	async fn handle_connack_sends_the_connection_of_each_camera() {
		use crate::camera::CameraState;
		use crate::config::test_helpers::minimal_camera_config;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let rows = [
			("on", CameraState::Connected, "connected"),
			("waking", CameraState::Connecting, "disconnected"),
			("asleep", CameraState::Disconnected, "disconnected"),
		];
		let mut cameras = HashMap::new();
		for (name, state, _) in rows {
			let cam = CameraHandle::new(
				minimal_camera_config(name),
				CancellationToken::new(),
				Some(mqtt.clone()),
			);
			cam.set_state_for_test(state);
			cameras.insert(name.to_string(), Arc::new(cam));
		}
		handle_connack(&cameras, &mqtt, "bairelay").await;

		let mut published = mock.published();
		published.sort();
		let mut want = rows.map(|(name, _, status)| {
			let topic = format!("bairelay/{name}/status");
			(topic, status.as_bytes().to_vec(), true)
		});
		want.sort();
		assert_eq!(published, want);
	}

	#[tokio::test]
	async fn handle_connack_subscribes_to_the_bridge_status() {
		use tokio::io::{AsyncReadExt, AsyncWriteExt};
		let broker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let config = bairelay_mqtt::MqttConfig {
			broker_addr: "127.0.0.1".into(),
			port: broker.local_addr().unwrap().port(),
			credentials: None,
			ca: None,
			client_auth: None,
		};
		let (mqtt, mut event_loop) = bairelay_mqtt::connect(&config, "test", "bairelay").unwrap();
		let poller = tokio::spawn(async move {
			loop {
				let _ = event_loop.poll().await;
			}
		});
		let (mut sock, _) = broker.accept().await.unwrap();
		sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
		handle_connack(&HashMap::new(), &mqtt, "bairelay").await;

		// Only a SUBSCRIBE has the requested QoS after the topic.
		let want = b"\x00\x0fbairelay/status\x01";
		let mut sent = Vec::new();
		tokio::time::timeout(Duration::from_secs(5), async {
			while !sent.windows(want.len()).any(|w| w == want) {
				assert_ne!(sock.read_buf(&mut sent).await.unwrap(), 0);
			}
		})
		.await
		.expect("SUBSCRIBE to the bridge status");
		poller.abort();
	}

	type Polls = Arc<std::sync::atomic::AtomicUsize>;

	/// Pends forever once the script runs dry.
	struct ScriptedEvents {
		rx: tokio::sync::mpsc::UnboundedReceiver<Result<Event, &'static str>>,
		polls: Polls,
	}

	impl EventSource for ScriptedEvents {
		type Error = &'static str;
		fn poll(&mut self) -> impl std::future::Future<Output = Result<Event, Self::Error>> + Send {
			self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			async move {
				match self.rx.recv().await {
					Some(event) => event,
					None => std::future::pending().await,
				}
			}
		}
	}

	struct LoopRig {
		tx: tokio::sync::mpsc::UnboundedSender<Result<Event, &'static str>>,
		polls: Polls,
		cam: Arc<CameraHandle>,
		mock: bairelay_mqtt::test_support::MockHandle,
		cancel: CancellationToken,
		shutdown: CancellationToken,
		task: tokio::task::JoinHandle<()>,
	}

	/// Its ConnAck handling publishes discovery and replays five AI states.
	fn connack_camera(mqtt: &SharedMqttClient) -> Arc<CameraHandle> {
		use crate::config::test_helpers::minimal_camera_config;
		use bairelay_neolink_core::bc_protocol::AiObject;

		let discovery = bairelay_mqtt::DiscoveryPublisher::new(
			mqtt.clone(),
			"bairelay".to_string(),
			"homeassistant".to_string(),
			[bairelay_mqtt::discovery::Feature::Motion].into(),
			"test".to_string(),
		);
		let cam = Arc::new(
			CameraHandle::new(
				minimal_camera_config("cam1"),
				CancellationToken::new(),
				Some(mqtt.clone()),
			)
			.with_discovery_publisher(discovery),
		);
		cam.set_capabilities_for_test(Default::default());
		cam.status_cache()
			.set_ai_objects([AiObject::Vehicle].into_iter().collect());
		cam
	}

	impl LoopRig {
		fn spawn() -> Self {
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			let cam = connack_camera(&mqtt);
			let mut cameras = HashMap::new();
			cameras.insert("cam1".to_string(), Arc::clone(&cam));
			let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
			let polls = Polls::default();
			let source = ScriptedEvents {
				rx,
				polls: Arc::clone(&polls),
			};
			let cancel = CancellationToken::new();
			let shutdown = CancellationToken::new();
			let task = tokio::spawn(run_event_loop(
				source,
				Arc::new(cameras),
				mqtt,
				"bairelay".to_string(),
				cancel.clone(),
				shutdown.clone(),
			));
			Self {
				tx,
				polls,
				cam,
				mock,
				cancel,
				shutdown,
				task,
			}
		}

		async fn await_polls(&self, n: usize, why: &str) {
			tokio::time::timeout(Duration::from_secs(1), async {
				while self.polls.load(std::sync::atomic::Ordering::SeqCst) < n {
					tokio::time::sleep(Duration::from_millis(1)).await;
				}
			})
			.await
			.unwrap_or_else(|_| panic!("{why}"));
		}

		fn publishes_under(&self, prefix: &str) -> usize {
			self.mock
				.published_topics()
				.iter()
				.filter(|t| t.starts_with(prefix))
				.count()
		}

		fn ai_publishes(&self) -> usize {
			self.publishes_under("bairelay/cam1/status/ai/")
		}

		fn discovery_publishes(&self) -> usize {
			self.publishes_under("homeassistant/")
		}

		async fn stop(self) {
			self.cancel.cancel();
			tokio::time::timeout(Duration::from_secs(1), self.task)
				.await
				.expect("event loop must exit promptly on cancel")
				.unwrap();
		}
	}

	/// The lock stands for a motion listener blocked on a full request channel.
	#[tokio::test(start_paused = true)]
	async fn event_loop_keeps_polling_while_connack_handling_waits() {
		let rig = LoopRig::spawn();
		let cache = rig.cam.status_cache();
		let guard = cache.lock_ai_publish().await;

		rig.tx.send(connack_event()).unwrap();
		rig.await_polls(2, "event loop must poll again while ConnAck handling waits")
			.await;
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert!(
			rig.discovery_publishes() > 0,
			"ConnAck republishes discovery"
		);

		drop(guard);
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(
			rig.ai_publishes(),
			5,
			"replay completes once the lock frees"
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_new_connack_aborts_previous_handler() {
		let rig = LoopRig::spawn();
		let cache = rig.cam.status_cache();
		let guard = cache.lock_ai_publish().await;

		rig.tx.send(connack_event()).unwrap();
		rig.tx.send(connack_event()).unwrap();
		rig.await_polls(3, "event loop must take both ConnAcks")
			.await;

		drop(guard);
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(rig.ai_publishes(), 5, "only the latest ConnAck replays");
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_exit_aborts_pending_connack_handler() {
		let rig = LoopRig::spawn();
		let cache = rig.cam.status_cache();
		let guard = cache.lock_ai_publish().await;

		rig.tx.send(connack_event()).unwrap();
		rig.await_polls(2, "ConnAck consumed").await;
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(rig.ai_publishes(), 0, "handler waits on the lock");
		let mock = rig.mock.clone();
		rig.stop().await;

		drop(guard);
		tokio::time::sleep(Duration::from_millis(10)).await;
		let ai = mock
			.published_topics()
			.into_iter()
			.filter(|t| t.starts_with("bairelay/cam1/status/ai/"))
			.count();
		assert_eq!(ai, 0, "aborted handler must not replay");
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_ignores_connack_after_shutdown() {
		let rig = LoopRig::spawn();
		rig.shutdown.cancel();

		rig.tx.send(connack_event()).unwrap();
		rig.tx.send(pingresp_event()).unwrap();
		rig.await_polls(3, "event loop keeps polling after shutdown")
			.await;
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(rig.discovery_publishes(), 0, "no discovery after shutdown");
		assert_eq!(
			rig.publishes_under("bairelay/"),
			0,
			"no status replay after shutdown"
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_takes_the_bridge_status_back_until_shutdown() {
		let rig = LoopRig::spawn();
		let overwrite = async |payload: &str, retain: bool| {
			let mut msg = Publish::new("bairelay/status", QoS::AtLeastOnce, payload);
			msg.retain = retain;
			rig.tx
				.send(Ok(Event::Incoming(Packet::Publish(msg))))
				.unwrap();
			tokio::time::sleep(Duration::from_millis(10)).await;
			rig.mock.published()
		};
		let online = ("bairelay/status".to_string(), b"online".to_vec(), true);

		assert!(overwrite("online", true).await.is_empty());
		assert_eq!(
			overwrite("offline", false).await,
			std::slice::from_ref(&online)
		);
		assert_eq!(
			overwrite("offline", true).await,
			[online.clone(), online.clone()]
		);

		rig.shutdown.cancel();
		assert_eq!(overwrite("offline", false).await.len(), 2);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_shutdown_aborts_in_flight_connack_handler() {
		let rig = LoopRig::spawn();
		let cache = rig.cam.status_cache();
		let guard = cache.lock_ai_publish().await;

		rig.tx.send(connack_event()).unwrap();
		rig.await_polls(2, "ConnAck consumed").await;
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(rig.ai_publishes(), 0, "handler waits on the lock");

		rig.shutdown.cancel();
		tokio::time::sleep(Duration::from_millis(10)).await;
		drop(guard);
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(rig.ai_publishes(), 0, "aborted handler must not replay");
		rig.stop().await;
	}

	/// Repeated so that an unbiased `select!` can't pass by chance.
	#[tokio::test]
	async fn connack_run_polled_after_stop_does_not_run() {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cameras = Arc::new(HashMap::from([("cam1".to_string(), connack_camera(&mqtt))]));
		for _ in 0..32 {
			let stop = CancellationToken::new();
			let mut connack = ConnAckTask::new(stop.clone());
			connack.restart(&cameras, &mqtt, "bairelay");
			stop.cancel();
			let run = connack.run.take().expect("precondition: run spawned");
			tokio::time::timeout(Duration::from_secs(1), run)
				.await
				.expect("run ends")
				.unwrap();
		}
		assert_eq!(mock.count(), 0, "no ConnAck publishes after stop");
	}
}
