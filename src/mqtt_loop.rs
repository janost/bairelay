use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bairelay_mqtt::{
	ConnectionError, Event, MqttEventLoop, Packet, SharedMqttClient, StatusPublisher,
	SubscribeReasonCode,
	client::{BRIDGE_OFFLINE, BRIDGE_ONLINE},
	control::BadPayload,
	parse_control_message, topics,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::camera::{CameraHandle, ReconnectBackoff, STABLE_SESSION_UPTIME};
use crate::config::Config;
use crate::mqtt_dispatch::{CommandQueues, Request};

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
		// TLS checks the certificate against the bare address.
		broker_addr: mqtt_config.broker_addr.trim_matches(['[', ']']).into(),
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
	cameras: &HashMap<String, Arc<CameraHandle>>,
	mqtt: &SharedMqttClient,
	topic_prefix: &str,
) {
	for name in cameras.keys() {
		let publisher = StatusPublisher::new(mqtt, topic_prefix, name);
		let _ = publisher.publish_connection(false).await;
	}
}

pub const SHUTDOWN_FANOUT_TIMEOUT: Duration = Duration::from_secs(2);

/// The broker replays retained messages on every subscribe: a retained `control/reboot` would reboot
/// the camera on every reconnect.
#[derive(Debug, Default)]
pub struct RetainedFilter {
	warned: std::collections::HashSet<String>,
}

impl RetainedFilter {
	pub fn admit(&mut self, topic: &str, payload: &[u8], retain: bool) -> bool {
		if !retain {
			// The broker passes the empty retained payload on as a live message: `reboot` and the
			// queries would take it as a command.
			if payload.is_empty() && self.warned.remove(topic) {
				tracing::info!(topic = %topic, "The retained MQTT control message is cleared");
				return false;
			}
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
}

/// A flapping broker alternates between errors, so all of them share one warning in this time.
const ERROR_LOG_PERIOD: Duration = Duration::from_secs(60);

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
	fn broker(&self) -> String;
	fn poll(&mut self) -> impl std::future::Future<Output = Result<Event, Self::Error>> + Send;
	fn finish(&mut self) -> impl std::future::Future<Output = ()> + Send;
}

impl EventSource for MqttEventLoop {
	type Error = Box<ConnectionError>;
	fn broker(&self) -> String {
		MqttEventLoop::broker(self)
	}
	fn poll(&mut self) -> impl std::future::Future<Output = Result<Event, Self::Error>> + Send {
		MqttEventLoop::poll(self)
	}
	fn finish(&mut self) -> impl std::future::Future<Output = ()> + Send {
		MqttEventLoop::finish(self)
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

/// `shutdown` only stops ConnAck handling and the bridge status repair. The loop polls until `cancel`,
/// and then until the broker has the cameras' last publishes.
pub async fn run_event_loop<S: EventSource>(
	mut event_loop: S,
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	mqtt: SharedMqttClient,
	topic_prefix: String,
	cancel: CancellationToken,
	shutdown: CancellationToken,
) {
	// `poll` retries without a pause: a missing broker gives hundreds of errors per second.
	let mut backoff = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(30));
	let mut error_logged_at: Option<Instant> = None;
	let mut connected_at: Option<Instant> = None;
	let mut refusal_logged = false;
	let bridge_status = topics::bridge_status(&topic_prefix);
	let mut connack = ConnAckTask::new(shutdown.clone());
	let mut retained = RetainedFilter::default();
	let commands = CommandQueues::new(Arc::clone(&cameras), mqtt.clone(), topic_prefix.clone());
	loop {
		let event = tokio::select! {
			_ = cancel.cancelled() => break,
			event = event_loop.poll() => event,
		};
		match event {
			Ok(Event::Incoming(Packet::Publish(msg))) => {
				if msg.topic == bridge_status {
					if msg.payload == BRIDGE_OFFLINE.as_bytes() && !shutdown.is_cancelled() {
						tokio::spawn(take_bridge_status_back(mqtt.clone(), bridge_status.clone()));
					}
					continue;
				}
				if !retained.admit(&msg.topic, &msg.payload, msg.retain) {
					continue;
				}
				let payload = String::from_utf8_lossy(&msg.payload);
				tracing::debug!(topic = %msg.topic, payload = %payload, "MQTT message received");
				match parse_control_message(&topic_prefix, &msg.topic, &msg.payload) {
					Ok(Some((camera, cmd))) => commands.dispatch(Request {
						camera: camera.to_string(),
						topic: msg.topic.clone(),
						cmd,
						arrived: Instant::now(),
					}),
					Ok(None) => {}
					Err(BadPayload) => {
						let payload: String = payload.chars().take(64).collect();
						tracing::warn!(
							topic = %msg.topic,
							payload = ?payload,
							"This MQTT command does not take such a payload; replying FAIL"
						);
						let mqtt = mqtt.clone();
						tokio::spawn(async move { mqtt.publish(&msg.topic, b"FAIL").await });
					}
				}
			}
			Ok(Event::Incoming(Packet::ConnAck(_))) => {
				connected_at = Some(Instant::now());
				refusal_logged = false;
				// The broker sends again what it still retains; the rest was cleared meanwhile.
				retained = RetainedFilter::default();
				connack.restart(&cameras, &mqtt, &topic_prefix);
			}
			Ok(Event::Incoming(Packet::SubAck(ack)))
				if !refusal_logged && ack.return_codes.contains(&SubscribeReasonCode::Failure) =>
			{
				refusal_logged = true;
				tracing::warn!(
					"The broker refused a subscription, so MQTT commands may not work. Allow this user to subscribe to {topic_prefix}/+/control/#, {topic_prefix}/+/query/# and {bridge_status}"
				);
			}
			Ok(_) => {}
			Err(e) => {
				let now = Instant::now();
				// A broker that accepts and then drops must not get a new attempt every second.
				if connected_at
					.take()
					.is_some_and(|at| now - at >= STABLE_SESSION_UPTIME)
				{
					backoff.reset();
				}
				if error_logged_at.is_none_or(|at| now - at >= ERROR_LOG_PERIOD) {
					error_logged_at = Some(now);
					let broker = event_loop.broker();
					tracing::warn!(error = %e, "No connection to the MQTT broker {broker}; retrying");
				}
				if !backoff.sleep_with_cancel(&cancel).await {
					break;
				}
			}
		}
	}
	event_loop.finish().await;
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_mqtt::{ConnAck, ConnectReturnCode, Publish, QoS, SubAck};
	use bairelay_neolink_core::bc_protocol::{Direction, FakeCamera, FakeCameraBuilder};
	use std::sync::atomic::{AtomicBool, Ordering};

	fn connack_event() -> Result<Event, &'static str> {
		Ok(Event::Incoming(Packet::ConnAck(ConnAck {
			session_present: false,
			code: ConnectReturnCode::Success,
		})))
	}

	fn pingresp_event() -> Result<Event, &'static str> {
		Ok(Event::Incoming(Packet::PingResp))
	}

	#[test]
	fn retained_filter_drops_retained_and_warns_once_per_topic() {
		let mut f = RetainedFilter::default();
		for (topic, payload, retain, admitted, warned) in [
			("reboot", "", false, true, 0),
			("reboot", "", true, false, 1),
			("reboot", "", true, false, 1),
			("siren", "on", true, false, 2),
			("siren", "on", false, true, 2),
			// The operator clears the topic; the next empty payload is a command again.
			("reboot", "", false, false, 1),
			("reboot", "", false, true, 1),
		] {
			let got = f.admit(topic, payload.as_bytes(), retain);
			let row = format!("{topic} {payload:?} {retain}");
			assert_eq!((got, f.warned.len()), (admitted, warned), "{row}");
		}
	}

	use crate::config::{Config, MqttServerConfig, UserConfig};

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

	fn mqtt_cfg(ca: Option<String>, client_auth: Option<(String, String)>) -> Config {
		Config {
			mqtt: Some(MqttServerConfig {
				broker_addr: "[2001:db8::1]".into(),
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
		assert_eq!(b.broker_addr, "2001:db8::1");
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

	#[tokio::test]
	async fn publish_shutdown_fanout_publishes_one_disconnect_per_camera() {
		use crate::config::test_helpers::minimal_camera_config;

		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let cameras = ["cam-a", "cam-b"].map(|name| {
			let config = minimal_camera_config(name);
			let cam = CameraHandle::new(config, CancellationToken::new(), Some(mqtt.clone()));
			(name.to_string(), Arc::new(cam))
		});
		publish_shutdown_fanout(&cameras.into(), &mqtt, "bairelay").await;
		let gone = |cam: &str| {
			(
				format!("bairelay/{cam}/status"),
				b"disconnected".to_vec(),
				true,
			)
		};
		let mut published = mock.published();
		published.sort();
		assert_eq!(published, [gone("cam-a"), gone("cam-b")]);
		// The mock has no broker, so a retained publish waits.
		let shown = r#"topic="bairelay/cam-b/status" retain=true len=12 payload="disconnected" deferred=true"#;
		assert!(logs.text().contains(shown), "{}", logs.text());
	}

	#[tokio::test]
	async fn handle_connack_sends_the_connection_of_each_camera_and_subscribes() {
		use crate::camera::CameraState;
		use crate::config::test_helpers::minimal_camera_config;
		use std::collections::HashSet;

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

		let topics = rows
			.iter()
			.flat_map(|(name, ..)| topics::subscribe_topics("bairelay", name))
			.chain(["bairelay/status".to_string()]);
		assert_eq!(
			HashSet::from_iter(mock.subscribed()),
			topics.collect::<HashSet<_>>()
		);
	}

	#[tokio::test]
	async fn a_broker_restart_deletes_no_entity_of_a_sleeping_camera() {
		use crate::capabilities::{CameraCapabilities, Presence};
		use crate::config::test_helpers::minimal_camera_config;

		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let discovery = bairelay_mqtt::DiscoveryPublisher::new(
			mqtt.clone(),
			"bairelay".to_string(),
			"homeassistant".to_string(),
			bairelay_mqtt::discovery::Feature::ALL.into(),
			"test".to_string(),
		);
		let mut cameras = HashMap::new();
		for name in ["asleep", "not_seen_yet"] {
			let mut config = minimal_camera_config(name);
			config.power = Some(crate::config::PowerSource::Battery);
			config.mqtt.enable_floodlight = true;
			config.mqtt.enable_pir = true;
			let cam = CameraHandle::new(config, CancellationToken::new(), Some(mqtt.clone()));
			let cam = cam.with_discovery_publisher(discovery.clone());
			cameras.insert(name.to_string(), Arc::new(cam));
		}
		cameras["asleep"].set_capabilities_for_test(CameraCapabilities {
			ptz: Presence::Present,
			..Default::default()
		});
		handle_connack(&cameras, &mqtt, "bairelay").await;

		let mut configs = 0;
		for (topic, payload, _) in mock.published() {
			if topic.starts_with("homeassistant/") {
				assert!(topic.contains("/bairelay_asleep_"), "{topic}");
				assert!(!payload.is_empty(), "{topic} is deleted");
				configs += 1;
			}
		}
		assert_eq!(configs, 18, "all but the presets, face and package");
	}

	type Polls = Arc<std::sync::Mutex<Vec<Instant>>>;

	/// Pends forever once the script runs dry.
	struct ScriptedEvents {
		rx: tokio::sync::mpsc::UnboundedReceiver<Result<Event, &'static str>>,
		polls: Polls,
		finished: Arc<AtomicBool>,
	}

	impl EventSource for ScriptedEvents {
		type Error = &'static str;
		fn broker(&self) -> String {
			"192.0.2.1:1883".into()
		}
		fn poll(&mut self) -> impl std::future::Future<Output = Result<Event, Self::Error>> + Send {
			self.polls.lock().unwrap().push(Instant::now());
			async move {
				match self.rx.recv().await {
					Some(event) => event,
					None => std::future::pending().await,
				}
			}
		}
		async fn finish(&mut self) {
			self.finished.store(true, Ordering::Relaxed);
		}
	}

	struct LoopRig {
		tx: tokio::sync::mpsc::UnboundedSender<Result<Event, &'static str>>,
		polls: Polls,
		finished: Arc<AtomicBool>,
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
			let finished = Arc::new(AtomicBool::new(false));
			let source = ScriptedEvents {
				rx,
				polls: Arc::clone(&polls),
				finished: Arc::clone(&finished),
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
				finished,
				cam,
				mock,
				cancel,
				shutdown,
				task,
			}
		}

		async fn await_polls(&self, n: usize, why: &str) {
			tokio::time::timeout(Duration::from_secs(1), async {
				while self.polls.lock().unwrap().len() < n {
					tokio::time::sleep(Duration::from_millis(1)).await;
				}
			})
			.await
			.unwrap_or_else(|_| panic!("{why}"));
		}

		fn error(&self, error: &'static str) {
			self.tx.send(Err(error)).unwrap();
		}

		async fn publish(&self, topic: &str, payload: &str, retain: bool) {
			let mut msg = Publish::new(topic, QoS::AtLeastOnce, payload);
			msg.retain = retain;
			self.tx
				.send(Ok(Event::Incoming(Packet::Publish(msg))))
				.unwrap();
			tokio::time::sleep(Duration::from_millis(10)).await;
		}

		fn replies(&self, topic: &str) -> Vec<String> {
			let rows = self.mock.on(topic).into_iter();
			rows.map(|(reply, _)| String::from_utf8(reply).unwrap())
				.collect()
		}

		/// The whole seconds between one poll and the next.
		fn gaps(&self) -> Vec<u64> {
			let polls = self.polls.lock().unwrap();
			polls.windows(2).map(|p| (p[1] - p[0]).as_secs()).collect()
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
			assert!(self.finished.load(Ordering::Relaxed), "the queue is lost");
		}
	}

	/// The lock stands for a motion listener blocked on a full request channel.
	#[tokio::test(start_paused = true)]
	async fn event_loop_keeps_polling_while_connack_handling_waits() {
		let rig = LoopRig::spawn();
		let cache = rig.cam.status_cache();
		cache.set_motion(true);
		let guard = cache.lock_ai_publish().await;

		rig.tx.send(connack_event()).unwrap();
		rig.await_polls(2, "event loop must poll again while ConnAck handling waits")
			.await;
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert!(
			rig.discovery_publishes() > 0,
			"ConnAck republishes discovery"
		);

		// The listener has sent its `off`.
		cache.set_motion(false);
		drop(guard);
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(
			rig.ai_publishes(),
			5,
			"replay completes once the lock frees"
		);
		let off = (b"off".to_vec(), true);
		assert_eq!(rig.mock.on("bairelay/cam1/status/motion"), [off]);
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
			rig.publish("bairelay/status", payload, retain).await;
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

	#[tokio::test(start_paused = true)]
	async fn event_loop_slows_down_and_warns_once_a_minute() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let rig = LoopRig::spawn();
		for _ in 0..4 {
			rig.error("Connection refused");
			rig.error("Broken pipe");
		}
		tokio::time::sleep(Duration::from_secs(130)).await;

		assert_eq!(rig.gaps(), [1, 2, 4, 8, 16, 30, 30, 30]);
		// The errors came after 0, 1, 3, 7, 15, 31, 61 and 91 s.
		assert_eq!(logs.text().matches("MQTT broker 192.0.2.1:1883").count(), 2);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn only_a_stable_connection_restarts_the_backoff() {
		for (uptime, delay, warnings) in [(1, 2, 1), (59, 2, 2), (60, 1, 2)] {
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			let rig = LoopRig::spawn();
			rig.error("Connection refused");
			// Polled after the pause of 1 s.
			rig.tx.send(connack_event()).unwrap();
			tokio::time::sleep(Duration::from_secs(1 + uptime)).await;
			rig.error("Connection reset");
			tokio::time::sleep(Duration::from_secs(5)).await;

			assert_eq!(rig.gaps(), [1, 0, uptime + delay], "up for {uptime} s");
			let logged = logs.text().matches("MQTT broker 192.0.2.1:1883").count();
			assert_eq!(logged, warnings, "up for {uptime} s");
			rig.stop().await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_runs_a_live_command_and_ignores_a_retained_one() {
		let rig = LoopRig::spawn();
		let fake = FakeCameraBuilder::new().build();
		rig.cam.set_driver_for_test(fake.clone());
		let topic = "bairelay/cam1/control/reboot";

		rig.publish(topic, "PRESS", true).await;
		assert_eq!(*fake.calls().reboot.lock().unwrap(), 0);
		assert!(rig.mock.published().is_empty());

		rig.publish(topic, "PRESS", false).await;
		assert_eq!(*fake.calls().reboot.lock().unwrap(), 1);
		let ok = (b"OK".to_vec(), false);
		assert_eq!(rig.mock.on(topic), std::slice::from_ref(&ok));

		// The new connection brings no retained message, so an empty one clears nothing.
		rig.tx.send(connack_event()).unwrap();
		rig.publish(topic, "", false).await;
		assert_eq!(*fake.calls().reboot.lock().unwrap(), 2);
		assert_eq!(rig.mock.on(topic), [ok.clone(), ok]);
		rig.stop().await;
	}

	const LIGHT: &str = "bairelay/cam1/control/floodlight";

	fn light_calls(fake: &FakeCamera) -> Vec<bool> {
		let calls = fake.calls().set_floodlight_manual.lock().unwrap();
		calls.iter().map(|(on, _)| *on).collect()
	}

	#[tokio::test(start_paused = true)]
	async fn commands_to_a_sleeping_camera_run_in_order_on_one_wake() {
		for (off_after_ms, connect_after_ms) in [(0, 500), (3100, 885), (3200, 800)] {
			let rig = LoopRig::spawn();
			rig.publish(LIGHT, "on", false).await;
			tokio::time::sleep(Duration::from_millis(off_after_ms)).await;
			rig.publish(LIGHT, "off", false).await;
			assert_eq!(rig.cam.wake_lock().count(), 1);

			tokio::time::sleep(Duration::from_millis(connect_after_ms)).await;
			let fake = FakeCameraBuilder::new().build();
			rig.cam.set_driver_for_test(fake.clone());
			tokio::time::sleep(Duration::from_millis(300)).await;
			assert_eq!(light_calls(&fake), [true, false], "{off_after_ms} ms");
			assert_eq!(rig.replies(LIGHT), ["OK", "OK"]);
			assert_eq!(rig.cam.wake_lock().count(), 0);
			rig.stop().await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn commands_to_an_unreachable_camera_share_one_wait_and_fail() {
		let rig = LoopRig::spawn();
		let start = Instant::now();
		let at = |ms| tokio::time::sleep_until(start + Duration::from_millis(ms));
		rig.publish(LIGHT, "on", false).await;
		at(5_000).await;
		rig.publish(LIGHT, "off", false).await;
		for (ms, replies, awake) in [
			(29_900, &[][..], 1),
			(30_100, &["FAIL"], 1),
			(34_900, &["FAIL"], 1),
			(35_100, &["FAIL", "FAIL"], 0),
		] {
			at(ms).await;
			assert_eq!(rig.replies(LIGHT), replies, "after {ms} ms");
			assert_eq!(rig.cam.wake_lock().count(), awake, "after {ms} ms");
		}

		let fake = FakeCameraBuilder::new().build();
		rig.cam.set_driver_for_test(fake.clone());
		at(60_000).await;
		assert!(
			light_calls(&fake).is_empty(),
			"a failed command must not run"
		);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn shutdown_fails_the_waiting_commands_and_runs_none() {
		for loop_ends in [false, true] {
			let rig = LoopRig::spawn();
			rig.publish(LIGHT, "on", false).await;
			rig.publish(LIGHT, "off", false).await;
			let (cam, mock) = (Arc::clone(&rig.cam), rig.mock.clone());
			let replies = if loop_ends {
				rig.stop().await;
				0
			} else {
				cam.cancel_token().cancel();
				2
			};
			let fake = FakeCameraBuilder::new().build();
			tokio::time::sleep(Duration::from_millis(1)).await;
			let fail = (b"FAIL".to_vec(), false);
			assert_eq!(mock.on(LIGHT), vec![fail; replies], "{loop_ends}");
			cam.set_driver_for_test(fake.clone());
			tokio::time::sleep(Duration::from_secs(60)).await;
			assert!(light_calls(&fake).is_empty(), "{loop_ends}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn shutdown_stops_a_moving_camera() {
		let rig = LoopRig::spawn();
		let fake = FakeCameraBuilder::new().build();
		rig.cam.set_driver_for_test(fake.clone());
		let ptz = "bairelay/cam1/control/ptz";
		// 10 s.
		rig.publish(ptz, "left 320", false).await;
		rig.publish(ptz, "up", false).await;
		rig.cam.cancel_token().cancel();
		tokio::time::sleep(Duration::from_millis(1)).await;
		assert_eq!(rig.replies(ptz), ["FAIL", "FAIL"]);
		rig.stop().await;
		assert_eq!(
			*fake.calls().send_ptz.lock().unwrap(),
			[(Direction::Left, 32.0), (Direction::Stop, 32.0)]
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_command_that_finds_the_queue_full_fails_at_once() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let rig = LoopRig::spawn();
		// The first one waits for the camera, 32 wait for their turn.
		for _ in 0..33 {
			rig.publish(LIGHT, "on", false).await;
		}
		assert!(rig.replies(LIGHT).is_empty());
		rig.publish(LIGHT, "off", false).await;
		assert_eq!(rig.replies(LIGHT), ["FAIL"]);
		assert!(logs.text().contains(LIGHT), "{}", logs.text());

		let fake = FakeCameraBuilder::new().build();
		rig.cam.set_driver_for_test(fake.clone());
		tokio::time::sleep(Duration::from_secs(1)).await;
		assert_eq!(light_calls(&fake), [true; 33]);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn only_commands_that_change_the_camera_wait_for_the_one_before() {
		let rig = LoopRig::spawn();
		let fake = FakeCameraBuilder::new()
			.with_siren_pending()
			.with_pirstate(|| Ok(Default::default()))
			.build();
		rig.cam.set_driver_for_test(fake.clone());
		// 60 s: the time of the light command runs out, but the camera is connected.
		let siren = "bairelay/cam1/control/siren";
		rig.publish(siren, "on", false).await;
		rig.publish(siren, "on", false).await;
		rig.publish(LIGHT, "on", false).await;
		for (topic, payload) in [
			("bairelay/cam1/query/pir", ""),
			("bairelay/cam1/control/wakeup", "1"),
		] {
			rig.publish(topic, payload, false).await;
			assert_eq!(rig.replies(topic), ["OK"], "{topic}");
		}
		assert!(light_calls(&fake).is_empty());
		tokio::time::sleep(Duration::from_secs(60)).await;
		assert_eq!(rig.replies(siren), ["FAIL", "FAIL"]);
		assert_eq!(light_calls(&fake), [true]);
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_names_a_payload_that_it_cannot_read() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let rig = LoopRig::spawn();
		let topic = "bairelay/cam1/control/ptz";
		rig.publish(topic, &format!("stop{}", "x".repeat(100)), false)
			.await;
		let fail = [(topic.to_string(), b"FAIL".to_vec(), false)];
		assert_eq!(rig.mock.published(), fail);
		let shown = format!("payload=\"stop{}\"", "x".repeat(60));
		assert!(logs.text().contains(&shown), "{}", logs.text());

		// The broker sends the reply back to us; the empty payload clears a retained one.
		rig.publish(topic, "FAIL", false).await;
		rig.publish(topic, "", false).await;
		assert_eq!(rig.mock.published(), fail);
		assert_eq!(logs.text().lines().count(), 1, "{}", logs.text());
		rig.stop().await;
	}

	#[tokio::test(start_paused = true)]
	async fn event_loop_names_a_refused_subscription_once_per_connection() {
		use SubscribeReasonCode::{Failure, Success};
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let rig = LoopRig::spawn();
		for (codes, warnings) in [
			(vec![Success(QoS::AtLeastOnce)], 0),
			(vec![Success(QoS::AtLeastOnce), Failure], 1),
			(vec![Failure], 1),
		] {
			let ack = SubAck::new(1, codes);
			rig.tx
				.send(Ok(Event::Incoming(Packet::SubAck(ack))))
				.unwrap();
			tokio::time::sleep(Duration::from_millis(10)).await;
			let text = logs.text();
			assert_eq!(text.matches("bairelay/+/control/#").count(), warnings);
		}
		rig.tx.send(connack_event()).unwrap();
		let ack = SubAck::new(1, vec![Failure]);
		rig.tx
			.send(Ok(Event::Incoming(Packet::SubAck(ack))))
			.unwrap();
		tokio::time::sleep(Duration::from_millis(10)).await;
		assert_eq!(logs.text().matches("bairelay/+/control/#").count(), 2);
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
