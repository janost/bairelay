use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::bcmedia_dump::BcMediaDumpConfig;
use crate::camera::CameraHandle;
use crate::config::Config;

pub struct Orchestrator {
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	cancel: CancellationToken,
	wake_server_config: Option<bairelay_wake_server::WakeServerConfig>,
	push_listener_config: Option<crate::config::PushListenerConfig>,
	webhook_config: Option<crate::config::WebhookConfig>,
	mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
	topic_prefix: String,
}

impl Orchestrator {
	pub fn new(
		config: Config,
		cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
	) -> Self {
		Self::with_bcmedia_dump(config, cancel, mqtt_client, None)
	}

	pub fn with_bcmedia_dump(
		config: Config,
		cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	) -> Self {
		Self::with_bcmedia_dump_and_discovery(config, cancel, mqtt_client, bcmedia_dump, None)
	}

	pub fn with_bcmedia_dump_and_discovery(
		config: Config,
		cancel: CancellationToken,
		mqtt_client: Option<bairelay_mqtt::SharedMqttClient>,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
		discovery_publisher: Option<bairelay_mqtt::DiscoveryPublisher>,
	) -> Self {
		let topic_prefix = config
			.mqtt
			.as_ref()
			.map(|m| m.topic_prefix.clone())
			.unwrap_or_else(|| "bairelay".to_string());

		let prune_grace = Duration::from_secs(config.stream_prune_grace_secs);

		let wake_server_config = config.wake_server.clone();
		let push_listener_config = config.push_listener.clone();
		let webhook_config = config.webhook.clone();
		// An unparseable address only turns arming off here: binding the listener stops startup.
		let webhook_target = webhook_config.as_ref().filter(|w| w.enable).and_then(|w| {
			crate::webhook_listener::WebhookTarget::from_config(w, &config.bind_addr)
				.map_err(|e| tracing::warn!(error = %format!("{e:#}"), "Webhook arming disabled"))
				.ok()
		});

		let cameras = config
			.cameras
			.into_iter()
			.filter(|c| c.enabled)
			.map(|cam_config| {
				let name = cam_config.name.clone();
				let mut handle = CameraHandle::with_bcmedia_dump_and_prefix(
					cam_config,
					cancel.clone(),
					mqtt_client.clone(),
					topic_prefix.clone(),
					bcmedia_dump.clone(),
				)
				.with_prune_grace(prune_grace);
				if let Some(ref target) = webhook_target {
					handle = handle.with_webhook_target(target.clone());
				}
				if let Some(ref publisher) = discovery_publisher {
					handle = handle.with_discovery_publisher(publisher.clone());
				}
				(name, Arc::new(handle))
			})
			.collect();

		Self {
			cameras: Arc::new(cameras),
			cancel,
			wake_server_config,
			push_listener_config,
			webhook_config,
			mqtt_client,
			topic_prefix,
		}
	}

	pub fn wake_server_config(&self) -> Option<&bairelay_wake_server::WakeServerConfig> {
		self.wake_server_config.as_ref()
	}

	pub fn push_listener_config(&self) -> Option<&crate::config::PushListenerConfig> {
		self.push_listener_config.as_ref()
	}

	pub fn webhook_config(&self) -> Option<&crate::config::WebhookConfig> {
		self.webhook_config.as_ref()
	}

	pub fn mqtt_client(&self) -> Option<&bairelay_mqtt::SharedMqttClient> {
		self.mqtt_client.as_ref()
	}

	pub fn topic_prefix(&self) -> &str {
		&self.topic_prefix
	}

	pub fn camera_count(&self) -> usize {
		self.cameras.len()
	}

	pub fn get_camera(&self, name: &str) -> Option<&Arc<CameraHandle>> {
		self.cameras.get(name)
	}

	pub fn cameras(&self) -> impl Iterator<Item = &Arc<CameraHandle>> {
		self.cameras.values()
	}

	pub fn cameras_arc(&self) -> Arc<HashMap<String, Arc<CameraHandle>>> {
		Arc::clone(&self.cameras)
	}

	pub fn cancel_token(&self) -> &CancellationToken {
		&self.cancel
	}

	/// Returns only after shutdown is requested: an early exit 0 would defeat `Restart=on-failure`.
	pub async fn run(&self) {
		let mut set = tokio::task::JoinSet::new();

		for (name, camera) in self.cameras.iter() {
			let cam = Arc::clone(camera);
			let name = name.clone();
			set.spawn(async move {
				tracing::info!(camera = %name, "Starting camera task");
				cam.run().await;
			});
		}

		while let Some(result) = set.join_next().await {
			if let Err(e) = result {
				tracing::error!("Camera task panicked: {}", e);
			}
		}
		self.cancel.cancelled().await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::config::test_helpers::minimal_camera_config;

	fn two_camera_config() -> Config {
		let mut cfg = Config::default();
		cfg.cameras.push(minimal_camera_config("alpha"));
		cfg.cameras.push(minimal_camera_config("beta"));
		cfg
	}

	#[test]
	fn new_collects_every_enabled_camera() {
		let cfg = two_camera_config();
		let cancel = CancellationToken::new();
		let orch = Orchestrator::new(cfg, cancel, None);
		assert_eq!(orch.camera_count(), 2);
		assert!(orch.get_camera("alpha").is_some());
		assert!(orch.get_camera("beta").is_some());
		assert!(orch.get_camera("nope").is_none());
	}

	#[test]
	fn new_skips_disabled_cameras() {
		let mut cfg = two_camera_config();
		cfg.cameras[1].enabled = false;
		let cancel = CancellationToken::new();
		let orch = Orchestrator::new(cfg, cancel, None);
		assert_eq!(orch.camera_count(), 1);
		assert!(orch.get_camera("alpha").is_some());
		assert!(orch.get_camera("beta").is_none());
	}

	#[test]
	fn cameras_iterator_and_arc_accessor_agree() {
		let cfg = two_camera_config();
		let cancel = CancellationToken::new();
		let orch = Orchestrator::new(cfg, cancel.clone(), None);
		let iter_count = orch.cameras().count();
		let arc_count = orch.cameras_arc().len();
		assert_eq!(iter_count, arc_count);
		assert_eq!(iter_count, 2);
		assert!(!orch.cancel_token().is_cancelled());
		cancel.cancel();
		assert!(orch.cancel_token().is_cancelled());
	}

	#[test]
	fn orchestrator_getters_round_trip() {
		let mut cfg = two_camera_config();
		cfg.mqtt = Some(crate::config::MqttServerConfig {
			broker_addr: "127.0.0.1".to_string(),
			port: 1883,
			credentials: None,
			tls: None,
			ca: None,
			client_auth: None,
			topic_prefix: "myprefix".to_string(),
			discovery: None,
		});
		cfg.wake_server = Some(bairelay_wake_server::WakeServerConfig {
			enable: true,
			..Default::default()
		});
		cfg.push_listener = Some(crate::config::PushListenerConfig {
			enable: true,
			push_listener_addr: None,
			push_listener_port: 443,
			motion_wake_hold_secs: 30.0,
		});
		cfg.webhook = Some(crate::config::WebhookConfig {
			enable: true,
			webhook_port: 9090,
			..Default::default()
		});
		let cancel = CancellationToken::new();
		let orch = Orchestrator::new(cfg, cancel, None);
		assert_eq!(orch.webhook_config().unwrap().webhook_port, 9090);
		assert!(orch.wake_server_config().is_some());
		assert!(orch.wake_server_config().unwrap().enable);
		assert!(orch.push_listener_config().is_some());
		assert_eq!(orch.push_listener_config().unwrap().push_listener_port, 443);
		assert!(orch.mqtt_client().is_none());
		assert_eq!(orch.topic_prefix(), "myprefix");
	}

	#[tokio::test]
	async fn webhook_target_follows_the_enabled_block() {
		let block = |enable: bool, addr: &str| crate::config::WebhookConfig {
			enable,
			webhook_addr: Some(addr.to_string()),
			..Default::default()
		};
		for (webhook, want) in [
			(Some(block(true, "192.0.2.5")), true),
			(Some(block(false, "192.0.2.5")), false),
			(Some(block(true, "nope")), false),
			(None, false),
		] {
			let mut cfg = crate::config::test_helpers::two_camera_config();
			cfg.webhook = webhook.clone();
			let orch = Orchestrator::new(cfg, CancellationToken::new(), None);
			for cam in orch.cameras() {
				assert_eq!(cam.webhook_target().is_some(), want, "{webhook:?}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn run_with_no_cameras_waits_for_shutdown() {
		let cancel = CancellationToken::new();
		let orch = Orchestrator::new(Config::default(), cancel.clone(), None);
		let run = orch.run();
		tokio::pin!(run);
		assert!(
			tokio::time::timeout(std::time::Duration::from_secs(3600), &mut run)
				.await
				.is_err(),
			"run() returned before shutdown"
		);
		cancel.cancel();
		run.await;
	}

	#[tokio::test]
	async fn run_returns_when_cancel_fires_with_unroutable_cameras() {
		// Loopback port 1 refuses at once.
		let mut cfg = two_camera_config();
		for cam in &mut cfg.cameras {
			cam.address = Some("127.0.0.1:1".to_string());
		}
		let cancel = CancellationToken::new();
		let orch = Orchestrator::new(cfg, cancel.clone(), None);
		let run_fut = orch.run();
		let cancel_fut = async {
			tokio::time::sleep(std::time::Duration::from_millis(200)).await;
			cancel.cancel();
		};
		let both = async { tokio::join!(cancel_fut, run_fut) };
		tokio::time::timeout(std::time::Duration::from_secs(10), both)
			.await
			.expect("run() returns after the cancel");
	}
}
