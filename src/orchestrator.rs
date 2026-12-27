use std::collections::HashMap;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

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
		let topic_prefix = crate::mqtt_loop::resolve_topic_prefix(&config);

		let wake_server_config = config.wake_server.clone();
		let push_listener_config = config.push_listener.clone();
		let webhook_config = config.webhook.clone();
		// Fails only for a config that `validate_config` has not checked.
		let webhook_target = webhook_config.as_ref().filter(|w| w.enable).and_then(|w| {
			crate::webhook_listener::WebhookTarget::from_config(w, config.bind_addr)
				.map_err(|e| tracing::warn!(error = %format!("{e:#}"), "Webhook arming disabled"))
				.ok()
		});

		let cameras = config
			.cameras
			.iter()
			.filter(|c| c.enabled)
			.map(|cam_config| {
				let name = cam_config.name.clone();
				let mut handle = CameraHandle::with_bcmedia_dump_and_prefix(
					cam_config.clone(),
					config.cloud_login(cam_config),
					cancel.clone(),
					mqtt_client.clone(),
					topic_prefix.clone(),
					bcmedia_dump.clone(),
				)
				.with_stream_prune_grace(config.stream_prune_grace_secs);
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
		let mut names = HashMap::new();

		for (name, camera) in self.cameras.iter() {
			let cam = Arc::clone(camera);
			let task = async move {
				tracing::info!(camera = %cam.name(), "Starting camera task");
				cam.run().await;
			};
			let task = set.spawn(task.instrument(camera_span(name)));
			names.insert(task.id(), name);
		}

		while let Some(result) = set.join_next().await {
			if let Err(e) = result {
				tracing::error!(camera = %names[&e.id()], "Camera task panicked: {e}");
			}
		}
		self.cancel.cancelled().await;
	}
}

/// Names the camera on the log lines of the library below it. An info span would be off with a
/// `warn` filter.
pub(crate) fn camera_span(name: &str) -> tracing::Span {
	tracing::error_span!("camera", name = %name)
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
	fn new_skips_disabled_cameras() {
		let mut cfg = two_camera_config();
		let mut disabled = minimal_camera_config("gamma");
		disabled.enabled = false;
		cfg.cameras.push(disabled);
		let orch = Orchestrator::new(cfg, CancellationToken::new(), None);
		assert_eq!(orch.camera_count(), 2);
		assert!(orch.get_camera("alpha").is_some());
		assert!(orch.get_camera("beta").is_some());
		assert!(orch.get_camera("gamma").is_none());
	}

	#[test]
	fn cameras_publish_under_the_configured_topic_prefix() {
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
		let orch = Orchestrator::new(cfg, CancellationToken::new(), None);
		assert_eq!(orch.get_camera("alpha").unwrap().topic_prefix(), "myprefix");
	}

	#[tokio::test]
	async fn only_a_cloud_camera_connects_with_the_account() {
		let config = crate::config::parse_config(
			r#"
			cloud_account = "owner@example.com"
			cloud_password = "secret"

			[[cameras]]
			name = "cloud"
			uid = "9527000TESTCAM00"
			username = "admin"
			discovery = "cloud"

			[[cameras]]
			name = "local"
			uid = "9527000TESTCAM01"
			username = "admin"
			password = "pw"
			"#,
		)
		.unwrap();
		let orch = Orchestrator::new(config.clone(), CancellationToken::new(), None);
		for (camera, want) in config.cameras.iter().zip([Some("owner@example.com"), None]) {
			let handle = orch.get_camera(&camera.name).unwrap();
			let daemon = handle.connect_options().await.unwrap();
			let oneshot = crate::oneshot::runner::connect_options(&config, camera).await;
			for (way, opts) in [("daemon", daemon), ("one-shot", oneshot.unwrap())] {
				let account = opts.cloud.map(|login| login.account);
				assert_eq!(account.as_deref(), want, "{way}: {}", camera.name);
			}
		}
	}

	#[tokio::test]
	async fn webhook_target_follows_the_enabled_block() {
		let block = |enable: bool| crate::config::WebhookConfig {
			enable,
			..Default::default()
		};
		for (webhook, want) in [
			(Some(block(true)), true),
			(Some(block(false)), false),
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

	#[test]
	fn an_unused_stream_ends_after_the_setting_or_by_power() {
		use crate::config::PowerSource::{Auto, Battery, Mains};
		for (setting, power, secs) in [
			(None, Battery, 10),
			(None, Mains, 30),
			(None, Auto, 10),
			(Some(0), Mains, 0),
			(Some(60), Battery, 60),
		] {
			let mut cfg = two_camera_config();
			cfg.stream_prune_grace_secs = setting;
			cfg.cameras[0].power = Some(power);
			let name = cfg.cameras[0].name.clone();
			let orch = Orchestrator::new(cfg, CancellationToken::new(), None);
			let grace = orch.get_camera(&name).unwrap().stream_prune_grace();
			assert_eq!(grace.as_secs(), secs, "{setting:?} {power:?}");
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
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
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
		let text = logs.text();
		for name in ["alpha", "beta"] {
			assert!(text.contains(&format!("camera{{name={name}}}")), "{text}");
		}
	}
}
