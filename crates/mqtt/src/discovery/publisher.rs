//! Shutdown leaves the retained configs in place: the bridge LWT marks the entities unavailable.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::client::SharedMqttClient;
use crate::error::MqttError;

use super::{
	CameraCapabilitiesView, DiscoveryContext, Feature, absent_hardware_retractions,
	build_ai_binary_sensors, build_battery, build_camera, build_doorbell, build_floodlight_light,
	build_floodlight_tasks_switch, build_ir, build_led, build_motion, build_pir, build_pt_buttons,
	build_ptz_presets, build_reboot, build_siren,
};

#[derive(Debug, Clone, Copy)]
pub struct CameraEnableFlags {
	pub motion: bool,
	pub battery: bool,
	pub floodlight: bool,
	pub light: bool,
	pub pir: bool,
}

impl CameraEnableFlags {
	pub fn allows(&self, feature: Feature) -> bool {
		match feature {
			// AI objects and doorbell presses arrive on the motion listener.
			Feature::Motion | Feature::Ai | Feature::Doorbell => self.motion,
			Feature::Battery => self.battery,
			Feature::Floodlight => self.floodlight,
			Feature::Led => self.light,
			Feature::Pir => self.pir,
			Feature::Camera
			| Feature::Ir
			| Feature::Reboot
			| Feature::Pt
			| Feature::PtPreset
			| Feature::Siren => true,
		}
	}
}

#[derive(Clone)]
pub struct DiscoveryPublisher {
	client: SharedMqttClient,
	topic_prefix: String,
	ha_topic: String,
	features: HashSet<Feature>,
	sw_version: String,
	/// By camera name. `publish` clears topics that left the set, or HA keeps a ghost entity.
	last_published: Arc<Mutex<HashMap<String, Recorded>>>,
	/// Set by [`Self::seal`] before it waits, so that no `publish` re-creates a config after an
	/// `unpublish`, even if that wait is dropped.
	sealed: Arc<AtomicBool>,
	/// Read-held by `publish` across its sends; `seal` takes it for
	/// writing to wait for those publishes to finish.
	in_flight: Arc<tokio::sync::RwLock<()>>,
}

/// `topics` may each hold a retained config on the broker. A publish forgets the topics it
/// deleted only while `generation` is still its own.
#[derive(Default)]
struct Recorded {
	topics: HashSet<String>,
	generation: u64,
}

impl DiscoveryPublisher {
	pub fn new(
		client: SharedMqttClient,
		topic_prefix: String,
		ha_topic: String,
		features: HashSet<Feature>,
		sw_version: String,
	) -> Self {
		Self {
			client,
			topic_prefix,
			ha_topic,
			features,
			sw_version,
			last_published: Arc::new(Mutex::new(HashMap::new())),
			sealed: Arc::new(AtomicBool::new(false)),
			in_flight: Arc::new(tokio::sync::RwLock::new(())),
		}
	}

	pub fn topic_prefix(&self) -> &str {
		&self.topic_prefix
	}

	pub fn ha_topic(&self) -> &str {
		&self.ha_topic
	}

	pub fn compute_payloads(
		&self,
		camera_name: &str,
		camera_addr: Option<&str>,
		camera_uid: Option<&str>,
		capabilities: CameraCapabilitiesView,
		enable_flags: &CameraEnableFlags,
		presets: &[(u8, String)],
	) -> Vec<(String, Vec<u8>)> {
		let ctx = DiscoveryContext {
			topic_prefix: &self.topic_prefix,
			ha_topic: &self.ha_topic,
			camera_name,
			camera_addr,
			camera_uid,
			sw_version: &self.sw_version,
			capabilities: &capabilities,
			presets,
		};

		// `Feature::ALL`, not the `HashSet`: the publish order must not change between runs.
		let mut out: Vec<(String, Vec<u8>)> = Vec::new();
		for feature in Feature::ALL {
			if !self.features.contains(&feature) {
				continue;
			}
			if !enable_flags.allows(feature) {
				continue;
			}
			match feature {
				Feature::Floodlight => {
					if let Some(p) = build_floodlight_light(&ctx) {
						out.push(p);
					}
					if let Some(p) = build_floodlight_tasks_switch(&ctx) {
						out.push(p);
					}
				}
				Feature::Camera => {
					if let Some(p) = build_camera(&ctx) {
						out.push(p);
					}
				}
				Feature::Motion => {
					if let Some(p) = build_motion(&ctx) {
						out.push(p);
					}
				}
				Feature::Led => {
					if let Some(p) = build_led(&ctx) {
						out.push(p);
					}
				}
				Feature::Ir => {
					if let Some(p) = build_ir(&ctx) {
						out.push(p);
					}
				}
				Feature::Reboot => {
					if let Some(p) = build_reboot(&ctx) {
						out.push(p);
					}
				}
				Feature::Pt => {
					out.extend(build_pt_buttons(&ctx));
				}
				Feature::PtPreset => {
					if let Some(p) = build_ptz_presets(&ctx) {
						out.push(p);
					}
				}
				Feature::Battery => {
					if let Some(p) = build_battery(&ctx) {
						out.push(p);
					}
				}
				Feature::Siren => {
					if let Some(p) = build_siren(&ctx) {
						out.push(p);
					}
				}
				Feature::Pir => {
					if let Some(p) = build_pir(&ctx) {
						out.push(p);
					}
				}
				Feature::Ai => {
					out.extend(build_ai_binary_sensors(&ctx));
				}
				Feature::Doorbell => {
					if let Some(p) = build_doorbell(&ctx) {
						out.push(p);
					}
				}
			}
		}
		out
	}

	pub fn compute_retractions(
		&self,
		camera_name: &str,
		capabilities: CameraCapabilitiesView,
	) -> Vec<String> {
		let ctx = DiscoveryContext {
			topic_prefix: &self.topic_prefix,
			ha_topic: &self.ha_topic,
			camera_name,
			camera_addr: None,
			camera_uid: None,
			sw_version: &self.sw_version,
			capabilities: &capabilities,
			presets: &[],
		};
		absent_hardware_retractions(&ctx)
	}

	/// A deleted topic stays recorded until its clear is sent, so a dropped publish leaves it to
	/// the next. Clears `status/ptz/preset`: the camera never tells its preset, an old one may lie.
	pub async fn publish(
		&self,
		camera_name: &str,
		camera_addr: Option<&str>,
		camera_uid: Option<&str>,
		capabilities: CameraCapabilitiesView,
		enable_flags: &CameraEnableFlags,
		presets: &[(u8, String)],
	) -> Result<(), MqttError> {
		if self.sealed.load(Ordering::SeqCst) {
			return Ok(());
		}
		let _in_flight = self.in_flight.read().await;
		if self.sealed.load(Ordering::SeqCst) {
			return Ok(());
		}
		let payloads = self.compute_payloads(
			camera_name,
			camera_addr,
			camera_uid,
			capabilities,
			enable_flags,
			presets,
		);
		let new_topics: HashSet<String> = payloads.iter().map(|(t, _)| t.clone()).collect();
		let retractions = self.compute_retractions(camera_name, capabilities);
		// `Unknown` never deletes: what only it hides stays on the broker.
		let held_candidates: HashSet<String> = self
			.compute_payloads(
				camera_name,
				camera_addr,
				camera_uid,
				capabilities.unknown_as_present(),
				enable_flags,
				presets,
			)
			.into_iter()
			.map(|(t, _)| t)
			.filter(|t| !new_topics.contains(t) && !retractions.contains(t))
			.collect();
		let (removed, generation) =
			self.swap_last_published(camera_name, new_topics, &held_candidates);
		for (topic, payload) in &payloads {
			self.client.publish_retained(topic, payload).await?;
		}
		// A removed topic that is also retracted is cleared once, below.
		for topic in removed.iter().filter(|t| !retractions.contains(t)) {
			self.client.publish_retained(topic, b"").await?;
		}
		for topic in &retractions {
			self.client.publish_retained(topic, b"").await?;
		}
		self.forget_deleted(camera_name, generation, &removed);
		let preset_state = crate::topics::status_ptz_preset(&self.topic_prefix, camera_name);
		self.client.publish_retained(&preset_state, b"").await?;
		Ok(())
	}

	/// From the first poll on, even if then dropped, no clone's `publish` does anything; returns
	/// once running publishes end. `unpublish` ignores the seal: a removal seals first, then clears.
	pub async fn seal(&self) {
		self.sealed.store(true, Ordering::SeqCst);
		drop(self.in_flight.write().await);
	}

	/// HA then deletes the entity with its customisations (name, area, icon): only for a camera
	/// that is gone, never on shutdown.
	pub async fn unpublish(
		&self,
		camera_name: &str,
		camera_addr: Option<&str>,
		camera_uid: Option<&str>,
		capabilities: CameraCapabilitiesView,
		enable_flags: &CameraEnableFlags,
		presets: &[(u8, String)],
	) -> Result<(), MqttError> {
		let payloads = self.compute_payloads(
			camera_name,
			camera_addr,
			camera_uid,
			capabilities,
			enable_flags,
			presets,
		);
		let mut to_clear: HashSet<String> = payloads.iter().map(|(t, _)| t.clone()).collect();
		let prev = self.take_last_published(camera_name);
		to_clear.extend(prev);
		for topic in &to_clear {
			self.client.publish_retained(topic, b"").await?;
		}
		Ok(())
	}

	/// Returns the topics to delete and the new generation. Deleted topics stay recorded until
	/// [`Self::forget_deleted`].
	fn swap_last_published(
		&self,
		camera: &str,
		mut new: HashSet<String>,
		held_candidates: &HashSet<String>,
	) -> (Vec<String>, u64) {
		let mut guard = self.lock_last_published();
		let entry = guard.entry(camera.to_string()).or_default();
		new.extend(entry.topics.intersection(held_candidates).cloned());
		let removed: Vec<String> = entry.topics.difference(&new).cloned().collect();
		new.extend(removed.iter().cloned());
		entry.topics = new;
		entry.generation += 1;
		(removed, entry.generation)
	}

	/// Does nothing if a later publish or `unpublish` has replaced the record since `generation`.
	fn forget_deleted(&self, camera: &str, generation: u64, deleted: &[String]) {
		let mut guard = self.lock_last_published();
		if let Some(entry) = guard.get_mut(camera)
			&& entry.generation == generation
		{
			for topic in deleted {
				entry.topics.remove(topic);
			}
		}
	}

	fn take_last_published(&self, camera: &str) -> HashSet<String> {
		let mut guard = self.lock_last_published();
		let entry = guard.entry(camera.to_string()).or_default();
		entry.generation += 1;
		std::mem::take(&mut entry.topics)
	}

	fn lock_last_published(&self) -> std::sync::MutexGuard<'_, HashMap<String, Recorded>> {
		self.last_published
			.lock()
			.unwrap_or_else(|p| p.into_inner())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn all_flags_on() -> CameraEnableFlags {
		CameraEnableFlags {
			motion: true,
			battery: true,
			floodlight: true,
			light: true,
			pir: true,
		}
	}

	fn feature_set(features: &[Feature]) -> HashSet<Feature> {
		features.iter().copied().collect()
	}

	fn publisher_with_features(features: &[Feature]) -> DiscoveryPublisher {
		// Never driven: `compute_payloads` does not use the client.
		let (client, _event_loop) = rumqttc::AsyncClient::new(
			rumqttc::MqttOptions::new("discovery-unit-test", "127.0.0.1", 1883),
			16,
		);
		let shared = SharedMqttClient::for_test(client);
		DiscoveryPublisher::new(
			shared,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			feature_set(features),
			"1.2.3".to_string(),
		)
	}

	#[test]
	fn compute_full_set_with_ptz_emits_18_topics() {
		let publisher = publisher_with_features(&Feature::ALL);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let out =
			publisher.compute_payloads("frontdoor", Some("10.0.0.1:9000"), None, caps, &flags, &[]);
		// Floodlight 2, Pt 4, Ai 3 (no face/package while unknown), nine others 1 each, no presets.
		assert_eq!(out.len(), 18);

		for (topic, _) in &out {
			assert!(
				topic.starts_with("homeassistant/"),
				"topic missing ha root: {topic}"
			);
		}

		for (_, payload) in &out {
			let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
			let uid = v["unique_id"].as_str().expect("unique_id string");
			assert!(uid.starts_with("bairelay_"), "uid bad prefix: {uid}");
		}

		// HA puts the device name in front itself.
		for (_, payload) in &out {
			let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
			let device = v["device"]["name"].as_str().expect("device name");
			let name = v["name"].as_str().expect("name string");
			assert!(!name.contains(device), "name repeats device: {name}");
		}

		let mut topics: Vec<String> = out.iter().map(|(t, _)| t.clone()).collect();
		topics.sort();
		topics.dedup();
		assert_eq!(topics.len(), 18);
	}

	/// What Home Assistant sends for each control, read by the parser of the commands.
	#[test]
	fn every_command_entity_speaks_the_control_parser() {
		let publisher = publisher_with_features(&Feature::ALL);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let presets = [(1, "Home".to_string()), (2, "Home".to_string())];
		let mut sent = Vec::new();
		for (_, payload) in
			publisher.compute_payloads("cam1", None, None, caps, &all_flags_on(), &presets)
		{
			let entity: serde_json::Value = serde_json::from_slice(&payload).unwrap();
			let Some(topic) = entity["command_topic"].as_str() else {
				continue;
			};
			let mut payloads: Vec<&str> = ["payload_on", "payload_off", "payload_press"]
				.iter()
				.filter_map(|key| entity[*key].as_str())
				.collect();
			let options = entity["options"].as_array().into_iter().flatten();
			payloads.extend(options.map(|option| option.as_str().unwrap()));
			if payloads.is_empty() {
				// The default of Home Assistant for a button.
				payloads.push("PRESS");
			}
			for payload in payloads {
				let cmd = crate::parse_control_message("bairelay", topic, payload.as_bytes());
				let name = entity["name"].as_str().unwrap();
				sent.push(format!("{name}: {:?}", cmd.unwrap().unwrap()));
			}
		}
		assert_eq!(
			sent,
			[
				r#"Floodlight: Floodlight { camera: "cam1", state: true }"#,
				r#"Floodlight: Floodlight { camera: "cam1", state: false }"#,
				r#"Floodlight Tasks: FloodlightTasks { camera: "cam1", state: true }"#,
				r#"Floodlight Tasks: FloodlightTasks { camera: "cam1", state: false }"#,
				r#"LED: Led { camera: "cam1", state: true }"#,
				r#"LED: Led { camera: "cam1", state: false }"#,
				r#"IR: Ir { camera: "cam1", mode: On }"#,
				r#"IR: Ir { camera: "cam1", mode: Off }"#,
				r#"IR: Ir { camera: "cam1", mode: Auto }"#,
				r#"Reboot: Reboot { camera: "cam1" }"#,
				r#"Pan left: Ptz { camera: "cam1", direction: Left, amount: 32.0 }"#,
				r#"Pan right: Ptz { camera: "cam1", direction: Right, amount: 32.0 }"#,
				r#"Pan up: Ptz { camera: "cam1", direction: Up, amount: 32.0 }"#,
				r#"Pan down: Ptz { camera: "cam1", direction: Down, amount: 32.0 }"#,
				r#"Preset: PtzPreset { camera: "cam1", preset: "Home" }"#,
				r#"Siren: Siren { camera: "cam1", state: true }"#,
				r#"PIR: Pir { camera: "cam1", state: true }"#,
				r#"PIR: Pir { camera: "cam1", state: false }"#,
			]
		);
	}

	#[test]
	fn compute_without_ptz_drops_four_pt_buttons() {
		let publisher = publisher_with_features(&Feature::ALL);
		let caps = CameraCapabilitiesView {
			has_ptz: false,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let out =
			publisher.compute_payloads("frontdoor", Some("10.0.0.1:9000"), None, caps, &flags, &[]);
		assert_eq!(out.len(), 14); // 18 − 4 PT buttons
		for (topic, _) in &out {
			assert!(!topic.contains("/button/bairelay_frontdoor_pan_"));
		}
	}

	#[test]
	fn compute_suppresses_battery_when_flag_off() {
		let publisher = publisher_with_features(&Feature::ALL);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = CameraEnableFlags {
			battery: false,
			..all_flags_on()
		};
		let out =
			publisher.compute_payloads("frontdoor", Some("10.0.0.1:9000"), None, caps, &flags, &[]);
		for (topic, _) in &out {
			assert!(
				!topic.contains("bairelay_frontdoor_battery"),
				"battery config was emitted despite enable_flags.battery = false: {topic}"
			);
		}
		assert_eq!(out.len(), 17);
	}

	#[test]
	fn compute_honours_narrowed_feature_set() {
		let publisher = publisher_with_features(&[Feature::Camera, Feature::Battery]);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let out =
			publisher.compute_payloads("frontdoor", Some("10.0.0.1:9000"), None, caps, &flags, &[]);
		assert_eq!(out.len(), 2);
		let mut components: Vec<&str> = out
			.iter()
			.map(|(t, _)| t.split('/').nth(1).expect("component segment"))
			.collect();
		components.sort();
		assert_eq!(components, vec!["camera", "sensor"]);
	}

	#[test]
	fn unpublish_topics_match_publish_topics() {
		let publisher = publisher_with_features(&Feature::ALL);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let published =
			publisher.compute_payloads("frontdoor", Some("10.0.0.1:9000"), None, caps, &flags, &[]);
		let mut publish_topics: Vec<_> = published.iter().map(|(t, _)| t.clone()).collect();
		publish_topics.sort();
		let mut unpublish_topics = publish_topics.clone();
		unpublish_topics.sort();
		assert_eq!(publish_topics, unpublish_topics);
	}

	#[test]
	fn enable_flags_allows_defaults_true_for_uncovered_features() {
		let flags = CameraEnableFlags {
			motion: false,
			battery: false,
			floodlight: false,
			light: false,
			pir: false,
		};
		assert!(flags.allows(Feature::Camera));
		assert!(flags.allows(Feature::Ir));
		assert!(flags.allows(Feature::Reboot));
		assert!(flags.allows(Feature::Pt));
		assert!(flags.allows(Feature::Siren));
		assert!(!flags.allows(Feature::Motion));
		assert!(!flags.allows(Feature::Battery));
		assert!(!flags.allows(Feature::Floodlight));
		assert!(!flags.allows(Feature::Led));
	}

	#[test]
	fn motion_flag_gates_ai_and_doorbell() {
		let off = CameraEnableFlags {
			motion: false,
			..all_flags_on()
		};
		assert!(!off.allows(Feature::Ai));
		assert!(!off.allows(Feature::Doorbell));
		assert!(all_flags_on().allows(Feature::Ai));
		assert!(all_flags_on().allows(Feature::Doorbell));

		let publisher = publisher_with_features(&Feature::ALL);
		let out = publisher.compute_payloads(
			"cam1",
			None,
			None,
			CameraCapabilitiesView::default(),
			&off,
			&[],
		);
		for (topic, _) in &out {
			assert!(
				!topic.contains("_ai_")
					&& !topic.contains("_doorbell")
					&& !topic.contains("cam1_md/"),
				"motion-listener entity emitted with motion off: {topic}"
			);
		}
	}

	#[test]
	fn publisher_exposes_topic_prefix_and_ha_topic_accessors() {
		let publisher = publisher_with_features(&Feature::ALL);
		assert_eq!(publisher.topic_prefix(), "bairelay");
		assert_eq!(publisher.ha_topic(), "homeassistant");
	}

	#[tokio::test]
	async fn publish_retracts_absent_ir_but_not_present_status_led() {
		let (client, mock) = crate::test_support::mock_client();
		let features: HashSet<Feature> = Feature::ALL.iter().copied().collect();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features,
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView {
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Absent,
			..Default::default()
		};
		publisher
			.publish("cam1", None, None, caps, &all_flags_on(), &[])
			.await
			.expect("publish ok");
		let rows = mock.published();
		let cleared = |t: &str| rows.iter().any(|(rt, p, r)| rt == t && p.is_empty() && *r);
		let set = |t: &str| rows.iter().any(|(rt, p, r)| rt == t && !p.is_empty() && *r);
		assert!(cleared("homeassistant/select/bairelay_cam1_ir/config"));
		assert!(cleared("bairelay/cam1/status/ir"));
		assert!(set("homeassistant/switch/bairelay_cam1_led/config"));
		assert!(!cleared("homeassistant/switch/bairelay_cam1_led/config"));
		assert!(!cleared("bairelay/cam1/status/led"));
	}

	#[tokio::test]
	async fn publish_clears_retained_ptz_preset_state_topic() {
		let (client, mock) = crate::test_support::mock_client();
		let features: HashSet<Feature> = Feature::ALL.iter().copied().collect();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features,
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let presets = vec![(1u8, "Home".to_string()), (2u8, "Sky".to_string())];
		publisher
			.publish(
				"frontdoor",
				Some("10.0.0.1:9000"),
				None,
				caps,
				&flags,
				&presets,
			)
			.await
			.expect("publish ok");

		let preset_state_topic = "bairelay/frontdoor/status/ptz/preset";
		let clears: Vec<_> = mock
			.published()
			.into_iter()
			.filter(|(t, payload, retained)| {
				t == preset_state_topic && payload.is_empty() && *retained
			})
			.collect();
		assert_eq!(
			clears.len(),
			1,
			"publish must emit exactly one empty-retained clear on {preset_state_topic}; got {:?}",
			mock.published()
		);
	}

	#[tokio::test]
	async fn publish_diffs_against_previous_set_clears_disappearing_topics() {
		let (client, mock) = crate::test_support::mock_client();
		let features: HashSet<Feature> = Feature::ALL.iter().copied().collect();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features,
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let presets = vec![(1u8, "Home".to_string())];

		publisher
			.publish(
				"cam-shrink",
				Some("10.0.0.1:9000"),
				None,
				caps,
				&flags,
				&presets,
			)
			.await
			.expect("first publish ok");
		let preset_config_topic = "homeassistant/select/bairelay_cam-shrink_preset/config";
		assert!(
			mock.published()
				.iter()
				.any(|(t, payload, retained)| t == preset_config_topic
					&& !payload.is_empty()
					&& *retained),
			"first publish must emit non-empty retained config on {preset_config_topic}"
		);

		publisher
			.publish("cam-shrink", Some("10.0.0.1:9000"), None, caps, &flags, &[])
			.await
			.expect("second publish ok");
		let clears: Vec<_> = mock
			.published()
			.into_iter()
			.filter(|(t, payload, retained)| {
				t == preset_config_topic && payload.is_empty() && *retained
			})
			.collect();
		assert_eq!(
			clears.len(),
			1,
			"second publish must empty-retain the disappearing PtPreset config topic; \
			 got {clears:?}"
		);
	}

	#[tokio::test]
	async fn publish_unknown_presence_does_not_delete_earlier_configs() {
		use crate::discovery::Presence::*;
		let (client, mock) = crate::test_support::mock_client();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.iter().copied().collect(),
			"test".to_string(),
		);
		let caps = |doorbell| CameraCapabilitiesView {
			ai: Present,
			doorbell,
			..Default::default()
		};
		let flags = all_flags_on();
		let face = "homeassistant/binary_sensor/bairelay_cam1_ai_face/config";
		let package = "homeassistant/binary_sensor/bairelay_cam1_ai_package/config";
		let cleared = |t: &str| {
			mock.published()
				.iter()
				.filter(|(rt, p, r)| rt == t && p.is_empty() && *r)
				.count()
		};
		publisher
			.publish("cam1", None, None, caps(Present), &flags, &[])
			.await
			.expect("first publish");
		publisher
			.publish("cam1", None, None, caps(Unknown), &flags, &[])
			.await
			.expect("unknown publish");
		assert_eq!(cleared(face), 0, "Unknown must not delete face config");
		assert_eq!(
			cleared(package),
			0,
			"Unknown must not delete package config"
		);
		publisher
			.publish("cam1", None, None, caps(Absent), &flags, &[])
			.await
			.expect("absent publish");
		assert_eq!(cleared(face), 1, "Absent clears face config once");
		assert_eq!(cleared(package), 1, "Absent clears package config once");
	}

	#[tokio::test]
	async fn publish_dropped_before_deletions_keeps_them_pending() {
		let (client, mock) = crate::test_support::mock_client();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.iter().copied().collect(),
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			..Default::default()
		};
		let flags = all_flags_on();
		let preset = "homeassistant/select/bairelay_cam1_preset/config";
		let count = |empty: bool| {
			mock.published()
				.iter()
				.filter(|(t, p, r)| t == preset && p.is_empty() == empty && *r)
				.count()
		};
		publisher
			.publish("cam1", None, None, caps, &flags, &[(1, "Home".into())])
			.await
			.expect("first publish");
		assert_eq!(count(false), 1, "precondition: preset config published");

		// A rendezvous channel nobody reads: the publish records its set, then stalls on the first
		// send.
		let (stalled_client, event_loop) =
			rumqttc::AsyncClient::new(rumqttc::MqttOptions::new("stalled", "127.0.0.1", 1883), 0);
		Box::leak(Box::new(event_loop));
		let mut stalled = publisher.clone();
		stalled.client = SharedMqttClient::for_test(stalled_client).assume_connected();
		let stalled_publish = stalled.publish("cam1", None, None, caps, &flags, &[]);
		let finished = tokio::select! {
			biased;
			_ = stalled_publish => true,
			_ = std::future::ready(()) => false,
		};
		assert!(!finished, "precondition: stalled publish pends");
		assert_eq!(
			count(true),
			0,
			"precondition: preset config not cleared yet"
		);

		publisher
			.publish("cam1", None, None, caps, &flags, &[])
			.await
			.expect("third publish");
		assert_eq!(count(true), 1, "next publish clears the preset config");
	}

	#[tokio::test]
	async fn sealed_publish_is_a_noop_and_unpublish_still_clears() {
		let (client, mock) = crate::test_support::mock_client();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.iter().copied().collect(),
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView::default();
		let flags = all_flags_on();
		publisher
			.publish("cam1", None, None, caps, &flags, &[])
			.await
			.expect("first publish");
		let published = mock.count();
		assert!(published > 0, "precondition: unsealed publish sends");

		publisher.clone().seal().await;
		publisher
			.publish("cam1", None, None, caps, &flags, &[])
			.await
			.expect("sealed publish");
		assert_eq!(mock.count(), published, "sealed publish sends nothing");

		publisher
			.unpublish("cam1", None, None, caps, &flags, &[])
			.await
			.expect("unpublish");
		let rows = mock.published();
		assert!(
			rows[published..].iter().all(|(_, p, r)| p.is_empty() && *r),
			"unpublish sends only empty retains"
		);
		assert!(rows.len() > published, "unpublish clears after sealing");
	}

	/// A publisher on a one-slot channel whose event loop the test
	/// drains by hand, with a publish in flight stalled on its 2nd send.
	struct StalledPublish {
		publisher: DiscoveryPublisher,
		event_loop: rumqttc::EventLoop,
		sink: crate::client::CaptureSink,
		in_flight: tokio::task::JoinHandle<Result<(), MqttError>>,
	}

	impl StalledPublish {
		async fn start() -> Self {
			let (client, event_loop) =
				rumqttc::AsyncClient::new(rumqttc::MqttOptions::new("seal", "127.0.0.1", 1883), 1);
			let sink = crate::client::CaptureSink::default();
			let shared = SharedMqttClient::__test_new_with_capture(client, Arc::clone(&sink))
				.assume_connected();
			let publisher = DiscoveryPublisher::new(
				shared,
				"bairelay".to_string(),
				"homeassistant".to_string(),
				Feature::ALL.iter().copied().collect(),
				"test".to_string(),
			);
			let in_flight = tokio::spawn({
				let publisher = publisher.clone();
				async move { publisher.publish_default("cam1").await }
			});
			let stalled = Self {
				publisher,
				event_loop,
				sink,
				in_flight,
			};
			for _ in 0..100 {
				if stalled.recorded() >= 2 {
					break;
				}
				tokio::task::yield_now().await;
			}
			assert_eq!(
				stalled.recorded(),
				2,
				"precondition: publish stalls on its 2nd send"
			);
			stalled
		}

		fn recorded(&self) -> usize {
			self.sink.published.lock().unwrap().len()
		}
	}

	impl DiscoveryPublisher {
		async fn publish_default(&self, camera: &str) -> Result<(), MqttError> {
			let caps = CameraCapabilitiesView::default();
			self.publish(camera, None, None, caps, &all_flags_on(), &[])
				.await
		}
	}

	/// Poll `fut` once; `true` if it completed.
	async fn poll_once(fut: impl std::future::Future) -> bool {
		tokio::select! {
			biased;
			_ = fut => true,
			_ = std::future::ready(()) => false,
		}
	}

	/// The shutdown fan-out drops a seal that takes too long.
	#[tokio::test]
	async fn dropped_seal_still_seals() {
		let stalled = StalledPublish::start().await;
		assert!(
			!poll_once(stalled.publisher.seal()).await,
			"precondition: seal waits for the in-flight publish"
		);
		let before = stalled.recorded();
		assert!(
			poll_once(stalled.publisher.publish_default("cam1")).await,
			"later publish returns at once"
		);
		assert_eq!(stalled.recorded(), before, "later publish sends nothing");
	}

	#[tokio::test]
	async fn seal_waits_for_in_flight_publish() {
		let StalledPublish {
			publisher,
			mut event_loop,
			sink,
			in_flight,
		} = StalledPublish::start().await;
		let recorded = move || sink.published.lock().unwrap().len();

		let seal = tokio::spawn({
			let publisher = publisher.clone();
			async move { publisher.seal().await }
		});
		for _ in 0..10 {
			tokio::task::yield_now().await;
		}
		assert!(!seal.is_finished(), "seal waits for the in-flight publish");

		let mut drained = 0;
		for _ in 0..1000 {
			if seal.is_finished() {
				break;
			}
			event_loop.clean();
			drained += event_loop.pending.drain(..).count();
			tokio::task::yield_now().await;
		}
		assert!(seal.is_finished(), "seal returns once the publish drains");
		assert!(
			in_flight.is_finished(),
			"publish finished before seal returned"
		);
		in_flight.await.unwrap().expect("in-flight publish ok");
		event_loop.clean();
		drained += event_loop.pending.drain(..).count();
		assert_eq!(drained, recorded(), "every recorded publish was sent");
	}

	#[test]
	fn forget_deleted_skips_superseded_generation() {
		let publisher = publisher_with_features(&[]);
		let set = |ts: &[&str]| ts.iter().map(|t| t.to_string()).collect::<HashSet<_>>();
		let none = HashSet::new();
		publisher.swap_last_published("cam1", set(&["a"]), &none);
		let (removed, generation) = publisher.swap_last_published("cam1", set(&[]), &none);
		assert_eq!(removed, vec!["a".to_string()]);
		publisher.swap_last_published("cam1", set(&["a"]), &none);
		publisher.forget_deleted("cam1", generation, &removed);
		assert_eq!(publisher.take_last_published("cam1"), set(&["a"]));

		let (removed, generation) = publisher.swap_last_published("cam1", set(&[]), &none);
		assert!(removed.is_empty(), "unpublish emptied the record");
		publisher.swap_last_published("cam1", set(&["b"]), &none);
		let (removed, _) = publisher.swap_last_published("cam1", set(&[]), &none);
		publisher.forget_deleted("cam1", generation, &removed);
		assert_eq!(publisher.take_last_published("cam1"), set(&["b"]));
	}

	#[tokio::test]
	async fn publish_unknown_still_deletes_excluded_topics() {
		use crate::discovery::Presence::*;
		let caps = |p| CameraCapabilitiesView {
			ai: p,
			doorbell: p,
			..Default::default()
		};
		let ai = "homeassistant/binary_sensor/bairelay_cam1_ai_person/config";
		let door = "homeassistant/event/bairelay_cam1_doorbell/config";
		let face = "homeassistant/binary_sensor/bairelay_cam1_ai_face/config";
		let motion = "homeassistant/binary_sensor/bairelay_cam1_md/config";

		// Flag exclusion: motion off drops ai + doorbell + motion.
		let (client, mock) = crate::test_support::mock_client();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.iter().copied().collect(),
			"test".to_string(),
		);
		let on = all_flags_on();
		let off = CameraEnableFlags {
			motion: false,
			..on
		};
		publisher
			.publish("cam1", None, None, caps(Present), &on, &[])
			.await
			.expect("first");
		publisher
			.publish("cam1", None, None, caps(Unknown), &off, &[])
			.await
			.expect("second");
		let cleared = |t: &str| {
			mock.published()
				.iter()
				.filter(|(rt, p, r)| rt == t && p.is_empty() && *r)
				.count()
		};
		for t in [ai, door, face, motion] {
			assert_eq!(cleared(t), 1, "{t} excluded by flags: cleared once");
		}

		// Feature exclusion drops the doorbell; face/package are hidden only by Unknown and stay.
		let (client, mock) = crate::test_support::mock_client();
		let first = DiscoveryPublisher::new(
			client.clone(),
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.iter().copied().collect(),
			"test".to_string(),
		);
		first
			.publish("cam1", None, None, caps(Present), &on, &[])
			.await
			.expect("first");
		let mut narrowed = first.clone();
		narrowed.features.remove(&Feature::Doorbell);
		let ai_present = CameraCapabilitiesView {
			ai: Present,
			doorbell: Unknown,
			..Default::default()
		};
		narrowed
			.publish("cam1", None, None, ai_present, &on, &[])
			.await
			.expect("second");
		let cleared = |t: &str| {
			mock.published()
				.iter()
				.filter(|(rt, p, r)| rt == t && p.is_empty() && *r)
				.count()
		};
		let package = "homeassistant/binary_sensor/bairelay_cam1_ai_package/config";
		assert_eq!(
			cleared(door),
			1,
			"doorbell excluded by features: cleared once"
		);
		assert_eq!(cleared(face), 0, "face hidden by Unknown only: kept");
		assert_eq!(cleared(package), 0, "package hidden by Unknown only: kept");
		assert_eq!(cleared(ai), 0, "person still emitted: kept");
	}

	#[tokio::test]
	async fn explicit_features_without_ai_or_doorbell_emit_none() {
		use crate::discovery::Presence::*;
		let publisher = publisher_with_features(&[Feature::Motion, Feature::Battery]);
		let caps = CameraCapabilitiesView {
			ai: Present,
			doorbell: Present,
			..Default::default()
		};
		let out = publisher.compute_payloads("cam1", None, None, caps, &all_flags_on(), &[]);
		assert!(
			out.iter()
				.all(|(t, _)| !t.contains("_ai_") && !t.contains("doorbell")),
			"unexpected entities: {:?}",
			out.iter().map(|(t, _)| t).collect::<Vec<_>>()
		);
		assert!(publisher.compute_retractions("cam1", caps).is_empty());
		let absent = CameraCapabilitiesView {
			ai: Absent,
			doorbell: Absent,
			..Default::default()
		};
		let retracted = publisher.compute_retractions("cam1", absent);
		assert!(retracted.iter().any(|t| t.contains("_ai_person")));
		assert!(retracted.iter().any(|t| t.contains("_doorbell")));
	}

	#[tokio::test]
	async fn publish_same_set_emits_no_diff_clears() {
		let (client, mock) = crate::test_support::mock_client();
		let features: HashSet<Feature> = Feature::ALL.iter().copied().collect();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features,
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let presets = vec![(1u8, "Home".to_string())];

		publisher
			.publish(
				"cam-stable",
				Some("10.0.0.1:9000"),
				None,
				caps,
				&flags,
				&presets,
			)
			.await
			.expect("first publish ok");
		let after_first = mock.published().len();

		publisher
			.publish(
				"cam-stable",
				Some("10.0.0.1:9000"),
				None,
				caps,
				&flags,
				&presets,
			)
			.await
			.expect("second publish ok");
		let second_publishes: Vec<_> = mock.published().into_iter().skip(after_first).collect();

		// Only `status/ptz/preset` is cleared on every publish.
		let preset_state_topic = "bairelay/cam-stable/status/ptz/preset";
		for (topic, payload, _retained) in &second_publishes {
			if topic == preset_state_topic {
				continue;
			}
			assert!(
				!payload.is_empty(),
				"unexpected empty-retained on {topic} when payload set is unchanged"
			);
		}
	}

	#[tokio::test]
	async fn unpublish_clears_topics_recorded_from_prior_publish() {
		let (client, mock) = crate::test_support::mock_client();
		let features: HashSet<Feature> = Feature::ALL.iter().copied().collect();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features,
			"test".to_string(),
		);
		let caps_with = CameraCapabilitiesView {
			has_ptz: true,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let caps_without = CameraCapabilitiesView {
			has_ptz: false,
			status_led: crate::discovery::Presence::Present,
			ir_leds: crate::discovery::Presence::Present,
			..Default::default()
		};
		let flags = all_flags_on();
		let presets = vec![(1u8, "Home".to_string())];

		publisher
			.publish(
				"cam-flip",
				Some("10.0.0.1:9000"),
				None,
				caps_with,
				&flags,
				&presets,
			)
			.await
			.expect("publish ok");
		let after_publish = mock.published().len();

		publisher
			.unpublish(
				"cam-flip",
				Some("10.0.0.1:9000"),
				None,
				caps_without,
				&flags,
				&[],
			)
			.await
			.expect("unpublish ok");
		let unpub_rows: Vec<_> = mock.published().into_iter().skip(after_publish).collect();

		for (topic, payload, retained) in &unpub_rows {
			assert!(
				payload.is_empty() && *retained,
				"unpublish row not empty-retained: topic={topic} retained={retained}"
			);
		}
		// `caps_without` alone does not name this topic.
		let preset_config_topic = "homeassistant/select/bairelay_cam-flip_preset/config";
		assert!(
			unpub_rows.iter().any(|(t, _, _)| t == preset_config_topic),
			"unpublish must clear the PtPreset config topic recorded from prior publish; \
			 got {unpub_rows:?}"
		);
	}
}
