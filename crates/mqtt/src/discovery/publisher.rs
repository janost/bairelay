//! Shutdown leaves the retained configs in place: the bridge LWT marks the entities unavailable.

use std::collections::{HashMap, HashSet};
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
		}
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

	/// Does nothing if a later publish has replaced the record since `generation`.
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
		for (config, payload) in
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
				sent.push(format!("{config}: {:?}", cmd.unwrap().unwrap()));
			}
		}
		assert_eq!(
			sent,
			[
				r#"homeassistant/light/bairelay_cam1_floodlight/config: Floodlight { camera: "cam1", state: true }"#,
				r#"homeassistant/light/bairelay_cam1_floodlight/config: Floodlight { camera: "cam1", state: false }"#,
				r#"homeassistant/switch/bairelay_cam1_floodlight_tasks/config: FloodlightTasks { camera: "cam1", state: true }"#,
				r#"homeassistant/switch/bairelay_cam1_floodlight_tasks/config: FloodlightTasks { camera: "cam1", state: false }"#,
				r#"homeassistant/switch/bairelay_cam1_led/config: Led { camera: "cam1", state: true }"#,
				r#"homeassistant/switch/bairelay_cam1_led/config: Led { camera: "cam1", state: false }"#,
				r#"homeassistant/select/bairelay_cam1_ir/config: Ir { camera: "cam1", mode: On }"#,
				r#"homeassistant/select/bairelay_cam1_ir/config: Ir { camera: "cam1", mode: Off }"#,
				r#"homeassistant/select/bairelay_cam1_ir/config: Ir { camera: "cam1", mode: Auto }"#,
				r#"homeassistant/button/bairelay_cam1_reboot/config: Reboot { camera: "cam1" }"#,
				r#"homeassistant/button/bairelay_cam1_pan_left/config: Ptz { camera: "cam1", direction: Left, amount: 32.0 }"#,
				r#"homeassistant/button/bairelay_cam1_pan_right/config: Ptz { camera: "cam1", direction: Right, amount: 32.0 }"#,
				r#"homeassistant/button/bairelay_cam1_pan_up/config: Ptz { camera: "cam1", direction: Up, amount: 32.0 }"#,
				r#"homeassistant/button/bairelay_cam1_pan_down/config: Ptz { camera: "cam1", direction: Down, amount: 32.0 }"#,
				r#"homeassistant/select/bairelay_cam1_preset/config: PtzPreset { camera: "cam1", preset: "Home" }"#,
				r#"homeassistant/button/bairelay_cam1_siren/config: Siren { camera: "cam1", state: true }"#,
				r#"homeassistant/switch/bairelay_cam1_pir/config: Pir { camera: "cam1", state: true }"#,
				r#"homeassistant/switch/bairelay_cam1_pir/config: Pir { camera: "cam1", state: false }"#,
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

	/// The last part of `unique_id` of each entity, in publish order.
	fn entities(publisher: &DiscoveryPublisher, flags: &CameraEnableFlags) -> Vec<String> {
		let present = crate::discovery::Presence::Present;
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			ai: present,
			doorbell: present,
			..Default::default()
		};
		let presets = [(1, "Home".to_string())];
		let payloads = publisher.compute_payloads("cam1", None, None, caps, flags, &presets);
		let suffix =
			|topic: String| topic.split('/').nth(2).unwrap()["bairelay_cam1_".len()..].to_string();
		payloads
			.into_iter()
			.map(|(topic, _)| suffix(topic))
			.collect()
	}

	#[test]
	fn enable_flags_gate_their_features() {
		let publisher = publisher_with_features(&Feature::ALL);
		let all = entities(&publisher, &all_flags_on());
		type Off = fn(&mut CameraEnableFlags);
		let rows: [(&str, Off, &[&str]); 5] = [
			(
				"motion",
				|f| f.motion = false,
				&[
					"md",
					"ai_person",
					"ai_vehicle",
					"ai_animal",
					"ai_face",
					"ai_package",
					"doorbell",
				],
			),
			("battery", |f| f.battery = false, &["battery"]),
			(
				"floodlight",
				|f| f.floodlight = false,
				&["floodlight", "floodlight_tasks"],
			),
			("light", |f| f.light = false, &["led"]),
			("pir", |f| f.pir = false, &["pir"]),
		];
		for (flag, off, hidden) in rows {
			let mut flags = all_flags_on();
			off(&mut flags);
			let shown = entities(&publisher, &flags);
			let gone: Vec<_> = all.iter().filter(|e| !shown.contains(e)).collect();
			assert_eq!(gone, hidden, "{flag} = false");
		}
	}

	#[test]
	fn compute_honours_narrowed_feature_set() {
		for (features, shown) in [
			([Feature::Camera, Feature::Battery], ["camera", "battery"]),
			([Feature::Motion, Feature::Siren], ["md", "siren"]),
		] {
			let publisher = publisher_with_features(&features);
			assert_eq!(entities(&publisher, &all_flags_on()), shown);
			// An earlier run with more features may have left the config of a missing doorbell.
			let caps = CameraCapabilitiesView {
				doorbell: crate::discovery::Presence::Absent,
				..Default::default()
			};
			let retracted = publisher.compute_retractions("cam1", caps);
			assert_eq!(
				retracted[0],
				"homeassistant/event/bairelay_cam1_doorbell/config"
			);
		}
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
	async fn publish_clears_a_topic_once_when_it_leaves_the_set() {
		let (client, mock) = crate::test_support::mock_client();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			Feature::ALL.into(),
			"test".to_string(),
		);
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			..Default::default()
		};
		let home = [(1, "Home".to_string())];
		let preset = "homeassistant/select/bairelay_cam1_preset/config";
		// Cleared on every publish.
		let preset_state = "bairelay/cam1/status/ptz/preset";
		let rows: [(&str, &[_], &[&str]); 4] = [
			("first", &home, &[preset_state]),
			("the same set again", &home, &[preset_state]),
			("no preset left", &[], &[preset, preset_state]),
			("still no preset", &[], &[preset_state]),
		];
		for (name, presets, want) in rows {
			let before = mock.count();
			publisher
				.publish("cam1", None, None, caps, &all_flags_on(), presets)
				.await
				.unwrap();
			let sent = mock.published().split_off(before);
			assert!(sent.iter().all(|(_, _, retained)| *retained), "{name}");
			let cleared: Vec<_> = sent
				.iter()
				.filter(|(_, payload, _)| payload.is_empty())
				.map(|(topic, ..)| topic)
				.collect();
			assert_eq!(cleared, want, "{name}");
		}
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
		assert_eq!(publisher.lock_last_published()["cam1"].topics, set(&["a"]));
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
}
