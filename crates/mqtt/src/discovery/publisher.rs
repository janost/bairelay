//! Shutdown leaves the retained configs in place: the bridge LWT marks the entities unavailable.

use std::collections::HashSet;

use crate::client::SharedMqttClient;
use crate::error::MqttError;

use super::{CameraCapabilitiesView, DiscoveryContext, Feature, Presence, entities};

#[derive(Debug, Clone, Copy)]
pub struct CameraEnableFlags {
	pub motion: bool,
	pub battery: bool,
	pub floodlight: bool,
	pub light: bool,
	pub pir: bool,
	pub preview: bool,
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
			Feature::Camera => self.preview,
			Feature::Ir | Feature::Reboot | Feature::Pt | Feature::PtPreset | Feature::Siren => {
				true
			}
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
		}
	}

	pub async fn publish(
		&self,
		camera_name: &str,
		camera_addr: Option<&str>,
		capabilities: CameraCapabilitiesView,
		enable_flags: &CameraEnableFlags,
		presets: Option<&[(u8, String)]>,
	) -> Result<(), MqttError> {
		let ctx = DiscoveryContext {
			topic_prefix: &self.topic_prefix,
			ha_topic: &self.ha_topic,
			camera_name,
			camera_addr,
			sw_version: &self.sw_version,
			capabilities: &capabilities,
			presets,
		};
		for feature in Feature::ALL {
			let enabled = self.features.contains(&feature) && enable_flags.allows(feature);
			for entity in entities(&ctx, feature) {
				let payload = match entity.presence {
					Presence::Present if enabled => entity.payload,
					Presence::Unknown if enabled => continue,
					// An empty config deletes the entity.
					_ => Vec::new(),
				};
				self.client
					.publish_retained(&entity.config_topic, &payload)
					.await?;
				if let Some(topic) = entity.status_topic
					&& entity.presence.is_absent()
				{
					self.client.publish_retained(&topic, b"").await?;
				}
			}
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::Presence::*;
	use super::*;
	use serde_json::Value;

	const ALL_ON: CameraEnableFlags = CameraEnableFlags {
		motion: true,
		battery: true,
		floodlight: true,
		light: true,
		pir: true,
		preview: true,
	};
	const PRESENT: CameraCapabilitiesView = hardware(Present);

	const fn hardware(presence: Presence) -> CameraCapabilitiesView {
		CameraCapabilitiesView {
			ptz: presence,
			status_led: presence,
			ir_leds: presence,
			ai: presence,
			doorbell: presence,
			battery: presence,
			idle_disconnect: true,
		}
	}

	/// The messages of one publish after a restart, in short: `switch/led` is the config of the LED
	/// switch, `status/led` its state. `None` deletes. Panics at a topic of anybody else.
	async fn publish(
		features: &[Feature],
		caps: CameraCapabilitiesView,
		flags: CameraEnableFlags,
		presets: Option<&[(u8, String)]>,
	) -> Vec<(String, Option<Value>)> {
		let (client, mock) = crate::test_support::mock_client();
		let publisher = DiscoveryPublisher::new(
			client,
			"bairelay".to_string(),
			"homeassistant".to_string(),
			features.iter().copied().collect(),
			"1.2.3".to_string(),
		);
		let sent = publisher.publish("cam1", None, caps, &flags, presets);
		sent.await.unwrap();
		mock.published()
			.into_iter()
			.map(|(topic, payload, retained)| {
				assert!(retained, "{topic}");
				let config = topic.strip_prefix("homeassistant/");
				let config = config.and_then(|t| t.strip_suffix("/config"));
				let short = match config.and_then(|t| t.split_once("/bairelay_cam1_")) {
					Some((component, suffix)) => format!("{component}/{suffix}"),
					None => topic.strip_prefix("bairelay/cam1/").unwrap().to_string(),
				};
				let payload = (!payload.is_empty()).then(|| serde_json::from_slice(&payload));
				(short, payload.map(|json| json.expect("valid JSON")))
			})
			.collect()
	}

	#[tokio::test]
	async fn every_entity_has_its_own_id_and_a_name_without_the_device() {
		let presets = [(1, "Home".to_string())];
		let sent = publish(&Feature::ALL, PRESENT, ALL_ON, Some(&presets)).await;
		let mut ids = HashSet::new();
		for (topic, entity) in &sent {
			let entity = entity.as_ref().unwrap();
			let id = entity["unique_id"].as_str().unwrap();
			let suffix = topic.split_once('/').unwrap().1;
			assert_eq!(id, format!("bairelay_cam1_{suffix}"));
			assert!(ids.insert(id), "{id}");
			// HA puts the device name in front itself.
			let device = entity["device"]["name"].as_str().unwrap();
			let name = entity["name"].as_str().unwrap();
			assert!(!name.contains(device), "{name}");
		}
		assert_eq!(ids.len(), 21);
	}

	/// HA leaves these out when an action is for a whole area.
	#[tokio::test]
	async fn settings_and_the_battery_have_a_category() {
		let presets = [(1, "Home".to_string())];
		let sent = publish(&Feature::ALL, PRESENT, ALL_ON, Some(&presets)).await;
		let categories = sent.iter().filter_map(|(topic, entity)| {
			let category = entity.as_ref()?["entity_category"].as_str()?;
			Some((topic.as_str(), category))
		});
		assert_eq!(
			categories.collect::<Vec<_>>(),
			[
				("switch/floodlight_tasks", "config"),
				("switch/led", "config"),
				("select/ir", "config"),
				("button/reboot", "config"),
				("sensor/battery", "diagnostic"),
				("switch/pir", "config"),
			]
		);
	}

	/// What Home Assistant sends for each control, read by the parser of the commands.
	#[tokio::test]
	async fn every_command_entity_speaks_the_control_parser() {
		let presets = [(1, "Home".to_string()), (2, "Home".to_string())];
		let mut sent = Vec::new();
		for (config, entity) in publish(&Feature::ALL, PRESENT, ALL_ON, Some(&presets)).await {
			let entity = entity.expect("nothing is deleted");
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
				r#"light/floodlight: Floodlight { camera: "cam1", state: true }"#,
				r#"light/floodlight: Floodlight { camera: "cam1", state: false }"#,
				r#"switch/floodlight_tasks: FloodlightTasks { camera: "cam1", state: true }"#,
				r#"switch/floodlight_tasks: FloodlightTasks { camera: "cam1", state: false }"#,
				r#"switch/led: Led { camera: "cam1", state: true }"#,
				r#"switch/led: Led { camera: "cam1", state: false }"#,
				r#"select/ir: Ir { camera: "cam1", mode: On }"#,
				r#"select/ir: Ir { camera: "cam1", mode: Off }"#,
				r#"select/ir: Ir { camera: "cam1", mode: Auto }"#,
				r#"button/reboot: Reboot { camera: "cam1" }"#,
				r#"button/pan_left: Ptz { camera: "cam1", direction: Left, amount: 32.0 }"#,
				r#"button/pan_right: Ptz { camera: "cam1", direction: Right, amount: 32.0 }"#,
				r#"button/pan_up: Ptz { camera: "cam1", direction: Up, amount: 32.0 }"#,
				r#"button/pan_down: Ptz { camera: "cam1", direction: Down, amount: 32.0 }"#,
				r#"select/preset: PtzPreset { camera: "cam1", preset: "Home" }"#,
				r#"button/siren: Siren { camera: "cam1", state: true }"#,
				r#"switch/pir: Pir { camera: "cam1", state: true }"#,
				r#"switch/pir: Pir { camera: "cam1", state: false }"#,
			]
		);
	}

	struct Row {
		name: &'static str,
		unlisted: Option<Feature>,
		caps: CameraCapabilitiesView,
		flags: CameraEnableFlags,
		presets: Option<&'static [(u8, String)]>,
		deleted: &'static str,
		left_alone: &'static str,
	}

	#[tokio::test]
	async fn publish_deletes_only_what_is_off_or_known_to_be_absent() {
		const BASE: Row = Row {
			name: "everything is there",
			unlisted: None,
			caps: PRESENT,
			flags: ALL_ON,
			presets: Some(&[(1, String::new())]),
			deleted: "",
			left_alone: "",
		};
		let rows = [
			BASE,
			Row {
				name: "the camera has told nothing yet",
				caps: hardware(Unknown),
				presets: None,
				left_alone: "button/pan_left button/pan_right button/pan_up button/pan_down \
				             select/preset binary_sensor/ai_face binary_sensor/ai_package",
				..BASE
			},
			Row {
				name: "the presets are not read yet",
				presets: None,
				left_alone: "select/preset",
				..BASE
			},
			Row {
				name: "an empty list of presets",
				presets: Some(&[]),
				left_alone: "select/preset",
				..BASE
			},
			Row {
				name: "none of the hardware",
				caps: hardware(Absent),
				presets: None,
				deleted: "switch/led status/led select/ir status/ir \
				          button/pan_left button/pan_right button/pan_up button/pan_down \
				          select/preset status/ptz/preset sensor/battery status/battery_level \
				          binary_sensor/ai_person status/ai/person \
				          binary_sensor/ai_vehicle status/ai/vehicle \
				          binary_sensor/ai_animal status/ai/animal \
				          binary_sensor/ai_face status/ai/face \
				          binary_sensor/ai_package status/ai/package event/doorbell",
				..BASE
			},
			Row {
				name: "no doorbell",
				caps: CameraCapabilitiesView {
					doorbell: Absent,
					..PRESENT
				},
				deleted: "binary_sensor/ai_face status/ai/face \
				          binary_sensor/ai_package status/ai/package event/doorbell",
				..BASE
			},
			Row {
				name: "a feature that is not listed",
				unlisted: Some(Feature::Floodlight),
				deleted: "light/floodlight switch/floodlight_tasks",
				..BASE
			},
			Row {
				name: "not listed and unknown",
				unlisted: Some(Feature::Pt),
				caps: hardware(Unknown),
				deleted: "button/pan_left button/pan_right button/pan_up button/pan_down",
				left_alone: "select/preset binary_sensor/ai_face binary_sensor/ai_package",
				..BASE
			},
			Row {
				name: "not listed and absent",
				unlisted: Some(Feature::Ir),
				caps: CameraCapabilitiesView {
					ir_leds: Absent,
					..PRESENT
				},
				deleted: "select/ir status/ir",
				..BASE
			},
			Row {
				name: "enable_motion = false",
				flags: CameraEnableFlags {
					motion: false,
					..ALL_ON
				},
				deleted: "binary_sensor/md binary_sensor/ai_person binary_sensor/ai_vehicle \
				          binary_sensor/ai_animal binary_sensor/ai_face binary_sensor/ai_package \
				          event/doorbell",
				..BASE
			},
			Row {
				name: "enable_battery = false",
				flags: CameraEnableFlags {
					battery: false,
					..ALL_ON
				},
				deleted: "sensor/battery",
				..BASE
			},
			Row {
				name: "enable_floodlight = false",
				flags: CameraEnableFlags {
					floodlight: false,
					..ALL_ON
				},
				deleted: "light/floodlight switch/floodlight_tasks",
				..BASE
			},
			Row {
				name: "enable_light = false",
				flags: CameraEnableFlags {
					light: false,
					..ALL_ON
				},
				deleted: "switch/led",
				..BASE
			},
			Row {
				name: "enable_pir = false",
				flags: CameraEnableFlags {
					pir: false,
					..ALL_ON
				},
				deleted: "switch/pir",
				..BASE
			},
			Row {
				name: "enable_preview = false",
				flags: CameraEnableFlags {
					preview: false,
					..ALL_ON
				},
				deleted: "camera/camera",
				..BASE
			},
		];
		let everything = publish(&Feature::ALL, PRESENT, ALL_ON, BASE.presets).await;
		for row in rows {
			let mut features = Feature::ALL.to_vec();
			features.retain(|feature| Some(*feature) != row.unlisted);
			let sent = publish(&features, row.caps, row.flags, row.presets).await;
			let deleted = sent.iter().filter(|(_, payload)| payload.is_none());
			let deleted: Vec<_> = deleted.map(|(topic, _)| topic.as_str()).collect();
			let want: Vec<_> = row.deleted.split_whitespace().collect();
			assert_eq!(deleted, want, "{}: deleted", row.name);
			let left_alone = everything
				.iter()
				.map(|(topic, _)| topic.as_str())
				.filter(|topic| sent.iter().all(|(t, _)| t != topic));
			let want: Vec<_> = row.left_alone.split_whitespace().collect();
			assert_eq!(
				left_alone.collect::<Vec<_>>(),
				want,
				"{}: left alone",
				row.name
			);
		}
	}
}
