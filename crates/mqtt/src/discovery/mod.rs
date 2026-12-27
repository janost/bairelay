//! Home Assistant discovery payloads. With `topic_prefix = "neolink"` the `unique_id`s are the same
//! as neolink's, so HA keeps its entities. HA puts the device name in front of `name` itself.
//! Unlike neolink's, no payload holds the UID: every client of the broker can read it, and it
//! addresses the camera in Reolink's cloud.

use crate::ai::AiObject;
use crate::topics;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub mod publisher;

pub use publisher::{CameraEnableFlags, DiscoveryPublisher};

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Feature {
	Floodlight,
	Camera,
	Motion,
	Led,
	Ir,
	Reboot,
	Pt,
	PtPreset,
	Battery,
	Siren,
	Pir,
	Ai,
	Doorbell,
}

impl Feature {
	pub const ALL: [Feature; 13] = [
		Feature::Floodlight,
		Feature::Camera,
		Feature::Motion,
		Feature::Led,
		Feature::Ir,
		Feature::Reboot,
		Feature::Pt,
		Feature::PtPreset,
		Feature::Battery,
		Feature::Siren,
		Feature::Pir,
		Feature::Ai,
		Feature::Doorbell,
	];
}

/// The binary's `CameraCapabilities`; this crate cannot depend on the binary.
#[derive(Debug, Default, Clone, Copy)]
pub struct CameraCapabilitiesView {
	pub ptz: Presence,
	pub status_led: Presence,
	pub ir_leds: Presence,
	pub ai: Presence,
	pub doorbell: Presence,
	/// Absent once the camera is known to run on mains.
	pub battery: Presence,
	/// The camera disconnects when idle, so being disconnected does not
	/// make its entities unavailable.
	pub idle_disconnect: bool,
}

impl CameraCapabilitiesView {
	/// An unknown `ai` still shows the common objects; face and package follow the doorbell.
	pub fn ai_object(&self, object: AiObject) -> Presence {
		match self.ai {
			Presence::Absent => Presence::Absent,
			_ if object.is_doorbell_only() => self.doorbell,
			_ => Presence::Present,
		}
	}
}

/// `Unknown` (probe failed, field missing) is never treated as absent: a failed probe must not
/// retract an entity.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
	#[default]
	Unknown,
	Present,
	Absent,
}

impl Presence {
	pub fn from_signal(signal: Option<bool>) -> Self {
		match signal {
			Some(true) => Presence::Present,
			Some(false) => Presence::Absent,
			None => Presence::Unknown,
		}
	}
	pub fn unknown_as_present(self) -> Self {
		if self == Presence::Unknown {
			Presence::Present
		} else {
			self
		}
	}
	pub fn is_present(self) -> bool {
		self == Presence::Present
	}
	pub fn is_absent(self) -> bool {
		self == Presence::Absent
	}
}

#[derive(Serialize)]
struct EntityConfig<'a> {
	name: &'a str,
	unique_id: &'a str,
	icon: &'a str,
	device: Device<'a>,
	availability: Vec<AvailabilityTopic>,
	availability_mode: &'static str,
	#[serde(flatten)]
	kind: Value,
}

#[derive(Serialize)]
struct Device<'a> {
	name: String,
	/// `(type, id)`
	connections: Vec<(&'static str, &'a str)>,
	identifiers: [String; 1],
	manufacturer: &'static str,
	model: &'static str,
	sw_version: &'a str,
}

#[derive(Serialize)]
struct AvailabilityTopic {
	topic: String,
	payload_available: &'static str,
	payload_not_available: &'static str,
}

struct Entity {
	config_topic: String,
	payload: Vec<u8>,
	/// `Unknown` leaves the config on the broker as it is.
	presence: Presence,
	/// Goes with the config of absent hardware, but not with that of a feature that is switched off:
	/// its poller still runs.
	status_topic: Option<String>,
}

impl Entity {
	fn with_presence(self, presence: Presence, status_topic: Option<String>) -> Self {
		Self {
			presence,
			status_topic,
			..self
		}
	}
}

struct DiscoveryContext<'a> {
	topic_prefix: &'a str,
	ha_topic: &'a str,
	camera_name: &'a str,
	camera_addr: Option<&'a str>,
	sw_version: &'a str,
	capabilities: &'a CameraCapabilitiesView,
	/// `(id, name)`, `None` until the camera has told them.
	presets: Option<&'a [(u8, String)]>,
}

/// `front_door` and `front-door` become `Front Door`; other capitals stay as they are.
fn title_case(name: &str) -> String {
	name.split(['_', '-'])
		.map(|word| {
			let mut chars = word.chars();
			match chars.next() {
				Some(first) => {
					let head = first.to_ascii_uppercase();
					let tail: &str = chars.as_str();
					format!("{head}{tail}")
				}
				None => String::new(),
			}
		})
		.collect::<Vec<_>>()
		.join(" ")
}

impl DiscoveryContext<'_> {
	/// The camera topic stays `connected` when bairelay dies; the bridge's LWT covers that. A camera
	/// that sleeps follows the bridge only: HA sends no command to an unavailable entity.
	fn availability(&self) -> Vec<AvailabilityTopic> {
		let mut availability = vec![AvailabilityTopic {
			topic: topics::bridge_status(self.topic_prefix),
			payload_available: crate::client::BRIDGE_ONLINE,
			payload_not_available: crate::client::BRIDGE_OFFLINE,
		}];
		if !self.capabilities.idle_disconnect {
			availability.push(AvailabilityTopic {
				topic: topics::status(self.topic_prefix, self.camera_name),
				payload_available: "connected",
				payload_not_available: "disconnected",
			});
		}
		availability
	}

	/// `kind` is an object with the fields of the HA component.
	fn entity(&self, component: &str, suffix: &str, name: &str, icon: &str, kind: Value) -> Entity {
		let identifier = format!("{}_{}", self.topic_prefix, self.camera_name);
		let unique_id = format!("{identifier}_{suffix}");
		let addr = self.camera_addr.map(|addr| ("camera_addr", addr));
		let config = EntityConfig {
			name,
			unique_id: &unique_id,
			icon,
			device: Device {
				name: title_case(self.camera_name),
				connections: addr.into_iter().collect(),
				identifiers: [identifier],
				manufacturer: "Reolink",
				model: "Bairelay",
				sw_version: self.sw_version,
			},
			availability: self.availability(),
			availability_mode: "all",
			kind,
		};
		Entity {
			config_topic: format!("{}/{component}/{unique_id}/config", self.ha_topic),
			payload: serde_json::to_vec(&config).expect("discovery payload serialises to JSON"),
			presence: Presence::Present,
			status_topic: None,
		}
	}

	/// Each one is a setting: without the category an HA action on a whole area switches it too.
	fn switch(
		&self,
		suffix: &str,
		name: &str,
		icon: &str,
		command_topic: String,
		state_topic: Option<String>,
	) -> Entity {
		let mut kind = json!({
			"entity_category": "config",
			"command_topic": command_topic,
			"payload_on": "on",
			"payload_off": "off",
		});
		if let Some(state_topic) = state_topic {
			kind["state_topic"] = state_topic.into();
			kind["state_on"] = "on".into();
			kind["state_off"] = "off".into();
		}
		self.entity("switch", suffix, name, icon, kind)
	}
}

/// Also the entities that the camera does not have: their configs may be left from an earlier run.
/// HA ignores a state it does not know and an empty one; only `None` resets an entity.
fn entities(ctx: &DiscoveryContext, feature: Feature) -> Vec<Entity> {
	let (prefix, cam, caps) = (ctx.topic_prefix, ctx.camera_name, ctx.capabilities);
	match feature {
		Feature::Floodlight => {
			let kind = json!({
				"state_topic": topics::status_floodlight(prefix, cam),
				"state_value_template": "{{ value_json.state }}",
				"command_topic": topics::control_floodlight(prefix, cam),
				"payload_on": "on",
				"payload_off": "off",
			});
			let icon = "mdi:spotlight-beam";
			vec![
				ctx.entity("light", "floodlight", "Floodlight", icon, kind),
				ctx.switch(
					"floodlight_tasks",
					"Floodlight Tasks",
					icon,
					topics::control_floodlight_tasks(prefix, cam),
					Some(topics::status_floodlight_tasks(prefix, cam)),
				),
			]
		}
		Feature::Camera => {
			let kind = json!({
				"topic": topics::status_preview(prefix, cam),
				"image_encoding": "b64",
			});
			let icon = "mdi:camera-iris";
			vec![ctx.entity("camera", "camera", "Camera", icon, kind)]
		}
		Feature::Motion => {
			let kind = json!({
				"state_topic": topics::status_motion(prefix, cam),
				"value_template": "{{ 'None' if value == 'unknown' else value }}",
				"payload_on": "on",
				"payload_off": "off",
				"device_class": "motion",
			});
			// neolink's `md`, not `motion`: a migrated HA registry depends on it.
			let icon = "mdi:motion-sensor";
			vec![ctx.entity("binary_sensor", "md", "MD", icon, kind)]
		}
		// No state for unknown hardware: the camera's reply may be a placeholder.
		Feature::Led => {
			let status_topic = topics::status_led(prefix, cam);
			let state_topic = (caps.status_led.is_present()).then(|| status_topic.clone());
			let command_topic = topics::control_led(prefix, cam);
			let led = ctx.switch("led", "LED", "mdi:led-on", command_topic, state_topic);
			vec![led.with_presence(caps.status_led.unknown_as_present(), Some(status_topic))]
		}
		// The state is the configured mode, not the live day/night switch.
		Feature::Ir => {
			let mut kind = json!({
				"entity_category": "config",
				"command_topic": topics::control_ir(prefix, cam),
				"options": ["on", "off", "auto"],
			});
			let status_topic = topics::status_ir(prefix, cam);
			if caps.ir_leds.is_present() {
				kind["state_topic"] = status_topic.as_str().into();
			}
			let ir = ctx.entity("select", "ir", "IR", "mdi:lightbulb-night", kind);
			vec![ir.with_presence(caps.ir_leds.unknown_as_present(), Some(status_topic))]
		}
		Feature::Reboot => {
			let kind = json!({
				"entity_category": "config",
				"command_topic": topics::control_reboot(prefix, cam),
			});
			vec![ctx.entity("button", "reboot", "Reboot", "mdi:restart", kind)]
		}
		Feature::Pt => ["left", "right", "up", "down"]
			.into_iter()
			.map(|dir| {
				let kind = json!({
					"command_topic": topics::control_ptz(prefix, cam),
					"payload_press": dir,
				});
				let (suffix, name) = (format!("pan_{dir}"), format!("Pan {dir}"));
				let icon = format!("mdi:pan-{dir}");
				let button = ctx.entity("button", &suffix, &name, &icon, kind);
				button.with_presence(caps.ptz, None)
			})
			.collect(),
		Feature::PtPreset => {
			let presence = match ctx.presets {
				// HA rejects a `select` without options, and half a reply reads as an empty list.
				None | Some([]) if caps.ptz.is_present() => Presence::Unknown,
				_ => caps.ptz,
			};
			// Cameras sometimes return the same preset twice.
			let mut seen = std::collections::HashSet::new();
			let names = ctx.presets.unwrap_or_default().iter().map(|(_, name)| name);
			let options: Vec<&String> = names.filter(|name| seen.insert(*name)).collect();
			let status_topic = topics::status_ptz_preset(prefix, cam);
			let kind = json!({
				"command_topic": topics::control_ptz_preset(prefix, cam),
				"options": options,
				"state_topic": status_topic,
				"value_template": "{{ value if value else 'None' }}",
			});
			let preset = ctx.entity("select", "preset", "Preset", "mdi:target", kind);
			vec![preset.with_presence(presence, Some(status_topic))]
		}
		// The three fields after the topic are what HA's long-term statistics need.
		Feature::Battery => {
			let status_topic = topics::status_battery_level(prefix, cam);
			let kind = json!({
				"state_topic": status_topic,
				"state_class": "measurement",
				"unit_of_measurement": "%",
				"device_class": "battery",
				"entity_category": "diagnostic",
			});
			let battery = ctx.entity("sensor", "battery", "Battery", "mdi:battery", kind);
			vec![battery.with_presence(caps.battery.unknown_as_present(), Some(status_topic))]
		}
		Feature::Siren => {
			let kind = json!({
				"command_topic": topics::control_siren(prefix, cam),
				"payload_press": "on",
			});
			vec![ctx.entity("button", "siren", "Siren", "mdi:bell", kind)]
		}
		// Detects motion by body heat; IR lights the scene at night.
		Feature::Pir => vec![ctx.switch(
			"pir",
			"PIR",
			"mdi:motion-sensor",
			topics::control_pir(prefix, cam),
			Some(topics::status_pir(prefix, cam)),
		)],
		Feature::Ai => AiObject::ALL
			.into_iter()
			.map(|object| {
				let status_topic = topics::status_ai(prefix, cam, object);
				let kind = json!({
					"state_topic": status_topic,
					"payload_on": "on",
					"payload_off": "off",
					"device_class": object.device_class(),
				});
				let suffix = format!("ai_{}", object.topic_name());
				let (name, icon) = (object.display_name(), object.icon());
				let sensor = ctx.entity("binary_sensor", &suffix, name, icon, kind);
				sensor.with_presence(caps.ai_object(object), Some(status_topic))
			})
			.collect(),
		// HA's event platform expects JSON, so the template wraps the plain `press` payload.
		Feature::Doorbell => {
			let kind = json!({
				"state_topic": topics::status_doorbell(prefix, cam),
				"event_types": ["press"],
				"value_template": r#"{"event_type":"{{ value }}"}"#,
				"device_class": "doorbell",
			});
			let doorbell = ctx.entity("event", "doorbell", "Doorbell", "mdi:doorbell", kind);
			vec![doorbell.with_presence(caps.doorbell.unknown_as_present(), None)]
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	struct Fixture {
		prefix: String,
		ha: String,
		cam: String,
		addr: String,
		sw: String,
	}

	impl Fixture {
		fn new(prefix: &str) -> Self {
			Self {
				prefix: prefix.to_string(),
				ha: "homeassistant".to_string(),
				cam: "frontdoor".to_string(),
				addr: "192.168.1.10:9000".to_string(),
				sw: "1.2.3".to_string(),
			}
		}

		fn ctx<'a>(&'a self, caps: &'a CameraCapabilitiesView) -> DiscoveryContext<'a> {
			DiscoveryContext {
				topic_prefix: &self.prefix,
				ha_topic: &self.ha,
				camera_name: &self.cam,
				camera_addr: Some(&self.addr),
				sw_version: &self.sw,
				capabilities: caps,
				presets: None,
			}
		}
	}

	/// The config topic and the payload of each entity.
	fn parsed(ctx: &DiscoveryContext, feature: Feature) -> Vec<(String, Value)> {
		let parse = |json: Vec<u8>| serde_json::from_slice(&json).expect("payload is valid JSON");
		let entities = entities(ctx, feature).into_iter();
		entities
			.map(|e| (e.config_topic, parse(e.payload)))
			.collect()
	}

	fn first(ctx: &DiscoveryContext, feature: Feature) -> (String, Value) {
		parsed(ctx, feature).swap_remove(0)
	}

	#[test]
	fn floodlight_light_payload_topic_and_unique_id() {
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView::default();
		let ctx = f.ctx(&caps);
		let (topic, v) = first(&ctx, Feature::Floodlight);
		assert_eq!(
			topic,
			"homeassistant/light/bairelay_frontdoor_floodlight/config"
		);
		assert_eq!(v["unique_id"], "bairelay_frontdoor_floodlight");
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/floodlight");
		assert_eq!(v["state_value_template"], "{{ value_json.state }}");
		assert_eq!(v["command_topic"], "bairelay/frontdoor/control/floodlight");
		assert_eq!(v["payload_on"], "on");
		assert_eq!(v["payload_off"], "off");
		assert_eq!(v["device"]["manufacturer"], "Reolink");
		assert_eq!(v["device"]["model"], "Bairelay");
		assert_eq!(v["device"]["identifiers"][0], "bairelay_frontdoor");
		assert_eq!(v["device"]["name"], "Frontdoor");
		assert_eq!(
			v["availability"],
			serde_json::json!([
				{
					"topic": "bairelay/status",
					"payload_available": "online",
					"payload_not_available": "offline",
				},
				{
					"topic": "bairelay/frontdoor/status",
					"payload_available": "connected",
					"payload_not_available": "disconnected",
				},
			])
		);
		assert_eq!(v["availability_mode"], "all");

		// A camera that disconnects to sleep follows the bridge only.
		let caps = CameraCapabilitiesView {
			idle_disconnect: true,
			..Default::default()
		};
		let (_, v) = first(&f.ctx(&caps), Feature::Floodlight);
		assert_eq!(
			v["availability"],
			serde_json::json!([{
				"topic": "bairelay/status",
				"payload_available": "online",
				"payload_not_available": "offline",
			}])
		);
	}

	#[test]
	fn neolink_prefix_produces_legacy_paths() {
		let f = Fixture::new("neolink");
		let caps = CameraCapabilitiesView::default();
		let ctx = f.ctx(&caps);
		let (topic, v) = first(&ctx, Feature::Camera);
		assert_eq!(
			topic,
			"homeassistant/camera/neolink_frontdoor_camera/config"
		);
		assert_eq!(v["unique_id"], "neolink_frontdoor_camera");
		assert_eq!(v["topic"], "neolink/frontdoor/status/preview");
		assert_eq!(v["image_encoding"], "b64");
		assert_eq!(v["device"]["identifiers"][0], "neolink_frontdoor");
	}

	#[test]
	fn battery_sensor_has_ha_long_term_stats_fields() {
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView::default();
		let ctx = f.ctx(&caps);
		let (_, v) = first(&ctx, Feature::Battery);
		assert_eq!(v["state_class"], "measurement");
		assert_eq!(v["unit_of_measurement"], "%");
		assert_eq!(v["device_class"], "battery");
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/battery_level");
	}

	#[test]
	fn preset_select_follows_the_state_and_shows_an_empty_one_as_unknown() {
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView::default();
		let (_, v) = first(&f.ctx(&caps), Feature::PtPreset);
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/ptz/preset");
		assert_eq!(v["value_template"], "{{ value if value else 'None' }}");
		assert_eq!(v["command_topic"], "bairelay/frontdoor/control/ptz/preset");
	}

	#[test]
	fn motion_uses_md_not_motion_in_unique_id() {
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView::default();
		let ctx = f.ctx(&caps);
		let (topic, v) = first(&ctx, Feature::Motion);
		assert_eq!(
			topic,
			"homeassistant/binary_sensor/bairelay_frontdoor_md/config"
		);
		assert_eq!(v["unique_id"], "bairelay_frontdoor_md");
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/motion");
		let template = "{{ 'None' if value == 'unknown' else value }}";
		assert_eq!(v["value_template"], template);
		assert_eq!(v["device_class"], "motion");
	}

	/// No state topic for unknown hardware: the camera's value may be a placeholder.
	#[test]
	fn led_and_ir_have_a_state_only_when_present() {
		let f = Fixture::new("bairelay");
		for (presence, led_state, ir_state) in [
			(
				Presence::Present,
				Some("bairelay/frontdoor/status/led"),
				Some("bairelay/frontdoor/status/ir"),
			),
			(Presence::Unknown, None, None),
		] {
			let caps = CameraCapabilitiesView {
				status_led: presence,
				ir_leds: presence,
				..Default::default()
			};
			let (_, led) = first(&f.ctx(&caps), Feature::Led);
			let (_, ir) = first(&f.ctx(&caps), Feature::Ir);
			assert_eq!(led["state_topic"].as_str(), led_state, "{presence:?}");
			assert_eq!(ir["state_topic"].as_str(), ir_state, "{presence:?}");
			let shown = (led["state_on"].as_str(), led["state_off"].as_str());
			let want = led_state.map_or((None, None), |_| (Some("on"), Some("off")));
			assert_eq!(shown, want, "{presence:?}");
		}
	}

	#[test]
	fn ai_sensor_payload_shape() {
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView::default();
		let sensors = parsed(&f.ctx(&caps), Feature::Ai);
		let (topic, v) = &sensors[0];
		assert_eq!(
			topic,
			"homeassistant/binary_sensor/bairelay_frontdoor_ai_person/config"
		);
		assert_eq!(v["unique_id"], "bairelay_frontdoor_ai_person");
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/ai/person");
		assert_eq!(v["payload_on"], "on");
		assert_eq!(v["payload_off"], "off");
		let classes: Vec<_> = sensors
			.iter()
			.map(|(_, v)| v["device_class"].as_str().unwrap())
			.collect();
		let want = ["motion", "motion", "motion", "motion", "presence"];
		assert_eq!(classes, want, "only a package is not a motion");
		let (_, m) = first(&f.ctx(&caps), Feature::Motion);
		assert_eq!(v["availability"], m["availability"]);
		assert_eq!(v["device"], m["device"]);
	}

	#[test]
	fn doorbell_event_payload() {
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView::default();
		let (topic, v) = first(&f.ctx(&caps), Feature::Doorbell);
		assert_eq!(
			topic,
			"homeassistant/event/bairelay_frontdoor_doorbell/config"
		);
		assert_eq!(v["name"], "Doorbell");
		assert_eq!(v["unique_id"], "bairelay_frontdoor_doorbell");
		assert_eq!(v["device_class"], "doorbell");
		assert_eq!(v["event_types"], serde_json::json!(["press"]));
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/doorbell");
		assert_eq!(v["value_template"], r#"{"event_type":"{{ value }}"}"#);
		assert_eq!(v["icon"], "mdi:doorbell");
		assert!(v.get("availability").is_some());
		assert!(v.get("device").is_some());
	}

	#[test]
	fn title_case_splits_words_and_keeps_other_capitals() {
		for (name, title) in [
			("frontdoor", "Frontdoor"),
			("front_door", "Front Door"),
			("cam_back-yard", "Cam Back Yard"),
			("4k_terrace", "4k Terrace"),
			("IPCam-front", "IPCam Front"),
		] {
			assert_eq!(title_case(name), title);
		}
	}
}
