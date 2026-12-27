//! Home Assistant discovery payloads. With `topic_prefix = "neolink"` the `unique_id`s are the same
//! as neolink's, so HA keeps its entities. HA puts the device name in front of `name` itself.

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
	pub has_ptz: bool,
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
	/// Not the inverse of [`Self::retracts_ai_object`]: an unknown `doorbell` neither emits nor
	/// retracts face/package.
	pub fn emits_ai_object(&self, object: AiObject) -> bool {
		!self.ai.is_absent() && (!object.is_doorbell_only() || self.doorbell.is_present())
	}

	/// The entity set that could exist once the unknowns resolve.
	pub fn unknown_as_present(&self) -> Self {
		Self {
			has_ptz: self.has_ptz,
			status_led: self.status_led.unknown_as_present(),
			ir_leds: self.ir_leds.unknown_as_present(),
			ai: self.ai.unknown_as_present(),
			doorbell: self.doorbell.unknown_as_present(),
			battery: self.battery.unknown_as_present(),
			idle_disconnect: self.idle_disconnect,
		}
	}

	pub fn retracts_ai_object(&self, object: AiObject) -> bool {
		self.ai.is_absent() || (object.is_doorbell_only() && self.doorbell.is_absent())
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

struct DiscoveryContext<'a> {
	topic_prefix: &'a str,
	ha_topic: &'a str,
	camera_name: &'a str,
	camera_addr: Option<&'a str>,
	camera_uid: Option<&'a str>,
	sw_version: &'a str,
	capabilities: &'a CameraCapabilitiesView,
	/// `(id, name)`, empty until the camera's presets have been read.
	presets: &'a [(u8, String)],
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

	fn config_topic(&self, component: &str, suffix: &str) -> String {
		let (ha_topic, prefix, cam) = (self.ha_topic, self.topic_prefix, self.camera_name);
		format!("{ha_topic}/{component}/{prefix}_{cam}_{suffix}/config")
	}

	/// The config topic and payload. `kind` is an object with the fields of the HA component.
	fn entity(
		&self,
		component: &str,
		suffix: &str,
		name: &str,
		icon: &str,
		kind: Value,
	) -> (String, Vec<u8>) {
		let identifier = format!("{}_{}", self.topic_prefix, self.camera_name);
		let addr = self.camera_addr.map(|addr| ("camera_addr", addr));
		let uid = self.camera_uid.map(|uid| ("camera_uid", uid));
		let config = EntityConfig {
			name,
			unique_id: &format!("{identifier}_{suffix}"),
			icon,
			device: Device {
				name: title_case(self.camera_name),
				connections: addr.into_iter().chain(uid).collect(),
				identifiers: [identifier],
				manufacturer: "Reolink",
				model: "Bairelay",
				sw_version: self.sw_version,
			},
			availability: self.availability(),
			availability_mode: "all",
			kind,
		};
		let payload = serde_json::to_vec(&config).expect("discovery payload serialises to JSON");
		(self.config_topic(component, suffix), payload)
	}

	fn switch(
		&self,
		suffix: &str,
		name: &str,
		icon: &str,
		command_topic: String,
		state_topic: Option<String>,
	) -> (String, Vec<u8>) {
		let mut kind = json!({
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

/// The config topic and payload of each entity of `feature`.
fn entities(ctx: &DiscoveryContext, feature: Feature) -> Vec<(String, Vec<u8>)> {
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
				"payload_on": "on",
				"payload_off": "off",
			});
			// neolink's `md`, not `motion`: a migrated HA registry depends on it.
			let icon = "mdi:motion-sensor";
			vec![ctx.entity("binary_sensor", "md", "MD", icon, kind)]
		}
		Feature::Led if caps.status_led.is_absent() => vec![],
		// No state for unknown hardware: the camera's reply may be a placeholder.
		Feature::Led => {
			let present = caps.status_led.is_present();
			let state_topic = present.then(|| topics::status_led(prefix, cam));
			let command_topic = topics::control_led(prefix, cam);
			vec![ctx.switch("led", "LED", "mdi:led-on", command_topic, state_topic)]
		}
		Feature::Ir if caps.ir_leds.is_absent() => vec![],
		// The state is the configured mode, not the live day/night switch.
		Feature::Ir => {
			let mut kind = json!({
				"command_topic": topics::control_ir(prefix, cam),
				"options": ["on", "off", "auto"],
			});
			if caps.ir_leds.is_present() {
				kind["state_topic"] = topics::status_ir(prefix, cam).into();
			}
			vec![ctx.entity("select", "ir", "IR", "mdi:lightbulb-night", kind)]
		}
		Feature::Reboot => {
			let kind = json!({ "command_topic": topics::control_reboot(prefix, cam) });
			vec![ctx.entity("button", "reboot", "Reboot", "mdi:restart", kind)]
		}
		Feature::Pt if !caps.has_ptz => vec![],
		Feature::Pt => ["left", "right", "up", "down"]
			.into_iter()
			.map(|dir| {
				let kind = json!({
					"command_topic": topics::control_ptz(prefix, cam),
					"payload_press": dir,
				});
				let (suffix, name) = (format!("pan_{dir}"), format!("Pan {dir}"));
				let icon = format!("mdi:pan-{dir}");
				ctx.entity("button", &suffix, &name, &icon, kind)
			})
			.collect(),
		// HA rejects a `select` without options.
		Feature::PtPreset if !caps.has_ptz || ctx.presets.is_empty() => vec![],
		Feature::PtPreset => {
			// Cameras sometimes return the same preset twice.
			let mut seen = std::collections::HashSet::new();
			let names = ctx.presets.iter().map(|(_, name)| name);
			let options: Vec<&String> = names.filter(|name| seen.insert(*name)).collect();
			let kind = json!({
				"command_topic": topics::control_ptz_preset(prefix, cam),
				"options": options,
				"state_topic": topics::status_ptz_preset(prefix, cam),
			});
			vec![ctx.entity("select", "preset", "Preset", "mdi:target", kind)]
		}
		Feature::Battery if caps.battery.is_absent() => vec![],
		// The three fields after the topic are what HA's long-term statistics need.
		Feature::Battery => {
			let kind = json!({
				"state_topic": topics::status_battery_level(prefix, cam),
				"state_class": "measurement",
				"unit_of_measurement": "%",
				"device_class": "battery",
			});
			vec![ctx.entity("sensor", "battery", "Battery", "mdi:battery", kind)]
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
			.filter(|&object| caps.emits_ai_object(object))
			.map(|object| {
				let kind = json!({
					"state_topic": topics::status_ai(prefix, cam, object),
					"payload_on": "on",
					"payload_off": "off",
					"device_class": object.device_class(),
				});
				let suffix = format!("ai_{}", object.topic_name());
				let (name, icon) = (object.display_name(), object.icon());
				ctx.entity("binary_sensor", &suffix, name, icon, kind)
			})
			.collect(),
		Feature::Doorbell if caps.doorbell.is_absent() => vec![],
		// HA's event platform expects JSON, so the template wraps the plain `press` payload.
		Feature::Doorbell => {
			let kind = json!({
				"state_topic": topics::status_doorbell(prefix, cam),
				"event_types": ["press"],
				"value_template": r#"{"event_type":"{{ value }}"}"#,
				"device_class": "doorbell",
			});
			vec![ctx.entity("event", "doorbell", "Doorbell", "mdi:doorbell", kind)]
		}
	}
}

/// Retained topics to clear for hardware the camera is confirmed to lack. An earlier version, or
/// a run in which the presence was `Unknown`, may have published them.
fn absent_hardware_retractions(ctx: &DiscoveryContext) -> Vec<String> {
	let (prefix, cam, caps) = (ctx.topic_prefix, ctx.camera_name, ctx.capabilities);
	let mut out = Vec::new();
	if caps.status_led.is_absent() {
		out.push(ctx.config_topic("switch", "led"));
		out.push(topics::status_led(prefix, cam));
	}
	if caps.ir_leds.is_absent() {
		out.push(ctx.config_topic("select", "ir"));
		out.push(topics::status_ir(prefix, cam));
	}
	if caps.doorbell.is_absent() {
		out.push(ctx.config_topic("event", "doorbell"));
	}
	if caps.battery.is_absent() {
		out.push(ctx.config_topic("sensor", "battery"));
		out.push(topics::status_battery_level(prefix, cam));
	}
	for object in AiObject::ALL {
		if caps.retracts_ai_object(object) {
			let suffix = format!("ai_{}", object.topic_name());
			out.push(ctx.config_topic("binary_sensor", &suffix));
			out.push(topics::status_ai(prefix, cam, object));
		}
	}
	out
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
				camera_uid: None,
				sw_version: &self.sw,
				capabilities: caps,
				presets: &[],
			}
		}
	}

	/// The config topic and the payload of each entity.
	fn parsed(ctx: &DiscoveryContext, feature: Feature) -> Vec<(String, Value)> {
		let parse = |json: Vec<u8>| serde_json::from_slice(&json).expect("payload is valid JSON");
		let entities = entities(ctx, feature).into_iter();
		entities.map(|(topic, json)| (topic, parse(json))).collect()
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
	fn ptz_presets_state_topic_matches_canonical_status_ptz_preset_builder() {
		// Must be the topic that `topics::status_ptz_preset` publishes on.
		let f = Fixture::new("bairelay");
		let caps = CameraCapabilitiesView {
			has_ptz: true,
			status_led: Presence::Present,
			ir_leds: Presence::Present,
			..Default::default()
		};
		let presets: Vec<(u8, String)> = vec![(1, "Home".to_string()), (2, "Sky".to_string())];
		let ctx = DiscoveryContext {
			topic_prefix: &f.prefix,
			ha_topic: &f.ha,
			camera_name: &f.cam,
			camera_addr: Some(&f.addr),
			camera_uid: None,
			sw_version: &f.sw,
			capabilities: &caps,
			presets: &presets,
		};
		let (_, v) = first(&ctx, Feature::PtPreset);
		assert_eq!(
			v["state_topic"],
			crate::topics::status_ptz_preset(&f.prefix, &f.cam),
			"state_topic must match the canonical status_ptz_preset builder",
		);
		assert_eq!(v["state_topic"], "bairelay/frontdoor/status/ptz/preset");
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
	}

	fn caps(status_led: Presence, ir_leds: Presence) -> CameraCapabilitiesView {
		CameraCapabilitiesView {
			status_led,
			ir_leds,
			..Default::default()
		}
	}

	#[test]
	fn led_and_ir_gated_independently() {
		use Presence::*;
		let f = Fixture::new("bairelay");
		let led_only = caps(Present, Absent);
		assert_eq!(entities(&f.ctx(&led_only), Feature::Led).len(), 1);
		assert!(entities(&f.ctx(&led_only), Feature::Ir).is_empty());
		let ir_only = caps(Absent, Present);
		assert!(entities(&f.ctx(&ir_only), Feature::Led).is_empty());
		assert_eq!(entities(&f.ctx(&ir_only), Feature::Ir).len(), 1);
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
			let caps = caps(presence, presence);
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
	fn battery_absent_retracts_sensor_and_level() {
		let f = Fixture::new("bairelay");
		let mains = CameraCapabilitiesView {
			battery: Presence::Absent,
			..Default::default()
		};
		assert!(entities(&f.ctx(&mains), Feature::Battery).is_empty());
		assert_eq!(
			absent_hardware_retractions(&f.ctx(&mains)),
			vec![
				"homeassistant/sensor/bairelay_frontdoor_battery/config".to_string(),
				"bairelay/frontdoor/status/battery_level".to_string(),
			]
		);
		let unknown = CameraCapabilitiesView::default();
		assert_eq!(entities(&f.ctx(&unknown), Feature::Battery).len(), 1);
		assert!(absent_hardware_retractions(&f.ctx(&unknown)).is_empty());
	}

	#[test]
	fn absent_hardware_retractions_cover_config_and_status() {
		use Presence::*;
		let f = Fixture::new("bairelay");
		assert_eq!(
			absent_hardware_retractions(&f.ctx(&caps(Present, Absent))),
			vec![
				"homeassistant/select/bairelay_frontdoor_ir/config".to_string(),
				"bairelay/frontdoor/status/ir".to_string(),
			]
		);
		assert!(absent_hardware_retractions(&f.ctx(&caps(Present, Present))).is_empty());
		assert_eq!(
			absent_hardware_retractions(&f.ctx(&caps(Absent, Absent))).len(),
			4
		);
		// Unknown never retracts: a failed probe must not delete entities.
		assert!(absent_hardware_retractions(&f.ctx(&caps(Unknown, Unknown))).is_empty());
	}

	fn ai_caps(ai: Presence, doorbell: Presence) -> CameraCapabilitiesView {
		CameraCapabilitiesView {
			ai,
			doorbell,
			..Default::default()
		}
	}

	#[test]
	fn unknown_as_present_lifts_only_unknown() {
		use Presence::*;
		let c = CameraCapabilitiesView {
			has_ptz: true,
			status_led: Unknown,
			ir_leds: Absent,
			ai: Unknown,
			doorbell: Present,
			battery: Unknown,
			idle_disconnect: false,
		}
		.unknown_as_present();
		assert!(c.has_ptz);
		assert_eq!(
			(c.status_led, c.ir_leds, c.ai, c.doorbell, c.battery),
			(Present, Absent, Present, Present, Present)
		);
	}

	fn ai_unique_ids(caps: &CameraCapabilitiesView) -> Vec<String> {
		let f = Fixture::new("bairelay");
		parsed(&f.ctx(caps), Feature::Ai)
			.iter()
			.map(|(_, v)| v["unique_id"].as_str().unwrap().to_string())
			.collect()
	}

	#[test]
	fn ai_sensor_payload_shape() {
		let f = Fixture::new("bairelay");
		let caps = ai_caps(Presence::Present, Presence::Present);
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
	fn ai_sensor_gating_by_presence() {
		use Presence::*;
		let base = |o: &str| format!("bairelay_frontdoor_ai_{o}");
		let three = vec![base("person"), base("vehicle"), base("animal")];
		let mut five = three.clone();
		five.push(base("face"));
		five.push(base("package"));
		assert_eq!(ai_unique_ids(&ai_caps(Present, Present)), five);
		assert_eq!(ai_unique_ids(&ai_caps(Present, Unknown)), three);
		assert_eq!(ai_unique_ids(&ai_caps(Present, Absent)), three);
		assert_eq!(ai_unique_ids(&ai_caps(Unknown, Unknown)), three);
		assert_eq!(ai_unique_ids(&ai_caps(Unknown, Present)), five);
		assert!(ai_unique_ids(&ai_caps(Absent, Present)).is_empty());
		assert!(ai_unique_ids(&ai_caps(Absent, Unknown)).is_empty());
	}

	#[test]
	fn doorbell_event_payload_and_gating() {
		use Presence::*;
		let f = Fixture::new("bairelay");
		let caps = ai_caps(Unknown, Present);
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
		assert_eq!(
			parsed(&f.ctx(&ai_caps(Unknown, Unknown)), Feature::Doorbell).len(),
			1
		);
		assert!(parsed(&f.ctx(&ai_caps(Present, Absent)), Feature::Doorbell).is_empty());
	}

	#[test]
	fn ai_and_doorbell_retractions() {
		use Presence::*;
		let f = Fixture::new("bairelay");
		let cfg = |o: &str| format!("homeassistant/binary_sensor/bairelay_frontdoor_ai_{o}/config");
		let st = |o: &str| format!("bairelay/frontdoor/status/ai/{o}");
		let door_cfg = "homeassistant/event/bairelay_frontdoor_doorbell/config".to_string();
		let r = |a, d| absent_hardware_retractions(&f.ctx(&ai_caps(a, d)));
		assert!(r(Present, Present).is_empty());
		assert!(r(Unknown, Unknown).is_empty());
		assert!(r(Present, Unknown).is_empty());
		// Doorbell absent: doorbell entity + face/package only.
		let door_only = [
			door_cfg.clone(),
			cfg("face"),
			st("face"),
			cfg("package"),
			st("package"),
		];
		assert_eq!(r(Present, Absent), door_only);
		assert_eq!(r(Unknown, Absent), door_only);
		// AI absent: all five objects, doorbell untouched.
		let all_ai: Vec<String> = ["person", "vehicle", "animal", "face", "package"]
			.iter()
			.flat_map(|o| [cfg(o), st(o)])
			.collect();
		assert_eq!(r(Absent, Present), all_ai);
		assert_eq!(r(Absent, Unknown), all_ai);
		let both = r(Absent, Absent);
		assert_eq!(both.len(), all_ai.len() + 1);
		assert!(both.contains(&door_cfg));
		let mut dedup = both.clone();
		dedup.sort();
		dedup.dedup();
		assert_eq!(dedup.len(), both.len());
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
