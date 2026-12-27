use crate::ai::AiObject;

/// `online` at every broker connect, the LWT `offline` once bairelay drops off; both retained.
pub fn bridge_status(prefix: &str) -> String {
	format!("{prefix}/status")
}

pub fn status(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status")
}

pub fn status_motion(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/motion")
}

pub fn status_battery_level(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/battery_level")
}

/// Payload: the camera's full battery XML, the answer to `query/battery`.
pub fn status_battery(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/battery")
}

pub fn status_preview(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/preview")
}

pub fn status_floodlight(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/floodlight")
}

pub fn status_floodlight_tasks(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/floodlight_tasks")
}

pub fn status_pir(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/pir")
}

pub fn status_ir(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/ir")
}

pub fn status_led(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/led")
}

pub fn status_ai(prefix: &str, cam: &str, object: AiObject) -> String {
	format!("{prefix}/{cam}/status/ai/{}", object.topic_name())
}

pub fn status_doorbell(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/doorbell")
}

pub fn status_ptz_preset(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/ptz/preset")
}

pub fn control_floodlight(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/floodlight")
}

pub fn control_floodlight_tasks(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/floodlight_tasks")
}

pub fn control_led(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/led")
}

pub fn control_ir(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/ir")
}

pub fn control_pir(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/pir")
}

pub fn control_reboot(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/reboot")
}

pub fn control_ptz(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/ptz")
}

pub fn control_ptz_preset(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/ptz/preset")
}

pub fn control_ptz_assign(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/ptz/assign")
}

pub fn control_zoom(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/zoom")
}

pub fn control_siren(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/siren")
}

pub fn control_talk(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/talk")
}

/// Payload: `playing`, `done` or `error: <text>`.
pub fn status_talk(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/status/talk")
}

pub fn control_wakeup(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/control/wakeup")
}

pub fn query_battery(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/query/battery")
}

pub fn query_preview(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/query/preview")
}

pub fn query_pir(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/query/pir")
}

pub fn query_ptz_preset(prefix: &str, cam: &str) -> String {
	format!("{prefix}/{cam}/query/ptz/preset")
}

pub fn subscribe_topics(prefix: &str, cam: &str) -> Vec<String> {
	vec![
		control_floodlight(prefix, cam),
		control_floodlight_tasks(prefix, cam),
		control_led(prefix, cam),
		control_ir(prefix, cam),
		control_pir(prefix, cam),
		control_reboot(prefix, cam),
		control_ptz(prefix, cam),
		control_ptz_preset(prefix, cam),
		control_ptz_assign(prefix, cam),
		control_zoom(prefix, cam),
		control_siren(prefix, cam),
		control_wakeup(prefix, cam),
		control_talk(prefix, cam),
		query_battery(prefix, cam),
		query_preview(prefix, cam),
		query_pir(prefix, cam),
		query_ptz_preset(prefix, cam),
	]
}
