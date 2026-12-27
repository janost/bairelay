//! The `BcCamera` methods that the binary calls outside the stream code, as a dyn-compatible
//! trait, so that tests can use a `FakeCamera`.

use async_trait::async_trait;
use std::net::IpAddr;
use time::OffsetDateTime;
use tokio::sync::mpsc::Receiver;

use crate::bc::xml::{
	AbilityInfo, BatteryInfo, FloodlightStatusList, HaCfg, HttpPort, HttpsPort, LedState, LinkType,
	OnvifPort, PtzPreset, RfAlarmCfg, RtmpPort, RtspPort, ServerPort, Support, TalkAbility,
	TalkConfig, UserList, VersionInfo,
};

use super::{BcCamera, BcCameraOpt, Direction, Error, LightState, MotionData, Result, SessionPath};

/// Each method has the name and signature of its `BcCamera` method, so that the
/// forwarding blanket impl reads as one line per method.
#[async_trait]
pub trait CameraDriver: Send + Sync {
	/// Subscribe to motion events; returns a [`MotionData`] stream.
	async fn listen_on_motion(&self) -> Result<MotionData>;
	/// Request the camera's current battery status.
	async fn battery_info(&self) -> Result<BatteryInfo>;
	/// Request the camera's current PIR configuration.
	async fn get_pirstate(&self) -> Result<RfAlarmCfg>;
	/// Enable or disable the PIR sensor.
	async fn pir_set(&self, state: bool) -> Result<()>;

	/// Subscribe to floodlight status updates.
	async fn listen_on_floodlight(&self) -> Result<Receiver<FloodlightStatusList>>;
	/// Query whether the camera's floodlight tasks are enabled.
	async fn is_floodlight_tasks_enabled(&self) -> Result<bool>;
	/// Enable or disable the floodlight tasks engine.
	async fn floodlight_tasks_enable(&self, state: bool) -> Result<()>;
	/// Manually trigger the floodlight for `duration` seconds.
	async fn set_floodlight_manual(&self, state: bool, duration: u16) -> Result<()>;

	/// Send a PTZ movement command.
	async fn send_ptz(&self, direction: Direction, amount: f32) -> Result<()>;
	/// Create or overwrite a named PTZ preset.
	async fn set_ptz_preset(&self, preset_id: u8, name: String) -> Result<()>;
	/// Move the camera to a saved PTZ preset.
	async fn moveto_ptz_preset(&self, preset_id: u8) -> Result<()>;
	/// Move the camera's zoom to an absolute position.
	async fn zoom_to(&self, zoom_pos: u32) -> Result<()>;

	/// Request a JPEG snapshot from the camera.
	async fn get_snapshot(&self) -> Result<Vec<u8>>;

	/// Turn the status LED (small indicator light) on or off.
	async fn led_light_set(&self, state: bool) -> Result<()>;
	/// Set the IR night-vision LED mode.
	async fn irled_light_set(&self, state: LightState) -> Result<()>;

	/// Reboot the camera.
	async fn reboot(&self) -> Result<()>;
	/// Trigger the built-in siren.
	async fn siren(&self) -> Result<()>;

	/// Request the camera's two-way audio `<TalkAbility>`; needs the `two_way_audio` ability.
	async fn talk_ability(&self) -> Result<TalkAbility>;
	/// Play `adpcm`, blocks of `length_per_encoder / 2 + 4` bytes, paced at real time. Checks no
	/// ability: battery doorbells talk without advertising `two_way_audio`.
	async fn talk(&self, adpcm: &[u8], talk_config: TalkConfig) -> Result<()>;

	/// Read the night-vision mode (`state`) and the status LED (`lightState`). Values for hardware
	/// that the camera lacks are placeholders.
	async fn get_ledstate(&self) -> Result<LedState>;

	/// Read the HTTP webhook configuration. `None` when the 200 reply carries no `<HaCfg>`.
	async fn get_ha_cfg(&self) -> Result<Option<HaCfg>>;

	/// Write `cfg` into the HTTP webhook configuration of the camera, then read it back. `None`
	/// when the read-back finds no `<HaCfg>`.
	async fn set_ha_cfg(&self, cfg: &HaCfg) -> Result<Option<HaCfg>>;

	/// Whether the ability report from the login lists `name`; `None` when there was no report.
	async fn ability_advertised(&self, name: &str) -> Option<bool>;

	/// Like [`Self::ability_advertised`], for names that contain `needle` in any case.
	async fn ability_name_contains(&self, needle: &str) -> Option<bool>;

	/// The camera's IP when the session reaches it directly, over TCP or local discovery.
	fn camera_ip(&self) -> Option<IpAddr>;

	/// How the session reaches the camera; `None` only for a mock.
	fn session_path(&self) -> Option<SessionPath>;

	/// Whether the camera also answers at the address in `options`, which has no uid. The error says
	/// why not.
	async fn check_tcp(&self, options: &BcCameraOpt) -> Result<()>;

	/// Read the camera's PTZ preset list.
	async fn get_ptz_preset(&self) -> Result<PtzPreset>;

	/// Read the camera model / firmware / hardware version block.
	async fn version(&self) -> Result<VersionInfo>;

	/// Set the camera's onboard clock to `timestamp`.
	async fn set_time(&self, timestamp: OffsetDateTime) -> Result<()>;

	/// List the camera's configured user accounts.
	async fn get_users(&self) -> Result<UserList>;
	/// Add a new user account.
	async fn add_user(&self, user_name: String, password: String, user_level: u8) -> Result<()>;
	/// Change the password on an existing user account.
	async fn modify_user(&self, user_name: String, password: String) -> Result<()>;
	/// Remove a user account.
	async fn delete_user(&self, user_name: String) -> Result<()>;

	/// Read the config of the Baichuan port.
	async fn get_serverport(&self) -> Result<ServerPort>;
	/// Update the config of the Baichuan port.
	async fn set_serverport(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()>;
	/// Read the HTTP service config.
	async fn get_http(&self) -> Result<HttpPort>;
	/// Update the HTTP service config.
	async fn set_http(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()>;
	/// Read the HTTPS service config.
	async fn get_https(&self) -> Result<HttpsPort>;
	/// Update the HTTPS service config.
	async fn set_https(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()>;
	/// Read the RTSP service config.
	async fn get_rtsp(&self) -> Result<RtspPort>;
	/// Update the RTSP service config.
	async fn set_rtsp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()>;
	/// Read the RTMP service config.
	async fn get_rtmp(&self) -> Result<RtmpPort>;
	/// Update the RTMP service config.
	async fn set_rtmp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()>;
	/// Read the ONVIF service config.
	async fn get_onvif(&self) -> Result<OnvifPort>;
	/// Update the ONVIF service config.
	async fn set_onvif(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()>;

	/// Request how the camera is connected; also a cheap liveness probe.
	async fn get_linktype(&self) -> Result<LinkType>;

	/// Whether the camera answers. A reply without `link_type`, as some firmwares send it, counts:
	/// it is [`Error::UnintelligibleReply`] in [`Self::get_linktype`].
	async fn keepalive_probe(&self) -> Result<()> {
		match self.get_linktype().await {
			Ok(_) => Ok(()),
			Err(Error::UnintelligibleReply { .. }) => Ok(()),
			Err(e) => Err(e),
		}
	}

	/// Request the camera's capability report.
	async fn get_support(&self) -> Result<Support>;

	/// Fetch the permissions of the logged-in user, by module.
	async fn get_abilityinfo(&self) -> Result<AbilityInfo>;
}

#[async_trait]
impl CameraDriver for BcCamera {
	async fn listen_on_motion(&self) -> Result<MotionData> {
		BcCamera::listen_on_motion(self).await
	}
	async fn battery_info(&self) -> Result<BatteryInfo> {
		BcCamera::battery_info(self).await
	}
	async fn get_pirstate(&self) -> Result<RfAlarmCfg> {
		BcCamera::get_pirstate(self).await
	}
	async fn pir_set(&self, state: bool) -> Result<()> {
		BcCamera::pir_set(self, state).await
	}

	async fn listen_on_floodlight(&self) -> Result<Receiver<FloodlightStatusList>> {
		BcCamera::listen_on_floodlight(self).await
	}
	async fn is_floodlight_tasks_enabled(&self) -> Result<bool> {
		BcCamera::is_floodlight_tasks_enabled(self).await
	}
	async fn floodlight_tasks_enable(&self, state: bool) -> Result<()> {
		BcCamera::floodlight_tasks_enable(self, state).await
	}
	async fn set_floodlight_manual(&self, state: bool, duration: u16) -> Result<()> {
		BcCamera::set_floodlight_manual(self, state, duration).await
	}

	async fn send_ptz(&self, direction: Direction, amount: f32) -> Result<()> {
		BcCamera::send_ptz(self, direction, amount).await
	}
	async fn set_ptz_preset(&self, preset_id: u8, name: String) -> Result<()> {
		BcCamera::set_ptz_preset(self, preset_id, name).await
	}
	async fn moveto_ptz_preset(&self, preset_id: u8) -> Result<()> {
		BcCamera::moveto_ptz_preset(self, preset_id).await
	}
	async fn zoom_to(&self, zoom_pos: u32) -> Result<()> {
		BcCamera::zoom_to(self, zoom_pos).await
	}

	async fn get_snapshot(&self) -> Result<Vec<u8>> {
		BcCamera::get_snapshot(self).await
	}

	async fn led_light_set(&self, state: bool) -> Result<()> {
		BcCamera::led_light_set(self, state).await
	}
	async fn irled_light_set(&self, state: LightState) -> Result<()> {
		BcCamera::irled_light_set(self, state).await
	}

	async fn reboot(&self) -> Result<()> {
		BcCamera::reboot(self).await
	}
	async fn siren(&self) -> Result<()> {
		BcCamera::siren(self).await
	}

	async fn talk_ability(&self) -> Result<TalkAbility> {
		BcCamera::talk_ability(self).await
	}
	async fn talk(&self, adpcm: &[u8], talk_config: TalkConfig) -> Result<()> {
		BcCamera::talk(self, adpcm, talk_config).await
	}

	async fn get_ledstate(&self) -> Result<LedState> {
		BcCamera::get_ledstate(self).await
	}

	async fn get_ha_cfg(&self) -> Result<Option<HaCfg>> {
		BcCamera::get_ha_cfg(self).await
	}

	async fn set_ha_cfg(&self, cfg: &HaCfg) -> Result<Option<HaCfg>> {
		BcCamera::set_ha_cfg(self, cfg).await
	}

	async fn ability_advertised(&self, name: &str) -> Option<bool> {
		BcCamera::ability_advertised(self, name).await
	}

	async fn ability_name_contains(&self, needle: &str) -> Option<bool> {
		BcCamera::ability_name_contains(self, needle).await
	}

	fn camera_ip(&self) -> Option<IpAddr> {
		BcCamera::camera_ip(self)
	}

	fn session_path(&self) -> Option<SessionPath> {
		self.path
	}

	async fn check_tcp(&self, options: &BcCameraOpt) -> Result<()> {
		BcCamera::find_camera(options).await.map(drop)
	}

	async fn get_ptz_preset(&self) -> Result<PtzPreset> {
		BcCamera::get_ptz_preset(self).await
	}

	async fn version(&self) -> Result<VersionInfo> {
		BcCamera::version(self).await
	}

	async fn set_time(&self, timestamp: OffsetDateTime) -> Result<()> {
		BcCamera::set_time(self, timestamp).await
	}

	async fn get_users(&self) -> Result<UserList> {
		BcCamera::get_users(self).await
	}
	async fn add_user(&self, user_name: String, password: String, user_level: u8) -> Result<()> {
		BcCamera::add_user(self, user_name, password, user_level).await
	}
	async fn modify_user(&self, user_name: String, password: String) -> Result<()> {
		BcCamera::modify_user(self, user_name, password).await
	}
	async fn delete_user(&self, user_name: String) -> Result<()> {
		BcCamera::delete_user(self, user_name).await
	}

	async fn get_serverport(&self) -> Result<ServerPort> {
		BcCamera::get_serverport(self).await
	}
	async fn set_serverport(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		BcCamera::set_serverport(self, set_on, set_port).await
	}
	async fn get_http(&self) -> Result<HttpPort> {
		BcCamera::get_http(self).await
	}
	async fn set_http(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		BcCamera::set_http(self, set_on, set_port).await
	}
	async fn get_https(&self) -> Result<HttpsPort> {
		BcCamera::get_https(self).await
	}
	async fn set_https(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		BcCamera::set_https(self, set_on, set_port).await
	}
	async fn get_rtsp(&self) -> Result<RtspPort> {
		BcCamera::get_rtsp(self).await
	}
	async fn set_rtsp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		BcCamera::set_rtsp(self, set_on, set_port).await
	}
	async fn get_rtmp(&self) -> Result<RtmpPort> {
		BcCamera::get_rtmp(self).await
	}
	async fn set_rtmp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		BcCamera::set_rtmp(self, set_on, set_port).await
	}
	async fn get_onvif(&self) -> Result<OnvifPort> {
		BcCamera::get_onvif(self).await
	}
	async fn set_onvif(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		BcCamera::set_onvif(self, set_on, set_port).await
	}

	async fn get_linktype(&self) -> Result<LinkType> {
		BcCamera::get_linktype(self).await
	}

	async fn get_support(&self) -> Result<Support> {
		BcCamera::get_support(self).await
	}

	async fn get_abilityinfo(&self) -> Result<AbilityInfo> {
		BcCamera::get_abilityinfo(self).await
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc::model::*;
	use crate::bc::xml::*;
	use crate::bc_protocol::connection::mock::{MockConnection, reply_200_xml, reply_err_code};
	use Ext::*;
	use Fails::*;
	use Silence::*;

	/// The error of a command whose first reply lacks its block
	#[derive(Clone, Copy, Debug)]
	enum Fails {
		/// `UnintelligibleReply`
		Message,
		/// `UnintelligibleXml`
		Xml,
	}

	/// What a command does when its request gets no reply
	#[derive(Clone, Copy, Debug, PartialEq)]
	enum Silence {
		/// An error after 10 s
		TimesOut,
		/// Success after 500 ms
		Accepted,
	}

	/// The extension of a request
	#[derive(Clone, Copy, Debug)]
	enum Ext {
		Bare,
		Channel,
		/// The channel as `rfId`
		Rf,
		Admin,
		/// The user and the areas to report
		Areas,
	}

	impl Ext {
		fn extension(self) -> Option<Extension> {
			let mut ext = Extension::default();
			match self {
				Bare => return None,
				Channel => ext.channel_id = Some(CHANNEL),
				Rf => ext.rf_id = Some(CHANNEL),
				Admin => ext.user_name = Some("admin".to_string()),
				Areas => {
					ext.user_name = Some("admin".to_string());
					ext.token = Some(
						"system, streaming, PTZ, IO, security, replay, disk,  network, alarm, \
						 record, video, image"
							.to_string(),
					);
				}
			}
			Some(ext)
		}
	}

	/// The channel of the camera in these tests
	const CHANNEL: u8 = 3;

	type Request = (u32, Ext);

	/// (name, reads before its request, its request, ability as the camera lists it, what no reply to
	/// the request means, error when the first reply lacks its block)
	type Command = (
		&'static str,
		&'static [Request],
		Request,
		&'static str,
		Silence,
		Option<Fails>,
	);

	const PIR: Request = (MSG_ID_GET_PIR_ALARM, Rf);
	const LIGHT_TASKS: Request = (MSG_ID_FLOODLIGHT_TASKS_READ, Channel);
	const LED: Request = (MSG_ID_GET_LED_STATUS, Channel);
	const SET_LED: Request = (MSG_ID_SET_LED_STATUS, Channel);
	const PRESET: Request = (MSG_ID_PTZ_CONTROL_PRESET, Channel);
	const HA_CFG: Request = (MSG_ID_GET_HA_CFG, Channel);
	const PORTS: Request = (MSG_ID_GET_SERVICE_PORTS, Bare);
	const SET_PORTS: Request = (MSG_ID_SET_SERVICE_PORTS, Bare);
	const USERS: Request = (MSG_ID_GET_ABILITY_SUPPORT, Admin);
	const SET_USERS: Request = (MSG_ID_UPDATE_USER_LIST, Bare);
	const SET_TIME_READS: &[Request] = &[(MSG_ID_GET_DST, Bare), (MSG_ID_GET_GENERAL, Bare)];

	#[rustfmt::skip]
	const COMMANDS: &[Command] = &[
		("listen_on_motion", &[], (MSG_ID_MOTION_REQUEST, Bare), "motion_rw", TimesOut, None),
		("battery_info", &[], (MSG_ID_BATTERY_INFO, Channel), "", TimesOut, Some(Message)),
		("get_pirstate", &[], PIR, "rfAlarm_ro", TimesOut, Some(Message)),
		("pir_set", &[PIR], (MSG_ID_START_PIR_ALARM, Rf), "rfAlarm_rw", Accepted, Some(Message)),
		("is_floodlight_tasks_enabled", &[], LIGHT_TASKS, "", TimesOut, Some(Message)),
		("floodlight_tasks_enable", &[LIGHT_TASKS], (MSG_ID_FLOODLIGHT_TASKS_WRITE, Channel), "", TimesOut, Some(Message)),
		("set_floodlight_manual", &[], (MSG_ID_FLOODLIGHT_MANUAL, Channel), "", Accepted, None),
		("send_ptz", &[], (MSG_ID_PTZ_CONTROL, Channel), "control_rw", TimesOut, None),
		("get_ptz_preset", &[], (MSG_ID_GET_PTZ_PRESET, Channel), "control_ro", TimesOut, Some(Message)),
		("set_ptz_preset", &[], PRESET, "control_rw", TimesOut, None),
		("moveto_ptz_preset", &[], PRESET, "control_rw", TimesOut, None),
		("zoom_to", &[(MSG_ID_GET_ZOOM_FOCUS, Channel)], (MSG_ID_SET_ZOOM_FOCUS, Channel), "control_rw", TimesOut, Some(Message)),
		("get_snapshot", &[], (MSG_ID_SNAP, Channel), "preview_ro", TimesOut, Some(Message)),
		("get_ledstate", &[], LED, "", TimesOut, Some(Message)),
		("led_light_set", &[LED], SET_LED, "", Accepted, Some(Message)),
		("irled_light_set", &[LED], SET_LED, "", Accepted, Some(Message)),
		("reboot", &[], (MSG_ID_REBOOT, Bare), "reboot_rw", TimesOut, None),
		("siren", &[], (MSG_ID_PLAY_AUDIO, Channel), "siren_rw", TimesOut, None),
		("talk_ability", &[], (MSG_ID_TALKABILITY, Channel), "two_way_audio_ro", TimesOut, Some(Message)),
		("talk", &[], (MSG_ID_TALKCONFIG, Channel), "", TimesOut, None),
		("get_ha_cfg", &[], HA_CFG, "", TimesOut, None),
		("set_ha_cfg", &[HA_CFG], (MSG_ID_SET_HA_CFG, Channel), "", Accepted, None),
		("version", &[], (MSG_ID_VERSION, Bare), "version_ro", TimesOut, Some(Message)),
		("set_time", SET_TIME_READS, (MSG_ID_SET_GENERAL, Bare), "general_rw", TimesOut, Some(Message)),
		("get_users", &[], USERS, "user_ro", TimesOut, Some(Message)),
		("add_user", &[USERS], SET_USERS, "user_rw", Accepted, Some(Message)),
		("modify_user", &[USERS], SET_USERS, "user_rw", Accepted, Some(Message)),
		("delete_user", &[USERS], SET_USERS, "user_rw", Accepted, Some(Message)),
		("get_serverport", &[], PORTS, "port_ro", TimesOut, Some(Xml)),
		("get_http", &[], PORTS, "port_ro", TimesOut, Some(Xml)),
		("get_https", &[], PORTS, "port_ro", TimesOut, Some(Xml)),
		("get_rtsp", &[], PORTS, "port_ro", TimesOut, Some(Xml)),
		("get_rtmp", &[], PORTS, "port_ro", TimesOut, Some(Xml)),
		("get_onvif", &[], PORTS, "port_ro", TimesOut, Some(Xml)),
		("set_serverport", &[PORTS], SET_PORTS, "port_rw", Accepted, Some(Xml)),
		("set_http", &[PORTS], SET_PORTS, "port_rw", Accepted, Some(Xml)),
		("set_https", &[PORTS], SET_PORTS, "port_rw", Accepted, Some(Xml)),
		("set_rtsp", &[PORTS], SET_PORTS, "port_rw", Accepted, Some(Xml)),
		("set_rtmp", &[PORTS], SET_PORTS, "port_rw", Accepted, Some(Xml)),
		("set_onvif", &[PORTS], SET_PORTS, "port_rw", Accepted, Some(Xml)),
		("get_linktype", &[], (MSG_ID_PING, Bare), "", TimesOut, Some(Message)),
		("get_support", &[], (MSG_ID_GET_SUPPORT, Bare), "", TimesOut, Some(Message)),
		("get_abilityinfo", &[], (MSG_ID_ABILITY_INFO, Areas), "", TimesOut, Some(Message)),
	];

	async fn run(name: &str, cam: &dyn CameraDriver) -> Result<()> {
		let admin = || "admin".to_string();
		match name {
			"listen_on_motion" => cam.listen_on_motion().await.map(drop),
			"battery_info" => cam.battery_info().await.map(drop),
			"get_pirstate" => cam.get_pirstate().await.map(drop),
			"pir_set" => cam.pir_set(true).await,
			"is_floodlight_tasks_enabled" => cam.is_floodlight_tasks_enabled().await.map(drop),
			"floodlight_tasks_enable" => cam.floodlight_tasks_enable(true).await,
			"set_floodlight_manual" => cam.set_floodlight_manual(true, 30).await,
			"send_ptz" => cam.send_ptz(Direction::Up, 1.0).await,
			"get_ptz_preset" => cam.get_ptz_preset().await.map(drop),
			"set_ptz_preset" => cam.set_ptz_preset(1, "home".to_string()).await,
			"moveto_ptz_preset" => cam.moveto_ptz_preset(1).await,
			"zoom_to" => cam.zoom_to(1000).await,
			"get_snapshot" => cam.get_snapshot().await.map(drop),
			"get_ledstate" => cam.get_ledstate().await.map(drop),
			"led_light_set" => cam.led_light_set(true).await,
			"irled_light_set" => cam.irled_light_set(LightState::On).await,
			"reboot" => cam.reboot().await,
			"siren" => cam.siren().await,
			"talk_ability" => cam.talk_ability().await.map(drop),
			"talk" => {
				let mut config = TalkConfig::default();
				config.audio_config.audio_type = "adpcm".to_string();
				config.audio_config.sample_rate = 16000;
				cam.talk(&[], config).await
			}
			"get_ha_cfg" => cam.get_ha_cfg().await.map(drop),
			"set_ha_cfg" => cam.set_ha_cfg(&HaCfg::default()).await.map(drop),
			"version" => cam.version().await.map(drop),
			"set_time" => cam.set_time(OffsetDateTime::UNIX_EPOCH).await,
			"get_users" => cam.get_users().await.map(drop),
			"add_user" => cam.add_user("guest".to_string(), admin(), 0).await,
			"modify_user" => cam.modify_user(admin(), admin()).await,
			"delete_user" => cam.delete_user(admin()).await,
			"get_serverport" => cam.get_serverport().await.map(drop),
			"get_http" => cam.get_http().await.map(drop),
			"get_https" => cam.get_https().await.map(drop),
			"get_rtsp" => cam.get_rtsp().await.map(drop),
			"get_rtmp" => cam.get_rtmp().await.map(drop),
			"get_onvif" => cam.get_onvif().await.map(drop),
			"set_serverport" => cam.set_serverport(Some(true), None).await,
			"set_http" => cam.set_http(Some(true), None).await,
			"set_https" => cam.set_https(Some(true), None).await,
			"set_rtsp" => cam.set_rtsp(Some(true), None).await,
			"set_rtmp" => cam.set_rtmp(Some(true), None).await,
			"set_onvif" => cam.set_onvif(Some(true), None).await,
			"get_linktype" => cam.get_linktype().await.map(drop),
			"get_support" => cam.get_support().await.map(drop),
			"get_abilityinfo" => cam.get_abilityinfo().await.map(drop),
			_ => panic!("no command {name}"),
		}
	}

	/// Every block that a command reads before its own request
	fn state() -> BcXml {
		BcXml {
			rf_alarm_cfg: Some(Settings::default()),
			floodlight_task: Some(Settings::default()),
			ptz_zoom_focus: Some(PtzZoomFocus::default()),
			led_state: Some(Settings::default()),
			ha_cfg: Some(Settings::default()),
			dst: Some(Dst::default()),
			system_general: Some(Settings::default()),
			user_list: Some(UserList {
				user_list: Some(vec![User {
					user_name: "admin".to_string(),
					..Default::default()
				}]),
				..Default::default()
			}),
			server_port: Some(Settings::default()),
			http_port: Some(Settings::default()),
			https_port: Some(Settings::default()),
			rtsp_port: Some(Settings::default()),
			rtmp_port: Some(Settings::default()),
			onvif_port: Some(Settings::default()),
			..Default::default()
		}
	}

	/// Answers `reads` with [`state`] and then `last` with each of `replies`.
	async fn camera(reads: &[Request], last: Request, replies: &[Reply]) -> BcCamera {
		let mut mock = MockConnection::new();
		for (read, ext) in reads.iter().copied() {
			mock = mock.expect_msg(read).reply_with(move |req| {
				assert_envelope(req, ext);
				reply_200_xml(req, state())
			});
		}
		for reply in replies.iter().copied() {
			mock = mock.expect_msg(last.0).reply_with_many(move |req| {
				assert_envelope(req, last.1);
				reply(req)
			});
		}
		let mut cam = BcCamera::from_mock_connection(mock.build().await).await;
		cam.channel_id = CHANNEL;
		cam
	}

	/// Checks what a request carries beside its XML. After a panic here the command gets no reply.
	fn assert_envelope(req: &Bc, ext: Ext) {
		let meta = BcMeta {
			channel_id: CHANNEL,
			stream_type: 0,
			response_code: 0,
			class: 0x6414,
			..req.meta
		};
		assert_eq!(req.meta, meta);
		let BcBody::ModernMsg(ModernMsg { extension, .. }) = &req.body else {
			panic!("legacy message: {req:?}");
		};
		assert_eq!(*extension, ext.extension(), "message {}", req.meta.msg_id);
	}

	type Reply = fn(&Bc) -> Vec<Bc>;

	const REFUSE: Reply = |req| vec![reply_err_code(req, 500)];
	const NOT_READY: Reply = |req| vec![reply_err_code(req, 400)];
	const NO_BLOCK: Reply = |req| vec![reply_200_xml(req, BcXml::default())];

	fn refused(err: &Error, msg_id: u32) -> bool {
		matches!(err, Error::CameraServiceUnavailable { id, code: 500 } if *id == msg_id)
	}

	/// The reads of a command that must succeed: `set_time` goes on without the DST settings.
	fn needed_reads(reads: &[Request]) -> impl Iterator<Item = (usize, Request)> {
		let reads = reads.iter().copied().enumerate();
		reads.filter(|(_, (read, _))| *read != MSG_ID_GET_DST)
	}

	#[tokio::test]
	async fn a_refused_request_fails_the_command_with_its_code() {
		for &(name, reads, request, ..) in COMMANDS {
			let requests = needed_reads(reads).chain([(reads.len(), request)]);
			for (n, last) in requests {
				let cam = camera(&reads[..n], last, &[REFUSE]).await;
				let err = run(name, &cam).await.expect_err(name);
				assert!(refused(&err, last.0), "{name} at {last:?}: {err:?}");
			}
		}
	}

	/// Not `<Support>`, which holds up the session, and not the battery, which a mains camera always
	/// refuses with this code.
	#[tokio::test(start_paused = true)]
	async fn four_reads_wait_for_a_waking_camera() {
		let waiting = [PIR.0, MSG_ID_SNAP, HA_CFG.0, PORTS.0];
		for &(name, reads, request, ..) in COMMANDS {
			let (n, first) = needed_reads(reads).next().unwrap_or((0, request));
			let cam = camera(&reads[..n], first, &[NOT_READY, REFUSE]).await;
			let err = run(name, &cam).await.expect_err(name);
			let Error::CameraServiceUnavailable { code, .. } = err else {
				panic!("{name}: {err:?}");
			};
			assert_eq!(code == 500, waiting.contains(&first.0), "{name}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_command_does_not_wait_for_ever() {
		for &(name, reads, request, _, silence, _) in COMMANDS {
			let cam = camera(reads, request, &[|_| vec![]]).await;
			let start = tokio::time::Instant::now();
			let result = run(name, &cam).await;
			let timed_out = matches!(result, Err(Error::Timeout(_)));
			assert_eq!(timed_out, silence == TimesOut, "{name}: {result:?}");
			let limit = if timed_out { 10_000 } else { 500 };
			assert_eq!(start.elapsed().as_millis(), limit, "{name}");
		}
	}

	#[tokio::test]
	async fn a_reply_without_its_block_fails_the_command() {
		for &(name, reads, request, _, _, without_block) in COMMANDS {
			let Some(fails) = without_block else {
				continue;
			};
			let (n, read) = needed_reads(reads).next().unwrap_or((0, request));
			let cam = camera(&reads[..n], read, &[NO_BLOCK]).await;
			let err = run(name, &cam).await.expect_err(name);
			let ok = match fails {
				Message => matches!(err, Error::UnintelligibleReply { .. }),
				Xml => matches!(err, Error::UnintelligibleXml { .. }),
			};
			assert!(ok, "{name}: {err:?}");
		}
	}

	#[tokio::test]
	async fn a_command_needs_its_ability_and_no_other() {
		for &(command, reads, request, ability, ..) in COMMANDS {
			let (ability, access) = ability.rsplit_once('_').unwrap_or_default();

			let cam = camera(reads, request, &[REFUSE]).await;
			cam.test_abilities_reported().await;
			let err = run(command, &cam).await.expect_err(command);
			let ok = match &err {
				Error::MissingAbility { name, actual, .. } => name == ability && *actual == "none",
				err => ability.is_empty() && refused(err, request.0),
			};
			assert!(ok, "{command} without an ability: {err:?}");

			let cam = camera(reads, request, &[REFUSE]).await;
			cam.test_set_ability(ability, false).await;
			let err = run(command, &cam).await.expect_err(command);
			let ok = match &err {
				Error::MissingAbility { name, actual, .. } => {
					access == "rw" && name == ability && *actual == "read"
				}
				err => access != "rw" && refused(err, request.0),
			};
			assert!(ok, "{command} with read access: {err:?}");
		}
	}
}
