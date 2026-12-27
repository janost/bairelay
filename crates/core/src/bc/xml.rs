#![allow(non_snake_case)]

pub use super::settings::Settings;
use serde::{Deserialize, Serialize};
use std::io::Write;

#[cfg(test)]
use indoc::indoc;

/// There are two types of payloads xml and binary
#[derive(PartialEq, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum BcPayloads {
	/// XML payloads are the more common ones and include payloads for camera controls
	BcXml(BcXml),
	/// Binary payloads are received from the camera for streams and sent to the camera
	/// for talk-back and firmware updates
	Binary(Vec<u8>),
}

/// The top level BC Xml
#[derive(PartialEq, Default, Debug, Deserialize, Serialize)]
#[serde(default, rename = "body")]
pub struct BcXml {
	/// Encryption xml is received during login and contain the NONCE
	#[serde(
		default,
		rename = "Encryption",
		skip_serializing_if = "Option::is_none"
	)]
	pub encryption: Option<Encryption>,
	/// LoginUser xml is used during modern login
	#[serde(default, rename = "LoginUser", skip_serializing_if = "Option::is_none")]
	pub login_user: Option<LoginUser>,
	/// LoginNet xml is used during modern login
	#[serde(default, rename = "LoginNet", skip_serializing_if = "Option::is_none")]
	pub login_net: Option<LoginNet>,
	/// The final part of a login sequence will return DeviceInfo xml
	#[serde(
		default,
		rename = "DeviceInfo",
		skip_serializing_if = "Option::is_none"
	)]
	pub device_info: Option<DeviceInfo>,
	/// The VersionInfo xml is received in reply to a version request
	#[serde(
		default,
		rename = "VersionInfo",
		skip_serializing_if = "Option::is_none"
	)]
	pub version_info: Option<VersionInfo>,
	/// Preview xml is used as part of the stream request to set the stream quality and channel
	#[serde(default, rename = "Preview", skip_serializing_if = "Option::is_none")]
	pub preview: Option<Preview>,
	#[serde(
		default,
		rename = "SystemGeneral",
		skip_serializing_if = "Option::is_none"
	)]
	/// SystemGeneral xml is sent or received as part of the clock get/setting
	pub system_general: Option<Settings>,
	/// Daylight-saving configuration, the reply to `MSG_ID_GET_DST`; see [`Dst`]
	#[serde(default, rename = "Dst", skip_serializing_if = "Option::is_none")]
	pub dst: Option<Dst>,
	/// Received as part of the LEDState info request
	#[serde(default, rename = "LedState", skip_serializing_if = "Option::is_none")]
	pub led_state: Option<Settings>,
	/// The camera's HTTP webhook (`MSG_ID_GET_HA_CFG`, `MSG_ID_SET_HA_CFG`)
	#[serde(default, rename = "HaCfg", skip_serializing_if = "Option::is_none")]
	pub ha_cfg: Option<HaCfg>,
	/// Sent as part of the TalkConfig to prepare the camera for audio talk-back
	#[serde(
		default,
		rename = "TalkConfig",
		skip_serializing_if = "Option::is_none"
	)]
	pub talk_config: Option<TalkConfig>,
	/// rfAlarmCfg xml is sent or received as part of the PIR get/setting
	#[serde(
		default,
		rename = "rfAlarmCfg",
		skip_serializing_if = "Option::is_none"
	)]
	pub rf_alarm_cfg: Option<Settings>,
	/// Revieced as part of the TalkAbility request
	#[serde(
		default,
		rename = "TalkAbility",
		skip_serializing_if = "Option::is_none"
	)]
	pub talk_ability: Option<TalkAbility>,
	/// Received when motion is detected
	#[serde(
		default,
		rename = "AlarmEventList",
		skip_serializing_if = "Option::is_none"
	)]
	pub alarm_event_list: Option<AlarmEventList>,
	/// Sent to move the camera
	#[serde(
		default,
		rename = "PtzControl",
		skip_serializing_if = "Option::is_none"
	)]
	pub ptz_control: Option<PtzControl>,
	/// Sent to manually control the floodlight
	#[serde(
		default,
		rename = "FloodlightManual",
		skip_serializing_if = "Option::is_none"
	)]
	pub floodlight_manual: Option<FloodlightManual>,
	/// Received when the floodlight status is updated
	#[serde(
		rename = "FloodlightStatusList",
		skip_serializing_if = "Option::is_none"
	)]
	pub floodlight_status_list: Option<FloodlightStatusList>,
	/// Sent or received for the PTZ preset functionality
	#[serde(default, rename = "PtzPreset", skip_serializing_if = "Option::is_none")]
	pub ptz_preset: Option<PtzPreset>,
	/// Received on login/low battery events
	#[serde(
		default,
		rename = "BatteryList",
		skip_serializing_if = "Option::is_none"
	)]
	pub battery_list: Option<BatteryList>,
	/// Received on request for battery info
	#[serde(
		default,
		rename = "BatteryInfo",
		skip_serializing_if = "Option::is_none"
	)]
	pub battery_info: Option<BatteryInfo>,
	/// Received on request for a users persmissions/capabilitoes
	#[serde(
		default,
		rename = "AbilityInfo",
		skip_serializing_if = "Option::is_none"
	)]
	pub ability_info: Option<AbilityInfo>,
	/// Received on request for a link type
	#[serde(default, rename = "LinkType", skip_serializing_if = "Option::is_none")]
	pub link_type: Option<LinkType>,
	/// Received AND send for the snap message
	#[serde(default, rename = "Snap", skip_serializing_if = "Option::is_none")]
	pub snap: Option<Snap>,
	/// The floodlight settings for automatically turning on/off on schedule/motion
	#[serde(
		default,
		rename = "FloodlightTask",
		skip_serializing_if = "Option::is_none"
	)]
	pub floodlight_task: Option<Settings>,
	/// For geting the zoom anf focus of the camera
	#[serde(
		default,
		rename = "PtzZoomFocus",
		skip_serializing_if = "Option::is_none"
	)]
	pub ptz_zoom_focus: Option<PtzZoomFocus>,
	/// For zooming the camera
	#[serde(
		default,
		rename = "StartZoomFocus",
		skip_serializing_if = "Option::is_none"
	)]
	pub start_zoom_focus: Option<StartZoomFocus>,
	/// Get the support xml
	#[serde(default, rename = "Support", skip_serializing_if = "Option::is_none")]
	pub support: Option<Support>,
	/// Play a sound
	#[serde(
		default,
		rename = "audioPlayInfo",
		skip_serializing_if = "Option::is_none"
	)]
	pub audio_play_info: Option<AudioPlayInfo>,
	/// For changing baichaun server port
	#[serde(
		default,
		rename = "ServerPort",
		skip_serializing_if = "Option::is_none"
	)]
	pub server_port: Option<Settings>,
	/// For changing http server port
	#[serde(default, rename = "HttpPort", skip_serializing_if = "Option::is_none")]
	pub http_port: Option<Settings>,
	/// For changing https server port
	#[serde(default, rename = "HttpsPort", skip_serializing_if = "Option::is_none")]
	pub https_port: Option<Settings>,
	/// For changing rtsp server port
	#[serde(default, rename = "RtspPort", skip_serializing_if = "Option::is_none")]
	pub rtsp_port: Option<Settings>,
	/// For changing rtmp server port
	#[serde(default, rename = "RtmpPort", skip_serializing_if = "Option::is_none")]
	pub rtmp_port: Option<Settings>,
	/// For changing onvif server port
	#[serde(default, rename = "OnvifPort", skip_serializing_if = "Option::is_none")]
	pub onvif_port: Option<Settings>,
	/// Read and write users
	#[serde(default, rename = "UserList", skip_serializing_if = "Option::is_none")]
	pub user_list: Option<UserList>,
}

impl BcXml {
	pub(crate) fn try_parse(s: &[u8]) -> Result<Self, quick_xml::de::DeError> {
		parse_lossy_utf8(s)
	}
	pub(crate) fn serialize<W: Write>(&self, mut w: W) -> Result<W, quick_xml::SeError> {
		let mut buf: Vec<u8> = Vec::new();
		{
			let mut writer = quick_xml::writer::Writer::new(&mut buf);
			writer.write_event(quick_xml::events::Event::Decl(
				quick_xml::events::BytesDecl::new("1.0", Some("UTF-8"), None),
			))?;
			writer.write_serializable("body", &self)?;
		}
		// The camera condenses whitespace in text nodes, which breaks the PEM in `<certChain>` and so the
		// login. `&#x0A;` entities survive that; the official app sends them too.
		w.write_all(&encode_certchain_newlines(&buf))?;
		Ok(w)
	}
}

/// Escapes the newlines inside `<certChain>`; the rest of `buf` stays as it is.
fn encode_certchain_newlines(buf: &[u8]) -> Vec<u8> {
	const OPEN: &[u8] = b"<certChain>";
	const CLOSE: &[u8] = b"</certChain>";
	let find = |hay: &[u8], needle: &[u8]| hay.windows(needle.len()).position(|w| w == needle);
	let Some(open) = find(buf, OPEN) else {
		return buf.to_vec();
	};
	let inner = open + OPEN.len();
	let Some(rel_close) = find(&buf[inner..], CLOSE) else {
		return buf.to_vec();
	};
	let close = inner + rel_close;
	let mut out = Vec::with_capacity(buf.len() + 256);
	out.extend_from_slice(&buf[..inner]);
	for &b in &buf[inner..close] {
		match b {
			b'\n' => out.extend_from_slice(b"&#x0A;"),
			b'\r' => out.extend_from_slice(b"&#x0D;"),
			_ => out.push(b),
		}
	}
	out.extend_from_slice(&buf[close..]);
	out
}

/// Parsed XML takes many times its length in memory. The longest message that I have from a camera
/// has 3 KiB.
pub(crate) const MAX_XML_LEN: usize = 256 * 1024;

/// Lossy, because quick-xml rejects a whole document for one bad UTF-8 byte, and firmware can carry
/// legacy-encoded text in fields that we never read.
pub(crate) fn parse_lossy_utf8<T: serde::de::DeserializeOwned>(
	bytes: &[u8],
) -> Result<T, quick_xml::de::DeError> {
	if bytes.len() > MAX_XML_LEN {
		return Err(serde::de::Error::custom("the XML is too long"));
	}
	quick_xml::de::from_str(&String::from_utf8_lossy(bytes))
}

impl Extension {
	pub(crate) fn try_parse(s: &[u8]) -> Result<Self, quick_xml::de::DeError> {
		parse_lossy_utf8(s)
	}
	pub(crate) fn serialize<W: Write>(&self, mut w: W) -> Result<W, quick_xml::SeError> {
		let mut writer = quick_xml::writer::Writer::new(&mut w);
		writer.write_event(quick_xml::events::Event::Decl(
			quick_xml::events::BytesDecl::new("1.0", Some("UTF-8"), None),
		))?;
		writer.write_serializable("Extension", &self)?;
		Ok(w)
	}
}

/// Encryption xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct Encryption {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	#[serde(default, rename = "type")]
	/// The hashing algorithm used. Only observed the value of "md5"
	pub type_: String,
	/// The nonce used to negotiate the login and to generate the AES key
	#[serde(default)]
	pub nonce: String,
	/// Login methods the camera accepts (`password`, `sigV1`, `sigV3`, ...); absent on older firmware
	#[serde(
		default,
		rename = "authTypeList",
		skip_serializing_if = "Option::is_none"
	)]
	pub auth_type_list: Option<AuthTypeList>,
	/// `v3` on firmware that requires the ECDHE-signed login; absent on older firmware
	#[serde(default, rename = "sigVer", skip_serializing_if = "Option::is_none")]
	pub sig_ver: Option<String>,
	/// ECDHE parameters for the sigV3 login; absent on older firmware
	#[serde(default, rename = "ECDHE", skip_serializing_if = "Option::is_none")]
	pub ecdhe: Option<Ecdhe>,
}

/// The login methods in the camera's encryption reply
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AuthTypeList {
	/// Each accepted auth method, e.g. `password`, `sigV3`.
	#[serde(default, rename = "authType")]
	pub auth_type: Vec<String>,
}

/// The camera's ephemeral X25519 key and the KDF iteration count for the sigV3 login
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct Ecdhe {
	/// Key-agreement algorithm. Observed value: `X25519`.
	#[serde(default, rename = "publicKeyAlgo")]
	pub public_key_algo: String,
	/// The camera's ephemeral public key (base64).
	#[serde(default, rename = "publicKey")]
	pub public_key: String,
	/// Signature over the camera's public key (base64).
	#[serde(default, rename = "publicKeySign")]
	pub public_key_sign: String,
	/// KDF iteration count (observed: 1000).
	#[serde(default)]
	pub iterations: u32,
}

/// LoginUser xml. `Debug` is written by hand: `password` is in plain text in the logout message.
#[derive(PartialEq, Eq, Default, Deserialize, Serialize)]
pub struct LoginUser {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Username to login as
	#[serde(default, rename = "userName")]
	pub user_name: String,
	/// Truncated MD5 in a login. The logout has the password itself, or nothing when the session key
	/// does not come from it.
	#[serde(default, skip_serializing_if = "String::is_empty")]
	pub password: String,
	/// Unknown always `1`
	#[serde(default, rename = "userVer")]
	pub user_ver: u32,
	/// Client kind, e.g. `"app"`; sigV3 login only
	#[serde(
		default,
		rename = "clientType",
		skip_serializing_if = "Option::is_none"
	)]
	pub client_type: Option<String>,
	/// sigV3 only: base64 of our ephemeral X25519 public key.
	#[serde(default, rename = "publicKey", skip_serializing_if = "Option::is_none")]
	pub public_key: Option<String>,
	/// sigV3 only: token key (base64) from the cloud bundle, sent as it is. Keep it declared before
	/// `cipher_content`: serde writes in this order, and so does the official app.
	#[serde(default, rename = "tokenKey", skip_serializing_if = "Option::is_none")]
	pub token_key: Option<String>,
	/// sigV3 only: base64 of the proof that carries the cloud token, encrypted with AES-128-CFB
	#[serde(
		default,
		rename = "cipherContent",
		skip_serializing_if = "Option::is_none"
	)]
	pub cipher_content: Option<String>,
	/// sigV3 only: PEM chain against which the camera validates the cloud token
	#[serde(default, rename = "certChain", skip_serializing_if = "Option::is_none")]
	pub cert_chain: Option<String>,
	/// sigV3 only, never sent: the AES `(key, iv)` of the session after the login
	#[serde(skip)]
	pub session_aes: Option<([u8; 16], [u8; 16])>,
}

impl std::fmt::Debug for LoginUser {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("LoginUser")
			.field("version", &self.version)
			.field("user_name", &self.user_name)
			.field(
				"password",
				&if self.password.is_empty() {
					"<empty>"
				} else {
					"<redacted>"
				},
			)
			.field("user_ver", &self.user_ver)
			.field("client_type", &self.client_type)
			.field("public_key", &self.public_key)
			.field("cipher_content", &self.cipher_content)
			// tokenKey is cloud-issued session-key material — length only.
			.field("token_key", &self.token_key.as_ref().map(|k| k.len()))
			.field("cert_chain", &self.cert_chain.as_ref().map(|c| c.len()))
			.field("session_aes", &self.session_aes.map(|_| "<redacted>"))
			.finish()
	}
}

/// LoginNet xml
#[derive(PartialEq, Eq, Debug, Deserialize, Serialize)]
pub struct LoginNet {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Type of connection usually LAN (even on wifi)
	#[serde(default, rename = "type")]
	pub type_: String,
	/// The port for the udp will be `0` for tcp
	#[serde(default, rename = "udpPort")]
	pub udp_port: u16,
}

impl Default for LoginNet {
	fn default() -> Self {
		LoginNet {
			version: xml_ver(),
			type_: "LAN".to_string(),
			udp_port: 0,
		}
	}
}

/// DeviceInfo xml, only the elements that we read
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct DeviceInfo {
	/// Version of device info
	#[serde(default, rename = "@version")]
	pub version: Option<String>,
	/// Device class, e.g. `"wifi_solo_ipc"` (battery camera) or `"smart_bell"` (doorbell)
	#[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
	pub device_type: Option<String>,
}

/// VersionInfo xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct VersionInfo {
	/// Name assigned to the camera
	#[serde(default)]
	pub name: String,
	/// Model Name
	#[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
	pub model: Option<String>,
	/// Camera's serial number
	#[serde(default)]
	pub serialNumber: String,
	/// The camera build day e.g. `"build 19110800"`
	#[serde(default)]
	pub buildDay: String,
	/// The hardware version e.g. `"IPC_517SD5"`
	#[serde(default)]
	pub hardwareVersion: String,
	/// The config version e.g. `"v2.0.0.0"`
	#[serde(default)]
	pub cfgVersion: String,
	/// Firmware version, e.g. `"v2.0.0.587_19110800"` (config version and build day)
	#[serde(default)]
	pub firmwareVersion: String,
	/// Unusure possibly a more detailed hardware version e.g. `"IPC_51716M110000000100000"`
	#[serde(default)]
	pub detail: String,
}

/// Requests the start of a stream
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct Preview {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,

	/// Channel id is usually zero unless using a NVR
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// Stream handle: we send 0 for main, 256 for sub and 1024 for extern
	#[serde(default)]
	pub handle: u32,
	/// `"mainStream"`, `"subStream"` or `"externStream"`
	#[serde(
		default,
		rename = "streamType",
		skip_serializing_if = "Option::is_none"
	)]
	pub stream_type: Option<String>,
}

/// Describes the payload that follows it
#[derive(PartialEq, Eq, Debug, Deserialize, Serialize)]
#[serde(default, rename = "Extension")]
pub struct Extension {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// If the subsequent payload is binary this will be set to 1. Otherwise it is ommited
	#[serde(
		default,
		rename = "binaryData",
		skip_serializing_if = "Option::is_none"
	)]
	pub binary_data: Option<u32>,
	/// The user whose abilities `AbilitySupport` asks for
	#[serde(default, rename = "userName", skip_serializing_if = "Option::is_none")]
	pub user_name: Option<String>,
	/// The areas `AbilitySupport` asks for, comma separated, e.g. `"system, network, alarm, record"`
	#[serde(skip_serializing_if = "Option::is_none")]
	pub token: Option<String>,
	/// The channel ID. This is usually `0` unless using an NVR
	#[serde(default, rename = "channelId", skip_serializing_if = "Option::is_none")]
	pub channel_id: Option<u8>,
	/// The rfID used in the PIR
	#[serde(default, rename = "rfId", skip_serializing_if = "Option::is_none")]
	pub rf_id: Option<u8>,
	/// Used in newer encrypted payload packets
	#[serde(
		default,
		rename = "encryptLen",
		skip_serializing_if = "Option::is_none"
	)]
	pub encrypt_len: Option<u32>,
}

impl Default for Extension {
	fn default() -> Extension {
		Extension {
			version: xml_ver(),
			binary_data: None,
			user_name: None,
			token: None,
			channel_id: None,
			rf_id: None,
			encrypt_len: None,
		}
	}
}

/// The camera adds DST itself, on top of the base UTC offset in `<SystemGeneral>`: a `<timeZone>`
/// that already includes DST makes the clock drift by `offset` hours.
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize, Clone)]
pub struct Dst {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// `1` = camera applies DST autonomously; `0` = off.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub enable: Option<u32>,
	/// DST offset in hours. EU schedules use `1`.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub offset: Option<i32>,
	/// Month the DST window opens, `1`–`12`.
	#[serde(
		default,
		rename = "startMonth",
		skip_serializing_if = "Option::is_none"
	)]
	pub start_month: Option<u8>,
	/// `1`-`4` = Nth `start_weekday` of the month; `5` = the last one
	#[serde(
		default,
		rename = "startWeekIndex",
		skip_serializing_if = "Option::is_none"
	)]
	pub start_week_index: Option<u8>,
	/// English weekday name: `"Sunday"`, `"Monday"`, …, `"Saturday"`.
	#[serde(
		default,
		rename = "startWeekday",
		skip_serializing_if = "Option::is_none"
	)]
	pub start_weekday: Option<String>,
	/// Wall-time hour of the start transition (in the camera's local time).
	#[serde(default, rename = "startHour", skip_serializing_if = "Option::is_none")]
	pub start_hour: Option<u8>,
	/// Wall-time minute of the start transition.
	#[serde(
		default,
		rename = "startMinute",
		skip_serializing_if = "Option::is_none"
	)]
	pub start_minute: Option<u8>,
	/// Wall-time second of the start transition.
	#[serde(
		default,
		rename = "startSecond",
		skip_serializing_if = "Option::is_none"
	)]
	pub start_second: Option<u8>,
	/// Month the DST window closes, `1`–`12`.
	#[serde(default, rename = "endMonth", skip_serializing_if = "Option::is_none")]
	pub end_month: Option<u8>,
	/// `1`-`4` = Nth `end_weekday` of the month; `5` = the last one
	#[serde(
		default,
		rename = "endWeekIndex",
		skip_serializing_if = "Option::is_none"
	)]
	pub end_week_index: Option<u8>,
	/// English weekday name for the end transition.
	#[serde(
		default,
		rename = "endWeekday",
		skip_serializing_if = "Option::is_none"
	)]
	pub end_weekday: Option<String>,
	/// Wall-time hour of the end transition.
	#[serde(default, rename = "endHour", skip_serializing_if = "Option::is_none")]
	pub end_hour: Option<u8>,
	/// Wall-time minute of the end transition.
	#[serde(default, rename = "endMinute", skip_serializing_if = "Option::is_none")]
	pub end_minute: Option<u8>,
	/// Wall-time second of the end transition.
	#[serde(default, rename = "endSecond", skip_serializing_if = "Option::is_none")]
	pub end_second: Option<u8>,
}

/// What we read of the LedState xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct LedState {
	/// State of the IR LEDs values are "auto", "open", "close"
	#[serde(default)]
	pub state: String,
	/// State of the LED status light (blue on light), values are "open", "close"
	#[serde(default, rename = "lightState")]
	pub light_state: String,
}

/// HaCfg xml: the camera's HTTP webhook target
#[derive(PartialEq, Eq, Default, Debug, Clone, Deserialize, Serialize)]
pub struct HaCfg {
	/// XML Version, observed value is "1.1"
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Webhook enabled (0=off, 1=on)
	#[serde(default)]
	pub enable: u8,
	/// Target URL; empty when disabled
	#[serde(default)]
	pub url: String,
	/// Verify the target's TLS certificate (0=off, 1=on)
	#[serde(default)]
	pub verify_cert: u8,
}

/// FloodlightStatus xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize, Clone)]
pub struct FloodlightStatus {
	/// On or off
	#[serde(default)]
	pub status: u8,
}

/// FloodlightStatusList xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize, Clone)]
pub struct FloodlightStatusList {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// List of events
	#[serde(default, rename = "FloodlightStatus")]
	pub floodlight_status_list: Vec<FloodlightStatus>,
}

/// FloodlightManual xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct FloodlightManual {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Channel ID of floodlight
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// On or off
	#[serde(default)]
	pub status: u8,
	/// How long the manual control should apply for
	#[serde(default)]
	pub duration: u16,
}

/// The fields depend on the firmware. `query/pir` publishes them, so one that the camera did not
/// send must stay absent (`skip_serializing_if`).
#[derive(PartialEq, Eq, Default, Debug, Clone, Deserialize, Serialize)]
pub struct RfAlarmCfg {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Rfid (present in older firmware, absent in v1.1+)
	#[serde(default, rename = "rfID", skip_serializing_if = "Option::is_none")]
	pub rf_id: Option<u8>,
	/// PIR enabled (0=off, 1=on)
	#[serde(default)]
	pub enable: u8,
	/// PIR sensitivity (older firmware)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sensitivity: Option<u8>,
	/// PIR sensitivity value (v1.1+)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sensiValue: Option<u8>,
	/// Reduce false alarm boolean
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reduceFalseAlarm: Option<u8>,
	/// Alarm interval (v1.1+)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<u32>,
	/// Max alarm time (v1.1+)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub maxAlarmTime: Option<u32>,
	/// Interval use range flag (v1.1+)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub intervalUseRange: Option<u8>,
	/// Minimum interval in seconds (v1.1+)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub intervalSecMin: Option<u32>,
	/// Maximum interval in seconds (v1.1+)
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub intervalSecMax: Option<u32>,
	/// XML time block for all week days (older firmware)
	#[serde(
		rename = "timeBlockList",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub time_block_list: Option<TimeBlockList>,
	/// The alarm handle to attach to this Rf (older firmware)
	#[serde(
		rename = "alarmHandle",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub alarm_handle: Option<AlarmHandle>,
}

/// TimeBlockList XML
#[derive(PartialEq, Eq, Default, Debug, Clone, Deserialize, Serialize)]
#[serde(default, rename = "timeBlockList")]
pub struct TimeBlockList {
	/// List of time block entries which disable/enable the PIR at a time
	#[serde(default, rename = "timeBlock")]
	pub time_block: Vec<TimeBlock>,
}

/// TimeBlock XML Used to set the time to enable/disable PIR dectection
#[derive(PartialEq, Eq, Default, Debug, Clone, Deserialize, Serialize)]
#[serde(default, rename = "timeBlock")]
pub struct TimeBlock {
	/// Whether to enable or disable for this time block
	#[serde(default)]
	pub enable: u8,
	/// The day of the week for this block, Monday, Tuesday, Etc
	#[serde(default, rename = "weekDay")]
	pub week_day: String,
	/// Time to start this block
	#[serde(default, rename = "beginHour")]
	pub begin_hour: u8,
	/// Time to end this block
	#[serde(default, rename = "endHour")]
	pub end_hour: u8,
}

#[derive(PartialEq, Eq, Default, Debug, Clone, Deserialize, Serialize)]
/// AlarmHandle Xml
pub struct AlarmHandle {
	/// Items in the alarm handle
	#[serde(default)]
	pub item: Vec<AlarmHandleItem>,
}

#[derive(PartialEq, Eq, Default, Debug, Clone, Deserialize, Serialize)]
/// An item in the alarm handle
#[serde(default, rename = "item")]
pub struct AlarmHandleItem {
	/// The channel ID
	#[serde(default)]
	pub channel: u8,
	/// The handle type: Known values, comma seperated list of snap,rec,push
	#[serde(default, rename = "handleType")]
	pub handle_type: String,
}

/// TalkConfig xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize, Clone)]
pub struct TalkConfig {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Channel ID of camera to set the TalkConfig
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// Duplex known values `"FDX"`
	#[serde(default)]
	pub duplex: String,
	/// audioStreamMode known values `"followVideoStream"`
	#[serde(default, rename = "audioStreamMode")]
	pub audio_stream_mode: String,
	/// AudioConfig contans the details of the audio to follow
	#[serde(default, rename = "audioConfig")]
	pub audio_config: AudioConfig,
}

/// audioConfig xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize, Clone)]
#[serde(default, rename = "audioConfig")]
pub struct AudioConfig {
	/// Unknown only sent during TalkAbility request from the camera
	#[serde(skip_serializing_if = "Option::is_none")]
	pub priority: Option<u32>,
	/// Audio type; the only known value is `"adpcm"`
	#[serde(default, rename = "audioType")]
	pub audio_type: String,
	/// Audio sample rate known values are `16000`
	#[serde(default, rename = "sampleRate")]
	pub sample_rate: u16,
	/// Precision of data known vaues are `16` (i.e. 16bit)
	#[serde(default, rename = "samplePrecision")]
	pub sample_precision: u16,
	/// Number of audio samples this should be twice the block size for adpcm
	#[serde(default, rename = "lengthPerEncoder")]
	pub length_per_encoder: u16,
	/// Number of tracks; the only known value is `"mono"`
	#[serde(default, rename = "soundTrack")]
	pub sound_track: String,
}

/// TalkAbility xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct TalkAbility {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Duplexes known values `"FDX"`
	#[serde(default, rename = "duplexList")]
	pub duplex_list: Vec<DuplexList>,
	/// audioStreamModes known values `"followVideoStream"`
	#[serde(default, rename = "audioStreamModeList")]
	pub audio_stream_mode_list: Vec<AudioStreamModeList>,
	/// AudioConfigs contans the details of the audio to follow
	#[serde(default, rename = "audioConfigList")]
	pub audio_config_list: Vec<AudioConfigList>,
}

/// duplexList xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct DuplexList {
	/// The supported duplexes, known values are `"FDX"`
	#[serde(default)]
	pub duplex: Vec<String>,
}

/// audioStreamModeList xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AudioStreamModeList {
	/// The supported audio stream modes; a battery doorbell sends two
	#[serde(default, rename = "audioStreamMode")]
	pub audio_stream_mode: Vec<String>,
}

/// audioConfigList xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AudioConfigList {
	/// The supported audio configs
	#[serde(default, rename = "audioConfig")]
	pub audio_config: Vec<AudioConfig>,
}

/// An XML that desctibes a list of events such as motion detection
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AlarmEventList {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// List of events
	#[serde(default, rename = "AlarmEvent")]
	pub alarm_events: Vec<AlarmEvent>,
}

/// An alarm event. Camera can send multiple per message as an array in AlarmEventList.
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AlarmEvent {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// The channel the event occured on. Usually zero unless from an NVR
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// Motion status. Known values are `"MD"` or `"none"`
	#[serde(default)]
	pub status: String,
	/// AI status. Known values are `"people"` or `"none"`
	#[serde(default, rename = "AItype", skip_serializing_if = "Option::is_none")]
	pub ai_type: Option<String>,
}

/// The Ptz messages used to move the camera
#[derive(PartialEq, Default, Debug, Deserialize, Serialize)]
pub struct PtzControl {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// The channel to move. Usually zero unless from an NVR
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// The amount of movement to perform
	#[serde(default)]
	pub speed: f32,
	/// The direction to transverse. Known values are `"left"`, `"right"`, `"up"`, `"down"`,
	/// `"leftUp"`, `"leftDown"`, `"rightUp"`, `"rightDown"` and `"stop"`
	#[serde(default)]
	pub command: String,
}

/// An XML that describes a list of available PTZ presets
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct PtzPreset {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// The channel ID. Usually zero unless from an NVR
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// List of presets
	#[serde(default, rename = "presetList")]
	pub preset_list: PresetList,
}

/// A preset list
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct PresetList {
	/// List of Presets
	#[serde(default)]
	pub preset: Vec<Preset>,
}

/// A preset. Either contains the ID and the name or the ID and the command
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct Preset {
	/// The ID of the preset
	#[serde(default)]
	pub id: u8,
	/// The preset name
	#[serde(skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,
	/// Known values: `"toPos"` and `"setPos"`. Newer Argus firmware omits it in the preset list.
	#[serde(default)]
	pub command: String,
}

/// Battery infos, sent by the camera as an event
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct BatteryList {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Battery info items
	#[serde(default, rename = "BatteryInfo")]
	pub battery_info: Vec<BatteryInfo>,
}

/// The individual battery info
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct BatteryInfo {
	/// The channel the for the camera usually 0
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// Charge status known values, "chargeComplete", "charging", "none",
	#[serde(default, rename = "chargeStatus")]
	pub charge_status: String,
	/// Status of charging port known values: "solarPanel"
	#[serde(default, rename = "adapterStatus")]
	pub adapter_status: String,
	/// Voltage
	#[serde(default)]
	pub voltage: i32,
	/// Current
	#[serde(default)]
	pub current: i32,
	/// Temperature in °C; `None` when the camera omits it
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub temperature: Option<i32>,
	/// % charge from 0-100
	#[serde(default, rename = "batteryPercent")]
	pub battery_percent: u32,
	/// Low power flag. Known values 0, 1 (0=false)
	#[serde(default, rename = "lowPower")]
	pub low_power: u32,
	/// Battery version info: Known values 2
	#[serde(default, rename = "batteryVersion")]
	pub battery_version: u32,
}

/// The permissions of a user, per area
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AbilityInfo {
	/// Username with this ability
	#[serde(default, rename = "userName")]
	pub username: String,
	/// System permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub system: Option<AbilityInfoToken>,
	/// Network permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub network: Option<AbilityInfoToken>,
	/// Alarm permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub alarm: Option<AbilityInfoToken>,
	/// Image permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub image: Option<AbilityInfoToken>,
	/// Video permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub video: Option<AbilityInfoToken>,
	/// Secutiry permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub security: Option<AbilityInfoToken>,
	/// Replay permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub replay: Option<AbilityInfoToken>,
	/// PTZ permissions
	#[serde(default, rename = "PTZ", skip_serializing_if = "Option::is_none")]
	pub ptz: Option<AbilityInfoToken>,
	/// IO permissions
	#[serde(default, rename = "IO", skip_serializing_if = "Option::is_none")]
	pub io: Option<AbilityInfoToken>,
	/// Streaming permissions
	#[serde(skip_serializing_if = "Option::is_none")]
	pub streaming: Option<AbilityInfoToken>,
}

/// The permissions in one area
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AbilityInfoToken {
	/// Submodule for this ability info token
	#[serde(default, rename = "subModule")]
	pub sub_module: Vec<AbilityInfoSubModule>,
}

/// Token submodule infomation
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
#[serde(default, rename = "subModule")]
pub struct AbilityInfoSubModule {
	/// The channel the for the camera usually 0
	#[serde(default, rename = "channelId", skip_serializing_if = "Option::is_none")]
	pub channel_id: Option<u8>,
	/// The comma seperated list of permissions like this: `general_rw, norm_rw, version_ro`
	#[serde(default, rename = "abilityValue")]
	pub ability_value: String,
}

/// The Link Type contains the type of connection present
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct LinkType {
	#[serde(default, rename = "type")]
	/// Type of connection known values `"LAN"`
	pub link_type: String,
}

/// The Snap contains the binary jpeg image details
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct Snap {
	/// The snap xml version. Observed values "1.1"
	#[serde(default, rename = "@version")]
	pub version: String,
	#[serde(default, rename = "channelId")]
	/// The channel id to get the snapshot from
	pub channel_id: u8,
	/// Unknown, observed value 0; only in requests
	#[serde(
		default,
		rename = "logicChannel",
		skip_serializing_if = "Option::is_none"
	)]
	pub logic_channel: Option<u8>,
	/// Time of snapshot, zero when requesting
	#[serde(default)]
	pub time: u32,
	/// Request a full frame, observed value 0; only in requests
	#[serde(default, rename = "fullFrame", skip_serializing_if = "Option::is_none")]
	pub full_frame: Option<u32>,
	/// Stream name, observed values `main`, `sub`; only in requests
	#[serde(
		default,
		rename = "streamType",
		skip_serializing_if = "Option::is_none"
	)]
	pub stream_type: Option<String>,
	/// File name, usually of the form `01_20230518140240.jpg`; only in replies
	#[serde(default, rename = "fileName", skip_serializing_if = "Option::is_none")]
	pub file_name: Option<String>,
	/// Size of the picture in bytes; only in replies
	#[serde(
		default,
		rename = "pictureSize",
		skip_serializing_if = "Option::is_none"
	)]
	pub picture_size: Option<u32>,
}

/// PtzZoomFocus xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct PtzZoomFocus {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// The range of the zoom
	#[serde(default)]
	pub zoom: HelperPosition,
}

/// StartZoomFocus xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct StartZoomFocus {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// Channel ID
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// Command: Observed values: zoomPos. (Write Only)
	pub command: String,
	/// Target Position: Observed Values: 2994, 2508, 2888, 3089, 3194, 3163. (Write Only)
	#[serde(default, rename = "movePos")]
	pub move_pos: u32,
}

/// The highest and the lowest position of the zoom
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct HelperPosition {
	/// Max value
	#[serde(default, rename = "maxPos")]
	pub max_pos: u32,
	/// Min value
	#[serde(default, rename = "minPos")]
	pub min_pos: u32,
}

/// Support xml
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct Support {
	/// The supported PTZ Mode: pt
	#[serde(default, rename = "ptzMode", skip_serializing_if = "Option::is_none")]
	pub ptz_mode: Option<String>,
	/// PTZ cfg: 0
	#[serde(default, rename = "ptzCfg", skip_serializing_if = "Option::is_none")]
	pub ptz_cfg: Option<u32>,
	/// Support config for specific channels
	#[serde(default, rename = "item")]
	pub items: Vec<SupportItem>,
}

/// Support Items for an individual channel
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct SupportItem {
	/// Channel ID of the item
	#[serde(default, rename = "chnID")]
	pub chn_id: u32,
	/// Has battery
	#[serde(skip_serializing_if = "Option::is_none")]
	pub battery: Option<u32>,
	/// Supports LED control
	#[serde(default, rename = "ledCtrl", skip_serializing_if = "Option::is_none")]
	pub led_ctrl: Option<u32>,
	/// AI Type
	#[serde(default, rename = "aitype", skip_serializing_if = "Option::is_none")]
	pub ai_type: Option<u32>,
	/// Doorbell version; present and non-zero on doorbells (e.g. `16`)
	#[serde(
		default,
		rename = "doorbellVersion",
		skip_serializing_if = "Option::is_none"
	)]
	pub doorbell_version: Option<u32>,
}

/// Instruct camera to play an audio alarm, usually this is the siren
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct AudioPlayInfo {
	/// Channel ID
	#[serde(default, rename = "channelId")]
	pub channel_id: u8,
	/// Playmode: 0
	#[serde(default, rename = "playMode")]
	pub play_mode: u32,
	/// Duration: 0
	#[serde(default, rename = "playDuration")]
	pub play_duration: u32,
	/// Times to play: 1
	#[serde(default, rename = "playTimes")]
	pub play_times: u32,
	/// On or Off: 0
	#[serde(default, rename = "onOff")]
	pub on_off: u32,
}

/// Server port for baichaun defaults 9000
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct ServerPort {
	/// The port number
	#[serde(default, rename = "serverPort")]
	pub port: u32,
	/// The enable status known values are `1`, `0`
	pub enable: Option<u32>,
}

/// Server port for http defaults to 80
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct HttpPort {
	/// The port number
	#[serde(default, rename = "httpPort")]
	pub port: u32,
	/// The enable status known values are `1`, `0`
	pub enable: Option<u32>,
}

/// Server port for https defaults to 443
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct HttpsPort {
	/// The port number
	#[serde(default, rename = "httpsPort")]
	pub port: u32,
	/// The enable status known values are `1`, `0`
	pub enable: Option<u32>,
}

/// Server port for Rtsp defaults to 554
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct RtspPort {
	/// The port number
	#[serde(default, rename = "rtspPort")]
	pub port: u32,
	/// The enable status known values are `1`, `0`
	pub enable: Option<u32>,
}

/// Server port for Rtmp defaults to 1935
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct RtmpPort {
	/// The port number
	#[serde(default, rename = "rtmpPort")]
	pub port: u32,
	/// The enable status known values are `1`, `0`, can be `None` on cameras that can't change it
	pub enable: Option<u32>,
}

/// Server port for Onvif defaults to 8000
#[derive(PartialEq, Eq, Default, Debug, Deserialize)]
pub struct OnvifPort {
	/// The port number
	#[serde(default, rename = "onvifPort")]
	pub port: u32,
	/// The enable status known values are `1`, `0`
	pub enable: Option<u32>,
}

/// List of users
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct UserList {
	/// XML Version
	#[serde(default, rename = "@version")]
	pub version: String,
	/// The actual user-list
	#[serde(default, rename = "User", skip_serializing_if = "Option::is_none")]
	pub user_list: Option<Vec<User>>,
}

/// A struct for reading and writing camera user records
#[derive(PartialEq, Eq, Default, Debug, Deserialize, Serialize)]
pub struct User {
	/// The user_name is used to identify the user in the API
	#[serde(default, rename = "userName")]
	pub user_name: String,
	/// The password seems to only be included when creating or modifying a user
	#[serde(
		rename = "password",
		skip_serializing_if = "Option::is_none",
		skip_deserializing
	)]
	pub password: Option<String>,
	/// The user_id does not seem to have a purpose. It is not included when creating a user.
	#[serde(default, rename = "userId", skip_serializing_if = "Option::is_none")]
	pub user_id: Option<u32>,
	/// User type, 0 is User and 1 is Administrator
	#[serde(default, rename = "userLevel")]
	pub user_level: u8,
	/// Unknown, seems to be 1 for the current API user
	#[serde(
		default,
		rename = "loginState",
		skip_serializing_if = "Option::is_none"
	)]
	pub login_state: Option<u8>,
	/// `none` (read back; leaves the user alone), `add`, `delete` or `modify` (seems to change only the
	/// password)
	#[serde(default, rename = "userSetState")]
	pub user_set_state: String,
}

/// Convience function to return the xml version used throughout the library
pub fn xml_ver() -> String {
	"1.1".to_string()
}

#[test]
fn test_login_ser() {
	let sample = indoc!(
		r#"
        <?xml version="1.0" encoding="UTF-8" ?>
        <body>
        <LoginUser version="1.1">
        <userName>9F07915E819A076E2E14169830769D6</userName>
        <password>8EFECD610524A98390F118D2789BE3B</password>
        <userVer>1</userVer>
        </LoginUser>
        <LoginNet version="1.1">
        <type>LAN</type>
        <udpPort>0</udpPort>
        </LoginNet>
        </body>"#
	);

	let b = BcXml {
		login_user: Some(LoginUser {
			version: "1.1".to_string(),
			user_name: "9F07915E819A076E2E14169830769D6".to_string(),
			password: "8EFECD610524A98390F118D2789BE3B".to_string(),
			user_ver: 1,
			..Default::default()
		}),
		login_net: Some(LoginNet {
			version: "1.1".to_string(),
			type_: "LAN".to_string(),
			udp_port: 0,
		}),
		..BcXml::default()
	};

	let b2 = BcXml::try_parse(sample.as_bytes()).unwrap();
	let b3 = BcXml::try_parse(b.serialize(vec![]).unwrap().as_ref()).unwrap();
	assert_eq!(b, b2);
	assert_eq!(b, b3);
	assert_eq!(b2, b3);
}

#[test]
fn test_deviceinfo_partial_deser() {
	let sample = indoc!(
		r#"
        <?xml version="1.0" encoding="UTF-8" ?>
        <body>
        <DeviceInfo version="1.1">
        <firmVersion>00000000000000</firmVersion>
        <IOInputPortNum>0</IOInputPortNum>
        <IOOutputPortNum>0</IOOutputPortNum>
        <diskNum>0</diskNum>
        <type>ipc</type>
        <channelNum>1</channelNum>
        <audioNum>1</audioNum>
        <ipChannel>0</ipChannel>
        <analogChnNum>1</analogChnNum>
        <resolution>
        <resolutionName>3840*2160</resolutionName>
        <width>3840</width>
        <height>2160</height>
        </resolution>
        <language>English</language>
        <sdCard>0</sdCard>
        <ptzMode>none</ptzMode>
        <typeInfo>IPC</typeInfo>
        <softVer>33554880</softVer>
        <hardVer>0</hardVer>
        <panelVer>0</panelVer>
        <hdChannel1>0</hdChannel1>
        <hdChannel2>0</hdChannel2>
        <hdChannel3>0</hdChannel3>
        <hdChannel4>0</hdChannel4>
        <norm>NTSC</norm>
        <osdFormat>YMD</osdFormat>
        <B485>0</B485>
        <supportAutoUpdate>0</supportAutoUpdate>
        <userVer>1</userVer>
        </DeviceInfo>
        <StreamInfoList version="1.1">
        <StreamInfo>
        <channelBits>1</channelBits>
        <encodeTable>
        <type>mainStream</type>
        <resolution>
        <width>3840</width>
        <height>2160</height>
        </resolution>
        <defaultFramerate>20</defaultFramerate>
        <defaultBitrate>6144</defaultBitrate>
        <framerateTable>20,18,16,15,12,10,8,6,4,2</framerateTable>
        <bitrateTable>4096,5120,6144,7168,8192</bitrateTable>
        </encodeTable>
        <encodeTable>
        <type>subStream</type>
        <resolution>
        <width>640</width>
        <height>360</height>
        </resolution>
        <defaultFramerate>7</defaultFramerate>
        <defaultBitrate>160</defaultBitrate>
        <framerateTable>15,10,7,4</framerateTable>
        <bitrateTable>64,128,160,192,256,384,512</bitrateTable>
        </encodeTable>
        </StreamInfo>
        <StreamInfo>
        <channelBits>1</channelBits>
        <encodeTable>
        <type>mainStream</type>
        <resolution>
        <width>2560</width>
        <height>1440</height>
        </resolution>
        <defaultFramerate>25</defaultFramerate>
        <defaultBitrate>0</defaultBitrate>
        <framerateTable>25,22,20,18,16,15,12,10,8,6,4,2</framerateTable>
        <bitrateTable>1024,1536,2048,3072,4096,5120,6144,7168,8192</bitrateTable>
        </encodeTable>
        <encodeTable>
        <type>subStream</type>
        <resolution>
        <width>640</width>
        <height>360</height>
        </resolution>
        <defaultFramerate>7</defaultFramerate>
        <defaultBitrate>160</defaultBitrate>
        <framerateTable>15,10,7,4</framerateTable>
        <bitrateTable>64,128,160,192,256,384,512</bitrateTable>
        </encodeTable>
        </StreamInfo>
        <StreamInfo>
        <channelBits>1</channelBits>
        <encodeTable>
        <type>mainStream</type>
        <resolution>
        <width>2304</width>
        <height>1296</height>
        </resolution>
        <defaultFramerate>25</defaultFramerate>
        <defaultBitrate>0</defaultBitrate>
        <framerateTable>25,22,20,18,16,15,12,10,8,6,4,2</framerateTable>
        <bitrateTable>1024,1536,2048,3072,4096,5120,6144,7168,8192</bitrateTable>
        </encodeTable>
        <encodeTable>
        <type>subStream</type>
        <resolution>
        <width>640</width>
        <height>360</height>
        </resolution>
        <defaultFramerate>7</defaultFramerate>
        <defaultBitrate>160</defaultBitrate>
        <framerateTable>15,10,7,4</framerateTable>
        <bitrateTable>64,128,160,192,256,384,512</bitrateTable>
        </encodeTable>
        </StreamInfo>
        </StreamInfoList>
        </body>
"#
	);

	let bitrate = "<defaultBitrate>6144</defaultBitrate>";
	assert!(sample.contains(bitrate));
	for xml in [
		sample.to_string(),
		sample.replace(bitrate, "<defaultBitrate></defaultBitrate>"),
	] {
		let info = BcXml::try_parse(xml.as_bytes()).unwrap().device_info;
		assert_eq!(info.unwrap().device_type.as_deref(), Some("ipc"));
	}
}

#[test]
fn login_user_debug_redacts_password() {
	let user = LoginUser {
		version: "1.1".to_string(),
		user_name: "admin".to_string(),
		password: "hunter2".to_string(),
		user_ver: 1,
		..Default::default()
	};
	let dbg = format!("{user:?}");
	assert!(
		!dbg.contains("hunter2"),
		"LoginUser Debug must not include the plaintext password; got {dbg}"
	);
	assert!(dbg.contains("admin"), "username should still surface");
	assert!(
		dbg.contains("redacted"),
		"redaction marker should surface; got {dbg}"
	);

	let body = BcXml {
		login_user: Some(user),
		..Default::default()
	};
	let dbg = format!("{body:?}");
	assert!(
		!dbg.contains("hunter2"),
		"BcXml Debug must inherit LoginUser's redaction; got {dbg}"
	);
}

#[test]
fn login_user_sigv3_serializes_extra_fields() {
	let sigv3 = BcXml {
		login_user: Some(LoginUser {
			version: "1.1".to_string(),
			user_name: "md5user".to_string(),
			password: "md5pass".to_string(),
			user_ver: 1,
			client_type: Some("app".to_string()),
			public_key: Some("PUBKEYB64".to_string()),
			cipher_content: Some("CIPHERB64".to_string()),
			token_key: Some("TOKENB64".to_string()),
			..Default::default()
		}),
		..Default::default()
	};
	let xml = String::from_utf8(sigv3.serialize(vec![]).unwrap()).unwrap();
	assert!(xml.contains("<clientType>app</clientType>"), "{xml}");
	assert!(xml.contains("<publicKey>PUBKEYB64</publicKey>"), "{xml}");
	assert!(
		xml.contains("<cipherContent>CIPHERB64</cipherContent>"),
		"{xml}"
	);
	assert!(xml.contains("<tokenKey>TOKENB64</tokenKey>"), "{xml}");

	let legacy = BcXml {
		login_user: Some(LoginUser {
			version: "1.1".to_string(),
			user_name: "md5user".to_string(),
			password: "md5pass".to_string(),
			user_ver: 1,
			..Default::default()
		}),
		..Default::default()
	};
	let xml = String::from_utf8(legacy.serialize(vec![]).unwrap()).unwrap();
	assert!(
		!xml.contains("publicKey"),
		"legacy must omit sigV3 fields: {xml}"
	);
	assert!(!xml.contains("cipherContent"), "{xml}");
	assert!(!xml.contains("clientType"), "{xml}");
}

#[test]
fn encode_certchain_newlines_is_scoped() {
	assert_eq!(
		encode_certchain_newlines(b"<foo>a\nb</foo>").as_slice(),
		b"<foo>a\nb</foo>"
	);
	assert_eq!(
		encode_certchain_newlines(b"x\n<certChain>a\nb\r</certChain>\ny").as_slice(),
		b"x\n<certChain>a&#x0A;b&#x0D;</certChain>\ny".as_slice()
	);
}

#[test]
fn certchain_crlf_never_reaches_the_wire_raw() {
	// quick-xml escapes `\r` itself, as `&#13;`; we escape `\n`.
	let pem = "-----BEGIN-----\r\nAAAA\r\n-----END-----\r\n";
	let login = BcXml {
		login_user: Some(LoginUser {
			version: "1.1".to_string(),
			user_name: "u".to_string(),
			cert_chain: Some(pem.to_string()),
			..Default::default()
		}),
		..Default::default()
	};
	let wire = login.serialize(vec![]).unwrap();
	let xml = String::from_utf8(wire.clone()).unwrap();
	let inner = &xml[xml.find("<certChain>").unwrap()..xml.find("</certChain>").unwrap()];
	assert!(!inner.contains(['\r', '\n']), "{inner}");
	let back = BcXml::try_parse(&wire).unwrap();
	assert_eq!(back.login_user.unwrap().cert_chain.as_deref(), Some(pem));
}

#[test]
fn invalid_utf8_is_replaced_not_fatal() {
	let ext = Extension::try_parse(
		b"<Extension version=\"1.1\"><userName>ad\xffmin</userName><channelId>3</channelId></Extension>",
	)
	.unwrap();
	assert_eq!(ext.user_name.as_deref(), Some("ad\u{FFFD}min"));
	assert_eq!(ext.channel_id, Some(3));

	// The same in an element that we do not model.
	let ext = Extension::try_parse(
		b"<Extension version=\"1.1\"><osdName>\xfe\xff</osdName><channelId>4</channelId></Extension>",
	)
	.unwrap();
	assert_eq!(ext.channel_id, Some(4));
}

/// quick-xml skips unknown elements without recursion, and no `BcXml` field type is recursive.
#[test]
fn deeply_nested_input_does_not_overflow() {
	let depth = 10_000;
	let mut xml = String::from("<body>");
	xml.push_str(&"<a>".repeat(depth));
	xml.push_str(&"</a>".repeat(depth));
	xml.push_str("</body>");
	let parsed = BcXml::try_parse(xml.as_bytes());
	assert!(parsed.is_ok(), "unexpected parse error: {parsed:?}");
}
