use crate::Credentials;

pub use super::crypto::EncryptionProtocol;
pub use super::xml::{BcPayloads, BcXml, Extension};
use std::collections::HashSet;

pub(super) const MAGIC_HEADER: u32 = 0x0abcdef0;
/// Byte-reversed [`MAGIC_HEADER`], seen on some replies (e.g. `snap`). Only the magic is reversed:
/// the other header fields stay little-endian.
pub(super) const MAGIC_HEADER_REV: u32 = 0x0fedcba0;

/// Login messages have this ID
pub const MSG_ID_LOGIN: u32 = 1;
/// Logout messages have this ID
pub const MSG_ID_LOGOUT: u32 = 2;
/// Video and Audio Streams messages have this ID
pub const MSG_ID_VIDEO: u32 = 3;
/// ID used to stop the video stream
pub const MSG_ID_VIDEO_STOP: u32 = 4;
/// TalkAbility messages have this ID
pub const MSG_ID_TALKABILITY: u32 = 10;
/// TalkReset messages have this ID
pub const MSG_ID_TALKRESET: u32 = 11;
/// PtzControl messages have this ID
pub const MSG_ID_PTZ_CONTROL: u32 = 18;
/// PTZ goto preset position
pub const MSG_ID_PTZ_CONTROL_PRESET: u32 = 19;
/// Reboot messages have this ID
pub const MSG_ID_REBOOT: u32 = 23;
/// Request motion detection messages
pub const MSG_ID_MOTION_REQUEST: u32 = 31;
/// Motion detection messages
pub const MSG_ID_MOTION: u32 = 33;
/// Set service ports
pub const MSG_ID_SET_SERVICE_PORTS: u32 = 36;
/// Get service ports
pub const MSG_ID_GET_SERVICE_PORTS: u32 = 37;
/// Get Email setting
pub const MSG_ID_GET_EMAIL: u32 = 42;
/// Set email settings
pub const MSG_ID_SET_EMAIL: u32 = 43;
/// Get users and general system info
pub const MSG_ID_GET_ABILITY_SUPPORT: u32 = 58;
/// Update, create and remove users
pub const MSG_ID_UPDATE_USER_LIST: u32 = 59;
/// Version messages have this ID
pub const MSG_ID_VERSION: u32 = 80;
/// Ping messages have this ID
pub const MSG_ID_PING: u32 = 93;
/// General system info messages have this ID
pub const MSG_ID_GET_GENERAL: u32 = 104;
/// Setting general system info (clock mostly) messages have this ID
pub const MSG_ID_SET_GENERAL: u32 = 105;
/// Read the camera's DST configuration
pub const MSG_ID_GET_DST: u32 = 106;
/// Write the camera's DST configuration (presumed, never sent)
pub const MSG_ID_SET_DST: u32 = 107;
/// Snapshot to get a jpeg image
pub const MSG_ID_SNAP: u32 = 109;
/// Used to grab the UID
pub const MSG_ID_UID: u32 = 114;
/// Used to pass the token and client ID for push notifications
pub const MSG_ID_PUSH_INFO: u32 = 124;
/// Send a test email configuration
pub const MSG_ID_TEST_EMAIL: u32 = 141;
/// StreamInfoList messages have this ID
pub const MSG_ID_STREAM_INFO_LIST: u32 = 146;
/// Used to get the abilities of a user
pub const MSG_ID_ABILITY_INFO: u32 = 151;
/// Get the available PTZ position presets
pub const MSG_ID_GET_PTZ_PRESET: u32 = 190;
/// Get the support details (ptz, talk et)
pub const MSG_ID_GET_SUPPORT: u32 = 199;
/// Will send the talk config for talk back data to follow this msg
pub const MSG_ID_TALKCONFIG: u32 = 201;
/// Used to send talk back binary data
pub const MSG_ID_TALK: u32 = 202;
/// Getting the LED status is done with this ID
pub const MSG_ID_GET_LED_STATUS: u32 = 208;
/// Setting the LED status is done with this ID
pub const MSG_ID_SET_LED_STATUS: u32 = 209;
/// Getting PIR status messages have this ID
pub const MSG_ID_GET_PIR_ALARM: u32 = 212;
/// Setting PIR status messages have this ID
pub const MSG_ID_START_PIR_ALARM: u32 = 213;
/// Set Email Task
pub const MSG_ID_SET_EMAIL_TASK: u32 = 216;
/// Get Email Task
pub const MSG_ID_GET_EMAIL_TASK: u32 = 217;
/// UDP Keep alive
pub const MSG_ID_UDP_KEEP_ALIVE: u32 = 234;
/// Battery message initiaed by the camera
pub const MSG_ID_BATTERY_INFO_LIST: u32 = 252;
/// Battery message initiaed by the client
pub const MSG_ID_BATTERY_INFO: u32 = 253;
/// Used for to play sounds like the siren
pub const MSG_ID_PLAY_AUDIO: u32 = 263;
/// Manual Floodlight Control
pub const MSG_ID_FLOODLIGHT_MANUAL: u32 = 288;
/// Set Floodlight tasks xml
pub const MSG_ID_FLOODLIGHT_TASKS_WRITE: u32 = 290;
/// Floodlight status report from the camera
pub const MSG_ID_FLOODLIGHT_STATUS_LIST: u32 = 291;
/// Used for camera Zoom read
pub const MSG_ID_GET_ZOOM_FOCUS: u32 = 294;
/// Used for camera Zoom write
pub const MSG_ID_SET_ZOOM_FOCUS: u32 = 295;
/// Get the floodlight task xml
pub const MSG_ID_FLOODLIGHT_TASKS_READ: u32 = 438;
/// Get the HTTP webhook configuration (`HaCfg`)
pub const MSG_ID_GET_HA_CFG: u32 = 806;
/// Set the HTTP webhook configuration (`HaCfg`)
pub const MSG_ID_SET_HA_CFG: u32 = 807;

/// An empty password in legacy format
pub const EMPTY_LEGACY_PASSWORD: &str =
	"\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";

/// Top level bc message
#[derive(Debug, PartialEq)]
pub struct Bc {
	/// header part of the message
	pub meta: BcMeta,
	/// body part of the message which can either be Legacy or Modern
	pub body: BcBody,
}

/// A legacy or a modern message body
#[derive(Debug, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum BcBody {
	/// Only used for the login that upgrades to modern
	LegacyMsg(LegacyMsg),
	/// The current protocol, mostly XML
	ModernMsg(ModernMsg),
}

/// `payload_offset` splits the body: the extension before it, the payload after it.
/// Without either, the message usually acknowledges a command: check its `response_code`.
#[derive(Debug, Default, PartialEq)]
pub struct ModernMsg {
	/// Extension describes the following payload such as which channel id it is for
	pub extension: Option<Extension>,
	/// Primary payload which is dependant on MsgID
	pub payload: Option<BcPayloads>,
}

/// Legacy login formats. Only login is supported
#[derive(Debug, PartialEq, Eq)]
pub enum LegacyMsg {
	/// Username and password, on most cameras as MD5
	LoginMsg {
		/// Username for a legacy login
		username: String,
		/// Password for a legacy login
		password: String,
	},
	/// Asks for the upgrade to modern without sending the username and password hashes
	LoginUpgrade,
	/// Any other type of legacy message will be collected here
	UnknownMsg,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct BcHeader {
	pub body_len: u32,
	pub msg_id: u32,
	pub channel_id: u8,
	pub stream_type: u8,
	pub msg_num: u16,
	pub response_code: u16,
	pub class: u16,
	pub payload_offset: Option<u32>,
}

/// The header without the lengths, which follow from the body
#[derive(Debug, PartialEq, Eq)]
pub struct BcMeta {
	/// Message ID dictaes the major content of the message
	pub msg_id: u32,
	/// In most cases 0 but can be other values for NVRs
	pub channel_id: u8,
	/// For [`MSG_ID_VIDEO`]: 0 is the clear stream, 1 the fluent stream
	pub stream_type: u8,
	/// 0 in most requests. The camera replies 200 for OK and 400 for a bad or malformed request.
	pub response_code: u16,
	/// Copied by the camera into its reply. A message too long for one packet continues in more
	/// messages with the same number (video, talk, firmware update).
	pub msg_num: u16,
	/// Decides the header length (20 or 24 bytes) and whether the body is legacy or modern
	pub class: u16,
}

#[derive(Debug)]
pub(crate) struct BcContext {
	pub(crate) credentials: Credentials,
	/// `(msg_id, msg_num)` pairs whose payloads are binary until the camera sends `binaryData=0`
	/// or a new request reuses the pair (`msg_num` wraps).
	pub(crate) in_bin_mode: HashSet<(u32, u16)>,
	pub(crate) encryption_protocol: EncryptionProtocol,
	pub(crate) debug: bool,
}

impl Bc {
	/// Constructs a xml payload only Bc message
	pub fn new_from_xml(meta: BcMeta, xml: BcXml) -> Bc {
		Self::new(meta, None, Some(BcPayloads::BcXml(xml)))
	}

	/// Constructs an Extension only Bc message
	pub fn new_from_ext(meta: BcMeta, ext: Extension) -> Bc {
		Self::new(meta, Some(ext), None)
	}

	/// Constucts a header only Bc message
	pub fn new_from_meta(meta: BcMeta) -> Bc {
		Self::new(meta, None, None)
	}

	/// Constructs a message with both extension and xml payload
	pub fn new_from_ext_xml(meta: BcMeta, ext: Extension, xml: BcXml) -> Bc {
		Self::new(meta, Some(ext), Some(BcPayloads::BcXml(xml)))
	}

	/// For a binary payload; the other constructors cover the rest
	pub fn new(meta: BcMeta, extension: Option<Extension>, payload: Option<BcPayloads>) -> Bc {
		Bc {
			meta,
			body: BcBody::ModernMsg(ModernMsg { extension, payload }),
		}
	}
}

impl BcContext {
	pub(crate) fn new(credentials: Credentials) -> BcContext {
		BcContext {
			credentials,
			in_bin_mode: HashSet::new(),
			encryption_protocol: EncryptionProtocol::Unencrypted,
			debug: false,
		}
	}

	#[allow(unused)] // Used in tests
	pub(crate) fn new_with_encryption(encryption_protocol: EncryptionProtocol) -> BcContext {
		BcContext {
			credentials: super::super::bc_protocol::Credentials::new("", None::<String>),
			in_bin_mode: HashSet::new(),
			encryption_protocol,
			debug: false,
		}
	}

	pub(crate) fn set_encrypted(&mut self, encryption_protocol: EncryptionProtocol) {
		self.encryption_protocol = encryption_protocol;
	}

	pub(crate) fn get_encrypted(&self) -> &EncryptionProtocol {
		&self.encryption_protocol
	}

	pub(crate) fn binary_on(&mut self, msg_id: u32, msg_num: u16) {
		self.in_bin_mode.insert((msg_id, msg_num));
	}

	pub(crate) fn binary_off(&mut self, msg_id: u32, msg_num: u16) {
		self.in_bin_mode.remove(&(msg_id, msg_num));
	}

	pub(crate) fn debug_on(&mut self) {
		self.debug = true;
	}
}

impl BcHeader {
	pub fn is_modern(&self) -> bool {
		// 0x6514: legacy, 20 bytes. 0x6614: modern, 20 bytes (the encrypted reply to the login).
		// 0x6414 and 0x0000: modern, 24 bytes; the last 4 are the payload offset.
		self.class != 0x6514
	}

	pub fn to_meta(&self) -> BcMeta {
		BcMeta {
			msg_id: self.msg_id,
			msg_num: self.msg_num,
			channel_id: self.channel_id,
			response_code: self.response_code,
			stream_type: self.stream_type,
			class: self.class,
		}
	}

	pub fn from_meta(meta: &BcMeta, body_len: u32, payload_offset: Option<u32>) -> BcHeader {
		BcHeader {
			payload_offset,
			body_len,
			msg_id: meta.msg_id,
			channel_id: meta.channel_id,
			stream_type: meta.stream_type,
			response_code: meta.response_code,
			msg_num: meta.msg_num,
			class: meta.class,
		}
	}
}

pub(super) fn has_payload_offset(class: u16) -> bool {
	// The classes are listed in `BcHeader::is_modern`.
	class == 0x6414 || class == 0x0000
}
