use bairelay_mqtt::discovery::Feature;
use serde::Deserialize;
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TlsClientAuth {
	#[default]
	None,
	Request,
	/// `required` is neolink's spelling.
	#[serde(alias = "required")]
	Require,
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StreamConfig {
	#[serde(alias = "None")]
	None,
	#[default]
	#[serde(alias = "All", alias = "both", alias = "Both")]
	All,
	#[serde(
		alias = "Main",
		alias = "mainStream",
		alias = "mainstream",
		alias = "MainStream"
	)]
	Main,
	#[serde(
		alias = "Sub",
		alias = "subStream",
		alias = "substream",
		alias = "SubStream"
	)]
	Sub,
	#[serde(
		alias = "Extern",
		alias = "externStream",
		alias = "externstream",
		alias = "ExternStream"
	)]
	Extern,
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DiscoveryMethod {
	#[serde(alias = "Local")]
	Local,
	#[serde(alias = "Remote")]
	Remote,
	#[serde(alias = "Map")]
	Map,
	#[default]
	#[serde(alias = "Relay")]
	Relay,
	#[serde(alias = "Cellular")]
	Cellular,
	/// Account ("cloud") camera — bound to a Reolink account and reachable only
	/// via the sigV3 login. Requires top-level `cloud_account`/`cloud_password`.
	Cloud,
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MaxEncryption {
	#[serde(alias = "None")]
	None,
	#[default]
	#[serde(alias = "Aes", alias = "AES")]
	Aes,
	#[serde(alias = "BcEncrypt", alias = "BCEncrypt")]
	BcEncrypt,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
	#[serde(
		rename = "bind",
		default = "default_bind_addr",
		deserialize_with = "deserialize_ip"
	)]
	pub bind_addr: IpAddr,

	#[serde(default = "default_bind_port")]
	pub bind_port: u16,

	/// Path of one PEM file with the certificate chain and the private key.
	#[serde(default)]
	pub certificate: Option<String>,

	/// No effect without `certificate`.
	#[serde(default)]
	pub tls_client_auth: TlsClientAuth,

	/// Default 8555. Unlike in neolink, TLS gets its own port next to plain RTSP.
	#[serde(default)]
	pub tls_bind_port: Option<u16>,

	/// PEM bundle for checking client certificates; required unless `tls_client_auth` is `none`.
	#[serde(default)]
	pub tls_client_ca: Option<String>,

	#[serde(default)]
	pub users: Vec<UserConfig>,

	#[serde(default)]
	pub mqtt: Option<MqttServerConfig>,

	/// Needs `p2p*.reolink.com` redirected to this host in DNS.
	#[serde(default)]
	pub wake_server: Option<bairelay_wake_server::WakeServerConfig>,

	/// Needs `pushx.reolink.com` redirected to this host in DNS, see `docs/cloud-interception.md`.
	#[serde(default)]
	pub push_listener: Option<PushListenerConfig>,

	#[serde(default)]
	pub webhook: Option<WebhookConfig>,

	/// Neolink key, ignored with a warning.
	#[serde(default)]
	pub tokio_console: Option<bool>,

	/// Seconds an idle `StreamSource` is kept for a quick reconnect; the watchdog checks every 30 s.
	#[serde(default = "default_prune_grace_secs")]
	pub stream_prune_grace_secs: u64,

	/// Reolink account for all cameras with `discovery = "cloud"`.
	#[serde(default)]
	pub cloud_account: Option<String>,

	#[serde(default)]
	pub cloud_password: Option<String>,

	/// MQTT `control/talk` paths must lie under this; unset refuses MQTT talk. The CLI ignores it.
	#[serde(default)]
	pub talk_dir: Option<std::path::PathBuf>,

	#[serde(default)]
	pub cameras: Vec<CameraConfig>,
}

impl Default for Config {
	fn default() -> Self {
		Self {
			bind_addr: default_bind_addr(),
			bind_port: default_bind_port(),
			certificate: None,
			tls_client_auth: TlsClientAuth::default(),
			tls_bind_port: None,
			tls_client_ca: None,
			users: Vec::new(),
			mqtt: None,
			wake_server: None,
			push_listener: None,
			webhook: None,
			tokio_console: None,
			stream_prune_grace_secs: default_prune_grace_secs(),
			cloud_account: None,
			cloud_password: None,
			talk_dir: None,
			cameras: Vec::new(),
		}
	}
}

/// The connection itself is the motion signal: it is closed without TLS. The `push_listener_` prefix
/// keeps a misplaced key from being taken for the top-level `bind_addr`.
#[derive(Debug, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PushListenerConfig {
	#[serde(default)]
	pub enable: bool,

	/// Unset uses the top-level `bind`.
	#[serde(default, deserialize_with = "deserialize_ip")]
	pub push_listener_addr: Option<IpAddr>,

	/// Cameras connect to `pushx.reolink.com:443`.
	#[serde(default = "default_push_listener_port")]
	pub push_listener_port: u16,

	/// Too low, and the camera sleeps again before a slow connect succeeds.
	#[serde(default = "default_motion_wake_hold_secs")]
	pub motion_wake_hold_secs: f64,
}

fn default_push_listener_port() -> u16 {
	443
}

pub const DEFAULT_WEBHOOK_PORT: u16 = 8780;

/// Prefixed keys for the same reason as in [`PushListenerConfig`].
#[derive(Debug, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WebhookConfig {
	#[serde(default)]
	pub enable: bool,

	/// Unset uses the top-level `bind`.
	#[serde(default, deserialize_with = "deserialize_ip")]
	pub webhook_addr: Option<IpAddr>,

	#[serde(default = "default_webhook_port")]
	pub webhook_port: u16,

	/// `host:port` for the cameras when they can't reach the bind address (NAT, proxy, wildcard).
	#[serde(default)]
	pub webhook_advertise: Option<String>,

	/// Long enough for the connect loop to reach the camera while it is awake.
	#[serde(default = "default_motion_wake_hold_secs")]
	pub motion_wake_hold_secs: f64,
}

impl Default for WebhookConfig {
	fn default() -> Self {
		Self {
			enable: false,
			webhook_addr: None,
			webhook_port: DEFAULT_WEBHOOK_PORT,
			webhook_advertise: None,
			motion_wake_hold_secs: default_motion_wake_hold_secs(),
		}
	}
}

fn default_webhook_port() -> u16 {
	DEFAULT_WEBHOOK_PORT
}

/// `Display` gives `host:port`, with brackets around IPv6.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookAdvertise {
	pub host: String,
	pub port: u16,
}

impl std::fmt::Display for WebhookAdvertise {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		if self.host.contains(':') {
			write!(f, "[{}]:{}", self.host, self.port)
		} else {
			write!(f, "{}:{}", self.host, self.port)
		}
	}
}

impl WebhookAdvertise {
	pub fn is_loopback(&self) -> bool {
		match self.host.parse::<std::net::IpAddr>() {
			Ok(ip) => ip.to_canonical().is_loopback(),
			Err(_) => self
				.host
				.strip_suffix('.')
				.unwrap_or(&self.host)
				.eq_ignore_ascii_case("localhost"),
		}
	}
}

/// Only a camera on this host, e.g. a simulator, can reach a loopback address.
pub(crate) fn warn_loopback_webhook_advertise(config: &Config) {
	let advertise = config
		.webhook
		.as_ref()
		.filter(|w| w.enable)
		.and_then(|w| w.webhook_advertise.as_deref())
		.and_then(|raw| parse_webhook_advertise(raw).ok());
	if let Some(advertise) = advertise.filter(WebhookAdvertise::is_loopback) {
		tracing::warn!(
			"config: [webhook] webhook_advertise {advertise} is a loopback address; only a camera on this host can reach it"
		);
	}
}

/// A warning and not an error: a container may publish only the TLS port.
pub(crate) fn warn_plain_port_without_login(config: &Config) {
	if config.tls_client_auth == TlsClientAuth::Require
		&& config.bind_port != 0
		&& config.users.is_empty()
	{
		tracing::warn!(
			"config: tls_client_auth = \"require\" protects only tls_bind_port; RTSP on bind_port {} shows every camera to anyone. Set bind_port = 0 or add [[users]].",
			config.bind_port
		);
	}
}

pub fn parse_webhook_advertise(raw: &str) -> Result<WebhookAdvertise, String> {
	let parsed = crate::bc_opts::parse_address(raw)?;
	let port = match parsed.port {
		Some(0) => return Err("port must be greater than 0".into()),
		Some(port) => port,
		None => return Err("a port is required (host:port)".into()),
	};
	let host = match parsed.host {
		crate::bc_opts::AddressHost::Ip(ip) if ip.is_unspecified() || ip.is_multicast() => {
			return Err(format!("{ip} is not a unicast address cameras can reach"));
		}
		crate::bc_opts::AddressHost::Ip(ip) => ip.to_string(),
		crate::bc_opts::AddressHost::Name(name) => name,
	};
	Ok(WebhookAdvertise { host, port })
}

#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UserConfig {
	#[serde(alias = "username")]
	pub name: String,
	#[serde(alias = "password", default)]
	pub pass: String,
}

#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MqttServerConfig {
	#[serde(alias = "server")]
	pub broker_addr: String,

	#[serde(default = "default_mqtt_port")]
	pub port: u16,

	#[serde(default)]
	pub credentials: Option<(String, String)>,

	/// `Some(true)` without `ca` uses the OS trust store; `ca` alone enables TLS too. An `Option`, so
	/// that `false` next to `ca` can be refused.
	#[serde(default)]
	pub tls: Option<bool>,

	#[serde(default)]
	pub ca: Option<String>,

	#[serde(default)]
	pub client_auth: Option<(String, String)>,

	/// Also the root of the Home Assistant ids: `"neolink"` keeps the topics and ids of an old neolink
	/// setup.
	#[serde(default = "default_topic_prefix")]
	pub topic_prefix: String,

	/// The table's presence enables discovery.
	#[serde(default)]
	pub discovery: Option<MqttDiscoveryConfig>,
}

#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MqttDiscoveryConfig {
	/// One segment, no slashes.
	pub topic: String,

	/// The `enable_*` flags and the camera's capabilities narrow this further.
	#[serde(default = "default_features")]
	pub features: HashSet<Feature>,
}

fn default_features() -> HashSet<Feature> {
	Feature::ALL.iter().copied().collect()
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CameraConfig {
	pub name: String,

	#[serde(default)]
	pub address: Option<String>,

	#[serde(default)]
	pub uid: Option<String>,

	pub username: String,

	#[serde(alias = "pass", default)]
	pub password: Option<String>,

	/// Copied from the document root by [`parse_config`].
	#[serde(skip)]
	pub cloud_account: Option<String>,
	#[serde(skip)]
	pub cloud_password: Option<String>,
	/// From `config-cloud-auth.json`, see [`apply_cloud_auth`].
	#[serde(skip)]
	pub cloud_mfa_trust_token: Option<String>,
	/// Refresh token from the same file; it replaces the password grant.
	#[serde(skip)]
	pub cloud_refresh_token: Option<String>,
	/// Copied from the document root by [`parse_config`].
	#[serde(skip)]
	pub talk_dir: Option<std::path::PathBuf>,

	#[serde(default, alias = "channel")]
	pub channel_id: u8,

	#[serde(default)]
	pub stream: StreamConfig,

	#[serde(default)]
	pub discovery: DiscoveryMethod,

	#[serde(default)]
	pub max_encryption: MaxEncryption,

	/// Several defaults below follow it, see [`CameraConfig::effective_power`].
	#[serde(default)]
	pub power: Option<PowerSource>,

	/// Unset: on for battery, off for mains or unknown.
	#[serde(default, alias = "idle", alias = "idle_disc")]
	pub idle_disconnect: Option<bool>,

	/// Falls back to `[cameras.pause] timeout` (neolink's key), then to 45 s.
	#[serde(default)]
	pub idle_disconnect_timeout_secs: Option<f64>,

	/// Seconds the wake lock stays held after a motion stop.
	#[serde(default = "default_motion_wake_hold_secs")]
	pub motion_wake_hold_secs: f64,

	/// The pacer holds this much before the first frame: an Argus sends each GOP as a ~900 ms burst,
	/// then nothing for ~1.1 s. `0` disables pacing.
	#[serde(default)]
	pub stream_latency_ms: Option<u32>,

	#[serde(default = "default_true", alias = "enable")]
	pub enabled: bool,

	#[serde(default)]
	pub mqtt: MqttConfig,

	#[serde(default)]
	pub pause: PauseConfig,

	/// Empty allows every authenticated user, or everyone when there are no `[[users]]`.
	#[serde(default)]
	pub permitted_users: Vec<String>,

	/// Dumps every decrypted control payload, with credential hashes and UIDs, at trace level. Needs
	/// `RUST_LOG=info,bairelay_neolink_core::bc::de=trace`; without `info,` all other lines are lost.
	#[serde(default, alias = "verbose")]
	pub debug: Option<bool>,

	/// Requires `[webhook] enable`.
	#[serde(default)]
	pub webhook: bool,

	// Neolink keys, accepted because of `deny_unknown_fields` and ignored with a warning.
	#[serde(default, alias = "print")]
	pub print_format: Option<String>,
	#[serde(default, alias = "time")]
	pub update_time: Option<bool>,
	#[serde(default, alias = "duration", alias = "buffer")]
	pub buffer_duration: Option<u64>,
	#[serde(default, alias = "splash")]
	pub use_splash: Option<bool>,
	#[serde(default, alias = "pattern")]
	pub splash_pattern: Option<String>,
	#[serde(default, alias = "retries", alias = "max_retries")]
	pub max_discovery_retries: Option<u64>,
	#[serde(default, alias = "push", alias = "push_noti")]
	pub push_notifications: Option<bool>,
	#[serde(default)]
	pub strict: Option<bool>,

	/// A battery doorbell needs this table, even an empty one: it neither answers `TalkAbility` nor
	/// advertises `two_way_audio`.
	#[serde(default)]
	pub talk_config: Option<TalkConfigOverride>,
}

/// Every field defaults to the standard Reolink ADPCM value.
#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TalkConfigOverride {
	#[serde(default = "default_talk_duplex")]
	pub duplex: String,
	#[serde(default = "default_talk_audio_stream_mode")]
	pub audio_stream_mode: String,
	#[serde(default = "default_talk_audio_type")]
	pub audio_type: String,
	#[serde(default = "default_talk_sample_rate")]
	pub sample_rate: u16,
	#[serde(default = "default_talk_sample_precision")]
	pub sample_precision: u16,
	#[serde(default = "default_talk_length_per_encoder")]
	pub length_per_encoder: u16,
	#[serde(default = "default_talk_sound_track")]
	pub sound_track: String,
}

impl Default for TalkConfigOverride {
	fn default() -> Self {
		Self {
			duplex: default_talk_duplex(),
			audio_stream_mode: default_talk_audio_stream_mode(),
			audio_type: default_talk_audio_type(),
			sample_rate: default_talk_sample_rate(),
			sample_precision: default_talk_sample_precision(),
			length_per_encoder: default_talk_length_per_encoder(),
			sound_track: default_talk_sound_track(),
		}
	}
}

fn default_talk_duplex() -> String {
	"FDX".to_string()
}
fn default_talk_audio_stream_mode() -> String {
	"followVideoStream".to_string()
}
fn default_talk_audio_type() -> String {
	"adpcm".to_string()
}
fn default_talk_sample_rate() -> u16 {
	16000
}
fn default_talk_sample_precision() -> u16 {
	16
}
fn default_talk_length_per_encoder() -> u16 {
	1024
}
fn default_talk_sound_track() -> String {
	"mono".to_string()
}

impl Default for CameraConfig {
	fn default() -> Self {
		Self {
			name: String::new(),
			address: None,
			uid: None,
			username: String::new(),
			password: None,
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			talk_dir: None,
			channel_id: 0,
			stream: StreamConfig::default(),
			discovery: DiscoveryMethod::default(),
			max_encryption: MaxEncryption::default(),
			power: None,
			idle_disconnect: None,
			idle_disconnect_timeout_secs: None,
			motion_wake_hold_secs: default_motion_wake_hold_secs(),
			stream_latency_ms: None,
			enabled: true,
			mqtt: MqttConfig::default(),
			pause: PauseConfig::default(),
			permitted_users: Vec::new(),
			debug: None,
			webhook: false,
			print_format: None,
			update_time: None,
			buffer_duration: None,
			use_splash: None,
			splash_pattern: None,
			max_discovery_retries: None,
			push_notifications: None,
			strict: None,
			talk_config: None,
		}
	}
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PowerSource {
	/// Use what the camera reports (`<Support>` `battery`).
	#[default]
	Auto,
	Battery,
	Mains,
}

/// `Unknown` is treated like battery, except where a default says otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Power {
	Battery,
	Mains,
	Unknown,
}

impl Power {
	pub fn as_str(self) -> &'static str {
		match self {
			Power::Battery => "battery",
			Power::Mains => "mains",
			Power::Unknown => "unknown",
		}
	}

	/// A mains camera is already awake: short deadlines let a dead one fail fast.
	pub fn timeouts(self) -> PowerTimeouts {
		match self {
			Power::Mains => PowerTimeouts {
				start_video: std::time::Duration::from_secs(10),
				wait_connected: std::time::Duration::from_secs(10),
				sdp_ready: std::time::Duration::from_secs(5),
			},
			Power::Battery | Power::Unknown => PowerTimeouts {
				start_video: std::time::Duration::from_secs(30),
				wait_connected: std::time::Duration::from_secs(30),
				sdp_ready: std::time::Duration::from_secs(15),
			},
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PowerTimeouts {
	pub start_video: std::time::Duration,
	/// A SETUP waits this long for the session to reach `Connected`.
	pub wait_connected: std::time::Duration,
	/// A SETUP waits this long for the SDP parameters of the first keyframe.
	pub sdp_ready: std::time::Duration,
}

impl CameraConfig {
	pub fn effective_power(&self, detected: Power) -> Power {
		match self.power.unwrap_or_default() {
			PowerSource::Auto => detected,
			PowerSource::Battery => Power::Battery,
			PowerSource::Mains => Power::Mains,
		}
	}

	/// Unknown stays off: the startup wake connects the camera anyway, and that session detects it.
	pub fn effective_idle_disconnect(&self, power: Power) -> bool {
		self.idle_disconnect.unwrap_or(power == Power::Battery)
	}

	pub fn effective_stream_latency_ms(&self, power: Power) -> u32 {
		self.stream_latency_ms.unwrap_or(match power {
			Power::Mains => MAINS_STREAM_LATENCY_MS,
			Power::Battery | Power::Unknown => BATTERY_STREAM_LATENCY_MS,
		})
	}

	pub fn effective_bridge_gaps(&self, power: Power) -> bool {
		self.pause.bridge_gaps.unwrap_or(power != Power::Mains)
	}

	/// A 4K picture has 1 to 2 MB: every 2 s, that is the radio time of a video stream.
	pub fn effective_preview_update(&self, power: Power) -> std::time::Duration {
		std::time::Duration::from_millis(self.mqtt.preview_update.unwrap_or(match power {
			Power::Mains => 2_000,
			Power::Battery | Power::Unknown => 30_000,
		}))
	}
}

#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
	#[serde(default = "default_true")]
	pub enable_motion: bool,

	#[serde(default = "default_true")]
	pub enable_light: bool,

	#[serde(default = "default_true")]
	pub enable_battery: bool,

	#[serde(default = "default_2000")]
	pub battery_update: u64,

	#[serde(default = "default_true")]
	pub enable_preview: bool,

	/// Milliseconds. Unset, the power source decides, see [`CameraConfig::effective_preview_update`].
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub preview_update: Option<u64>,

	#[serde(default)]
	pub enable_floodlight: bool,

	#[serde(default = "default_2000")]
	pub floodlight_update: u64,

	#[serde(default)]
	pub enable_pir: bool,

	/// Neolink key, ignored with a warning: only the global `[mqtt.discovery]` counts.
	#[serde(default)]
	pub discovery: Option<MqttDiscoveryConfig>,
}

impl Default for MqttConfig {
	fn default() -> Self {
		MqttConfig {
			enable_motion: true,
			enable_light: true,
			enable_battery: true,
			battery_update: 2000,
			enable_preview: true,
			preview_update: None,
			enable_floodlight: false,
			floodlight_update: 2000,
			discovery: None,
			enable_pir: false,
		}
	}
}

impl From<&MqttConfig> for bairelay_mqtt::discovery::CameraEnableFlags {
	/// Features without a per-camera flag pass through.
	fn from(m: &MqttConfig) -> Self {
		Self {
			motion: m.enable_motion,
			battery: m.enable_battery,
			floodlight: m.enable_floodlight,
			light: m.enable_light,
			pir: m.enable_pir,
			preview: m.enable_preview,
		}
	}
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PauseConfig {
	/// Fills silences of the camera with the last frame. Unset follows the power source.
	#[serde(default)]
	pub bridge_gaps: Option<bool>,

	#[serde(default = "default_gap_threshold")]
	pub gap_threshold_secs: f64,

	#[serde(default = "default_true")]
	pub preview_overlay: bool,

	// Neolink keys, ignored with a warning.
	#[serde(default)]
	pub on_motion: Option<bool>,

	#[serde(default)]
	pub on_client: Option<bool>,

	#[serde(default)]
	pub on_disconnect: Option<bool>,

	#[serde(default)]
	pub motion_timeout: Option<f64>,

	#[serde(default)]
	pub mode: Option<String>,

	/// Neolink's key, used when `idle_disconnect_timeout_secs` is unset.
	#[serde(default)]
	pub timeout: Option<f64>,
}

impl Default for PauseConfig {
	fn default() -> Self {
		PauseConfig {
			bridge_gaps: None,
			gap_threshold_secs: default_gap_threshold(),
			preview_overlay: true,
			on_motion: None,
			on_client: None,
			on_disconnect: None,
			motion_timeout: None,
			mode: None,
			timeout: None,
		}
	}
}

fn default_bind_addr() -> IpAddr {
	Ipv4Addr::UNSPECIFIED.into()
}

/// Takes an IPv6 address with or without the brackets that it has in a URL.
fn deserialize_ip<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
	D: serde::Deserializer<'de>,
	T: From<IpAddr>,
{
	let raw = String::deserialize(deserializer)?;
	let bare = raw.strip_prefix('[').and_then(|r| r.strip_suffix(']'));
	bare.unwrap_or(&raw)
		.parse::<IpAddr>()
		.map(T::from)
		.map_err(|_| serde::de::Error::custom("expected an IP address"))
}

fn default_bind_port() -> u16 {
	8554
}

fn default_mqtt_port() -> u16 {
	1883
}

fn default_topic_prefix() -> String {
	"bairelay".to_string()
}

const fn default_true() -> bool {
	true
}

const fn default_2000() -> u64 {
	2000
}

fn default_gap_threshold() -> f64 {
	// An Argus sends each GOP as a burst, with gaps of 700-1400 ms: 1 s fired in normal operation and
	// made timestamps jump back.
	3.0
}

const fn default_prune_grace_secs() -> u64 {
	30
}

/// Covers the bursts and gaps of an Argus.
pub const BATTERY_STREAM_LATENCY_MS: u32 = 1500;

/// Steady streams need only a small cushion.
pub const MAINS_STREAM_LATENCY_MS: u32 = 200;

/// The pacer queue holds 300 frames: a longer buffer would overflow it at 60 fps.
pub const MAX_STREAM_LATENCY_MS: u32 = 5000;

const fn default_motion_wake_hold_secs() -> f64 {
	30.0
}

/// Below a `[section]` header TOML would put these root keys into that table.
const TOP_LEVEL_SCALAR_KEYS: &[&str] = &[
	"bind",
	"bind_addr",
	"bind_port",
	"certificate",
	"tls_bind_port",
	"tls_client_auth",
	"tls_client_ca",
	"tokio_console",
	"stream_prune_grace_secs",
	"cloud_account",
	"cloud_password",
	"talk_dir",
];

/// Runs before serde, whose "unknown field" would not say that the key sits in the wrong table.
pub fn validate_top_level_key_placement(root: &toml::Table) -> Result<(), String> {
	let mut misplaced: Vec<(String, String)> = Vec::new();
	for (key, child) in root {
		walk_for_misplaced(key, child, &mut misplaced);
	}
	if misplaced.is_empty() {
		return Ok(());
	}
	let mut msg = String::from(
		"misplaced top-level keys (TOML scopes scalars to the most-recently-opened table; \
		 these belong at the document root, before any [section] header):\n",
	);
	for (path, key) in &misplaced {
		let rename = if key == "bind_addr" { " as `bind`" } else { "" };
		msg.push_str(&format!(
			"  - `{key}` is inside `[{path}]`. Move it to the document root{rename}, before the first [section] header.\n",
		));
	}
	Err(msg)
}

fn walk_for_misplaced(path: &str, value: &toml::Value, out: &mut Vec<(String, String)>) {
	match value {
		toml::Value::Table(t) => {
			for (k, v) in t {
				match v {
					toml::Value::Table(_) => {
						walk_for_misplaced(&format!("{path}.{k}"), v, out);
					}
					toml::Value::Array(arr) => {
						for (i, item) in arr.iter().enumerate() {
							if matches!(item, toml::Value::Table(_)) {
								walk_for_misplaced(&format!("{path}.{k}[{i}]"), item, out);
							}
						}
					}
					_ => {
						if TOP_LEVEL_SCALAR_KEYS.contains(&k.as_str()) {
							out.push((path.to_string(), k.clone()));
						}
					}
				}
			}
		}
		toml::Value::Array(arr) => {
			for (i, item) in arr.iter().enumerate() {
				if matches!(item, toml::Value::Table(_)) {
					walk_for_misplaced(&format!("{path}[{i}]"), item, out);
				}
			}
		}
		_ => {}
	}
}

#[expect(
	clippy::disallowed_methods,
	reason = "toml_error drops the source line"
)]
pub(crate) fn parse_toml<T: serde::de::DeserializeOwned>(src: &str) -> Result<T, String> {
	toml::from_str(src).map_err(|e| toml_error(&e, src))
}

/// Without the source line and the value it found: both can hold a password.
pub(crate) fn toml_error(error: &toml::de::Error, src: &str) -> String {
	let quotes_value = ["invalid type:", "invalid value:", "unknown variant "];
	let problem = match error.message().rsplit_once(", expected ") {
		Some((found, expected)) if quotes_value.iter().any(|q| found.starts_with(q)) => {
			format!("expected {expected}")
		}
		_ => error.message().to_string(),
	};
	if let Some(span) = error.span() {
		let before = &src[..span.start];
		let line = before.matches('\n').count() + 1;
		let column = before.chars().rev().take_while(|c| *c != '\n').count() + 1;
		return format!("line {line}, column {column}: {problem}");
	}
	// An error without a span ends with the path of the key, and only there.
	match error.to_string().rsplit_once("\nin ") {
		Some((_, key)) => format!("in {}: {problem}", key.trim_end()),
		None => problem,
	}
}

/// Deserialises from the text, not from the scanned table: only the text has line and column.
pub fn parse_config(toml_str: &str) -> Result<Config, String> {
	validate_top_level_key_placement(&parse_toml(toml_str)?)?;
	let mut config: Config = parse_toml(toml_str)?;
	for cam in &mut config.cameras {
		cam.cloud_account = config.cloud_account.clone();
		cam.cloud_password = config.cloud_password.clone();
		cam.talk_dir = config.talk_dir.clone();
	}
	Ok(config)
}

/// Written by `cloud-authorise`, next to the config file.
pub const CLOUD_AUTH_FILE: &str = "config-cloud-auth.json";

/// A missing file is normal. Any other file that gives no valid token is ignored with a warning.
pub fn apply_cloud_auth(config: &mut Config, config_path: &std::path::Path) {
	let auth_path = config_path.with_file_name(CLOUD_AUTH_FILE);
	let raw = match std::fs::read_to_string(&auth_path) {
		Ok(s) => s,
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
		Err(e) => {
			tracing::warn!(
				"cannot read {}: {e}; it must be readable by the user bairelay runs as",
				auth_path.display()
			);
			return;
		}
	};
	let auth: bairelay_neolink_core::cloud::CloudAuth = match serde_json::from_str(&raw) {
		Ok(a) => a,
		Err(e) => {
			tracing::warn!("ignoring {}: {e}", auth_path.display());
			return;
		}
	};
	if config.cloud_account.as_deref() != Some(auth.account.as_str()) {
		tracing::warn!(
			"{} is for a different Reolink account than cloud_account; ignoring it",
			auth_path.display()
		);
		return;
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map(|d| d.as_secs() as i64)
		.unwrap_or(0);
	if !auth.is_valid(now) {
		tracing::warn!(
			"cloud credential in {} has expired/empty — run `cloud-authorise` to re-authorise this host, then restart bairelay",
			auth_path.display()
		);
		return;
	}
	for cam in &mut config.cameras {
		if matches!(cam.discovery, DiscoveryMethod::Cloud) {
			cam.cloud_mfa_trust_token = auth.mfa_trust_token.clone();
			cam.cloud_refresh_token = auth.refresh_token.clone();
		}
	}
}

pub mod test_helpers {
	use super::*;

	pub fn minimal_camera_config(name: &str) -> CameraConfig {
		CameraConfig {
			name: name.to_string(),
			address: Some("192.168.1.1:9000".to_string()),
			username: "admin".to_string(),
			password: Some("test".to_string()),
			..Default::default()
		}
	}

	pub fn two_camera_config() -> Config {
		Config {
			cameras: vec![minimal_camera_config("cam1"), minimal_camera_config("cam2")],
			..Default::default()
		}
	}
}

/// `timeout` still has an effect, see [`resolve_idle_disconnect_timeout`]; the others have none.
pub(crate) fn warn_deprecated_pause_fields(config: &Config) {
	for cam in &config.cameras {
		let p = &cam.pause;
		if p.on_motion.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras.pause] on_motion is deprecated (neolink migration compat); the motion-driven pause model is replaced by upstream gap-bridging. Remove this field."
			);
		}
		if p.on_client.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras.pause] on_client is deprecated (neolink migration compat). Remove this field."
			);
		}
		if p.on_disconnect.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras.pause] on_disconnect is deprecated (neolink migration compat). Remove this field."
			);
		}
		if p.motion_timeout.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras.pause] motion_timeout is deprecated (neolink migration compat). Remove this field."
			);
		}
		if p.mode.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras.pause] mode is deprecated (neolink migration compat); bairelay's overlay always draws the PreviewState label. Remove this field."
			);
		}
		if let Some(t) = p.timeout {
			if cam.idle_disconnect_timeout_secs.is_some() {
				tracing::warn!(
					camera = %cam.name,
					"config: [cameras.pause] timeout is deprecated and overridden by idle_disconnect_timeout_secs; remove this field."
				);
			} else {
				tracing::warn!(
					camera = %cam.name,
					seconds = t,
					"config: [cameras.pause] timeout is deprecated (neolink migration compat); mapped to idle_disconnect_timeout_secs. Move the value under [cameras] to silence this warning."
				);
			}
		}
	}
}

pub(crate) fn warn_neolink_compat_fields(config: &Config) {
	if config.tokio_console.is_some() {
		tracing::warn!(
			"config: tokio_console is a neolink debugging knob; bairelay drives verbosity via RUST_LOG (or -v / -vv / -vvv on the CLI). Remove this field."
		);
	}
	for cam in &config.cameras {
		if cam.print_format.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] print_format is a neolink stdout-dump knob; bairelay uses --dump-bcmedia <dir> on the CLI for fixture capture. Remove this field."
			);
		}
		if cam.update_time.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] update_time/time is a neolink connect-time clock-sync knob; bairelay exposes this via the `bairelay set-time <camera>` one-shot command. Remove this field."
			);
		}
		if cam.buffer_duration.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] buffer_duration/duration/buffer is a neolink GStreamer queue knob and is ignored; bairelay's equivalent is stream_latency_ms. Remove this field."
			);
		}
		if cam.use_splash.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] use_splash/splash is a neolink stream-overlay toggle; bairelay's nearest equivalent is `[cameras.pause] preview_overlay` (default true), which captions the MQTT preview JPEG. Remove this field."
			);
		}
		if cam.splash_pattern.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] splash_pattern/pattern is a neolink GStreamer test-pattern selector; bairelay only renders CONNECTING / SLEEPING captions. Remove this field."
			);
		}
		if cam.max_discovery_retries.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] max_discovery_retries/retries/max_retries is a neolink discovery cap; bairelay uses exponential backoff with cancellation. Remove this field."
			);
		}
		if cam.push_notifications.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] push_notifications/push/push_noti is a neolink FCM toggle (deferred — spec §10); bairelay does not consume Reolink push at present. Remove this field."
			);
		}
		if cam.strict.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] strict is a neolink media-validation toggle; bairelay always validates parameter sets and NAL whitelists. Remove this field."
			);
		}
		if cam.mqtt.discovery.is_some() {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras.mqtt] discovery is a neolink per-camera HA discovery override; bairelay uses a single global [mqtt.discovery] table. Move topic/features there. Remove this field."
			);
		}
	}
}

/// The dumps contain credential hashes and UIDs: say so before the operator shares a log.
pub(crate) fn warn_wire_debug_enabled(config: &Config) {
	for cam in &config.cameras {
		if cam.debug == Some(true) {
			tracing::warn!(
				camera = %cam.name,
				"config: [cameras] debug enables trace-level dumps of decrypted protocol payloads (set RUST_LOG=info,bairelay_neolink_core::bc::de=trace to see them — the leading info, is required or the console goes silent); they include credential hashes — do not share these logs publicly"
			);
		}
	}
}

pub fn resolve_idle_disconnect_timeout(cam: &CameraConfig) -> std::time::Duration {
	let secs = cam
		.idle_disconnect_timeout_secs
		.or(cam.pause.timeout)
		.unwrap_or(45.0);
	std::time::Duration::from_secs_f64(secs)
}

pub const DEFAULT_TLS_BIND_PORT: u16 = 8555;

/// One day. Keeps `Duration::from_secs_f64`, which panics out of range, safe in later code.
pub const MAX_DURATION_SECS: f64 = 86_400.0;

fn check_duration_secs(what: &str, secs: f64, allow_zero: bool) -> Result<(), String> {
	let ok = std::time::Duration::try_from_secs_f64(secs)
		.is_ok_and(|d| (allow_zero || !d.is_zero()) && secs <= MAX_DURATION_SECS);
	if ok {
		return Ok(());
	}
	let range = if allow_zero {
		"between 0 and"
	} else {
		"greater than 0 and at most"
	};
	Err(format!(
		"{what} must be {range} {MAX_DURATION_SECS} seconds (got {secs})"
	))
}

pub fn validate_config(config: &Config) -> Result<(), String> {
	// `bind_port = 0` skips the plain listener, so TLS must run instead.
	if config.bind_port == 0 && config.certificate.is_none() {
		return Err(
			"bind_port must be greater than 0 unless certificate is set (TLS-only mode)"
				.to_string(),
		);
	}

	// Without `certificate` the other TLS keys are ignored, as in neolink.
	if config.certificate.is_some() {
		if config.tls_bind_port == Some(0) {
			return Err("tls_bind_port must be greater than 0".to_string());
		}
		if matches!(
			config.tls_client_auth,
			TlsClientAuth::Request | TlsClientAuth::Require
		) && config.tls_client_ca.is_none()
		{
			return Err(format!(
				"tls_client_auth = \"{}\" requires tls_client_ca to be set",
				match config.tls_client_auth {
					TlsClientAuth::Request => "request",
					TlsClientAuth::Require => "require",
					TlsClientAuth::None => unreachable!(),
				}
			));
		}
	} else if matches!(
		config.tls_client_auth,
		TlsClientAuth::Request | TlsClientAuth::Require
	) {
		return Err("tls_client_auth requires certificate to be set".to_string());
	}

	if let Some(ref mqtt) = config.mqtt {
		let addr = &mqtt.broker_addr;
		let wanted =
			"mqtt.broker_addr must be only a host name or an IP address; the port goes into `port`";
		// The system resolver takes a zone, as in `fe80::1%eth0`.
		let has_zone = addr
			.split_once('%')
			.is_some_and(|(ip, _)| ip.parse::<Ipv6Addr>().is_ok());
		match crate::bc_opts::parse_address(addr) {
			_ if has_zone => {}
			Ok(a) if a.port.is_none() && addr.trim() == addr => {}
			Ok(_) => return Err(wanted.to_string()),
			Err(e) => return Err(format!("{wanted}: {e}")),
		}

		// A slash would move every child topic.
		if mqtt.topic_prefix.is_empty() {
			return Err("mqtt.topic_prefix must not be empty".to_string());
		}
		// ASCII only: `char::is_alphanumeric` would accept "café".
		if !mqtt
			.topic_prefix
			.chars()
			.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
		{
			return Err(format!(
				"mqtt.topic_prefix '{}' must contain only ASCII alphanumeric characters, underscores, and hyphens",
				mqtt.topic_prefix
			));
		}

		if let Some(ref d) = mqtt.discovery {
			if d.topic.is_empty() {
				return Err("mqtt.discovery.topic must not be empty".to_string());
			}
			if d.topic.contains('/') {
				return Err(format!(
					"mqtt.discovery.topic '{}' must not contain '/'",
					d.topic
				));
			}
		}
	}

	// An empty password would turn authentication off for that user.
	let mut user_names_seen: HashSet<&str> = HashSet::new();
	for (i, user) in config.users.iter().enumerate() {
		if user.name.trim().is_empty() {
			return Err(format!("User #{i}: name must not be empty"));
		}
		if user.pass.is_empty() {
			return Err(format!(
				"User '{}' has an empty password; set a non-empty pass or remove the user",
				user.name
			));
		}
		if !user_names_seen.insert(user.name.as_str()) {
			return Err(format!("Duplicate user name: '{}'", user.name));
		}
	}

	let mut names = HashSet::new();

	for (i, cam) in config.cameras.iter().enumerate() {
		if cam.name.trim().is_empty() {
			return Err(format!("Camera #{}: name must not be empty", i));
		}

		if !cam
			.name
			.chars()
			.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
		{
			return Err(format!(
				"Camera '{}': name must contain only ASCII alphanumeric characters, underscores, and hyphens",
				cam.name
			));
		}

		if !names.insert(&cam.name) {
			return Err(format!("Duplicate camera name: '{}'", cam.name));
		}

		// Cloud cameras log in with a minted token instead.
		if cam.password.is_none() && cam.discovery != DiscoveryMethod::Cloud {
			return Err(format!("Camera '{}': password is required", cam.name));
		}
		// The camera answers this with a plain 401, which hides the mistake.
		if cam.password.as_deref() == Some("")
			&& cam.discovery != DiscoveryMethod::Cloud
			&& cam.max_encryption != MaxEncryption::None
		{
			return Err(format!(
				"Camera '{}': password is empty; set it, or max_encryption = \"none\" for a camera without one",
				cam.name
			));
		}
		if cam.discovery == DiscoveryMethod::Cloud
			&& [&config.cloud_account, &config.cloud_password]
				.iter()
				.any(|v| v.as_deref().unwrap_or_default().is_empty())
		{
			return Err(format!(
				"Camera '{}': discovery = \"cloud\" requires top-level \
				 cloud_account and cloud_password",
				cam.name
			));
		}
		// The token is minted per UID.
		if cam.discovery == DiscoveryMethod::Cloud && cam.uid.is_none() {
			return Err(format!(
				"Camera '{}': discovery = \"cloud\" requires a uid",
				cam.name
			));
		}

		if let Some(addr) = &cam.address
			&& let Err(e) = crate::bc_opts::parse_address(addr)
		{
			return Err(format!("Camera '{}': invalid address: {e}", cam.name));
		}

		if let Some(uid) = &cam.uid
			&& (uid.is_empty() || !uid.bytes().all(|b| b.is_ascii_alphanumeric()))
		{
			return Err(format!(
				"Camera '{}': uid must consist of ASCII letters and digits only, without spaces",
				cam.name
			));
		}

		if cam.address.is_none() && cam.uid.is_none() {
			return Err(format!(
				"Camera '{}': either address or uid must be provided",
				cam.name
			));
		}

		if cam.mqtt.battery_update < 500 {
			return Err(format!(
				"Camera '{}': battery_update must be >= 500ms, got {}",
				cam.name, cam.mqtt.battery_update
			));
		}
		if let Some(ms) = cam.mqtt.preview_update.filter(|ms| *ms < 500) {
			return Err(format!(
				"Camera '{}': preview_update must be >= 500ms, got {ms}",
				cam.name
			));
		}
		if cam.mqtt.floodlight_update < 500 {
			return Err(format!(
				"Camera '{}': floodlight_update must be >= 500ms, got {}",
				cam.name, cam.mqtt.floodlight_update
			));
		}

		let cam_secs = |what: &str, secs: f64, allow_zero: bool| {
			check_duration_secs(&format!("Camera '{}': {what}", cam.name), secs, allow_zero)
		};
		// An unset value can still turn on at runtime, for a battery camera.
		if cam.pause.bridge_gaps != Some(false) {
			cam_secs(
				"pause.gap_threshold_secs",
				cam.pause.gap_threshold_secs,
				false,
			)?;
		}
		if let Some(t) = cam.idle_disconnect_timeout_secs {
			cam_secs("idle_disconnect_timeout_secs", t, false)?;
		}
		if let Some(t) = cam.pause.timeout {
			cam_secs("pause.timeout", t, false)?;
		}
		// 0 releases the wake lock as soon as motion stops.
		cam_secs("motion_wake_hold_secs", cam.motion_wake_hold_secs, true)?;
		if let Some(ms) = cam.stream_latency_ms
			&& ms > MAX_STREAM_LATENCY_MS
		{
			return Err(format!(
				"Camera '{}': stream_latency_ms must be at most {MAX_STREAM_LATENCY_MS} (got {ms})",
				cam.name
			));
		}
	}

	if let Some(ref pl) = config.push_listener
		&& pl.enable
	{
		check_duration_secs(
			"[push_listener]: motion_wake_hold_secs",
			pl.motion_wake_hold_secs,
			true,
		)?;
		// Cameras could not find an ephemeral port.
		if pl.push_listener_port == 0 {
			return Err("[push_listener]: push_listener_port must be greater than 0".to_string());
		}
		// A push is matched by source IP, from the wake server's heartbeats or a camera's `address`.
		// Without either, every push is lost silently.
		let wake_enabled = config.wake_server.as_ref().is_some_and(|w| w.enable);
		if !wake_enabled && config.cameras.iter().all(|c| c.address.is_none()) {
			return Err(
				"[push_listener] can't tell which camera pushed: enable [wake_server] (matches pushes against its heartbeat registry) or give a camera an `address`"
					.to_string(),
			);
		}
	}

	let webhook_enabled = config.webhook.as_ref().is_some_and(|w| w.enable);
	if let Some(wh) = config.webhook.as_ref().filter(|w| w.enable) {
		if wh.webhook_port == 0 {
			return Err("[webhook]: webhook_port must be greater than 0".to_string());
		}
		check_duration_secs(
			"[webhook]: motion_wake_hold_secs",
			wh.motion_wake_hold_secs,
			true,
		)?;
		if let Some(adv) = &wh.webhook_advertise
			&& let Err(e) = parse_webhook_advertise(adv)
		{
			return Err(format!("[webhook]: invalid webhook_advertise: {e}"));
		}
	}
	if let Some(cam) = config.cameras.iter().find(|c| c.webhook)
		&& !webhook_enabled
	{
		return Err(format!(
			"Camera '{}': webhook = true requires [webhook] enable = true",
			cam.name
		));
	}

	if let Some(ws) = config.wake_server.as_ref().filter(|w| w.enable) {
		ws.validate().map_err(|e| format!("[wake_server]: {e}"))?;
	}

	let user_names: HashSet<&str> = config.users.iter().map(|u| u.name.as_str()).collect();
	for camera in &config.cameras {
		for pu in &camera.permitted_users {
			if !user_names.contains(pu.as_str()) {
				let hint = if pu == "anyone" {
					"; remove permitted_users to let every [[users]] entry in"
				} else {
					""
				};
				return Err(format!(
					"camera '{}' permitted_users references unknown user '{}'{hint}",
					camera.name, pu
				));
			}
		}
	}

	if let Some(dir) = &config.talk_dir {
		if !dir.is_absolute() {
			return Err(format!(
				"talk_dir must be an absolute path, got {}",
				dir.display()
			));
		}
		if !dir.is_dir() {
			return Err(format!(
				"talk_dir {} is not an existing directory",
				dir.display()
			));
		}
	}

	for camera in &config.cameras {
		if let Some(t) = &camera.talk_config {
			validate_talk_config(t)
				.map_err(|e| format!("camera '{}' [cameras.talk_config]: {e}", camera.name))?;
		}
	}

	Ok(())
}

/// Two listeners may share a port on different addresses. `0.0.0.0` overlaps each IPv4 address, `::`
/// each address.
pub(crate) fn check_tcp_ports(config: &Config, rtsp: bool) -> Result<(), String> {
	let covers = |wide: IpAddr, ip: IpAddr| {
		wide == ip || wide.is_unspecified() && (wide.is_ipv6() || ip.is_ipv4())
	};
	let bind = config.bind_addr;
	let mut listeners = Vec::new();
	if rtsp {
		listeners.push(("bind_port", bind, config.bind_port));
		if config.certificate.is_some() {
			let port = config.tls_bind_port.unwrap_or(DEFAULT_TLS_BIND_PORT);
			listeners.push(("tls_bind_port", bind, port));
		}
	}
	if let Some(p) = config.push_listener.as_ref().filter(|p| p.enable) {
		let ip = p.push_listener_addr.unwrap_or(bind);
		listeners.push(("push_listener_port", ip, p.push_listener_port));
	}
	if let Some(w) = config.webhook.as_ref().filter(|w| w.enable) {
		let ip = w.webhook_addr.unwrap_or(bind);
		listeners.push(("webhook_port", ip, w.webhook_port));
	}
	for (i, &(key, ip, port)) in listeners.iter().enumerate() {
		for &(other, other_ip, other_port) in &listeners[..i] {
			if port == other_port && (covers(ip, other_ip) || covers(other_ip, ip)) {
				return Err(format!("{other} and {key} must differ (both {port})"));
			}
		}
	}
	Ok(())
}

/// Smallest `length_per_encoder` accepted for talk: a 64-byte block.
pub const MIN_TALK_LENGTH_PER_ENCODER: u16 = 120;

/// The block rules are those of GStreamer's `adpcmenc`, which the neolink client used: no other block
/// shape is known to work on a camera.
pub fn validate_talk_config(t: &TalkConfigOverride) -> Result<(), String> {
	if t.audio_type != "adpcm" {
		return Err(format!(
			"audio_type must be \"adpcm\", got {:?}",
			t.audio_type
		));
	}
	if t.sample_rate == 0 {
		return Err("sample_rate must be greater than 0".to_string());
	}
	if t.length_per_encoder < MIN_TALK_LENGTH_PER_ENCODER {
		return Err(format!(
			"length_per_encoder must be at least {MIN_TALK_LENGTH_PER_ENCODER}, got {}",
			t.length_per_encoder
		));
	}
	if !(t.length_per_encoder / 2).is_multiple_of(4) {
		return Err(format!(
			"length_per_encoder / 2 must be a multiple of 4, got {}",
			t.length_per_encoder
		));
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parse_errors_name_the_place_and_never_the_value() {
		for (line, says) in [
			(
				"password = 48151623",
				"line 4, column 12: expected a string",
			),
			(
				"password = \"48151623",
				"line 4, column 21: invalid basic string",
			),
			(
				"pasword = \"48151623\"",
				"line 4, column 1: unknown field `pasword`",
			),
			(
				"channel_id = \"x, expected 48151623\"",
				"line 4, column 14: expected u8",
			),
			(
				"stream_latency_ms = -48151623",
				"line 4, column 21: expected u32",
			),
			(
				"stream = \"48151623\"",
				"line 4, column 10: expected one of `None`, `none`",
			),
		] {
			let src = format!("[[cameras]]\nname = \"front\"\nusername = \"admin\"\n{line}\n");
			let err = parse_config(&src).unwrap_err();
			assert!(err.starts_with(says), "{line}: {err}");
			assert!(!err.contains("48151623"), "{line}: {err}");
		}
	}

	const CAM1: &str = "name = 'cam1'\nusername = 'a'\npassword = 'p'\naddress = '192.0.2.10'\n";

	fn parse(root: &str, camera: &str) -> Result<Config, String> {
		parse_config(&format!("{root}\n[[cameras]]\n{camera}"))
	}

	fn check(root: &str, camera: &str) -> Result<(), String> {
		validate_config(&parse(root, camera)?)
	}

	#[test]
	fn rejects() {
		let with_cam1 = [
			("bind_port = 0", "", "bind_port must"),
			(
				"certificate = 'c'\ntls_bind_port = 0",
				"",
				"tls_bind_port must",
			),
			("bind = 'not-an-ip'", "", "column 8: expected an IP address"),
			(
				"certificate = 'c'\ntls_client_auth = 'request'",
				"",
				"requires tls_client_ca",
			),
			(
				"certificate = 'c'\ntls_client_auth = 'require'",
				"",
				"requires tls_client_ca",
			),
			(
				"tls_client_auth = 'require'\ntls_client_ca = 'ca'",
				"",
				"requires certificate",
			),
			(
				"[[users]]\nname = 'alice'\npass = ''",
				"",
				"User 'alice' has an empty password",
			),
			(
				"[[users]]\nname = 'alice'",
				"",
				"User 'alice' has an empty password",
			),
			(
				"[[users]]\nname = '  '\npass = 'p'",
				"",
				"User #0: name must not be empty",
			),
			(
				"[[users]]\nname = 'x'\npass = '1'\n[[users]]\nname = 'x'\npass = '2'",
				"",
				"Duplicate user name: 'x'",
			),
			(
				"[[users]]\nname = 'alice'\npass = 'p'",
				"permitted_users = ['alice', 'ghost']",
				"permitted_users references unknown user 'ghost'",
			),
			(
				"[[users]]\nname = 'alice'\npass = 'p'",
				"permitted_users = ['anyone']",
				"remove permitted_users to let every [[users]] entry in",
			),
			(
				"",
				"[[cameras]]\nname = 'cam1'\nusername = 'a'\npassword = 'p'\nuid = 'U'",
				"Duplicate camera name: 'cam1'",
			),
			(
				"cloud_account = 'o'\ncloud_password = 's'",
				"discovery = 'cloud'",
				"requires a uid",
			),
			(
				"cloud_account = ''\ncloud_password = 's'",
				"uid = 'U'\ndiscovery = 'cloud'",
				"cloud_account and cloud_password",
			),
			(
				"cloud_account = 'o'\ncloud_password = ''",
				"uid = 'U'\ndiscovery = 'cloud'",
				"cloud_account and cloud_password",
			),
			("", "uid = ''", "Camera 'cam1': uid must"),
			("", "uid = '9527000TESTCAM00 '", "Camera 'cam1': uid must"),
			("", "mqtt.battery_update = 499", "battery_update"),
			("", "mqtt.preview_update = 499", "preview_update"),
			("", "mqtt.floodlight_update = 499", "floodlight_update"),
			// `check_duration_secs` has a table of its own for the other bad values.
			("", "pause.gap_threshold_secs = 0.0", "gap_threshold_secs"),
			(
				"",
				"pause = { bridge_gaps = true, gap_threshold_secs = 0.0 }",
				"gap_threshold_secs",
			),
			(
				"",
				"idle_disconnect_timeout_secs = 0.0",
				"idle_disconnect_timeout_secs",
			),
			("", "pause.timeout = 0.0", "pause.timeout"),
			(
				"",
				"motion_wake_hold_secs = nan",
				"Camera 'cam1': motion_wake_hold_secs",
			),
			(
				"[push_listener]\nenable = true\nmotion_wake_hold_secs = nan",
				"",
				"[push_listener]: motion_wake_hold_secs",
			),
			(
				"[webhook]\nenable = true\nmotion_wake_hold_secs = nan",
				"",
				"[webhook]: motion_wake_hold_secs",
			),
			(
				"[mqtt]\nbroker_addr = '192.168.1.10:1883'",
				"",
				"the port goes into `port`",
			),
			(
				"[mqtt]\nbroker_addr = 'mqtt://192.168.1.10'",
				"",
				"mqtt.broker_addr",
			),
			("[mqtt]\nbroker_addr = 'b '", "", "mqtt.broker_addr"),
			("[mqtt]\nbroker_addr = ''", "", "mqtt.broker_addr"),
			(
				"[mqtt]\nbroker_addr = 'b'\ntopic_prefix = ''",
				"",
				"topic_prefix",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\ntopic_prefix = 'neolink/foo'",
				"",
				"topic_prefix 'neolink/foo'",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\ntopic_prefix = 'kávé'",
				"",
				"topic_prefix 'kávé'",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\ndiscovery.topic = ''",
				"",
				"discovery.topic",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\ndiscovery.topic = 'ha/x'",
				"",
				"discovery.topic 'ha/x'",
			),
			(
				"[push_listener]\nenable = true\npush_listener_port = 0",
				"",
				"push_listener_port",
			),
			(
				"[webhook]\nenable = true\nwebhook_port = 0",
				"",
				"webhook_port",
			),
			(
				"[webhook]\nwebhook_addr = 'not-an-ip'",
				"",
				"line 2, column 16: expected an IP address",
			),
			(
				"[push_listener]\npush_listener_addr = 'not-an-ip'",
				"",
				"line 2, column 22: expected an IP address",
			),
			(
				"",
				"webhook = true",
				"Camera 'cam1': webhook = true requires",
			),
			(
				"[webhook]",
				"webhook = true",
				"Camera 'cam1': webhook = true requires",
			),
			(
				"[wake_server]\nenable = true\nmiddleman_port = 9\nregister_port = 9",
				"",
				"[wake_server]: middleman_port and register_port must differ",
			),
			("typo = 1", "", "unknown field `typo`"),
			(
				"[[users]]\nname = 'x'\npass = 'p'\ntypo = 1",
				"",
				"unknown field `typo`",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\ntypo = 1",
				"",
				"unknown field `typo`",
			),
			(
				"[mqtt]\nbroker_addr = 'b'\ndiscovery = { topic = 'ha', typo = 1 }",
				"",
				"unknown field `typo`",
			),
			("[wake_server]\ntypo = 1", "", "unknown field `typo`"),
			("[push_listener]\ntypo = 1", "", "unknown field `typo`"),
			("[webhook]\ntypo = 1", "", "unknown field `typo`"),
			("", "typo = 1", "unknown field `typo`"),
			("", "mqtt.typo = 1", "unknown field `typo`"),
			("", "pause.typo = 1", "unknown field `typo`"),
		]
		.map(|(root, camera, says)| (root, format!("{CAM1}{camera}"), says));
		let whole_camera = [
			(
				"",
				"name = ''\npassword = 'p'\nuid = 'U'",
				"Camera #0: name must not be empty",
			),
			(
				"",
				"name = 'front door'\npassword = 'p'\nuid = 'U'",
				"Camera 'front door': name must contain only",
			),
			(
				"",
				"name = 'kávé'\npassword = 'p'\nuid = 'U'",
				"Camera 'kávé': name must contain only",
			),
			(
				"",
				"name = 'cam1'\nuid = 'U'\ndiscovery = 'relay'",
				"Camera 'cam1': password is required",
			),
			(
				"",
				"name = 'cam1'\npassword = ''\nuid = 'U'",
				"Camera 'cam1': password is empty",
			),
			(
				"",
				"name = 'cam1'\npassword = 'p'",
				"Camera 'cam1': either address or uid",
			),
			(
				"",
				"name = 'cam1'\npassword = 'p'\naddress = 'cam1:abc'",
				"Camera 'cam1': invalid address",
			),
			(
				"",
				"name = 'cam1'\npassword = 'p'\naddress = ':9000'",
				"Camera 'cam1': invalid address",
			),
			(
				"",
				"name = 'cam1'\npassword = 'p'\naddress = '[::1'",
				"Camera 'cam1': invalid address",
			),
			(
				"",
				"name = 'cam1'\nuid = 'U'\ndiscovery = 'cloud'",
				"cloud_account and cloud_password",
			),
			(
				"[push_listener]\nenable = true",
				"name = 'cam1'\npassword = 'p'\nuid = 'U'",
				"enable [wake_server]",
			),
			(
				"[push_listener]\nenable = true\n[wake_server]\nenable = false",
				"name = 'cam1'\npassword = 'p'\nuid = 'U'",
				"enable [wake_server]",
			),
		]
		.map(|(root, camera, says)| (root, format!("username = 'a'\n{camera}"), says));
		for (root, camera, says) in with_cam1.into_iter().chain(whole_camera) {
			let err = check(root, &camera).expect_err(&format!("{root}\n{camera}"));
			assert!(err.contains(says), "{root}\n{camera}\n-> {err}");
		}
	}

	#[test]
	fn listeners_that_run_and_overlap_need_different_ports() {
		const PUSH: &str = "[push_listener]\nenable = true\n";
		const WEBHOOK: &str = "[webhook]\nenable = true\n";
		const TLS_443: &str = "certificate = 'c'\ntls_bind_port = 443\n";
		for (rtsp, toml, says) in [
			(
				true,
				"certificate = 'c'\nbind_port = 8555\n",
				"bind_port and tls_bind_port must differ (both 8555)",
			),
			(
				true,
				&*format!("bind_port = 8780\n{WEBHOOK}"),
				"bind_port and webhook_port must differ (both 8780)",
			),
			(
				true,
				&format!("bind = '192.0.2.1'\n{TLS_443}{PUSH}"),
				"tls_bind_port and push_listener_port must differ (both 443)",
			),
			(
				true,
				&format!("bind = '192.0.2.1'\n{TLS_443}{PUSH}push_listener_addr = '::'"),
				"tls_bind_port and push",
			),
			(
				true,
				&format!("bind = '192.0.2.1'\n{TLS_443}{PUSH}push_listener_addr = '192.0.2.2'"),
				"",
			),
			(
				true,
				&format!("{TLS_443}{PUSH}push_listener_addr = '2001:db8::1'"),
				"",
			),
			(
				false,
				&format!("{PUSH}push_listener_port = 8780\n{WEBHOOK}"),
				"push_listener_port and webhook_port must differ",
			),
			// A listener that is off or that the mode does not run.
			(
				false,
				&format!("bind_port = 8780\n{TLS_443}{PUSH}{WEBHOOK}"),
				"",
			),
			(true, "bind_port = 443\n[push_listener]\n", ""),
			(true, "bind_port = 8780\n[webhook]\n", ""),
			(true, &format!("tls_bind_port = 8780\n{WEBHOOK}"), ""),
		] {
			let got = check_tcp_ports(&parse_config(toml).unwrap(), rtsp);
			let ok = match &got {
				Ok(()) => says.is_empty(),
				Err(e) => !says.is_empty() && e.contains(says),
			};
			assert!(ok, "rtsp: {rtsp}\n{toml}\n-> {got:?}");
		}
	}

	#[test]
	fn accepts() {
		let with_cam1 = [
			("", ""),
			("bind_port = 0\ncertificate = 'c'", ""),
			("certificate = 'c'\ntls_bind_port = 8556", ""),
			("stream_prune_grace_secs = 0", "motion_wake_hold_secs = 0"),
			(
				"",
				"mqtt = { battery_update = 500, preview_update = 500, floodlight_update = 500 }",
			),
			(
				"[[users]]\nname = 'alice'\npass = 'p'\n[[users]]\nname = 'bob'\npass = 'p'",
				"permitted_users = ['alice', 'bob']",
			),
			(
				"[push_listener]\nenable = true\npush_listener_addr = '192.0.2.1'\npush_listener_port = 8443\nmotion_wake_hold_secs = 0",
				"",
			),
			(
				"[webhook]\nenable = true\nwebhook_addr = '192.0.2.1'\nmotion_wake_hold_secs = 0",
				"webhook = true",
			),
			("[wake_server]\nmiddleman_port = 9\nregister_port = 9", ""),
			("[mqtt]\nbroker_addr = '::1'", ""),
			("[mqtt]\nbroker_addr = '[::1]'", ""),
			("[mqtt]\nbroker_addr = 'fe80::1%eth0'", ""),
		]
		.map(|(root, camera)| (root, format!("{CAM1}{camera}")));
		let whole_camera = [
			("", "name = 'front-door_2'\nuid = 'U'"),
			("", "name = 'cam1'\naddress = 'cam1.example.com'"),
			("", "name = 'cam1'\naddress = 'cam1.example.com:9000'"),
			("", "name = 'cam1'\naddress = '127.0.0.1:9000'"),
			(
				"[push_listener]\nenable = false",
				"name = 'cam1'\nuid = 'U'",
			),
			(
				"[push_listener]\nenable = true\n[wake_server]\nenable = true",
				"name = 'cam1'\nuid = 'U'",
			),
		]
		.map(|(root, camera)| (root, format!("username = 'a'\npassword = 'p'\n{camera}")));
		let without_password = [
			("", "max_encryption = 'none'"),
			(
				"cloud_account = 'o'\ncloud_password = 's'",
				"discovery = 'cloud'",
			),
		]
		.map(|(root, camera)| {
			let camera =
				format!("name = 'cam1'\nusername = 'a'\npassword = ''\nuid = 'U'\n{camera}");
			(root, camera)
		});
		let rows = with_cam1.into_iter().chain(whole_camera);
		for (root, camera) in rows.chain(without_password) {
			check(root, &camera).unwrap_or_else(|e| panic!("{root}\n{camera}\n-> {e}"));
		}
	}

	#[test]
	fn parse_full_config_with_mqtt() {
		let toml_str = r#"
bind = "192.168.1.10"
bind_port = 9000

[mqtt]
broker_addr = "192.168.1.50"
port = 1884

[[cameras]]
name = "backyard"
uid = "ABCDEF1234567890"
username = "admin"
password = "password123"
channel_id = 2
stream = "main"
idle_disconnect = true
max_encryption = "none"
discovery = "local"

[cameras.mqtt]
enable_motion = true
enable_light = false
battery_update = 3000

[cameras.pause]
bridge_gaps = false
gap_threshold_secs = 2.0
preview_overlay = false
"#;
		let config = parse_config(toml_str).expect("should parse full config");
		assert_eq!(config.bind_addr, IpAddr::from([192, 168, 1, 10]));
		assert_eq!(config.bind_port, 9000);

		let mqtt_server = config.mqtt.as_ref().expect("mqtt should be present");
		assert_eq!(mqtt_server.broker_addr, "192.168.1.50");
		assert_eq!(mqtt_server.port, 1884);

		let cam = &config.cameras[0];
		assert_eq!(cam.name, "backyard");
		assert_eq!(cam.uid, Some("ABCDEF1234567890".to_string()));
		assert!(cam.address.is_none());
		assert_eq!(cam.channel_id, 2);
		assert_eq!(cam.stream, StreamConfig::Main);
		assert_eq!(cam.idle_disconnect, Some(true));
		assert_eq!(cam.max_encryption, MaxEncryption::None);
		assert_eq!(cam.discovery, DiscoveryMethod::Local);
		assert!(!cam.mqtt.enable_light);
		assert_eq!(cam.mqtt.battery_update, 3000);
		assert_eq!(cam.pause.bridge_gaps, Some(false));
		assert!((cam.pause.gap_threshold_secs - 2.0).abs() < f64::EPSILON);
		assert!(!cam.pause.preview_overlay);

		validate_config(&config).expect("full config should be valid");
	}

	#[test]
	fn discovery_features_can_be_narrowed() {
		for (features, want) in [
			("", Feature::ALL.to_vec()),
			(
				"features = ['camera', 'battery']",
				vec![Feature::Camera, Feature::Battery],
			),
		] {
			let root =
				format!("[mqtt]\nbroker_addr = 'b'\n[mqtt.discovery]\ntopic = 'ha'\n{features}");
			let discovery = parse(&root, CAM1).unwrap().mqtt.unwrap().discovery.unwrap();
			assert_eq!(discovery.features, want.into_iter().collect(), "{features}");
		}
	}

	#[test]
	fn resolve_idle_disconnect_timeout_table() {
		for (idle, alias, want) in [
			(None, None, 45),
			(Some(10.0), None, 10),
			(None, Some(20.0), 20),
			(Some(60.0), Some(10.0), 60),
		] {
			let mut cam = test_helpers::minimal_camera_config("c");
			cam.idle_disconnect_timeout_secs = idle;
			cam.pause.timeout = alias;
			let got = resolve_idle_disconnect_timeout(&cam);
			assert_eq!(got.as_secs(), want, "{idle:?} {alias:?}");
		}
	}

	#[test]
	fn another_spelling_sets_the_same_field() {
		for (neolink, ours) in [
			(
				"tls_client_auth = 'required'",
				"tls_client_auth = 'require'",
			),
			("[mqtt]\nserver = 'b'", "[mqtt]\nbroker_addr = 'b'"),
			("bind = '[::]'", "bind = '::'"),
			(
				"[[users]]\nusername = 'u'\npassword = 'p'",
				"[[users]]\nname = 'u'\npass = 'p'",
			),
		] {
			let config = |root| parse(root, CAM1).unwrap();
			assert_eq!(config(neolink), config(ours), "{neolink}");
		}
		for (neolink, ours) in [
			("pass = 'p'", "password = 'p'"),
			("stream = 'both'", "stream = 'all'"),
			("stream = 'Both'", "stream = 'all'"),
			("stream = 'All'", "stream = 'all'"),
			("stream = 'None'", "stream = 'none'"),
			("stream = 'Main'", "stream = 'main'"),
			("stream = 'mainStream'", "stream = 'main'"),
			("stream = 'mainstream'", "stream = 'main'"),
			("stream = 'MainStream'", "stream = 'main'"),
			("stream = 'Sub'", "stream = 'sub'"),
			("stream = 'subStream'", "stream = 'sub'"),
			("stream = 'substream'", "stream = 'sub'"),
			("stream = 'SubStream'", "stream = 'sub'"),
			("stream = 'Extern'", "stream = 'extern'"),
			("stream = 'externStream'", "stream = 'extern'"),
			("stream = 'externstream'", "stream = 'extern'"),
			("stream = 'ExternStream'", "stream = 'extern'"),
			("discovery = 'Local'", "discovery = 'local'"),
			("discovery = 'Remote'", "discovery = 'remote'"),
			("discovery = 'Map'", "discovery = 'map'"),
			("discovery = 'Relay'", "discovery = 'relay'"),
			("discovery = 'Cellular'", "discovery = 'cellular'"),
			("max_encryption = 'None'", "max_encryption = 'none'"),
			("max_encryption = 'Aes'", "max_encryption = 'aes'"),
			("max_encryption = 'AES'", "max_encryption = 'aes'"),
			(
				"max_encryption = 'BcEncrypt'",
				"max_encryption = 'bcencrypt'",
			),
			(
				"max_encryption = 'BCEncrypt'",
				"max_encryption = 'bcencrypt'",
			),
			("idle = true", "idle_disconnect = true"),
			("idle_disc = true", "idle_disconnect = true"),
			("channel = 1", "channel_id = 1"),
			("enable = false", "enabled = false"),
			("verbose = true", "debug = true"),
		] {
			let config = |line| parse("", &format!("name = 'c'\nusername = 'a'\n{line}")).unwrap();
			assert_eq!(config(neolink), config(ours), "{neolink}");
		}
	}

	#[test]
	fn a_root_key_inside_a_section_is_named_with_its_section() {
		for (toml, says) in [
			(
				"[mqtt]\nbroker_addr = 'b'\ncertificate = 'c'",
				"`certificate` is inside `[mqtt]`",
			),
			(
				"[mqtt]\ncertificate = 'c'\ncloud_password = 's'",
				"`cloud_password` is inside `[mqtt]`",
			),
			(
				"[mqtt.discovery]\ntopic = 't'\nbind_port = 1",
				"`bind_port` is inside `[mqtt.discovery]`",
			),
			(
				"[push_listener]\nbind_addr = 'x'",
				"`bind_addr` is inside `[push_listener]`. Move it to the document root as `bind`",
			),
			(
				"[[cameras]]\nname = 'c'\nstream_prune_grace_secs = 3",
				"`stream_prune_grace_secs` is inside `[cameras[0]]`",
			),
		] {
			let err = parse_config(toml).unwrap_err();
			assert!(err.contains(says), "{toml}\n-> {err}");
		}
	}

	#[test]
	fn validate_rejects_unparseable_webhook_advertise() {
		for bad in [
			"",
			"bairelay.example.com",
			"192.0.2.1",
			"192.0.2.1:0",
			"192.0.2.1:http",
			":8780",
			"[2001:db8::1]",
			"2001:db8::1",
			"bad host:8780",
			"host/path:8780",
			"192.0.2.1:8780/hook",
			"192.0.2.1:65536",
			"0.0.0.0:8780",
			"[::]:8780",
			"224.0.0.1:8780",
			"[ff02::1]:8780",
			"http://admin:s3cret@192.0.2.1:8780",
		] {
			let root = format!("[webhook]\nenable = true\nwebhook_advertise = '{bad}'");
			let err = check(&root, CAM1).expect_err(bad);
			assert!(err.contains("webhook_advertise"), "{bad:?}: {err}");
			assert!(!err.contains("s3cret"), "{err}");
		}
	}

	#[test]
	fn webhook_advertise_parses_host_and_port() {
		for (raw, host, port, shown) in [
			("192.0.2.1:8780", "192.0.2.1", 8780, "192.0.2.1:8780"),
			(
				"bairelay.example.com:80",
				"bairelay.example.com",
				80,
				"bairelay.example.com:80",
			),
			(
				"[2001:db8::1]:8780",
				"2001:db8::1",
				8780,
				"[2001:db8::1]:8780",
			),
			(" 192.0.2.1:8780 ", "192.0.2.1", 8780, "192.0.2.1:8780"),
		] {
			let adv = parse_webhook_advertise(raw).unwrap_or_else(|e| panic!("{raw:?}: {e}"));
			assert_eq!(adv.host, host, "{raw:?}");
			assert_eq!(adv.port, port, "{raw:?}");
			assert_eq!(adv.to_string(), shown, "{raw:?}");
		}
	}

	#[test]
	fn webhook_advertise_loopback_hosts() {
		for (raw, loopback) in [
			("127.0.0.1:8780", true),
			("127.1.2.3:8780", true),
			("[::1]:8780", true),
			("[::ffff:127.0.0.1]:8780", true),
			("localhost:8780", true),
			("LocalHost:8780", true),
			("localhost.:8780", true),
			("192.0.2.1:8780", false),
			("[2001:db8::1]:8780", false),
			("example.com:8780", false),
			("localhost.example.com:8780", false),
		] {
			let adv = parse_webhook_advertise(raw).unwrap_or_else(|e| panic!("{raw:?}: {e}"));
			assert_eq!(adv.is_loopback(), loopback, "{raw:?}");
		}
	}

	fn advertising(enable: bool, advertise: &str) -> Config {
		Config {
			webhook: Some(WebhookConfig {
				enable,
				webhook_advertise: Some(advertise.to_string()),
				..WebhookConfig::default()
			}),
			..Config::default()
		}
	}

	#[test]
	fn loopback_webhook_advertise_warns_only_when_enabled_and_loopback() {
		for (enable, advertise, warns) in [
			(true, "127.0.0.1:8780", true),
			(true, "localhost:8780", true),
			(true, "[::1]:8780", true),
			(true, "192.0.2.5:8780", false),
			(true, "example.com:8780", false),
			(true, "not an address", false),
			(false, "127.0.0.1:8780", false),
		] {
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			warn_loopback_webhook_advertise(&advertising(enable, advertise));
			let out = logs.text();
			assert_eq!(
				out.matches("WARN").count(),
				usize::from(warns),
				"{advertise} (enable={enable}): {out}"
			);
			if warns {
				assert!(out.contains("webhook_advertise"), "{out}");
			}
		}
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		warn_loopback_webhook_advertise(&Config::default());
		assert!(logs.text().is_empty());
	}

	#[test]
	fn a_client_certificate_does_not_guard_the_plain_port() {
		for (toml, warns) in [
			("tls_client_auth = 'require'", true),
			("tls_client_auth = 'request'", false),
			("tls_client_auth = 'require'\nbind_port = 0", false),
			(
				"tls_client_auth = 'require'\n[[users]]\nname = 'a'\npass = 'p'",
				false,
			),
		] {
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			warn_plain_port_without_login(&parse_config(toml).unwrap());
			assert_eq!(logs.text().contains("bind_port 8554"), warns, "{toml}");
		}
	}

	#[test]
	fn neolink_fields_parse_and_warn() {
		for (root, camera, names) in [
			("", "", ""),
			("tokio_console = true", "", "tokio_console"),
			("", "print_format = 'human'", "print_format"),
			("", "print = 'human'", "print_format"),
			("", "update_time = true", "update_time"),
			("", "time = true", "update_time"),
			("", "buffer_duration = 5000", "buffer_duration"),
			("", "duration = 5000", "buffer_duration"),
			("", "buffer = 5000", "buffer_duration"),
			("", "use_splash = true", "use_splash"),
			("", "splash = true", "use_splash"),
			("", "splash_pattern = 'snow'", "splash_pattern"),
			("", "pattern = 'snow'", "splash_pattern"),
			("", "max_discovery_retries = 5", "max_discovery_retries"),
			("", "retries = 5", "max_discovery_retries"),
			("", "max_retries = 5", "max_discovery_retries"),
			("", "push_notifications = true", "push_notifications"),
			("", "push = true", "push_notifications"),
			("", "push_noti = true", "push_notifications"),
			("", "strict = true", "strict"),
			("", "mqtt.discovery.topic = 'ha'", "[mqtt.discovery]"),
			("", "pause.on_motion = true", "on_motion"),
			("", "pause.on_client = true", "on_client"),
			("", "pause.on_disconnect = true", "on_disconnect"),
			("", "pause.motion_timeout = 2.5", "motion_timeout"),
			("", "pause.mode = 'still'", "mode is deprecated"),
			("", "pause.timeout = 45.0", "timeout is deprecated"),
			(
				"",
				"idle_disconnect_timeout_secs = 60\npause.timeout = 45.0",
				"overridden by idle_disconnect_timeout_secs",
			),
			("", "debug = true", "debug"),
			("", "debug = false", ""),
		] {
			let cfg = parse_config(&format!(
				"{root}\n[[cameras]]\nname = 'cam1'\nusername = 'admin'\n{camera}"
			))
			.expect(camera);
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			warn_deprecated_pause_fields(&cfg);
			warn_neolink_compat_fields(&cfg);
			warn_wire_debug_enabled(&cfg);
			let out = logs.text();
			assert_eq!(
				out.matches("WARN").count(),
				usize::from(!names.is_empty()),
				"{root}{camera}: {out}"
			);
			assert!(out.contains(names), "{root}{camera}: {out}");
		}
	}

	fn now_s() -> i64 {
		std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.map(|d| d.as_secs() as i64)
			.unwrap_or(0)
	}

	fn cloud_config() -> Config {
		let mut config = Config {
			cloud_account: Some("owner@example.com".into()),
			..Config::default()
		};
		let cloud = CameraConfig {
			name: "Cloud".into(),
			discovery: DiscoveryMethod::Cloud,
			..CameraConfig::default()
		};
		let local = CameraConfig {
			name: "Local".into(),
			discovery: DiscoveryMethod::Local,
			..CameraConfig::default()
		};
		config.cameras = vec![cloud, local];
		config
	}

	#[test]
	fn power_based_defaults_and_explicit_wins() {
		let unset = CameraConfig::default();
		assert_eq!(unset.effective_power(Power::Mains), Power::Mains);
		assert_eq!(unset.effective_power(Power::Unknown), Power::Unknown);
		for (power, idle, latency, bridge, preview) in [
			(Power::Battery, true, 1500, true, 30),
			(Power::Mains, false, 200, false, 2),
			(Power::Unknown, false, 1500, true, 30),
		] {
			assert_eq!(unset.effective_idle_disconnect(power), idle, "{power:?}");
			assert_eq!(
				unset.effective_stream_latency_ms(power),
				latency,
				"{power:?}"
			);
			assert_eq!(unset.effective_bridge_gaps(power), bridge, "{power:?}");
			let secs = unset.effective_preview_update(power).as_secs();
			assert_eq!(secs, preview, "{power:?}");
		}

		let explicit = CameraConfig {
			power: Some(PowerSource::Battery),
			idle_disconnect: Some(false),
			stream_latency_ms: Some(0),
			pause: PauseConfig {
				bridge_gaps: Some(false),
				..PauseConfig::default()
			},
			..CameraConfig::default()
		};
		let power = explicit.effective_power(Power::Mains);
		assert_eq!(power, Power::Battery, "configured power beats detection");
		assert!(!explicit.effective_idle_disconnect(power));
		assert_eq!(explicit.effective_stream_latency_ms(power), 0);
		assert!(!explicit.effective_bridge_gaps(power));
		let auto = CameraConfig {
			power: Some(PowerSource::Auto),
			..CameraConfig::default()
		};
		assert_eq!(auto.effective_power(Power::Mains), Power::Mains);
		assert_eq!(
			Power::Mains.timeouts().sdp_ready,
			std::time::Duration::from_secs(5)
		);
	}

	#[test]
	fn stream_latency_ms_defaults_and_bounds() {
		let mut config = test_helpers::two_camera_config();
		assert_eq!(config.cameras[0].stream_latency_ms, None);
		for ok in [0, 200, MAX_STREAM_LATENCY_MS] {
			config.cameras[0].stream_latency_ms = Some(ok);
			validate_config(&config).expect("in range");
		}
		config.cameras[0].stream_latency_ms = Some(MAX_STREAM_LATENCY_MS + 1);
		let err = validate_config(&config).expect_err("over the cap");
		assert!(err.contains("stream_latency_ms"), "{err}");
	}

	#[test]
	fn check_duration_secs_bounds() {
		for ok in [0.5, 30.0, MAX_DURATION_SECS] {
			check_duration_secs("x", ok, false).expect("in range");
		}
		check_duration_secs("x", 0.0, true).expect("zero allowed");
		for bad in [
			0.0,
			-1.0,
			f64::NAN,
			f64::INFINITY,
			MAX_DURATION_SECS + 1.0,
			1e20,
		] {
			let err = check_duration_secs("x", bad, false).expect_err("out of range");
			assert!(err.starts_with("x must be"), "{err}");
		}
		assert!(check_duration_secs("x", -0.5, true).is_err());
	}

	#[test]
	fn apply_cloud_auth_attaches_a_valid_token_to_cloud_cameras_only() {
		let auth = |account: &str, expires_in: i64| {
			let expiry_unix_s = now_s() + expires_in;
			serde_json::json!({
				"account": account,
				"mfa_trust_token": "TT",
				"refresh_token": "RT",
				"expiry_unix_s": expiry_unix_s,
			})
			.to_string()
		};
		for (case, file, attached) in [
			("valid", auth("owner@example.com", 86_400), true),
			("expired", auth("owner@example.com", -10), false),
			("other account", auth("other@example.com", 86_400), false),
			("not JSON", "{".into(), false),
		] {
			let dir = tempfile::tempdir().unwrap();
			std::fs::write(dir.path().join(CLOUD_AUTH_FILE), file).unwrap();
			let mut config = cloud_config();
			apply_cloud_auth(&mut config, &dir.path().join("config.toml"));
			let tokens = config.cameras.iter().map(|c| {
				(
					c.cloud_mfa_trust_token.as_deref(),
					c.cloud_refresh_token.as_deref(),
				)
			});
			let cloud = if attached {
				(Some("TT"), Some("RT"))
			} else {
				(None, None)
			};
			assert!(tokens.eq([cloud, (None, None)]), "{case}");
		}
	}

	#[test]
	fn apply_cloud_auth_names_a_file_it_cannot_read_but_not_a_missing_one() {
		for (exists, warnings) in [(false, 0), (true, 1)] {
			let dir = tempfile::tempdir().unwrap();
			let auth_path = dir.path().join(CLOUD_AUTH_FILE);
			if exists {
				// A read error on every system, also for root.
				std::fs::create_dir(&auth_path).unwrap();
			}
			let mut config = cloud_config();
			let logs = crate::test_logs::capture_at(tracing::Level::WARN);
			apply_cloud_auth(&mut config, &dir.path().join("config.toml"));
			let out = logs.text();
			assert_eq!(config.cameras[0].cloud_mfa_trust_token, None);
			let unreadable = format!("cannot read {}", auth_path.display());
			assert_eq!(out.matches(&unreadable).count(), warnings, "{out}");
			assert_eq!(out.matches("WARN").count(), warnings, "{out}");
		}
	}

	#[test]
	fn cloud_camera_propagates_account_and_validates() {
		let toml = r#"
			bind = "0.0.0.0"
			cloud_account = "owner@example.com"
			cloud_password = "secret"

			[[cameras]]
			name = "hallway"
			uid = "9527000TESTCAM00"
			username = "admin"
			discovery = "cloud"
		"#;
		let cfg = parse_config(toml).expect("parse");
		let cam = &cfg.cameras[0];
		assert_eq!(cam.cloud_account.as_deref(), Some("owner@example.com"));
		assert_eq!(cam.cloud_password.as_deref(), Some("secret"));
		assert!(cam.password.is_none());
		validate_config(&cfg).expect("cloud camera with account is valid");
	}

	#[test]
	fn talk_config_table_parses_with_defaults_and_rejects_unknown_keys() {
		let toml = r#"
			bind = "0.0.0.0"

			[[cameras]]
			name = "door"
			address = "192.0.2.10"
			username = "admin"
			password = "x"

			[cameras.talk_config]
			sample_rate = 8000
			length_per_encoder = 512
		"#;
		let cfg = parse_config(toml).expect("parse");
		let t = cfg.cameras[0].talk_config.as_ref().expect("talk_config");
		assert_eq!(t.sample_rate, 8000);
		assert_eq!(t.length_per_encoder, 512);
		assert_eq!(t.duplex, "FDX");
		assert_eq!(t.audio_stream_mode, "followVideoStream");
		assert_eq!(t.audio_type, "adpcm");
		assert_eq!(t.sample_precision, 16);
		assert_eq!(t.sound_track, "mono");
		validate_config(&cfg).expect("valid");

		let absent = parse_config(
			&toml
				.replace("[cameras.talk_config]", "")
				.replace("sample_rate = 8000", "")
				.replace("length_per_encoder = 512", ""),
		)
		.expect("parse");
		assert!(absent.cameras[0].talk_config.is_none());

		let bad = toml.replace("sample_rate = 8000", "samplerate = 8000");
		assert!(
			parse_config(&bad).is_err(),
			"unknown talk_config key must be rejected"
		);
	}

	#[test]
	fn validate_talk_config_bounds() {
		let ok = TalkConfigOverride::default();
		assert!(validate_talk_config(&ok).is_ok());
		let cases = [
			TalkConfigOverride {
				audio_type: "aac".into(),
				..Default::default()
			},
			TalkConfigOverride {
				sample_rate: 0,
				..Default::default()
			},
			TalkConfigOverride {
				length_per_encoder: 112,
				..Default::default()
			},
			TalkConfigOverride {
				length_per_encoder: 122, // 61-byte payload
				..Default::default()
			},
		];
		for c in cases {
			assert!(validate_talk_config(&c).is_err(), "{c:?} must be rejected");
		}
		assert!(
			validate_talk_config(&TalkConfigOverride {
				length_per_encoder: 120,
				..Default::default()
			})
			.is_ok()
		);
	}

	#[test]
	fn validate_talk_dir_must_be_absolute_existing_dir() {
		let dir = tempfile::tempdir().unwrap();
		let file = dir.path().join("f");
		std::fs::write(&file, b"").unwrap();
		let with = |p: &std::path::Path| Config {
			talk_dir: Some(p.to_path_buf()),
			..Config::default()
		};
		assert!(validate_config(&with(dir.path())).is_ok());
		for bad in [
			std::path::Path::new("src"),
			&dir.path().join("missing"),
			&file,
		] {
			assert!(
				validate_config(&with(bad)).is_err(),
				"{} must be rejected",
				bad.display()
			);
		}
	}

	#[test]
	fn talk_dir_is_copied_onto_cameras() {
		let toml = r#"
			bind = "0.0.0.0"
			talk_dir = "/srv/talk"

			[[cameras]]
			name = "door"
			address = "192.0.2.10"
			username = "admin"
			password = "x"
		"#;
		let cfg = parse_config(toml).expect("parse");
		assert_eq!(
			cfg.talk_dir.as_deref(),
			Some(std::path::Path::new("/srv/talk"))
		);
		assert_eq!(
			cfg.cameras[0].talk_dir.as_deref(),
			Some(std::path::Path::new("/srv/talk"))
		);
	}
}
