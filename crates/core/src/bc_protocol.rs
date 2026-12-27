use crate::bc;
use crate::cloud::Sigv3Bundle;
use crate::redact::UidTail;
use futures::stream::StreamExt;
use log::*;
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
use std::{
	collections::HashMap,
	sync::atomic::{AtomicBool, AtomicU16, Ordering},
};
use tokio::sync::RwLock;

use Md5Trunc::*;

mod abilityinfo;
mod alarm;
mod battery;
mod camera_driver;
pub mod connection;
mod credentials;
mod errors;
#[cfg(any(test, feature = "test-util"))]
mod fake_camera;
mod floodlight;
mod ha_cfg;
mod keepalive;
mod ledstate;
mod link;
mod login;
mod login_authlogin;
mod login_sigv3;
mod logout;
mod motion;
mod pirstate;
mod ptz;
mod reboot;
mod resolution;
mod services;
mod set_helpers;
mod siren;
mod snap;
mod stream;
mod support;
mod talk;
mod time;
mod users;
mod version;

pub use alarm::{
	AiObject, AiObjects, AlarmUpdate, VisitorEdge, classify_alarm, classify_alarm_events,
};
pub use camera_driver::CameraDriver;
pub(crate) use connection::*;
pub use credentials::*;
pub use errors::Error;
#[cfg(any(test, feature = "test-util"))]
pub use fake_camera::{FakeCalls, FakeCamera, FakeCameraBuilder};
pub use ledstate::LightState;
pub use login::MaxEncryption;
pub use motion::{MotionData, MotionStatus};
pub use ptz::Direction;
pub use resolution::*;
use std::sync::Arc;
pub use stream::{StreamData, StreamKind, VideoStream};

pub(crate) type Result<T> = std::result::Result<T, Error>;

/// A live relay answers in well under a second. Without this limit a dead one holds the round for
/// its 15 s socket timeout.
const REGISTRATION_ROUND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(8);

#[derive(Clone, Copy)]
enum ReadKind {
	ReadOnly,
	ReadWrite,
	None,
}

/// A session with one camera
pub struct BcCamera {
	channel_id: u8,
	connection: Arc<BcConnection>,
	logged_in: AtomicBool,
	message_num: AtomicU16,
	credentials: Credentials,
	abilities: RwLock<HashMap<String, ReadKind>>,
	/// `discovery = "cloud"`: log in with this token, not the local password. `Err` only for a camera
	/// that also has a password: why there is no token, should the camera ask for it.
	cloud: Option<Result<Sigv3Bundle>>,
	/// Cloud cameras only: the sigV3 `(nonce, pl)` from the discovery handshake
	sigv3_handshake: Option<(i64, String)>,
	/// `None` when the session runs through remote, map or relay discovery
	camera_ip: Option<IpAddr>,
	/// How the session reaches the camera; `None` for the test mock.
	path: Option<SessionPath>,
}

/// Options used to construct a camera
#[derive(Debug)]
pub struct BcCameraOpt {
	/// Name, mostly used for message logs
	pub name: String,
	/// Channel the camera is on 0 unless using a NVR
	pub channel_id: u8,
	/// IPs of the camera
	pub addrs: Vec<IpAddr>,
	/// The UID of the camera
	pub uid: Option<String>,
	/// Extra port to try; the known BC ports are always tried
	pub port: Option<u16>,
	/// Protocol decides if UDP/TCP are used for the camera
	pub protocol: ConnectionProtocol,
	/// Discovery method to allow
	pub discovery: DiscoveryMethods,
	/// Maximum number of retries for discovery
	pub max_discovery_retries: usize,
	/// Credentials for login
	pub credentials: Credentials,
	/// Reolink account e-mail, only used with [`DiscoveryMethods::Cloud`]
	pub cloud_account: Option<String>,
	/// Reolink account password for account ("cloud") cameras.
	pub cloud_password: Option<String>,
	/// Trust token from `cloud-authorise`: lets the password grant pass without MFA
	pub cloud_mfa_trust_token: Option<String>,
	/// Refresh token from `cloud-authorise`: replaces the password grant, and so MFA
	pub cloud_refresh_token: Option<String>,
	/// Toggle debug print of underlying data
	pub debug: bool,
}

/// Type of connection to try
#[derive(Default, Debug, Clone, Copy, Serialize, Deserialize)]
pub enum ConnectionProtocol {
	/// TCP and UDP
	#[default]
	TcpUdp,
	/// TCP only
	Tcp,
	/// Udp only
	Udp,
}

/// How a session reaches the camera
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPath {
	/// Direct TCP to the camera's address.
	Tcp,
	/// UDP, found by LAN broadcast; talks to the camera itself.
	Local,
	/// UDP, located through Reolink's P2P servers.
	Remote,
	/// UDP via a P2P server mapping.
	Map,
	/// UDP relayed through Reolink's servers.
	Relay,
}

impl SessionPath {
	/// Lower-case name for logs.
	pub fn as_str(self) -> &'static str {
		match self {
			SessionPath::Tcp => "tcp",
			SessionPath::Local => "udp-local",
			SessionPath::Remote => "udp-remote",
			SessionPath::Map => "udp-map",
			SessionPath::Relay => "udp-relay",
		}
	}
}

pub(crate) enum CameraLocation {
	Tcp(SocketAddr),
	/// Only `Local` talks to the camera itself; remote, map and relay go through a server.
	Udp {
		result: DiscoveryResult,
		path: SessionPath,
	},
}

impl CameraLocation {
	/// `None` unless the session reaches the camera directly (TCP or local discovery).
	pub(crate) fn camera_ip(&self) -> Option<IpAddr> {
		let addr = match self {
			CameraLocation::Tcp(addr) => addr,
			CameraLocation::Udp {
				result,
				path: SessionPath::Local,
			} => result.get_addr(),
			CameraLocation::Udp { .. } => return None,
		};
		Some(addr.ip().to_canonical())
	}

	fn path(&self) -> SessionPath {
		match self {
			CameraLocation::Tcp(_) => SessionPath::Tcp,
			CameraLocation::Udp { path, .. } => *path,
		}
	}
}

#[cfg(test)]
impl std::fmt::Debug for CameraLocation {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			CameraLocation::Tcp(a) => write!(f, "Tcp({a})"),
			CameraLocation::Udp { result, path } => {
				write!(f, "Udp({}, {path:?})", result.get_addr())
			}
		}
	}
}

/// Makes a `CameraDiscoverer` with a new socket and client id for each registration retry.
pub(crate) type RegFactory = std::sync::Arc<
	dyn Fn() -> std::pin::Pin<
			Box<
				dyn std::future::Future<
						Output = std::result::Result<std::sync::Arc<dyn CameraDiscoverer>, Error>,
					> + Send,
			>,
		> + Send
		+ Sync,
>;

/// Each address at `port` and at the standard 9000.
pub(crate) fn pick_tcp_sockets(addrs: &[IpAddr], port: Option<u16>) -> Vec<SocketAddr> {
	let mut sockets = Vec::new();
	match port {
		Some(9000) | None => {
			for addr in addrs.iter() {
				sockets.push(SocketAddr::new(*addr, 9000));
			}
		}
		Some(n) => {
			for addr in addrs.iter() {
				sockets.push(SocketAddr::new(*addr, n));
				sockets.push(SocketAddr::new(*addr, 9000));
			}
		}
	}
	sockets
}

/// Each address at `port` and at the standard 2018 and 2015.
pub(crate) fn pick_udp_sockets(addrs: &[IpAddr], port: Option<u16>) -> Vec<SocketAddr> {
	let mut sockets = Vec::new();
	match port {
		None | Some(2015) | Some(2018) => {
			for addr in addrs.iter() {
				sockets.push(SocketAddr::new(*addr, 2018));
				sockets.push(SocketAddr::new(*addr, 2015));
			}
		}
		Some(n) => {
			for addr in addrs.iter() {
				sockets.push(SocketAddr::new(*addr, n));
				sockets.push(SocketAddr::new(*addr, 2015));
				sockets.push(SocketAddr::new(*addr, 2018));
			}
		}
	}
	sockets
}

impl BcCamera {
	async fn find_camera(options: &BcCameraOpt) -> Result<CameraLocation> {
		// Account ("cloud") cameras advertise sigV3 (`lver=3`) on the connect.
		let sigv3 = matches!(options.discovery, DiscoveryMethods::Cloud);
		let discovery = std::sync::Arc::new(Discovery::new(sigv3).await?)
			as std::sync::Arc<dyn CameraDiscoverer>;
		let reg_factory: RegFactory = std::sync::Arc::new(move || {
			Box::pin(async move {
				Ok::<std::sync::Arc<dyn CameraDiscoverer>, Error>(std::sync::Arc::new(
					Discovery::new(sigv3).await?,
				)
					as std::sync::Arc<dyn CameraDiscoverer>)
			})
		});
		Self::find_camera_with_discoverer(options, discovery, reg_factory).await
	}

	/// `reg_factory` makes a new registration handle for each retry.
	pub(crate) async fn find_camera_with_discoverer(
		options: &BcCameraOpt,
		discovery: std::sync::Arc<dyn CameraDiscoverer>,
		reg_factory: RegFactory,
	) -> Result<CameraLocation> {
		if let ConnectionProtocol::Tcp | ConnectionProtocol::TcpUdp = options.protocol {
			let mut sockets = pick_tcp_sockets(&options.addrs, options.port);
			if !sockets.is_empty() {
				info!("{}: Trying TCP discovery", options.name);
				for socket in sockets.drain(..) {
					let channel_id: u8 = options.channel_id;
					if let Ok(addr) = discovery.check_tcp(socket, channel_id).await.map(|_| {
						info!("{}: TCP Discovery success at {:?}", options.name, socket);
						socket
					}) {
						return Ok(CameraLocation::Tcp(addr));
					}
				}
			}
		}

		if let (Some(uid), ConnectionProtocol::Udp | ConnectionProtocol::TcpUdp) =
			(options.uid.as_ref(), options.protocol)
		{
			let sockets = pick_udp_sockets(&options.addrs, options.port);
			let flags = resolution::discovery_flags_for(options.discovery);
			let (allow_local, allow_remote, allow_map, allow_relay) =
				(flags.local, flags.remote, flags.map, flags.relay);
			// Info logs end up in bug reports, so they show only the tail of the UID.
			debug!("{}: UDP discovery for UID {}", options.name, uid);

			let res = tokio::select! {
				Ok(v) = async {
					let uid_local = uid.clone();
					info!("{}: Trying local discovery", options.name);
					let result = discovery.local(&uid_local, Some(sockets)).await;
					match result {
						Ok(disc) => {
							info!(
								"{}: Local discovery success {} at {}",
								options.name,
								UidTail(&uid_local),
								disc.get_addr()
							);
							Ok(CameraLocation::Udp { result: disc, path: SessionPath::Local })
						},
						Err(e) => Err(e)
					}
				}, if allow_local => Ok(v),
				Ok(v) = async {
					let mut reg_disc = reg_factory().await?;
					let reg_result;
					// Reolink updates a registration only when someone tries to connect, so the first rounds can fail.
					let mut retry = 0;
					let max_retry: usize = options.max_discovery_retries;
					loop {
						tokio::task::yield_now().await;
						let round = tokio::time::timeout(
							REGISTRATION_ROUND_TIMEOUT,
							reg_disc.get_registration(uid),
						)
						.await;
						let round_err = match round {
							Ok(Ok(result)) => {
								reg_result = result;
								break;
							}
							Ok(Err(e)) => e,
							Err(_) => Error::DiscoveryTimeout,
						};
						if retry >= max_retry && max_retry > 0 {
							return Err(round_err);
						}
						// A flat 1 s gap would use up the retries before Reolink or a sleeping camera is ready.
						let backoff = (1u64 << (retry.min(5) as u32)).min(30);
						log::info!(
							"{}: discovery attempt {}/{} failed ({round_err}); retrying in {backoff}s",
							options.name,
							retry + 1,
							if max_retry > 0 {
								format!("{max_retry}")
							} else {
								"infinite".to_string()
							}
						);
						retry += 1;
						tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
						// New discovery to get new client IDs
						reg_disc = reg_factory().await?;
					};
					tokio::select! {
						Ok(v) = async {
							let uid_remote = uid.clone();
							info!("{}: Trying remote discovery", options.name);
							let result = reg_disc
								.remote(&uid_remote, &reg_result)
								.await;
							match result {
								Ok(disc) => {
									info!(
										"{}: Remote discovery success {} at {}",
										options.name,
										UidTail(&uid_remote),
										disc.get_addr()
									);
									Ok(CameraLocation::Udp { result: disc, path: SessionPath::Remote })
								},
								Err(e) => Err(e)
							}
						}, if allow_remote => Ok(v),
						Ok(v) = async {
							let uid_map = uid.clone();
							tokio::time::sleep(tokio::time::Duration::from_millis(250)).await;
							info!("{}: Trying map discovery", options.name);
							let result = reg_disc.map(&reg_result).await;
							match result {
								Ok(disc) => {
									info!(
										"{}: Map success {} at {}",
										options.name,
										UidTail(&uid_map),
										disc.get_addr()
									);
									Ok(CameraLocation::Udp { result: disc, path: SessionPath::Map })
								},
								Err(e) => Err(e),
							}
						}, if allow_map => Ok(v),
						Ok(v) = async {
							let uid_relay = uid.clone();
							tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
							info!("{}: Trying relay discovery", options.name);
							let result = reg_disc.relay(&reg_result).await;
							match result {
								Ok(disc) => {
									info!(
										"{}: Relay success {} at {}",
										options.name,
										UidTail(&uid_relay),
										disc.get_addr()
									);
									Ok(CameraLocation::Udp { result: disc, path: SessionPath::Relay })
								},
								Err(e) => Err(e),
							}
						}, if allow_relay => Ok(v),
						else => Err(Error::DiscoveryTimeout),
					}
				}, if allow_remote || allow_map || allow_relay => Ok(v),
				else => Err(Error::DiscoveryTimeout),
			}?;

			return Ok(res);
		}

		info!("{}: Discovery failed", options.name);
		Err(Error::CannotInitCamera)
	}

	async fn mint_cloud_bundle(options: &BcCameraOpt) -> Result<Sigv3Bundle> {
		let account = options
			.cloud_account
			.as_deref()
			.ok_or_else(|| Error::Cloud("cloud_account not set for a 'cloud' camera".into()))?;
		let password = options
			.cloud_password
			.as_deref()
			.ok_or_else(|| Error::Cloud("cloud_password not set for a 'cloud' camera".into()))?;
		let uid = options
			.uid
			.as_deref()
			.ok_or_else(|| Error::Cloud("camera uid required to mint the cloud bundle".into()))?;
		crate::cloud::mint_bundle(
			account,
			password,
			uid,
			options.cloud_mfa_trust_token.as_deref(),
			options.cloud_refresh_token.as_deref(),
		)
		.await
	}

	/// Finds the camera and connects to it. The login is a separate step, [`BcCamera::login`].
	pub async fn new(options: &BcCameraOpt) -> Result<Self> {
		let username: String = options.credentials.username.clone();
		let passwd: Option<String> = options.credentials.password.clone();

		// Discovery wakes the camera, so first get what comes from Reolink alone.
		let cloud = match options.discovery {
			DiscoveryMethods::Cloud => Some(Self::mint_cloud_bundle(options).await),
			_ => None,
		};
		if let Some(Err(e)) = &cloud {
			// A camera that offers `getAccesskey` takes the password instead of the token.
			if passwd.as_deref().is_none_or(str::is_empty) {
				return Err(e.clone());
			}
			warn!("{}: {e}; trying the camera password", options.name);
		}

		let mut sigv3_handshake: Option<(i64, String)> = None;
		let location = BcCamera::find_camera(options).await?;
		let camera_ip = location.camera_ip();
		let path = Some(location.path());
		let (sink, source): (BcConnSink, BcConnSource) = {
			match location {
				CameraLocation::Tcp(addr) => {
					let (x, r) = TcpSource::new(addr, &username, passwd.as_ref(), options.debug)
						.await?
						.split();
					(Box::new(x), Box::new(r))
				}
				CameraLocation::Udp {
					result: mut discovery,
					..
				} => {
					sigv3_handshake = discovery.take_sigv3_handshake();
					let (x, r) = UdpSource::new_from_discovery(
						discovery,
						&username,
						passwd.as_ref(),
						options.debug,
					)
					.await?
					.split();
					(Box::new(x), Box::new(r))
				}
			}
		};

		let conn = BcConnection::new(sink, source).await?;

		trace!("Success");
		let me = Self {
			connection: Arc::new(conn),
			// Random, so that the numbers of two sessions do not line up.
			message_num: AtomicU16::new(rand::random::<u16>()),
			channel_id: options.channel_id,
			logged_in: AtomicBool::new(false),
			credentials: Credentials::new(username, passwd),
			abilities: Default::default(),
			cloud,
			sigv3_handshake,
			camera_ip,
			path,
		};
		// The connection's tasks already run: without this shutdown they would leak.
		if let Err(e) = me.keepalive().await {
			let _ = me.connection.shutdown().await;
			return Err(e);
		}
		Ok(me)
	}

	/// This method will get a new message number and increment the message count atomically
	pub fn new_message_num(&self) -> u16 {
		self.message_num.fetch_add(1, Ordering::Relaxed)
	}

	/// The camera's IP; `None` when the session runs through remote, map or relay discovery
	pub fn camera_ip(&self) -> Option<IpAddr> {
		self.camera_ip
	}

	/// How this session reaches the camera; `None` only for the test mock
	pub fn session_path(&self) -> Option<SessionPath> {
		self.path
	}

	fn get_connection(&self) -> Arc<BcConnection> {
		self.connection.clone()
	}

	fn get_credentials(&self) -> &Credentials {
		&self.credentials
	}

	async fn has_ability<T: Into<String>>(&self, name: T) -> ReadKind {
		let abilities = self.abilities.read().await;
		if let Some(kind) = abilities.get(&name.into()).copied() {
			kind
		} else {
			ReadKind::None
		}
	}
	/// Whether the login-time `abilityInfo` lists `name`; `None` when none arrived (account cameras
	/// answer msg 151 with 421). Reads a cache, no camera round trip.
	pub async fn ability_advertised(&self, name: &str) -> Option<bool> {
		if self.abilities.read().await.is_empty() {
			return None;
		}
		Some(!matches!(self.has_ability(name).await, ReadKind::None))
	}

	/// Whether any login-time ability contains `needle`, ignoring case; `None` as in
	/// [`Self::ability_advertised`]
	pub async fn ability_name_contains(&self, needle: &str) -> Option<bool> {
		let abilities = self.abilities.read().await;
		if abilities.is_empty() {
			return None;
		}
		let needle = needle.to_ascii_lowercase();
		Some(
			abilities
				.keys()
				.any(|name| name.to_ascii_lowercase().contains(&needle)),
		)
	}

	async fn has_ability_ro<T: Into<String>>(&self, name: T) -> Result<()> {
		let s: String = name.into();
		if self.abilities.read().await.is_empty() {
			// Unknown (see `ability_advertised`): let the camera answer.
			return Ok(());
		}
		match self.has_ability(&s).await {
			ReadKind::ReadWrite | ReadKind::ReadOnly => Ok(()),
			ReadKind::None => Err(Error::MissingAbility {
				name: s.clone(),
				requested: "read".to_string(),
				actual: "none".to_string(),
			}),
		}
	}
	async fn has_ability_rw<T: Into<String>>(&self, name: T) -> Result<()> {
		let s: String = name.into();
		if self.abilities.read().await.is_empty() {
			// Unknown (see `ability_advertised`): let the camera answer.
			return Ok(());
		}
		match self.has_ability(&s).await {
			ReadKind::ReadWrite => Ok(()),
			ReadKind::ReadOnly => Err(Error::MissingAbility {
				name: s.clone(),
				requested: "write".to_string(),
				actual: "read".to_string(),
			}),
			ReadKind::None => Err(Error::MissingAbility {
				name: s.clone(),
				requested: "write".to_string(),
				actual: "none".to_string(),
			}),
		}
	}

	/// Stops the connection's tasks and waits for them
	pub async fn shutdown(&self) -> Result<()> {
		self.connection.shutdown().await?;
		Ok(())
	}

	/// Construct a `BcCamera` wired to a scripted `MockConnection`,
	/// skipping discovery / TCP-UDP / login / keepalive. The resulting
	/// camera has `channel_id = 0`, no credentials, `logged_in = true`,
	/// and an empty ability table. Tests that exercise ability-gated
	/// commands must install abilities via [`BcCamera::test_set_ability`].
	///
	/// Gated on `#[cfg(any(test, feature = "test-util"))]` so release
	/// builds cannot accidentally substitute a fake for a real camera.
	#[cfg(any(test, feature = "test-util"))]
	pub async fn from_mock_connection(mock: connection::mock::MockConnection) -> Self {
		Self::from_mock_connection_with_credentials(
			mock,
			Credentials::new("admin".to_string(), None::<String>),
		)
		.await
	}

	/// [`Self::from_mock_connection`] with credentials
	#[cfg(any(test, feature = "test-util"))]
	pub async fn from_mock_connection_with_credentials(
		mock: connection::mock::MockConnection,
		credentials: Credentials,
	) -> Self {
		use std::sync::atomic::AtomicBool;
		Self {
			connection: mock.into_arc(),
			message_num: AtomicU16::new(0),
			channel_id: 0,
			logged_in: AtomicBool::new(true),
			credentials,
			abilities: Default::default(),
			cloud: None,
			sigv3_handshake: None,
			camera_ip: None,
			path: None,
		}
	}

	/// Adds an ability, so that the `has_ability_*` checks pass
	#[cfg(any(test, feature = "test-util"))]
	pub async fn test_set_ability(&self, name: impl Into<String>, read_write: bool) {
		let kind = if read_write {
			ReadKind::ReadWrite
		} else {
			ReadKind::ReadOnly
		};
		self.abilities.write().await.insert(name.into(), kind);
	}

	/// An AbilityInfo report that lists nothing, so gated calls fail. Without a report they pass.
	#[cfg(test)]
	pub(crate) async fn test_abilities_reported(&self) {
		self.abilities
			.write()
			.await
			.insert(String::new(), ReadKind::None);
	}
}

/// Cameras drop the last character of the MD5: the XML login has 31 characters, the 32 byte field
/// of the legacy login ends with a zero byte.
#[derive(PartialEq, Eq)]
enum Md5Trunc {
	ZeroLast,
	Truncate,
}

fn md5_string(input: &str, trunc: Md5Trunc) -> String {
	let mut md5 = format!("{:X}\0", md5::compute(input));
	md5.replace_range(31.., if trunc == Truncate { "" } else { "\0" });
	md5
}

#[test]
fn test_md5_string() {
	// Note that these literals are only 31 characters long - see explanation above.
	assert_eq!(
		md5_string("admin", Truncate),
		"21232F297A57A5A743894A0E4A801FC"
	);
	assert_eq!(
		md5_string("admin", ZeroLast),
		"21232F297A57A5A743894A0E4A801FC\0"
	);
}

#[cfg(test)]
mod bccamera_helpers_tests {
	use super::*;
	use crate::bc_protocol::connection::mock::MockConnection;

	#[tokio::test]
	async fn new_message_num_increments_monotonically() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		assert_eq!(cam.new_message_num(), 0);
		assert_eq!(cam.new_message_num(), 1);
		assert_eq!(cam.new_message_num(), 2);
	}

	#[tokio::test]
	async fn mock_camera_reports_no_camera_ip() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		assert_eq!(cam.camera_ip(), None);
	}

	#[tokio::test]
	async fn default_ability_lookup_returns_none_kind() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		assert!(matches!(
			cam.has_ability("unknownFeature").await,
			ReadKind::None
		));
	}

	/// Account cameras never send a report (they answer 421).
	#[tokio::test]
	async fn empty_ability_map_lets_gated_calls_through() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.has_ability_ro("ledState").await.expect("ro unknown");
		cam.has_ability_rw("ledState").await.expect("rw unknown");
		assert_eq!(cam.ability_advertised("ledState").await, None);
	}

	#[tokio::test]
	async fn test_set_ability_ro_flows_through_rw_check() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("feature", false).await;
		cam.has_ability_ro("feature")
			.await
			.expect("ro check should pass");
		let err = cam
			.has_ability_rw("feature")
			.await
			.expect_err("rw on RO should fail");
		match err {
			Error::MissingAbility {
				requested, actual, ..
			} => {
				assert_eq!(requested, "write");
				assert_eq!(actual, "read");
			}
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[tokio::test]
	async fn test_set_ability_rw_satisfies_both_checks() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("feature", true).await;
		cam.has_ability_ro("feature").await.expect("ro ok");
		cam.has_ability_rw("feature").await.expect("rw ok");
	}

	#[tokio::test]
	async fn missing_ability_ro_reports_none_actual() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let err = cam.has_ability_ro("absent").await.expect_err("no ability");
		match err {
			Error::MissingAbility { actual, .. } => assert_eq!(actual, "none"),
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[tokio::test]
	async fn missing_ability_rw_reports_none_actual() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let err = cam.has_ability_rw("absent").await.expect_err("no ability");
		match err {
			Error::MissingAbility {
				requested, actual, ..
			} => {
				assert_eq!(requested, "write");
				assert_eq!(actual, "none");
			}
			other => panic!("unexpected: {other:?}"),
		}
	}

	#[tokio::test]
	async fn get_credentials_returns_seeded_admin() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let creds = cam.get_credentials();
		assert_eq!(creds.username, "admin");
		assert!(creds.password.is_none());
	}

	#[tokio::test]
	async fn get_connection_returns_shared_arc() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let a = cam.get_connection();
		let b = cam.get_connection();
		assert!(Arc::ptr_eq(&a, &b));
	}

	#[tokio::test]
	async fn shutdown_on_mock_connection_returns_ok() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.shutdown().await.expect("clean shutdown");
	}

	#[tokio::test]
	async fn shutdown_clears_every_spawned_task() {
		// A task that is not wired to the shared token would hang `join_next` on real hardware.
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let pre = cam.get_connection().task_count().await;
		assert!(pre > 0, "expected spawned tasks pre-shutdown, got {pre}");
		cam.shutdown().await.expect("clean shutdown");
		let post = cam.get_connection().task_count().await;
		assert_eq!(
			post, 0,
			"shutdown left {post} tasks alive in rx JoinSet — leak / missing cancel?",
		);
	}

	#[tokio::test]
	async fn md5_string_truncate_vs_zero_last_differ_only_in_last_byte() {
		let tru = md5_string("root", Truncate);
		let zer = md5_string("root", ZeroLast);
		assert_eq!(tru.len() + 1, zer.len());
		assert!(zer.ends_with('\0'));
		assert_eq!(&tru[..], &zer[..tru.len()]);
	}
}

#[cfg(test)]
mod find_camera_guardrail_tests {
	use super::*;
	use crate::bc_protocol::resolution::DiscoveryMethods;

	fn base_opts() -> BcCameraOpt {
		BcCameraOpt {
			name: "cam-guard".into(),
			channel_id: 0,
			addrs: vec![],
			uid: None,
			port: None,
			protocol: ConnectionProtocol::Udp,
			discovery: DiscoveryMethods::Local,
			max_discovery_retries: 1,
			credentials: Credentials::new("admin".to_string(), None::<String>),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		}
	}

	/// Discovery wakes the camera. Without an address and a uid it fails, and needs no network. The
	/// account comes from the root of the config, so it does not make a cloud camera.
	#[tokio::test]
	async fn new_wants_the_cloud_token_before_discovery() {
		use DiscoveryMethods::{Cloud, Local};
		for (discovery, password, stops_at_token) in [
			(Cloud, None, true),
			(Cloud, Some(""), true),
			(Cloud, Some("pw"), false),
			(Local, None, false),
		] {
			let mut opts = base_opts();
			opts.discovery = discovery;
			opts.credentials = Credentials::new("admin", password);
			opts.cloud_account = Some("you@example.com".into());
			let err = BcCamera::new(&opts).await.err().expect("no uid");
			assert!(
				match err {
					Error::Cloud(_) => stops_at_token,
					Error::CannotInitCamera => !stops_at_token,
					_ => false,
				},
				"{discovery:?}, password {password:?}: {err:?}"
			);
		}
	}

	#[tokio::test]
	async fn find_camera_udp_without_uid_yields_cannot_init() {
		let opts = base_opts();
		let err = BcCamera::find_camera(&opts).await.expect_err("must err");
		assert!(
			matches!(err, Error::CannotInitCamera),
			"expected CannotInitCamera, got {err:?}"
		);
	}

	#[tokio::test]
	async fn find_camera_tcp_empty_addrs_falls_through() {
		let mut opts = base_opts();
		opts.protocol = ConnectionProtocol::Tcp;
		let err = BcCamera::find_camera(&opts).await.expect_err("must err");
		assert!(matches!(err, Error::CannotInitCamera));
	}

	#[tokio::test]
	async fn find_camera_tcp_udp_no_uid_no_addr_falls_through() {
		let mut opts = base_opts();
		opts.protocol = ConnectionProtocol::TcpUdp;
		let err = BcCamera::find_camera(&opts).await.expect_err("must err");
		assert!(matches!(err, Error::CannotInitCamera));
	}

	#[tokio::test]
	async fn find_camera_tcp_with_closed_port_falls_through_to_cannot_init() {
		// A closed loopback port refuses at once, which avoids the 4 s TCP_WAIT.
		let mut opts = base_opts();
		opts.protocol = ConnectionProtocol::Tcp;
		opts.addrs = vec!["127.0.0.1".parse().unwrap()];
		opts.port = Some(1);
		let err = tokio::time::timeout(
			std::time::Duration::from_secs(10),
			BcCamera::find_camera(&opts),
		)
		.await
		.expect("did not hang")
		.expect_err("must err");
		assert!(matches!(err, Error::CannotInitCamera));
	}

	#[tokio::test]
	async fn find_camera_udp_all_methods_disabled_returns_discovery_timeout() {
		let mut opts = base_opts();
		opts.uid = Some("UID123".into());
		opts.discovery = DiscoveryMethods::None;
		let err = BcCamera::find_camera(&opts)
			.await
			.expect_err("no methods → err");
		assert!(
			matches!(err, Error::DiscoveryTimeout),
			"expected DiscoveryTimeout, got {err:?}",
		);
	}
}

#[cfg(test)]
mod discoverer_fallback_tests {
	use super::*;
	use crate::bc_protocol::connection::discovery::test_support::{
		CallLog, Outcome, ScriptedDiscoverer, ok_discovery,
	};
	use crate::bc_protocol::resolution::DiscoveryMethods;
	use std::sync::Arc;
	use std::time::Duration;

	fn opts_udp_with_uid() -> BcCameraOpt {
		BcCameraOpt {
			name: "cam".into(),
			channel_id: 0,
			addrs: vec![],
			uid: Some("UID".into()),
			port: None,
			protocol: ConnectionProtocol::Udp,
			discovery: DiscoveryMethods::Local,
			max_discovery_retries: 1,
			credentials: Credentials::new("admin".to_string(), None::<String>),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		}
	}

	fn factory_of(
		disc: Arc<dyn CameraDiscoverer>,
	) -> (RegFactory, Arc<std::sync::atomic::AtomicUsize>) {
		let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let counter2 = counter.clone();
		let disc2 = disc.clone();
		let factory: RegFactory = Arc::new(move || {
			counter2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			let d = disc2.clone();
			Box::pin(async move { Ok::<Arc<dyn CameraDiscoverer>, Error>(d) })
		});
		(factory, counter)
	}

	async fn run_with_timeout(
		opts: BcCameraOpt,
		scripted: ScriptedDiscoverer,
	) -> (Result<CameraLocation>, Arc<CallLog>) {
		let log = scripted.log.clone();
		let disc: Arc<dyn CameraDiscoverer> = Arc::new(scripted);
		let (factory, _) = factory_of(disc.clone());
		let res = tokio::time::timeout(
			Duration::from_secs(5),
			BcCamera::find_camera_with_discoverer(&opts, disc, factory),
		)
		.await
		.expect("did not hang");
		(res, log)
	}

	#[tokio::test]
	async fn local_succeeds_skips_remote_map_relay() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::OkDiscovery {
			addr: "127.0.0.1:9000".parse().unwrap(),
		};
		let opts = opts_udp_with_uid();
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("ok");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), Some("127.0.0.1".parse().unwrap()));
		// The registration arm runs at the same time, so it may have been called too.
		assert!(log.methods().contains(&"local"));
	}

	#[tokio::test]
	async fn local_err_remote_err_map_err_relay_ok_wins() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_get_registration = Outcome::Ok;
		sc.on_relay = Outcome::OkDiscovery {
			addr: "127.0.0.1:9001".parse().unwrap(),
		};
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Relay;
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("ok");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), None);
		assert!(log.methods().contains(&"get_registration"));
		assert!(log.methods().contains(&"relay"));
	}

	#[tokio::test]
	async fn camera_ip_is_canonical_for_direct_locations_only() {
		let mapped: SocketAddr = "[::ffff:192.0.2.7]:9000".parse().unwrap();
		let want: Option<IpAddr> = Some("192.0.2.7".parse().unwrap());
		assert_eq!(CameraLocation::Tcp(mapped).camera_ip(), want);
		let direct = CameraLocation::Udp {
			result: ok_discovery(mapped),
			path: SessionPath::Local,
		};
		assert_eq!(direct.camera_ip(), want);
		let relayed = CameraLocation::Udp {
			result: ok_discovery(mapped),
			path: SessionPath::Relay,
		};
		assert_eq!(relayed.camera_ip(), None);
	}

	#[tokio::test]
	async fn all_methods_disabled_short_circuits_to_timeout() {
		let sc = ScriptedDiscoverer::new();
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::None;
		let (res, _log) = run_with_timeout(opts, sc).await;
		let err = res.expect_err("should err");
		assert!(matches!(err, Error::DiscoveryTimeout));
	}

	#[tokio::test]
	async fn registration_fails_until_max_retries_exhausted() {
		let sc = ScriptedDiscoverer::new();
		let mut opts = opts_udp_with_uid();
		// Disable local so registration retries are observable.
		opts.discovery = DiscoveryMethods::Relay;
		opts.max_discovery_retries = 1;
		let t0 = std::time::Instant::now();
		let (res, _log) = run_with_timeout(opts, sc).await;
		let err = res.expect_err("should err");
		assert!(matches!(err, Error::DiscoveryTimeout));
		assert!(t0.elapsed() < Duration::from_secs(4));
	}

	#[tokio::test]
	async fn map_wins_when_local_and_remote_fail() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Err;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::Err;
		sc.on_map = Outcome::OkDiscovery {
			addr: "127.0.0.1:9002".parse().unwrap(),
		};
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Map;
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("ok");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), None);
		assert!(log.methods().contains(&"map"));
	}

	#[tokio::test]
	async fn remote_wins_when_local_fails() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Err;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::OkDiscovery {
			addr: "127.0.0.1:9003".parse().unwrap(),
		};
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Remote;
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("ok");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), None);
		assert!(log.methods().contains(&"remote"));
	}

	#[tokio::test]
	async fn relay_err_is_recorded_and_falls_through_to_timeout() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Err;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::Err;
		sc.on_map = Outcome::Err;
		sc.on_relay = Outcome::Err;
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Relay;
		let (res, log) = run_with_timeout(opts, sc).await;
		let err = res.expect_err("should err");
		assert!(matches!(err, Error::DiscoveryTimeout));
		assert!(log.methods().contains(&"relay"));
	}

	#[tokio::test]
	async fn map_err_is_recorded() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Err;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::Err;
		sc.on_map = Outcome::Err;
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Map;
		let (res, _log) = run_with_timeout(opts, sc).await;
		assert!(matches!(res, Err(Error::DiscoveryTimeout)));
	}

	#[tokio::test]
	async fn remote_err_is_recorded() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Err;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::Err;
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Remote;
		let (res, _log) = run_with_timeout(opts, sc).await;
		assert!(matches!(res, Err(Error::DiscoveryTimeout)));
	}

	#[tokio::test]
	async fn tcp_with_discoverer_path_succeeds_via_check_tcp() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_check_tcp = Outcome::Ok;
		let opts = BcCameraOpt {
			name: "cam".into(),
			channel_id: 0,
			addrs: vec!["127.0.0.1".parse().unwrap()],
			uid: None,
			port: Some(9000),
			protocol: ConnectionProtocol::Tcp,
			discovery: DiscoveryMethods::Local,
			max_discovery_retries: 1,
			credentials: Credentials::new("admin".to_string(), None::<String>),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		};
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("ok");
		assert!(matches!(loc, CameraLocation::Tcp(_)));
		assert_eq!(loc.camera_ip(), Some("127.0.0.1".parse().unwrap()));
		assert_eq!(log.methods(), vec!["check_tcp"]);
	}

	#[tokio::test]
	async fn tcp_check_fails_falls_through_to_cannot_init_without_uid() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_check_tcp = Outcome::Err;
		let opts = BcCameraOpt {
			name: "cam".into(),
			channel_id: 0,
			addrs: vec!["127.0.0.1".parse().unwrap()],
			uid: None,
			port: Some(9000),
			protocol: ConnectionProtocol::Tcp,
			discovery: DiscoveryMethods::Local,
			max_discovery_retries: 1,
			credentials: Credentials::new("admin".to_string(), None::<String>),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		};
		let (res, _log) = run_with_timeout(opts, sc).await;
		let err = res.expect_err("should err");
		assert!(matches!(err, Error::CannotInitCamera));
	}

	#[tokio::test]
	async fn tcp_udp_hybrid_tcp_success_wins_without_uid_check() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_check_tcp = Outcome::Ok;
		let opts = BcCameraOpt {
			name: "cam".into(),
			channel_id: 0,
			addrs: vec!["127.0.0.1".parse().unwrap()],
			uid: Some("UID".into()),
			port: Some(9000),
			protocol: ConnectionProtocol::TcpUdp,
			discovery: DiscoveryMethods::Local,
			max_discovery_retries: 1,
			credentials: Credentials::new("admin".to_string(), None::<String>),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		};
		let (res, log) = run_with_timeout(opts, sc).await;
		assert!(matches!(res.expect("ok"), CameraLocation::Tcp(_)));
		let methods = log.methods();
		assert!(methods.contains(&"check_tcp"));
		assert!(!methods.contains(&"local"), "local must not be called");
	}

	// `Outcome::Hang` on the losing arms proves that the select! cancels them: `Outcome::Err` returns
	// at once and would prove nothing.

	#[tokio::test]
	async fn local_ok_cancels_remote_map_relay_hangers() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::OkDiscovery {
			addr: "127.0.0.1:9000".parse().unwrap(),
		};
		sc.on_get_registration = Outcome::Hang;
		sc.on_remote = Outcome::Hang;
		sc.on_map = Outcome::Hang;
		sc.on_relay = Outcome::Hang;
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Relay; // enable all four arms
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("local must win quickly");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), Some("127.0.0.1".parse().unwrap()));
		assert!(log.methods().contains(&"local"));
	}

	#[tokio::test]
	async fn remote_ok_wins_when_local_and_map_relay_hang() {
		// Map and relay start with a sleep of 250 ms and 500 ms, remote does not.
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Hang;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::OkDiscovery {
			addr: "127.0.0.1:9001".parse().unwrap(),
		};
		sc.on_map = Outcome::Hang;
		sc.on_relay = Outcome::Hang;
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Relay;
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("remote must win, others cancelled");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), None);
		assert!(log.methods().contains(&"remote"));
	}

	#[tokio::test]
	async fn map_ok_wins_when_local_remote_and_relay_hang() {
		let mut sc = ScriptedDiscoverer::new();
		sc.on_local = Outcome::Hang;
		sc.on_get_registration = Outcome::Ok;
		sc.on_remote = Outcome::Hang;
		sc.on_map = Outcome::OkDiscovery {
			addr: "127.0.0.1:9002".parse().unwrap(),
		};
		sc.on_relay = Outcome::Hang;
		let mut opts = opts_udp_with_uid();
		opts.discovery = DiscoveryMethods::Relay;
		let (res, log) = run_with_timeout(opts, sc).await;
		let loc = res.expect("map must win, relay sleep cancelled");
		assert!(matches!(loc, CameraLocation::Udp { .. }));
		assert_eq!(loc.camera_ip(), None);
		assert!(log.methods().contains(&"map"));
	}
}

#[cfg(test)]
mod pick_sockets_tests {
	use super::*;

	fn v4(s: &str) -> IpAddr {
		s.parse().unwrap()
	}

	#[test]
	fn tcp_default_port_yields_one_socket_per_addr() {
		let addrs = [v4("10.0.0.1"), v4("10.0.0.2")];
		let out = pick_tcp_sockets(&addrs, None);
		assert_eq!(
			out,
			vec![
				SocketAddr::new(addrs[0], 9000),
				SocketAddr::new(addrs[1], 9000),
			]
		);
	}

	#[test]
	fn tcp_explicit_9000_is_same_as_none() {
		let addrs = [v4("10.0.0.1")];
		assert_eq!(
			pick_tcp_sockets(&addrs, Some(9000)),
			pick_tcp_sockets(&addrs, None),
		);
	}

	#[test]
	fn tcp_non_standard_port_falls_back_to_9000() {
		let addrs = [v4("10.0.0.5")];
		let out = pick_tcp_sockets(&addrs, Some(9500));
		assert_eq!(
			out,
			vec![
				SocketAddr::new(addrs[0], 9500),
				SocketAddr::new(addrs[0], 9000),
			]
		);
	}

	#[test]
	fn tcp_empty_addrs_yields_empty_list() {
		let out = pick_tcp_sockets(&[], None);
		assert!(out.is_empty());
		let out = pick_tcp_sockets(&[], Some(9500));
		assert!(out.is_empty());
	}

	#[test]
	fn udp_default_port_yields_2018_and_2015_per_addr() {
		let addrs = [v4("10.0.0.1")];
		let out = pick_udp_sockets(&addrs, None);
		assert_eq!(
			out,
			vec![
				SocketAddr::new(addrs[0], 2018),
				SocketAddr::new(addrs[0], 2015),
			]
		);
	}

	#[test]
	fn udp_standard_ports_match_default() {
		let addrs = [v4("10.0.0.1")];
		assert_eq!(
			pick_udp_sockets(&addrs, Some(2015)),
			pick_udp_sockets(&addrs, None)
		);
		assert_eq!(
			pick_udp_sockets(&addrs, Some(2018)),
			pick_udp_sockets(&addrs, None)
		);
	}

	#[test]
	fn udp_non_standard_port_tries_override_then_both_fallbacks() {
		let addrs = [v4("10.0.0.5")];
		let out = pick_udp_sockets(&addrs, Some(2020));
		assert_eq!(
			out,
			vec![
				SocketAddr::new(addrs[0], 2020),
				SocketAddr::new(addrs[0], 2015),
				SocketAddr::new(addrs[0], 2018),
			]
		);
	}

	#[test]
	fn udp_scales_with_addrs() {
		let addrs = [v4("10.0.0.1"), v4("10.0.0.2")];
		let out = pick_udp_sockets(&addrs, None);
		assert_eq!(out.len(), 4);
	}
}

#[cfg(test)]
mod bccamera_opt_tests {
	use super::*;

	#[test]
	fn connection_protocol_default_is_tcp_udp() {
		let p: ConnectionProtocol = Default::default();
		assert!(matches!(p, ConnectionProtocol::TcpUdp));
	}

	#[test]
	fn bccamera_opt_constructs_and_debug_prints() {
		let opt = BcCameraOpt {
			name: "cam0".to_string(),
			channel_id: 0,
			addrs: vec!["127.0.0.1".parse().unwrap()],
			uid: Some("UID".to_string()),
			port: Some(9000),
			protocol: ConnectionProtocol::Tcp,
			discovery: resolution::DiscoveryMethods::Local,
			max_discovery_retries: 3,
			credentials: Credentials::new("admin".to_string(), None::<String>),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		};
		let dbg = format!("{opt:?}");
		assert!(dbg.contains("cam0"));
	}

	#[test]
	fn bccamera_opt_debug_does_not_leak_password() {
		let opt = BcCameraOpt {
			name: "cam0".to_string(),
			channel_id: 0,
			addrs: vec!["127.0.0.1".parse().unwrap()],
			uid: Some("UID".to_string()),
			port: Some(9000),
			protocol: ConnectionProtocol::Tcp,
			discovery: resolution::DiscoveryMethods::Local,
			max_discovery_retries: 3,
			credentials: Credentials::new("admin".to_string(), Some("hunter2".to_string())),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		};
		let dbg = format!("{opt:?}");
		assert!(
			!dbg.contains("hunter2"),
			"Debug of BcCameraOpt must not include the password; got {dbg}"
		);
		assert!(dbg.contains("admin"), "username should still surface");
		assert!(dbg.contains("******"), "redaction marker should surface");
	}

	#[test]
	fn connection_protocol_is_copy() {
		let a = ConnectionProtocol::Udp;
		let b = a;
		assert!(matches!(
			(a, b),
			(ConnectionProtocol::Udp, ConnectionProtocol::Udp)
		));
	}
}
