use crate::bc;
use crate::cloud::Sigv3Bundle;
use crate::redact::UidTail;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{FuturesUnordered, StreamExt};
use log::*;
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
use std::{
	collections::HashMap,
	sync::atomic::{AtomicBool, AtomicU16, Ordering},
};
use tokio::sync::{Mutex, RwLock};
use tokio::time::{Duration, sleep, timeout};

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
const REGISTRATION_ROUND_TIMEOUT: Duration = Duration::from_secs(8);

/// With pauses of 1, 2, 4, 8 and 16 s: enough for a late registration or a waking camera.
const REGISTRATION_RETRIES: u32 = 5;

enum ReadKind {
	ReadOnly,
	ReadWrite,
}

/// A session with one camera
pub struct BcCamera {
	channel_id: u8,
	connection: Arc<BcConnection>,
	logged_in: AtomicBool,
	message_num: AtomicU16,
	credentials: Credentials,
	abilities: RwLock<HashMap<String, ReadKind>>,
	/// The chunks of a snapshot carry a msg_num that the camera picks, so only one call can wait
	/// for them.
	snapshot_lock: Mutex<()>,
	/// `discovery = "cloud"`: log in with this token, not the local password.
	cloud: Option<Sigv3Bundle>,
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
	/// Replaces the standard port over TCP; over UDP the standard ports are tried too
	pub port: Option<u16>,
	/// Protocol decides if UDP/TCP are used for the camera
	pub protocol: ConnectionProtocol,
	/// Discovery method to allow
	pub discovery: DiscoveryMethods,
	/// For a camera that never sleeps: the address gets the full time to answer, and a camera that
	/// the search finds on the local network is asked over TCP once more
	pub prefer_tcp: bool,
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

/// Each address at `port`, or else at the standard 9000.
pub(crate) fn pick_tcp_sockets(addrs: &[IpAddr], port: Option<u16>) -> Vec<SocketAddr> {
	let port = port.unwrap_or(9000);
	addrs.iter().map(|a| SocketAddr::new(*a, port)).collect()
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

/// `Err` holds one `way: reason` for each way that was tried.
type Search = std::result::Result<CameraLocation, Vec<String>>;

/// The first way that finds the camera ends the search, a failed one does not.
async fn first_found(ways: Vec<BoxFuture<'_, Search>>) -> Search {
	let mut ways: FuturesUnordered<_> = ways.into_iter().collect();
	let mut failures = vec![];
	while let Some(outcome) = ways.next().await {
		match outcome {
			Ok(location) => return Ok(location),
			Err(mut why) => failures.append(&mut why),
		}
	}
	Err(failures)
}

async fn attempt_tcp(
	options: &BcCameraOpt,
	discovery: &dyn CameraDiscoverer,
	socket: SocketAddr,
	connect_limit: Duration,
) -> Search {
	let name = &options.name;
	info!("{name}: Trying TCP discovery at {socket}");
	match discovery
		.check_tcp(socket, options.channel_id, connect_limit)
		.await
	{
		Ok(()) => {
			info!("{name}: TCP discovery success at {socket}");
			Ok(CameraLocation::Tcp(socket))
		}
		Err(e) => {
			debug!("{name}: no camera at {socket}: {e}");
			Err(vec![format!("{socket}: {e}")])
		}
	}
}

async fn attempt(
	name: &str,
	uid: &str,
	path: SessionPath,
	method: impl Future<Output = Result<DiscoveryResult>>,
) -> Search {
	let way = path.as_str();
	info!("{name}: Trying {way} discovery");
	match method.await {
		Ok(result) => {
			// Info logs end up in bug reports, so they show only the tail of the UID.
			info!(
				"{name}: {way} discovery success {} at {}",
				UidTail(uid),
				result.get_addr()
			);
			Ok(CameraLocation::Udp { result, path })
		}
		Err(e) => Err(vec![format!("{way}: {e}")]),
	}
}

/// Registers with Reolink's servers, then asks for the camera in every allowed way at once.
async fn through_servers(
	name: &str,
	uid: &str,
	flags: resolution::DiscoveryFlags,
	reg_factory: &RegFactory,
) -> Search {
	let (disc, registered) = register_with_retry(name, uid, reg_factory)
		.await
		.map_err(|why| vec![format!("Reolink's servers: {why}")])?;
	let mut ways = vec![];
	if flags.remote {
		let method = disc.remote(uid, &registered);
		ways.push(attempt(name, uid, SessionPath::Remote, method).boxed());
	}
	if flags.map {
		let method = disc.map(&registered);
		ways.push(
			async {
				sleep(Duration::from_millis(250)).await;
				attempt(name, uid, SessionPath::Map, method).await
			}
			.boxed(),
		);
	}
	if flags.relay {
		let method = disc.relay(&registered);
		ways.push(
			async {
				sleep(Duration::from_millis(500)).await;
				attempt(name, uid, SessionPath::Relay, method).await
			}
			.boxed(),
		);
	}
	first_found(ways).await
}

/// Reolink updates a registration only when someone tries to connect, so the first rounds can fail.
async fn register_with_retry(
	name: &str,
	uid: &str,
	reg_factory: &RegFactory,
) -> std::result::Result<(Arc<dyn CameraDiscoverer>, RegisterResult), String> {
	let mut retry = 0;
	loop {
		// Each round needs a new client id.
		let disc = reg_factory().await.map_err(|e| e.to_string())?;
		let round = disc.get_registration(uid);
		let why = match timeout(REGISTRATION_ROUND_TIMEOUT, round).await {
			Ok(Ok(registered)) => return Ok((disc, registered)),
			Ok(Err(why)) => why,
			Err(_) => "no answer in time".to_string(),
		};
		if retry == REGISTRATION_RETRIES {
			return Err(why);
		}
		let pause = 1 << retry;
		retry += 1;
		info!(
			"{name}: discovery attempt {retry}/{} failed ({why}); retrying in {pause}s",
			REGISTRATION_RETRIES + 1
		);
		sleep(Duration::from_secs(pause)).await;
	}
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
		let name = &options.name;
		let mut failures = vec![];
		let connect_limit = match options.protocol {
			// A sleeping camera may not answer at all, and only the search by uid wakes it.
			ConnectionProtocol::TcpUdp if options.uid.is_some() && !options.prefer_tcp => {
				Duration::from_secs(1)
			}
			_ => TCP_WAIT,
		};

		if let ConnectionProtocol::Tcp | ConnectionProtocol::TcpUdp = options.protocol {
			for socket in pick_tcp_sockets(&options.addrs, options.port) {
				match attempt_tcp(options, &*discovery, socket, connect_limit).await {
					Ok(location) => return Ok(location),
					Err(mut why) => failures.append(&mut why),
				}
			}
		}

		if let (Some(uid), ConnectionProtocol::Udp | ConnectionProtocol::TcpUdp) =
			(&options.uid, options.protocol)
		{
			debug!("{name}: UDP discovery for UID {uid}");
			let flags = resolution::discovery_flags_for(options.discovery);
			let mut ways = vec![];
			if flags.local {
				let sockets = pick_udp_sockets(&options.addrs, options.port);
				let method = discovery.local(uid, Some(sockets));
				ways.push(attempt(name, uid, SessionPath::Local, method).boxed());
			}
			if flags.remote || flags.map || flags.relay {
				ways.push(through_servers(name, uid, flags, &reg_factory).boxed());
			}
			match first_found(ways).await {
				Ok(location) => {
					// A mains camera keeps its session until the link drops, so UDP would stay.
					if options.prefer_tcp
						&& let Some(ip) = location.camera_ip()
					{
						let socket = SocketAddr::new(ip, options.port.unwrap_or(9000));
						let tcp = attempt_tcp(options, &*discovery, socket, connect_limit).await;
						return Ok(tcp.unwrap_or(location));
					}
					return Ok(location);
				}
				Err(mut why) => failures.append(&mut why),
			}
		}

		Err(Error::CameraNotFound(if failures.is_empty() {
			"no address and no uid to try".to_string()
		} else {
			failures.join("; ")
		}))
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

	/// Finds the camera and connects to it. The login is a separate step,
	/// [`BcCamera::login_with_maxenc`].
	pub async fn new(options: &BcCameraOpt) -> Result<Self> {
		let username: String = options.credentials.username.clone();
		let passwd: Option<String> = options.credentials.password.clone();

		// Discovery wakes the camera, so first get what comes from Reolink alone.
		let cloud = match options.discovery {
			DiscoveryMethods::Cloud => Some(Self::mint_cloud_bundle(options).await?),
			_ => None,
		};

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
			snapshot_lock: Default::default(),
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

	/// Whether the login-time `abilityInfo` lists `name`; `None` when none arrived (account cameras
	/// answer msg 151 with 421). Reads a cache, no camera round trip.
	pub async fn ability_advertised(&self, name: &str) -> Option<bool> {
		let abilities = self.abilities.read().await;
		if abilities.is_empty() {
			return None;
		}
		Some(abilities.contains_key(name))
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

	async fn has_ability_ro(&self, name: &str) -> Result<()> {
		self.check_ability(name, false).await
	}

	async fn has_ability_rw(&self, name: &str) -> Result<()> {
		self.check_ability(name, true).await
	}

	async fn check_ability(&self, name: &str, write: bool) -> Result<()> {
		let abilities = self.abilities.read().await;
		if abilities.is_empty() {
			// Unknown (see `ability_advertised`): let the camera answer.
			return Ok(());
		}
		let actual = match abilities.get(name) {
			Some(ReadKind::ReadWrite) => return Ok(()),
			Some(ReadKind::ReadOnly) if !write => return Ok(()),
			Some(ReadKind::ReadOnly) => "read",
			None => "none",
		};
		Err(Error::MissingAbility {
			name: name.to_string(),
			requested: if write { "write" } else { "read" },
			actual,
		})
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
			snapshot_lock: Default::default(),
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
			.insert(String::new(), ReadKind::ReadOnly);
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
mod find_camera_tests {
	use super::*;
	use crate::bc_protocol::connection::discovery::test_support::{
		CallLog, Outcome, ScriptedDiscoverer, ok_discovery,
	};
	use ConnectionProtocol::{Tcp, TcpUdp, Udp};
	use DiscoveryMethods::{Cellular, Cloud, Local, Map, None as NoUdp, Relay, Remote};

	fn opts(protocol: ConnectionProtocol, discovery: DiscoveryMethods) -> BcCameraOpt {
		BcCameraOpt {
			name: "cam".into(),
			channel_id: 0,
			addrs: vec!["192.0.2.1".parse().unwrap()],
			uid: Some("UID".into()),
			port: None,
			protocol,
			discovery,
			prefer_tcp: false,
			credentials: Credentials::new("admin", Some("pw")),
			cloud_account: None,
			cloud_password: None,
			cloud_mfa_trust_token: None,
			cloud_refresh_token: None,
			debug: false,
		}
	}

	/// One character each for TCP, local, registration, remote, map, relay and TCP at the address
	/// that the search found: `+` succeeds, `-` fails, `.` never answers, and `x`, also for those left
	/// out, would succeed but must not be asked.
	async fn search(
		opts: &BcCameraOpt,
		outcomes: &str,
	) -> (Result<CameraLocation>, Vec<&'static str>) {
		let outcomes = format!("{outcomes:x<7}");
		let mut codes = outcomes.chars();
		let mut next = |error| match codes.next().unwrap() {
			'+' | 'x' => Outcome::Ok,
			'-' => Outcome::Err(error),
			'.' => Outcome::Hang,
			other => panic!("unknown outcome {other}"),
		};
		let log = Arc::new(CallLog::default());
		let disc: Arc<dyn CameraDiscoverer> = Arc::new(ScriptedDiscoverer {
			log: log.clone(),
			on_check_tcp: next(Error::DroppedConnection),
			on_local: next(Error::DiscoveryTimeout),
			on_get_registration: next(Error::RegisterError),
			on_remote: next(Error::NoDev),
			on_map: next(Error::CameraTerminate),
			on_relay: next(Error::RelayTerminate),
			on_tcp_again: next(Error::DroppedConnection),
		});
		let same = disc.clone();
		let factory: RegFactory = Arc::new(move || {
			let disc = same.clone();
			Box::pin(async move { Ok(disc) })
		});
		let found = timeout(
			Duration::from_secs(100),
			BcCamera::find_camera_with_discoverer(opts, disc, factory),
		)
		.await
		.expect("did not hang");
		let asked = log.methods();
		let methods = [
			"check_tcp",
			"local",
			"get_registration",
			"remote",
			"map",
			"relay",
			"tcp_again",
		];
		for (method, code) in methods.iter().zip(outcomes.chars()) {
			assert!(
				code != 'x' || !asked.contains(method),
				"{outcomes}: asked {method}"
			);
		}
		(found, asked)
	}

	#[tokio::test(start_paused = true)]
	async fn find_camera_picks_the_path() {
		let rows = [
			(TcpUdp, Relay, "+xxxxx", Ok(SessionPath::Tcp)),
			(TcpUdp, Relay, "-+....", Ok(SessionPath::Local)),
			(Udp, Relay, "x.++xx", Ok(SessionPath::Remote)),
			(Udp, Relay, "x.+.+x", Ok(SessionPath::Map)),
			(Udp, Relay, "x.+..+", Ok(SessionPath::Relay)),
			// A failure does not end the search.
			(Udp, Remote, "x-++xx", Ok(SessionPath::Remote)),
			(Udp, Map, "x-+-+x", Ok(SessionPath::Map)),
			(Udp, Relay, "x-+--+", Ok(SessionPath::Relay)),
			(Udp, Cellular, "xx+x-+", Ok(SessionPath::Relay)),
			(
				Tcp,
				Relay,
				"-xxxxx",
				Err("camera not found: 192.0.2.1:9000: Dropped connection"),
			),
			(
				Udp,
				Local,
				"x-xxxx",
				Err("camera not found: udp-local: Timed out while waiting for camera reply"),
			),
			(
				TcpUdp,
				Relay,
				"---xxx",
				Err("camera not found: 192.0.2.1:9000: Dropped connection; \
				 udp-local: Timed out while waiting for camera reply; \
				 Reolink's servers: Register refuses to accept us"),
			),
			(
				TcpUdp,
				Relay,
				"--+---",
				Err("camera not found: 192.0.2.1:9000: Dropped connection; \
				 udp-local: Timed out while waiting for camera reply; \
				 udp-remote: Cannot perform lookup with this camera against reolink servers; \
				 udp-map: Camera terminated the connection; \
				 udp-relay: Relay terminated the connection"),
			),
			(
				Udp,
				NoUdp,
				"xxxxxx",
				Err("camera not found: no address and no uid to try"),
			),
		];
		for (protocol, discovery, outcomes, wanted) in rows {
			let (found, _) = search(&opts(protocol, discovery), outcomes).await;
			assert_eq!(
				found.map(|l| l.path()).map_err(|e| e.to_string()),
				wanted.map_err(String::from),
				"{protocol:?} {discovery:?} {outcomes}"
			);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_silent_address_costs_one_second_when_there_is_a_uid() {
		let no_uid = BcCameraOpt {
			uid: None,
			..opts(TcpUdp, Relay)
		};
		for (case, opts, outcomes, secs) in [
			("asleep", opts(TcpUdp, Relay), ".+....", 1),
			("awake", opts(TcpUdp, Relay), "+xxxxx", 0),
			("no uid", no_uid, ".xxxxx", 4),
			("TCP only", opts(Tcp, Relay), ".xxxxx", 4),
		] {
			let start = tokio::time::Instant::now();
			let (found, _) = search(&opts, outcomes).await;
			assert_eq!(found.is_ok(), secs < 4, "{case}");
			assert_eq!(start.elapsed().as_secs(), secs, "{case}");
		}
	}

	/// The camera came back during the search, or has a new address.
	#[tokio::test(start_paused = true)]
	async fn a_mains_camera_gets_time_and_a_second_try_over_tcp() {
		for (outcomes, path, secs) in [
			(".+xxxx+", SessionPath::Tcp, 4),
			("-+xxxx-", SessionPath::Local, 0),
			("-+xxxx.", SessionPath::Local, 4),
		] {
			let opts = BcCameraOpt {
				prefer_tcp: true,
				..opts(TcpUdp, Local)
			};
			let start = tokio::time::Instant::now();
			let (found, _) = search(&opts, outcomes).await;
			assert_eq!(found.unwrap().path(), path, "{outcomes}");
			assert_eq!(start.elapsed().as_secs(), secs, "{outcomes}");
		}
	}

	/// Reolink updates a registration only when someone tries to connect, so the first can fail.
	#[tokio::test(start_paused = true)]
	async fn registration_is_tried_six_times_with_growing_pauses() {
		for (outcomes, secs) in [("x--xxx", 31), ("x-.xxx", 31 + 6 * 8)] {
			let start = tokio::time::Instant::now();
			let (found, asked) = search(&opts(Udp, Relay), outcomes).await;
			assert!(found.is_err(), "{outcomes}");
			let rounds = asked.iter().filter(|m| **m == "get_registration");
			assert_eq!(rounds.count(), 6, "{outcomes}");
			assert_eq!(start.elapsed().as_secs(), secs, "{outcomes}");
		}
	}

	/// Discovery wakes the camera. Without an address and a uid it fails, and needs no network. Every
	/// camera gets the account from the root of the config, and a password does not replace the token.
	#[tokio::test]
	async fn new_wants_the_cloud_token_before_discovery() {
		for (discovery, stops_at_token) in [(Cloud, true), (Local, false)] {
			let opts = BcCameraOpt {
				addrs: vec![],
				uid: None,
				cloud_account: Some("you@example.com".into()),
				..opts(TcpUdp, discovery)
			};
			let err = BcCamera::new(&opts).await.err().expect("no uid");
			assert!(
				match err {
					Error::Cloud(_) => stops_at_token,
					Error::CameraNotFound(_) => !stops_at_token,
					_ => false,
				},
				"{discovery:?}: {err:?}"
			);
		}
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

	/// Behind one router another camera can answer on 9000.
	#[test]
	fn tcp_tries_only_the_given_port() {
		let addr = v4("10.0.0.5");
		assert_eq!(
			pick_tcp_sockets(&[addr], Some(9500)),
			vec![SocketAddr::new(addr, 9500)]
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
			prefer_tcp: false,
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
			prefer_tcp: false,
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
