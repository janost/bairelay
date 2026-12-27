use crate::config::{self, CameraConfig, Power};
use anyhow::Context;
use bairelay_neolink_core::bc::xml::DeviceInfo;
use bairelay_neolink_core::bc_protocol::Error as CoreError;
use bairelay_neolink_core::bc_protocol::{
	BcCamera, BcCameraOpt, ConnectionProtocol, Credentials, DiscoveryMethods, MaxEncryption,
};
use bairelay_neolink_core::cloud::CloudLogin;
use std::net::IpAddr;
use std::time::Duration;
use tokio::time::timeout;

pub const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);
/// Above the ~80 s that discovery needs for its 5 retries with backoff: it only ends a real hang.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(100);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddressHost {
	Ip(IpAddr),
	Name(String),
}

/// From `ip`, `ip:port`, `host`, `host:port`, `[ipv6]`, `[ipv6]:port` or bare IPv6.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedAddress {
	pub host: AddressHost,
	pub port: Option<u16>,
}

fn parse_port(s: &str) -> Result<u16, String> {
	s.parse::<u16>().map_err(|_| format!("invalid port '{s}'"))
}

fn valid_hostname(h: &str) -> bool {
	!h.is_empty()
		&& h.len() <= 253
		&& h.chars()
			.all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_'))
}

pub fn parse_address(raw: &str) -> Result<ParsedAddress, String> {
	let s = raw.trim();
	if s.is_empty() {
		return Err("address is empty".into());
	}
	// The errors below quote `s`, which could be a URL with a password.
	if s.contains('@') {
		return Err("expected only a host and a port, without a login".into());
	}
	if let Some(rest) = s.strip_prefix('[') {
		let (inner, tail) = rest
			.split_once(']')
			.ok_or_else(|| "missing ']' in bracketed address".to_string())?;
		let ip: std::net::Ipv6Addr = inner
			.parse()
			.map_err(|_| format!("invalid IPv6 address '{inner}'"))?;
		let port = match tail {
			"" => None,
			t => Some(parse_port(
				t.strip_prefix(':')
					.ok_or_else(|| format!("unexpected '{t}' after ']'"))?,
			)?),
		};
		return Ok(ParsedAddress {
			host: AddressHost::Ip(IpAddr::V6(ip)),
			port,
		});
	}
	if let Ok(ip) = s.parse::<IpAddr>() {
		return Ok(ParsedAddress {
			host: AddressHost::Ip(ip),
			port: None,
		});
	}
	let (host, port) = match s.split_once(':') {
		None => (s, None),
		Some((h, p)) => {
			if p.contains(':') {
				return Err(format!("invalid address '{s}'"));
			}
			(h, Some(parse_port(p)?))
		}
	};
	if host.is_empty() {
		return Err("host is empty".into());
	}
	if let Ok(ip) = host.parse::<IpAddr>() {
		return Ok(ParsedAddress {
			host: AddressHost::Ip(ip),
			port,
		});
	}
	if !valid_hostname(host) {
		return Err(format!("invalid host '{host}'"));
	}
	// The system resolver reads `192.168.1` as 192.168.0.1.
	let last_label = host.trim_end_matches('.').rsplit('.').next();
	if last_label.is_some_and(|l| l.bytes().all(|b| b.is_ascii_digit())) {
		return Err(format!("'{host}' is not a valid IPv4 address"));
	}
	Ok(ParsedAddress {
		host: AddressHost::Name(host.to_string()),
		port,
	})
}

/// Fails with `AddrResolutionError`, so that a one-shot exits with the connection code.
pub async fn resolve_host(host: &str) -> anyhow::Result<Vec<IpAddr>> {
	let fail = |why: String| {
		anyhow::Error::new(CoreError::AddrResolutionError)
			.context(format!("cannot resolve host '{host}': {why}"))
	};
	let found = tokio::time::timeout(RESOLVE_TIMEOUT, tokio::net::lookup_host((host, 0)))
		.await
		.map_err(|_| fail("timed out".into()))?
		.map_err(|e| fail(e.to_string()))?;
	let mut ips: Vec<IpAddr> = vec![];
	for sa in found {
		if !ips.contains(&sa.ip()) {
			ips.push(sa.ip());
		}
	}
	if ips.is_empty() {
		return Err(fail("no addresses returned".into()));
	}
	Ok(ips)
}

/// A mains camera with an `address` is asked over TCP first, and searched by its UID on the local
/// network only: while it is down, the search could end on the Reolink relay.
pub fn prefers_tcp(cfg: &CameraConfig, power: Power) -> bool {
	power == Power::Mains && cfg.address.is_some()
}

/// Does not resolve hostnames.
pub fn build_bc_opts(cfg: &CameraConfig, power: Power, cloud: Option<&CloudLogin>) -> BcCameraOpt {
	let mut addrs = vec![];
	let mut port = None;

	if let Some(Ok(parsed)) = cfg.address.as_deref().map(parse_address) {
		if let AddressHost::Ip(ip) = parsed.host {
			addrs.push(ip);
		}
		port = parsed.port;
	}

	let lan_only = prefers_tcp(cfg, power);
	let cloud_camera = cfg.discovery == config::DiscoveryMethod::Cloud;
	let discovery = match cfg.discovery {
		_ if lan_only && !cloud_camera => DiscoveryMethods::Local,
		config::DiscoveryMethod::Local => DiscoveryMethods::Local,
		config::DiscoveryMethod::Remote => DiscoveryMethods::Remote,
		config::DiscoveryMethod::Map => DiscoveryMethods::Map,
		config::DiscoveryMethod::Relay => DiscoveryMethods::Relay,
		config::DiscoveryMethod::Cellular => DiscoveryMethods::Cellular,
		config::DiscoveryMethod::Cloud => DiscoveryMethods::Cloud,
	};

	BcCameraOpt {
		channel_id: cfg.channel_id,
		addrs,
		uid: cfg.uid.clone(),
		port,
		// A cloud camera has to keep `Cloud`, which selects its login, so it gets no search at all.
		protocol: if lan_only && cloud_camera {
			ConnectionProtocol::Tcp
		} else {
			ConnectionProtocol::TcpUdp
		},
		discovery,
		prefer_tcp: lan_only,
		credentials: Credentials {
			username: cfg.username.clone(),
			password: cfg.password.clone(),
		},
		cloud: cloud.cloned(),
		debug: cfg.debug.unwrap_or(false),
	}
}

/// Resolves on every attempt, as the address may change. A failure is only warned about when the
/// search by UID follows, else it is returned.
pub async fn build_bc_opts_resolved(
	cfg: &CameraConfig,
	power: Power,
	cloud: Option<&CloudLogin>,
) -> anyhow::Result<BcCameraOpt> {
	let mut opts = build_bc_opts(cfg, power, cloud);
	if let Some(Ok(ParsedAddress {
		host: AddressHost::Name(host),
		..
	})) = cfg.address.as_deref().map(parse_address)
	{
		match resolve_host(&host).await {
			Ok(ips) => opts.addrs = ips,
			Err(e) if cfg.uid.is_some() && !matches!(opts.protocol, ConnectionProtocol::Tcp) => {
				tracing::warn!(camera = %cfg.name, host = %host, "hostname resolution failed, trying UID discovery: {e:#}");
			}
			Err(e) => return Err(e),
		}
	}
	Ok(opts)
}

pub async fn connect(opts: &BcCameraOpt) -> anyhow::Result<BcCamera> {
	timeout(CONNECT_TIMEOUT, BcCamera::new(opts))
		.await
		.context("connect timed out")?
		.context("connect failed")
}

pub async fn login(camera: &BcCamera, cfg: &CameraConfig) -> anyhow::Result<DeviceInfo> {
	let device_info = timeout(LOGIN_TIMEOUT, camera.login_with_maxenc(max_encryption(cfg)))
		.await
		.context("login timed out")?
		.context("login failed")?;
	// Outside the limit: a camera that is slow to answer this has accepted the login already.
	camera.ask_abilities().await.context("login failed")?;
	Ok(device_info)
}

fn max_encryption(cfg: &CameraConfig) -> MaxEncryption {
	match cfg.max_encryption {
		config::MaxEncryption::None => MaxEncryption::None,
		config::MaxEncryption::Aes => MaxEncryption::Aes,
		config::MaxEncryption::BcEncrypt => MaxEncryption::BcEncrypt,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn sample_cfg() -> CameraConfig {
		toml::from_str(
			r#"
			name = "driveway"
			username = "admin"
			password = "s3cret"
			address = "192.168.1.187:9000"
			uid = "9527000TESTCAM00"
			channel_id = 0
			stream = "all"
			discovery = "relay"
			max_encryption = "aes"
			idle_disconnect = true
			enabled = true
			debug = true
			"#,
		)
		.unwrap()
	}

	#[test]
	fn build_bc_opts_pins_every_field() {
		let cloud = CloudLogin {
			account: "owner".into(),
			password: "cloud-pw".into(),
			mfa_trust_token: None,
			refresh_token: None,
		};
		let opts = build_bc_opts(&sample_cfg(), Power::Unknown, Some(&cloud));

		assert_eq!(opts.channel_id, 0);
		assert_eq!(opts.uid.as_deref(), Some("9527000TESTCAM00"));
		assert_eq!(opts.port, Some(9000));
		assert!(matches!(opts.protocol, ConnectionProtocol::TcpUdp));
		assert!(matches!(opts.discovery, DiscoveryMethods::Relay));
		assert_eq!(opts.credentials.username, "admin");
		assert_eq!(opts.credentials.password.as_deref(), Some("s3cret"));
		assert_eq!(opts.cloud.expect("cloud login").account, "owner");
		assert!(opts.debug);
		let unset = CameraConfig {
			debug: None,
			..sample_cfg()
		};
		let quiet = build_bc_opts(&unset, Power::Unknown, None);
		assert!(!quiet.debug, "the wire dumps hold credentials");
		assert!(opts.addrs.iter().any(|a| a.to_string() == "192.168.1.187"));
	}

	#[test]
	fn mains_with_address_is_searched_on_the_lan_only() {
		use config::DiscoveryMethod::{Cloud, Relay};
		let address = sample_cfg().address;
		let (none, lan) = (&None, DiscoveryMethods::Local);
		let (relay, account) = (DiscoveryMethods::Relay, DiscoveryMethods::Cloud);
		for (power, address, discovery, tcp_only, prefer_tcp, wanted) in [
			(Power::Mains, &address, Relay, false, true, lan),
			(Power::Mains, &address, Cloud, true, true, account),
			(Power::Mains, none, Relay, false, false, relay),
			(Power::Battery, &address, Relay, false, false, relay),
			(Power::Unknown, &address, Relay, false, false, relay),
		] {
			let case = format!("{power:?} {address:?} {discovery:?}");
			let cfg = CameraConfig {
				address: address.clone(),
				discovery,
				..sample_cfg()
			};
			let opts = build_bc_opts(&cfg, power, None);
			let tcp = matches!(opts.protocol, ConnectionProtocol::Tcp);
			assert_eq!((tcp, opts.discovery), (tcp_only, wanted), "{case}");
			assert_eq!(opts.prefer_tcp, prefer_tcp, "{case}");
		}
	}

	#[test]
	fn max_encryption_maps_every_variant() {
		for (setting, want) in [
			(config::MaxEncryption::None, MaxEncryption::None),
			(config::MaxEncryption::Aes, MaxEncryption::Aes),
			(config::MaxEncryption::BcEncrypt, MaxEncryption::BcEncrypt),
		] {
			let cfg = CameraConfig {
				max_encryption: setting,
				..sample_cfg()
			};
			let got = max_encryption(&cfg);
			assert_eq!(
				std::mem::discriminant(&got),
				std::mem::discriminant(&want),
				"{setting:?}"
			);
		}
	}

	#[test]
	fn build_bc_opts_maps_each_discovery_variant() {
		use config::DiscoveryMethod;
		for (setting, want) in [
			(DiscoveryMethod::Local, DiscoveryMethods::Local),
			(DiscoveryMethod::Remote, DiscoveryMethods::Remote),
			(DiscoveryMethod::Map, DiscoveryMethods::Map),
			(DiscoveryMethod::Relay, DiscoveryMethods::Relay),
			(DiscoveryMethod::Cellular, DiscoveryMethods::Cellular),
			(DiscoveryMethod::Cloud, DiscoveryMethods::Cloud),
		] {
			let cfg = CameraConfig {
				discovery: setting,
				..sample_cfg()
			};
			let got = build_bc_opts(&cfg, Power::Unknown, None).discovery;
			assert_eq!(got, want, "{setting:?}");
		}
	}

	#[test]
	fn parse_address_table() {
		let ip = |s: &str| AddressHost::Ip(s.parse().unwrap());
		let name = |s: &str| AddressHost::Name(s.to_string());
		let ok = [
			("127.0.0.1", ip("127.0.0.1"), None),
			("127.0.0.1:9000", ip("127.0.0.1"), Some(9000)),
			("cam1", name("cam1"), None),
			(
				"cam1.example.com:9001",
				name("cam1.example.com"),
				Some(9001),
			),
			("7.cam.4k", name("7.cam.4k"), None),
			("cam1.example.com.", name("cam1.example.com."), None),
			("::1", ip("::1"), None),
			("[::1]", ip("::1"), None),
			("[::1]:9000", ip("::1"), Some(9000)),
		];
		for (raw, host, port) in ok {
			assert_eq!(
				parse_address(raw),
				Ok(ParsedAddress { host, port }),
				"{raw}"
			);
		}
		for bad in [
			"",
			" ",
			":9000",
			"cam1:",
			"cam1:abc",
			"cam1:70000",
			"[::1",
			"[::1]x",
			"[zz]:1",
			"a:b:c",
			"bad host",
			"cam1/x",
			"fe80::1%eth0",
			"192.168.1.300",
			"192.168.1.300:9000",
			"192.168.1.187.9000",
			"192.168.1.187.",
			"192.168.1",
			"1234",
			"admin:s3cret@cam1",
			"rtsp://admin:s3cret@cam1",
		] {
			let err = parse_address(bad).expect_err(bad);
			assert!(!err.contains("s3cret"), "{err}");
		}
	}

	#[tokio::test]
	async fn build_bc_opts_resolved_fills_addrs_for_hostname() {
		let mut cfg = sample_cfg();
		cfg.address = Some("localhost:9000".into());
		let opts = build_bc_opts_resolved(&cfg, Power::Unknown, None)
			.await
			.unwrap();
		assert!(opts.addrs.iter().any(|ip| ip.is_loopback()));
		assert_eq!(opts.port, Some(9000));
	}

	#[tokio::test(start_paused = true)]
	async fn a_login_without_an_answer_ends_after_30_s() {
		use bairelay_neolink_core::bc::model::MSG_ID_LOGIN;
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;

		let mock = MockConnection::new().expect_msg(MSG_ID_LOGIN).reply_none();
		let camera = BcCamera::from_mock_connection(mock.build().await).await;
		let start = tokio::time::Instant::now();
		let login = timeout(Duration::from_secs(100), login(&camera, &sample_cfg())).await;
		let err = login.expect("no limit").expect_err("no answer");
		assert_eq!(start.elapsed(), LOGIN_TIMEOUT, "{err:#}");
		let mut policy = crate::camera::ReconnectPolicy::new();
		let pause = policy.after_connect_error(&err, true);
		assert_eq!(pause.as_secs(), 2, "not the pause of a refused login");
	}

	#[tokio::test(start_paused = true)]
	async fn a_slow_question_for_the_abilities_does_not_undo_the_login() {
		use bairelay_neolink_core::bc::model::{MSG_ID_ABILITY_INFO, MSG_ID_LOGIN};
		use bairelay_neolink_core::bc::xml::{BcXml, Encryption};
		use bairelay_neolink_core::bc_protocol::connection::mock::{
			MockConnection, reply_200_xml, reply_err_code,
		};

		let (accept, accepted) = tokio::sync::oneshot::channel();
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| {
				let encryption = Some(Encryption::default());
				let xml = BcXml {
					encryption,
					..Default::default()
				};
				reply_200_xml(req, xml)
			})
			.expect_msg(MSG_ID_LOGIN)
			.reply_with_many(|req| {
				let device_info = Some(DeviceInfo::default());
				let xml = BcXml {
					device_info,
					..Default::default()
				};
				let _ = accept.send(reply_200_xml(req, xml));
				vec![]
			});
		for _ in 0..6 {
			let asked = mock.expect_msg(MSG_ID_ABILITY_INFO);
			mock = asked.reply_with(|req| reply_err_code(req, 400));
		}
		let mock = mock.expect_msg(MSG_ID_ABILITY_INFO).reply_none();
		let mock = mock.build().await;
		let injector = mock.injector();
		let camera = BcCamera::from_mock_connection(mock).await;
		let start = tokio::time::Instant::now();
		let answer = async {
			let accepted = accepted.await.unwrap();
			tokio::time::sleep(LOGIN_TIMEOUT - Duration::from_secs(1)).await;
			injector.push(accepted).await;
		};
		let cfg = sample_cfg();
		let (login, ()) = tokio::join!(login(&camera, &cfg), answer);
		login.expect("the camera has accepted it");
		// 29 s for the login, 12 s of refusals and 10 s of silence.
		assert_eq!(start.elapsed().as_secs(), 51);
	}

	async fn capture_warns<T>(fut: impl std::future::Future<Output = T>) -> (T, String) {
		let captured = crate::test_logs::capture_at(tracing::Level::WARN);
		let out = fut.await;
		(out, captured.text())
	}

	#[tokio::test]
	async fn build_bc_opts_resolved_fails_unresolvable_host_without_uid_search() {
		let mut no_uid = sample_cfg();
		no_uid.uid = None;
		let mut cloud = sample_cfg();
		cloud.discovery = config::DiscoveryMethod::Cloud;
		for (mut cfg, power) in [(no_uid, Power::Unknown), (cloud, Power::Mains)] {
			cfg.address = Some("nonexistent.invalid".into());
			let (res, logs) = capture_warns(build_bc_opts_resolved(&cfg, power, None)).await;
			let err = res.err().expect("no address");
			assert!(
				format!("{err:#}").contains("nonexistent.invalid"),
				"{err:#}"
			);
			assert_eq!(crate::oneshot::classify::classify(&err), 4);
			assert!(logs.is_empty(), "no search follows, got: {logs}");
		}
	}

	#[tokio::test]
	async fn build_bc_opts_resolved_falls_back_to_uid_on_unresolvable_host() {
		let mut cfg = sample_cfg();
		cfg.uid = Some("UIDCAM1".into());
		cfg.address = Some("nonexistent.invalid:9000".into());
		let (res, logs) = capture_warns(build_bc_opts_resolved(&cfg, Power::Unknown, None)).await;
		let opts = res.unwrap();
		assert!(opts.addrs.is_empty());
		assert_eq!(opts.uid.as_deref(), Some("UIDCAM1"));
		assert_eq!(logs.matches("WARN").count(), 1, "{logs}");
		assert!(logs.contains("trying UID discovery"), "{logs}");
	}
}
