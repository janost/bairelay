//! UDP loop on port 58200 (default): registrations, heartbeats and wake requests.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bairelay_neolink_core::bcudp::xml::{
	D2rHb, D2rR, HbTimer, IpPort, R2cCr, R2cT, R2dC, R2dDcr, R2dHbr, R2dRr, UdpXml,
};
use bairelay_neolink_core::redact::UidTail;
use tokio::net::UdpSocket;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::WakeServerError;
use crate::config::RuntimeConfig;
use crate::packet::{decode_discovery, encode_discovery, random_sid, send_reply};
use crate::registry::{CameraRegistry, SessionAnchors, Upsert};

const WAKE_BURST_COUNT: usize = 10;
const WAKE_BURST_INTERVAL: Duration = Duration::from_millis(100);
/// A `C2R_C` that comes this soon after a burst began joins that burst.
const WAKE_BURST_WINDOW: Duration = WAKE_BURST_INTERVAL.saturating_mul(WAKE_BURST_COUNT as u32);

/// The last wake burst per camera. `C2R_C` is unauthenticated: without this, every packet would
/// set off its own burst.
#[derive(Default)]
struct Bursts(HashMap<SocketAddr, (std::time::Instant, u32)>);

impl Bursts {
	/// The burst's sid, and whether the caller has to start it.
	fn join_or_start(&mut self, cam: SocketAddr, now: std::time::Instant) -> (u32, bool) {
		let live = |started: std::time::Instant| {
			now.saturating_duration_since(started) < WAKE_BURST_WINDOW
		};
		if let Some(&(started, sid)) = self.0.get(&cam)
			&& live(started)
		{
			return (sid, false);
		}
		self.0.retain(|_, (started, _)| live(*started));
		let sid = random_sid();
		self.0.insert(cam, (now, sid));
		(sid, true)
	}
}

/// By configured UID: the last heartbeat, and whether a refusal is in the log since then.
#[derive(Default)]
struct Heard(HashMap<String, (Option<std::time::Instant>, bool)>);

impl Heard {
	/// A client asks twice a second until its time is up: only the first refusal is logged.
	fn log_refusal(&mut self, uid: &str, src: SocketAddr, now: std::time::Instant) {
		let (last, logged) = self.0.entry(uid.to_string()).or_default();
		if std::mem::replace(logged, true) {
			return;
		}
		let reason = match last {
			Some(at) => format!("last heartbeat {} s ago", (now - *at).as_secs()),
			None => "no heartbeat since the start".to_string(),
		};
		info!(%src, uid = %UidTail(uid), reason, "wake-server cannot wake camera");
	}
}

pub(crate) async fn run(
	sock: Arc<UdpSocket>,
	registry: Arc<CameraRegistry>,
	anchors: Arc<SessionAnchors>,
	cfg: RuntimeConfig,
	cancel: CancellationToken,
) -> Result<(), WakeServerError> {
	let local = sock.local_addr().ok();
	info!(?local, "wake-server register listening");
	let mut bursts = Bursts::default();
	let mut heard = Heard::default();
	let mut buf = vec![0u8; 4096];
	loop {
		tokio::select! {
			_ = cancel.cancelled() => {
				info!("wake-server register cancelled");
				return Ok(());
			}
			res = sock.recv_from(&mut buf) => {
				let (n, src) = match res {
					Ok(p) => p,
					Err(e) => { warn!(error = %e, "register recv_from"); continue; }
				};
				handle(
					&sock, &registry, &anchors, &mut bursts, &mut heard, &cfg, src, &buf[..n], &cancel,
				)
				.await;
			}
		}
	}
}

#[allow(clippy::too_many_arguments)]
async fn handle(
	sock: &Arc<UdpSocket>,
	registry: &Arc<CameraRegistry>,
	anchors: &Arc<SessionAnchors>,
	bursts: &mut Bursts,
	heard: &mut Heard,
	cfg: &RuntimeConfig,
	src: SocketAddr,
	raw: &[u8],
	cancel: &CancellationToken,
) {
	let (tid, payload) = match decode_discovery(raw) {
		Ok(v) => v,
		Err(e) => {
			debug!(%src, error = %e, "register: bad packet");
			return;
		}
	};
	match payload {
		UdpXml::D2rHb(hb) => handle_heartbeat(sock, registry, heard, cfg, src, tid, hb).await,
		UdpXml::C2rC(c) => {
			handle_connect(sock, registry, bursts, heard, cfg, src, tid, c, cancel).await
		}
		UdpXml::D2rR(r) => handle_register(sock, anchors, cfg, src, tid, r).await,
		UdpXml::D2rDisc(disc) => {
			debug!(%src, sid = disc.sid, "D2R_DISC");
			let reply = UdpXml::R2dDcr(R2dDcr {
				sid: disc.sid,
				rsp: 0,
			});
			send_reply(sock, src, tid, reply, "R2D_DC_R", false).await;
		}
		UdpXml::D2rCr(cr) => {
			debug!(%src, sid = cr.sid, rsp = cr.rsp, "D2R_C_R (camera awake)");
		}
		UdpXml::C2rCfm(cfm) => {
			debug!(%src, sid = cfm.sid, conn = ?cfm.conn, "C2R_CFM");
		}
		other => debug!(%src, ?other, "register: unhandled payload"),
	}
}

/// The camera sends `D2R_HB` only after it got back the `ac` from our `M2D_Q_R`. Reolink's cloud
/// answers with `<rsp>-4</rsp>`, so we do too.
async fn handle_register(
	sock: &UdpSocket,
	anchors: &Arc<SessionAnchors>,
	cfg: &RuntimeConfig,
	src: SocketAddr,
	tid: u32,
	r: D2rR,
) {
	let now = tokio::time::Instant::now().into_std();
	let anchor = cfg
		.configured_uid(&r.uid)
		.and_then(|uid| anchors.lookup(uid, now, cfg.stale_after()));
	let ac = match anchor {
		Some(a) if a.token == r.token => a.ac,
		Some(a) => {
			// A replay or a guess. No reply: it would give away the stored `ac`.
			debug!(
				%src, uid = ?r.uid,
				expected_token = a.token, got_token = r.token,
				"D2R_R token mismatch; dropping packet"
			);
			return;
		}
		None => {
			// Only a peer that went through `M2D_Q_R` gets an `ac`.
			debug!(%src, uid = ?r.uid, "D2R_R for unseen UID; dropping packet");
			return;
		}
	};
	debug!(%src, uid = ?r.uid, ac, "D2R_R");
	let reply = UdpXml::R2dRr(R2dRr { rsp: -4, ac });
	send_reply(sock, src, tid, reply, "R2D_R_R", true).await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_connect(
	sock: &Arc<UdpSocket>,
	registry: &CameraRegistry,
	bursts: &mut Bursts,
	heard: &mut Heard,
	cfg: &RuntimeConfig,
	src: SocketAddr,
	tid: u32,
	c: bairelay_neolink_core::bcudp::xml::C2rC,
	cancel: &CancellationToken,
) {
	debug!(%src, uid = ?c.uid, cid = c.cid, "C2R_C");
	// Tokio's clock, so that tests can pause and advance it.
	let now = tokio::time::Instant::now().into_std();
	let cam = cfg
		.configured_uid(&c.uid)
		.and_then(|uid| registry.lookup_fresh(uid, now, cfg.stale_after()));
	match cam {
		None => {
			debug!(%src, uid = ?c.uid, "C2R_C for unknown or stale UID");
			if let Some(uid) = cfg.configured_uid(&c.uid) {
				heard.log_refusal(uid, src, now);
			}
			let reply = UdpXml::R2cCr(R2cCr {
				dev: None,
				dmap: None,
				relay: None,
				nat: "NULL".into(),
				sid: None,
				rsp: -1,
				ac: 0,
			});
			send_reply(sock, src, tid, reply, "R2C_C_R", false).await;
		}
		Some(entry) => {
			let cam_addr = entry.addr;
			// A burst in flight keeps its sid and client address. This client still gets the
			// replies, so it can reach the camera once it is awake.
			let (sid, start_burst) = bursts.join_or_start(cam_addr, now);
			if !start_burst {
				debug!(%src, %cam_addr, sid, "C2R_C joins the wake burst in flight");
			}
			// The IP is the UDP source, not `c.cli`: a client could aim the camera at any host.
			// The port stays: a client may listen on another one.
			let cli_src_ip = src.ip().to_canonical().to_string();
			if c.cli.ip != cli_src_ip {
				debug!(
					%src, claimed_cli_ip = ?c.cli.ip, actual_src_ip = %cli_src_ip,
					"C2R_C cli.ip mismatch with UDP source; substituting actual source IP",
				);
			}
			let cli = IpPort {
				ip: cli_src_ip.clone(),
				port: c.cli.port,
			};
			let cmap = IpPort {
				ip: cli_src_ip,
				port: src.port(),
			};
			// Each side gets the local address that routes to it.
			let relay_ip_for_camera = crate::route::advertise_ip(cfg.bind, cam_addr).to_string();
			let relay_ip_for_client = crate::route::advertise_ip(cfg.bind, src).to_string();
			let relay = IpPort {
				ip: relay_ip_for_camera,
				port: cfg.register_port,
			};
			if start_burst {
				info!(%src, uid = %UidTail(&c.uid), %cam_addr, "wake-server wakes camera");
				let wake = UdpXml::R2dC(R2dC {
					cli,
					cmap,
					relay,
					sid,
					cid: c.cid,
				});
				// Before the replies, so that the camera is likely awake when the client tries it.
				match encode_discovery(tid, wake) {
					Ok(wake) => {
						tokio::spawn(wake_burst(Arc::clone(sock), cam_addr, wake, cancel.clone()));
					}
					Err(e) => warn!(%cam_addr, error = %e, "encode R2D_C"),
				}
			}

			let cam_ip = entry.addr.ip().to_canonical().to_string();
			let cam_port = entry.addr.port();
			let reply = UdpXml::R2cCr(R2cCr {
				dev: Some(IpPort {
					ip: cam_ip.clone(),
					port: cam_port,
				}),
				dmap: Some(IpPort {
					ip: cam_ip.clone(),
					port: cam_port,
				}),
				relay: Some(IpPort {
					ip: relay_ip_for_client,
					port: cfg.register_port,
				}),
				nat: "NULL".into(),
				sid: Some(sid),
				rsp: 0,
				ac: 0,
			});
			send_reply(sock, src, tid, reply, "R2C_C_R", true).await;

			let r2t = UdpXml::R2cT(R2cT {
				dev: Some(IpPort {
					ip: cam_ip.clone(),
					port: cam_port,
				}),
				dmap: Some(IpPort {
					ip: cam_ip,
					port: cam_port,
				}),
				sid,
				cid: c.cid,
			});
			send_reply(sock, src, tid, r2t, "R2C_T", true).await;
		}
	}
}

async fn wake_burst(
	sock: Arc<UdpSocket>,
	cam_addr: SocketAddr,
	wake: Vec<u8>,
	cancel: CancellationToken,
) {
	for i in 0..WAKE_BURST_COUNT {
		if let Err(e) = sock.send_to(&wake, cam_addr).await {
			warn!(%cam_addr, i, error = %e, "wake burst send failed; aborting");
			return;
		}
		debug!(%cam_addr, i, "R2D_C ->");
		if i + 1 < WAKE_BURST_COUNT {
			tokio::select! {
				_ = sleep(WAKE_BURST_INTERVAL) => {}
				_ = cancel.cancelled() => {
					debug!(%cam_addr, "wake burst cancelled mid-flight");
					return;
				}
			}
		}
	}
}

async fn handle_heartbeat(
	sock: &UdpSocket,
	registry: &CameraRegistry,
	heard: &mut Heard,
	cfg: &RuntimeConfig,
	src: SocketAddr,
	tid: u32,
	hb: D2rHb,
) {
	debug!(%src, uid = ?hb.uid, token = hb.token, "D2R_HB");
	let Some(uid) = cfg.configured_uid(&hb.uid) else {
		debug!(%src, uid = ?hb.uid, "D2R_HB for unconfigured UID; dropping packet");
		return;
	};
	// Reply to the UDP source, not to the `<dev>` of the message: that is the camera's address behind
	// its NAT.
	let now = tokio::time::Instant::now().into_std();
	heard.0.insert(uid.to_string(), (Some(now), false));
	// Before the upsert, so that a camera that was away comes back as new and not as moved.
	// Info and warn lines end up in bug reports, so they show only the UID tail.
	for evicted in registry.purge_stale(now, cfg.stale_after()) {
		info!(uid = %UidTail(&evicted), "wake-server deregistered stale camera");
		debug!(uid = %evicted, "wake-server deregistered stale camera (full UID)");
	}
	match registry.upsert(uid, src, now) {
		Upsert::New => {
			info!(%src, uid = %UidTail(uid), "wake-server registered camera");
			debug!(%src, uid, "wake-server registered camera (full UID)");
		}
		Upsert::Moved { from } => warn!(
			%from, to = %src, uid = %UidTail(uid),
			"wake-server: a registered camera now sends from another address; \
			 it got a new one, or another host uses its UID. Further changes are not logged",
		),
		Upsert::Refreshed => {}
	}
	if hb.needrsp == Some(1) {
		let now_secs = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.map(|d| d.as_secs())
			.unwrap_or(0);
		let reply = UdpXml::R2dHbr(R2dHbr {
			rsp: 0,
			time_t: now_secs,
			timer: HbTimer {
				hb: cfg.heartbeat_ms,
			},
		});
		send_reply(sock, src, tid, reply, "R2D_HB_R", true).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bcudp::xml::{C2rC, D2rDisc};
	use std::io::Read;

	#[tokio::test]
	async fn a_reply_that_cannot_go_out_is_a_warning_only_for_a_known_uid() {
		const CAM: &str = "9527000TESTCAM01";
		let sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
		let cfg = RuntimeConfig {
			bind: "127.0.0.1".parse().unwrap(),
			middleman_port: 0,
			register_port: 0,
			heartbeat_ms: 20000,
			stale_after_ms: 80000,
			allowed_uids: vec![CAM.into()],
		};
		let (mut logged, log) = std::io::pipe().unwrap();
		let guard = tracing::subscriber::set_default(
			tracing_subscriber::fmt()
				.with_ansi(false)
				.without_time()
				.with_max_level(tracing::Level::DEBUG)
				.with_writer(Arc::new(log))
				.finish(),
		);
		for packet in [
			UdpXml::D2rDisc(D2rDisc { sid: 1 }),
			UdpXml::C2rC(C2rC {
				uid: "9527000NOTMINE01".into(),
				cli: IpPort::default(),
				relay: IpPort::default(),
				cid: 1,
				debug: false,
				family: 4,
				os: "MAC".into(),
				revision: None,
			}),
			UdpXml::D2rHb(D2rHb {
				uid: CAM.into(),
				needrsp: Some(1),
				token: 1,
			}),
		] {
			handle(
				&sock,
				&Arc::default(),
				&Arc::default(),
				&mut Bursts::default(),
				&mut Heard::default(),
				&cfg,
				// No packet can go to port 0.
				"127.0.0.1:0".parse().unwrap(),
				&encode_discovery(1, packet).unwrap(),
				&CancellationToken::new(),
			)
			.await;
		}
		drop(guard);
		let mut log = String::new();
		logged.read_to_string(&mut log).unwrap();
		let failed: Vec<_> = log
			.lines()
			.filter_map(|line| {
				let (level, message) = line
					.trim()
					.split_once(" bairelay_wake_server::packet: send ")?;
				Some((level, message.split(' ').next()?))
			})
			.collect();
		assert_eq!(
			failed,
			[
				("DEBUG", "R2D_DC_R"),
				("DEBUG", "R2C_C_R"),
				("WARN", "R2D_HB_R")
			],
			"{log}"
		);
	}
}
