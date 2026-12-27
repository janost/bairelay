//! Finds the address of a camera from its UID.
use super::{DiscoveryResult, is_port_unreachable, local_ip_towards, send};
use crate::bc::model::*;
use crate::bc_protocol::{Md5Trunc, first_found, md5_string, tcp_source};
use crate::bcudp::codex::BcUdpCodex;
use crate::bcudp::model::*;
use crate::bcudp::xml::*;
use crate::{Credentials, Error, Result};
use futures::{
	future::FutureExt,
	sink::SinkExt,
	stream::{FuturesUnordered, StreamExt},
};
use log::*;
use rand::seq::SliceRandom;
use std::collections::{BTreeMap, HashSet, btree_map::Entry};
use std::convert::TryInto;
use std::net::{Ipv4Addr, SocketAddr};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::time::MissedTickBehavior;
use tokio::{
	net::{UdpSocket, lookup_host},
	sync::{
		RwLock,
		mpsc::{Receiver, Sender, channel},
	},
	task::JoinSet,
	time::{Duration, Instant, interval, sleep, timeout, timeout_at},
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::udp::UdpFramed;
use tracing::Instrument;

#[derive(Debug, Clone)]
pub(crate) struct RegisterResult {
	reg: SocketAddr,
	dev: Option<SocketAddr>,
	dmap: Option<SocketAddr>,
	relay: Option<SocketAddr>,
	client_id: i32,
	sid: u32,
}

#[derive(Debug, Clone)]
struct ConnectResult {
	addr: SocketAddr,
	client_id: i32,
	camera_id: i32,
	sid: u32,
	tid: u32,
	/// sigV3 login nonce from the `D2C_C_R` handshake (account cameras only).
	nc: Option<i64>,
	/// sigV3 ECDHE offer (`pl` line) from the handshake (account cameras only).
	pl: Option<String>,
}

impl ConnectResult {
	fn into_result(self, socket: Arc<UdpSocket>) -> DiscoveryResult {
		DiscoveryResult {
			socket,
			addr: self.addr,
			client_id: self.client_id,
			camera_id: self.camera_id,
			tid: self.tid,
			nc: self.nc,
			pl: self.pl,
		}
	}
}

#[derive(Debug, Clone)]
struct UidLookupResults {
	reg: SocketAddr,
	relay: SocketAddr,
}

const MTU: u32 = 1350;
const P2P_RELAY_HOSTNAMES: [&str; 12] = [
	"p2p.reolink.com",
	"p2p1.reolink.com",
	"p2p2.reolink.com",
	"p2p3.reolink.com",
	"p2p4.reolink.com",
	"p2p5.reolink.com",
	"p2p6.reolink.com",
	"p2p7.reolink.com",
	"p2p8.reolink.com",
	"p2p9.reolink.com",
	"p2p10.reolink.com",
	"p2p11.reolink.com",
	// p2p12 to p2p16 exist, but resolve to 127.0.0.1.
];
/// A search binds one of these UDP ports, and the session that it finds keeps it.
pub const SEARCH_PORTS: RangeInclusive<u16> = 53500..=53999;
const MAXIMUM_WAIT: Duration = Duration::from_secs(15);
pub(crate) const TCP_WAIT: Duration = Duration::from_secs(4);
const RESEND_WAIT: Duration = Duration::from_millis(500);

/// A live relay answers in well under a second. Without this limit a dead one holds the round for
/// its 15 s socket timeout.
const REGISTRATION_ROUND_TIMEOUT: Duration = Duration::from_secs(8);

type Subscriber = Arc<RwLock<BTreeMap<u32, Sender<Result<(UdpDiscovery, SocketAddr)>>>>>;
type Handlers = Arc<RwLock<Vec<Sender<Result<(UdpDiscovery, SocketAddr)>>>>>;
type ArcFramedSocket = UdpFramed<BcUdpCodex, Arc<UdpSocket>>;
pub(crate) struct Discoverer {
	/// Held while a camera that dialled us is accepted: it dials in two ways at once.
	accepting: tokio::sync::Mutex<()>,
	socket: Arc<UdpSocket>,
	/// The reader of the socket and the heartbeats to the cameras that answered
	tasks: Mutex<JoinSet<()>>,
	subsribers: Subscriber,
	handlers: Handlers,
	local_addr: SocketAddr,
	/// Account ("cloud") camera: connect with `lver=3`, so that the camera issues the sigV3 nonce.
	sigv3: bool,
}

fn valid_ip(ip: &str) -> bool {
	!ip.is_empty() && matches!(ip.parse::<Ipv4Addr>(), Ok(addr) if addr.octets()[3] != 0)
}

fn valid_port(port: u16) -> bool {
	port != 0
}

fn valid_addr(ip_port: &IpPort) -> bool {
	valid_ip(&ip_port.ip) && valid_port(ip_port.port)
}

impl Discoverer {
	async fn new(sigv3: bool) -> Result<Discoverer> {
		let socket = Arc::new(connect().await?);
		let local_addr = socket.local_addr()?;
		let inner: ArcFramedSocket = UdpFramed::new(socket.clone(), BcUdpCodex::new());

		// Sends bypass the framed socket: with a single writer, one stalled `send_to` (macOS holds
		// back broadcasts of background processes) would block all the others.
		let (_writer, mut reader) = inner.split();
		let mut tasks = JoinSet::new();
		let subsribers: Subscriber = Default::default();
		let handlers: Handlers = Default::default();

		let thread_subscriber = subsribers.clone();
		let thread_handlers = handlers.clone();
		let receive = async move {
			loop {
				tokio::task::yield_now().await;
				match reader.next().await {
					Some(Ok((BcUdp::Discovery(bcudp), addr))) => {
						log::trace!("Got discovery {:?} for {}", bcudp, addr);
						let tid = bcudp.tid;
						let mut needs_removal = false;
						// Never await here: a peer that floods one tid would block every other discovery flow.
						// Discovery retries, so a dropped datagram does no harm.
						if let (Some(sender), true) =
							(thread_subscriber.read().await.get(&tid), tid > 0)
						{
							match sender.try_send(Ok((bcudp, addr))) {
								Ok(()) => {}
								Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
									log::debug!(
										"Discoverer subscriber tid={tid} channel full; dropping"
									);
								}
								Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
									needs_removal = true;
								}
							}
						} else {
							// Send without the lock, or a slow handler would stall every subscribe.
							let snapshot: Vec<_> = thread_handlers.read().await.clone();
							for sender in snapshot {
								if let Err(e) = sender.try_send(Ok((bcudp.clone(), addr))) {
									log::debug!("Discoverer broadcast handler send failed: {e:?}");
								}
							}
						}
						if needs_removal {
							thread_subscriber.write().await.remove(&tid);
						}
					}
					Some(Ok(bcudp)) => {
						log::debug!("Got non Discovery during discovery: {:?}", bcudp);
					}
					Some(Err(e)) if is_port_unreachable(&e) => {
						log::debug!("Discovery reached a closed port: {e}");
					}
					Some(Err(e)) => {
						log::error!("Error on discovery socket: {:?}", e);
						let mut locked_sub = thread_subscriber.write().await;
						for sub in locked_sub.values() {
							let _ = sub.send(Err(e.clone())).await;
						}
						locked_sub.clear();
						for handler in thread_handlers.write().await.drain(..) {
							let _ = handler.send(Err(e.clone())).await;
						}
						break;
					}
					None => break,
				}
			}
		};
		tasks.spawn(receive.in_current_span());

		Ok(Discoverer {
			accepting: Default::default(),
			socket,
			tasks: Mutex::new(tasks),
			subsribers,
			handlers,
			local_addr,
			sigv3,
		})
	}

	async fn subscribe(&self, tid: u32) -> Result<Receiver<Result<(UdpDiscovery, SocketAddr)>>> {
		if tid > 0 {
			let mut subs = self.subsribers.write().await;
			match subs.entry(tid) {
				Entry::Vacant(vacant) => {
					let (tx, rx) = channel(10);
					vacant.insert(tx);
					Ok(rx)
				}
				Entry::Occupied(mut occ) => {
					if occ.get().is_closed() {
						let (tx, rx) = channel(10);
						occ.insert(tx);
						Ok(rx)
					} else {
						Err(Error::SimultaneousSubscription {
							msg_num: Some(tid as u16),
						})
					}
				}
			}
		} else {
			let mut handlers = self.handlers.write().await;
			let (tx, rx) = channel(10);
			handlers.push(tx);
			Ok(rx)
		}
	}

	/// Wait for a message that we did not ask for, so its tid is unknown: tid 0 gets them all.
	async fn handle_incoming<T, F>(&self, map: F) -> Result<T>
	where
		F: Fn(UdpDiscovery, SocketAddr) -> Option<T>,
	{
		let mut reply = ReceiverStream::new(self.subscribe(0).await?);
		tokio::select! {
			v = async {
				loop {
					let (reply, addr) = reply.next().await.ok_or(Error::ConnectionUnavailable)??;
					if let Some(result) = map(reply, addr) {
						return Ok(result);
					}
				}
			} => v,
			_ = tokio::time::sleep(MAXIMUM_WAIT) => Err::<T, Error>(Error::DiscoveryTimeout),
		}
	}

	fn local_addr(&self) -> &SocketAddr {
		&self.local_addr
	}

	async fn retry_send<F, T>(&self, mut disc: UdpDiscovery, dest: SocketAddr, map: F) -> Result<T>
	where
		F: Fn(UdpDiscovery, SocketAddr) -> Option<T>,
	{
		let target_tid = if disc.tid == 0 {
			let target_tid = generate_tid();
			disc.tid = target_tid;
			target_tid
		} else {
			disc.tid
		};

		let mut reply = ReceiverStream::new(self.subscribe(target_tid).await?);
		let msg = BcUdp::Discovery(disc);

		let mut inter = interval(RESEND_WAIT);
		inter.set_missed_tick_behavior(MissedTickBehavior::Skip);

		let result = tokio::select! {
			v = async {
				let mut refused = false;
				while let Some(msg) = reply.next().await {
					let (reply, addr) = msg?;
					if let UdpXml::D2cCr(D2cCr { rsp, .. }) | UdpXml::D2cCfm(D2cCfm { rsp, .. }) =
						reply.payload
						&& rsp < 0
					{
						// Go on: a session of the camera can end before the next resend.
						if !std::mem::replace(&mut refused, true) {
							info!("The camera at {addr} refused the connection with code {rsp}");
						}
					} else if let Some(result) = map(reply, addr) {
						return Ok(result);
					}
				}
				Err(Error::DiscoveryIgnored)
			} => {v},
			v = async {
				loop {
					inter.tick().await;
					if let Err(e) = send(&self.socket, &msg, dest).await {
						return e;
					}
				}
			} => {Err::<T, Error>(v)},
			_ = {
				tokio::time::sleep(MAXIMUM_WAIT)
			} => {
				Err::<T, Error>(Error::DiscoveryTimeout)
			}
		};

		result
	}

	/// For a message without a reply: it goes out now, and four times more while the session runs.
	async fn send_and_forget(&self, mut disc: UdpDiscovery, dest: SocketAddr) {
		if disc.tid == 0 {
			let target_tid = generate_tid();
			disc.tid = target_tid;
		}
		let msg = BcUdp::Discovery(disc);
		let socket = self.socket.clone();
		let send_once = async move || {
			if let Err(e) = send(&socket, &msg, dest).await {
				debug!("Could not send to {dest}: {e}");
			}
		};
		send_once().await;
		let resend = async move {
			for _ in 0..4 {
				sleep(RESEND_WAIT).await;
				send_once().await;
			}
		};
		tokio::spawn(resend.in_current_span());
	}

	async fn client_initiated_direct(
		&self,
		uid: &str,
		client_id: i32,
		addr: SocketAddr,
	) -> Result<ConnectResult> {
		let tid = generate_tid();

		let port = self.local_addr().port();
		let msg = UdpDiscovery {
			tid,
			payload: UdpXml::C2dC(C2dC {
				uid: uid.to_string(),
				cli: ClientList { port: port as u32 },
				cid: client_id,
				mtu: MTU,
				debug: false,
				os: "MAC".to_string(),
				// 0 is not written to the wire.
				lver: if self.sigv3 { 3 } else { 0 },
			}),
		};

		log::debug!(
			"Trying a direct connect to: {:?} with tid: {}",
			addr,
			msg.tid
		);

		let (camera_address, camera_id, nc, pl) = self
			.retry_send(msg, addr, |bc, addr| match bc {
				UdpDiscovery {
					tid: _,
					payload:
						UdpXml::D2cCr(D2cCr {
							did,
							cid,
							ref pl,
							nc,
							..
						}),
				} if cid == client_id => {
					log::debug!("D2cCr handshake: nc={:?} pl={:?}", nc, pl);
					Some((addr, did, nc, pl.clone()))
				}
				n => {
					log::debug!("Got unexpected reply: {:?}", n);
					None
				}
			})
			.await?;

		log::debug!(
			"Direct connect success at {:?} client: {}, device: {}",
			addr,
			client_id,
			camera_id
		);

		let result = ConnectResult {
			tid,
			addr: camera_address,
			client_id,
			camera_id,
			sid: 0,
			nc,
			pl,
		};

		// A mains camera is tried over TCP before the session starts, which takes up to 8 s.
		let heartbeat = BcUdp::Discovery(UdpDiscovery {
			tid,
			payload: UdpXml::C2dHb(C2dHb {
				cid: client_id,
				did: camera_id,
			}),
		});
		let socket = self.socket.clone();
		let beats = async move {
			let mut beat = interval(Duration::from_secs(1));
			loop {
				beat.tick().await;
				let _ = send(&socket, &heartbeat, camera_address).await;
			}
		};
		self.tasks.lock().unwrap().spawn(beats);

		log::debug!("Returning direct connect: {:?}", result);
		Ok(result)
	}

	/// Ask one relay for the register and relay servers of a UID.
	async fn uid_lookup(&self, uid: &str, addr: SocketAddr) -> Result<UidLookupResults> {
		let msg = UdpDiscovery {
			tid: 0,
			payload: UdpXml::C2mQ(C2mQ {
				uid: uid.to_string(),
				os: "MAC".to_string(),
			}),
		};
		trace!("Sending look up {:?}", msg);
		let (reg, relay, _) = self
			.retry_send(msg, addr, |bc, addr| match bc {
				UdpDiscovery {
					tid: _,
					payload:
						UdpXml::M2cQr(M2cQr {
							reg: Some(reg),
							relay: Some(relay),
							..
						}),
				} if valid_addr(&reg) && valid_addr(&relay) => Some((reg, relay, addr)),
				_ => None,
			})
			.await?;
		trace!("Look up complete");
		Ok(UidLookupResults {
			reg: SocketAddr::new(reg.ip.parse()?, reg.port),
			relay: SocketAddr::new(relay.ip.parse()?, relay.port),
		})
	}

	/// Register our local address, so that the camera can contact us. The server refuses a camera
	/// that it has not heard from yet, so a refusal counts only when the time is up.
	async fn register_address(
		&self,
		uid: &str,
		client_id: i32,
		lookup: &UidLookupResults,
		deadline: Instant,
	) -> Result<RegisterResult> {
		let tid = generate_tid();
		let local_ip = local_ip_towards(lookup.reg)?;
		let local_addr = SocketAddr::new(local_ip, self.local_addr().port());
		log::debug!("Registering {:?} to reolink", local_addr);
		let local_ip = local_addr.ip();
		let local_port = local_addr.port();
		let local_family = if local_addr.ip().is_ipv4() { 4 } else { 6 };

		let msg = UdpDiscovery {
			tid,
			payload: UdpXml::C2rC(C2rC {
				uid: uid.to_string(),
				cli: IpPort {
					ip: local_ip.to_string(),
					port: local_port,
				},
				relay: IpPort {
					ip: lookup.relay.ip().to_string(),
					port: lookup.relay.port(),
				},
				cid: client_id,
				family: local_family,
				debug: false,
				os: "MAC".to_string(),
				revision: Some(3),
			}),
		};

		if let UdpXml::C2rC(ref c2r_c) = msg.payload {
			trace!("Registering: {:?}", c2r_c);
		}

		let refused = AtomicBool::new(false);
		let answer = self.retry_send(msg, lookup.reg, |bc, _| match bc.payload {
			UdpXml::R2cCr(R2cCr { rsp: -1 | -3, .. }) => {
				refused.store(true, Ordering::Relaxed);
				None
			}
			UdpXml::R2cCr(R2cCr {
				dev,
				dmap,
				relay,
				sid: Some(sid),
				..
			}) if [&dev, &dmap, &relay].into_iter().flatten().any(valid_addr) => {
				Some((sid, dev, dmap, relay))
			}
			_ => None,
		});
		let answer = timeout_at(deadline, answer).await.map_err(Error::from);
		let (sid, dev, dmap, relay) = answer.flatten().map_err(|e| {
			if refused.load(Ordering::Relaxed) {
				Error::RegisterError
			} else {
				e
			}
		})?;

		Ok(RegisterResult {
			reg: lookup.reg,
			sid,
			client_id,
			dev: dev.and_then(|d| d.try_into().ok()),
			dmap: dmap.and_then(|d| d.try_into().ok()),
			relay: relay.and_then(|d| d.try_into().ok()),
		})
	}

	/// Waits for a camera that dials us. With `conn` "local" it does that from its own or its public
	/// address, with "map" only from its public one.
	async fn device_initiated(
		&self,
		register_result: &RegisterResult,
		conn: &'static str,
	) -> Result<ConnectResult> {
		let dials_from = match conn {
			"map" => [None, register_result.dmap],
			_ => [register_result.dev, register_result.dmap],
		};
		let (addr, local_tid, local_did) = self
			.handle_incoming(|bc, addr| {
				trace!("bc: {:?}", bc);
				match bc {
					UdpDiscovery {
						tid,
						payload:
							UdpXml::D2cT(D2cT {
								sid,
								cid,
								did,
								conn: dialed,
							}),
					} if cid == register_result.client_id
						&& sid == register_result.sid
						&& dials_from.contains(&Some(addr))
						&& dialed == conn =>
					{
						Some((addr, tid, did))
					}
					_ => None,
				}
			})
			.await?;

		let msg = UdpDiscovery {
			tid: local_tid,
			payload: UdpXml::C2dA(C2dA {
				sid: register_result.sid,
				conn: conn.to_string(),
				cid: register_result.client_id,
				did: local_did,
				mtu: MTU,
			}),
		};

		let _accepting = self.accepting.lock().await;
		self.retry_send(msg, addr, |bc, _| {
			trace!("msg: {:?}", bc);
			match bc {
				UdpDiscovery {
					tid: _,
					payload:
						UdpXml::D2cCfm(D2cCfm {
							sid,
							cid,
							did,
							conn: confirmed,
							..
						}),
				} if sid == register_result.sid
					&& did == local_did
					&& cid == register_result.client_id
					&& confirmed == conn =>
				{
					Some(())
				}
				_ => None,
			}
		})
		.await?;

		let result = ConnectResult {
			tid: local_tid,
			addr,
			client_id: register_result.client_id,
			sid: register_result.sid,
			camera_id: local_did,
			nc: None,
			pl: None,
		};

		let msg = UdpDiscovery {
			tid: 0,
			payload: UdpXml::C2rCfm(C2rCfm {
				sid: result.sid,
				cid: result.client_id,
				did: result.camera_id,
				rsp: 0,
				conn: conn.to_string(),
			}),
		};

		self.send_and_forget(msg, register_result.reg).await;

		Ok(result)
	}

	async fn client_initiated_dev(
		&self,
		register_result: &RegisterResult,
	) -> Result<ConnectResult> {
		let tid = generate_tid();

		let dev_addr = register_result.dev.ok_or(Error::NoDev)?;
		let msg = UdpDiscovery {
			tid,
			payload: UdpXml::C2dT(C2dT {
				sid: register_result.sid,
				cid: register_result.client_id,
				mtu: MTU,
				conn: "local".to_string(),
			}),
		};

		let (final_addr, local_did) = self
			.retry_send(msg, dev_addr, |bc, addr| match bc {
				UdpDiscovery {
					tid: _,
					payload: UdpXml::D2cCfm(D2cCfm { cid, did, sid, .. }),
				} if cid == register_result.client_id && sid == register_result.sid => Some((addr, did)),
				_ => None,
			})
			.await?;

		let result = ConnectResult {
			tid,
			addr: final_addr,
			client_id: register_result.client_id,
			sid: register_result.sid,
			camera_id: local_did,
			nc: None,
			pl: None,
		};

		let msg = UdpDiscovery {
			tid: 0,
			payload: UdpXml::C2rCfm(C2rCfm {
				sid: result.sid,
				cid: result.client_id,
				did: result.camera_id,
				conn: "local".to_string(),
				rsp: 0,
			}),
		};

		self.send_and_forget(msg, register_result.reg).await;

		Ok(result)
	}

	async fn client_initiated_relay(
		&self,
		register_result: &RegisterResult,
	) -> Result<ConnectResult> {
		let tid = generate_tid();

		let relay_addr = register_result.relay.ok_or(Error::NoDev)?;
		let msg = UdpDiscovery {
			tid,
			payload: UdpXml::C2dT(C2dT {
				sid: register_result.sid,
				cid: register_result.client_id,
				mtu: MTU,
				conn: "relay".to_string(),
			}),
		};

		let (final_addr, local_did) = self
			.retry_send(msg, relay_addr, |bc, addr| match bc {
				UdpDiscovery {
					tid: _,
					payload:
						UdpXml::D2cCfm(D2cCfm {
							cid,
							did,
							sid,
							conn,
							..
						}),
				} if cid == register_result.client_id
					&& sid == register_result.sid
					&& &conn == "relay" =>
				{
					Some((addr, did))
				}
				_ => None,
			})
			.await?;

		let result = ConnectResult {
			tid,
			addr: final_addr,
			client_id: register_result.client_id,
			sid: register_result.sid,
			camera_id: local_did,
			nc: None,
			pl: None,
		};

		let msg = UdpDiscovery {
			tid: 0,
			payload: UdpXml::C2rCfm(C2rCfm {
				sid: result.sid,
				cid: result.client_id,
				did: result.camera_id,
				conn: "relay".to_string(),
				rsp: 0,
			}),
		};

		self.send_and_forget(msg, register_result.reg).await;

		Ok(result)
	}
}

/// What failed, why, and for which host.
type RelayFailure = (&'static str, String, &'static str);

/// One entry for each reason, with the number of hosts that share it.
fn describe_failures(mut failures: Vec<RelayFailure>) -> String {
	failures.sort();
	failures.dedup();
	let entries = failures
		.chunk_by(|a, b| (a.0, &a.1) == (b.0, &b.1))
		.map(|group| {
			let (step, why, host) = &group[0];
			let more = match group.len() - 1 {
				0 => String::new(),
				n => format!(" and {n} more"),
			};
			format!("{step} failed for {host}{more}: {why}")
		});
	entries.collect::<Vec<_>>().join("; ")
}

pub(crate) struct Discovery {
	discoverer: Discoverer,
	client_id: i32,
}

impl Discovery {
	pub(crate) async fn new(sigv3: bool) -> Result<Self> {
		Ok(Self {
			discoverer: Discoverer::new(sigv3).await?,
			client_id: generate_cid(),
		})
	}

	async fn register_via(
		&self,
		uid: &str,
		relays: &[(&'static str, u16)],
	) -> std::result::Result<RegisterResult, String> {
		let deadline = Instant::now() + REGISTRATION_ROUND_TIMEOUT;
		// With a DNS redirect to the wake server every name gives the same address.
		let asked_relays = &Mutex::new(HashSet::new());
		let asked_registers = &Mutex::new(HashSet::new());
		first_found(relays.iter().map(|&(host, port)| async move {
			let addrs = timeout_at(deadline, lookup_host((host, port)))
				.await
				.map_err(Error::from)
				.and_then(|found| Ok(found?))
				.map_err(|e| vec![("DNS lookup", e.to_string(), host)])?;
			let new = addrs.filter(|addr| asked_relays.lock().unwrap().insert(*addr));
			first_found(new.map(|addr| async move {
				let lookup = timeout_at(deadline, self.discoverer.uid_lookup(uid, addr))
					.await
					.map_err(Error::from)
					.flatten()
					.map_err(|e| vec![("uid lookup", e.to_string(), host)])?;
				trace!("lookup: {:?}", lookup);
				if !asked_registers.lock().unwrap().insert(lookup.reg) {
					return Err(vec![]);
				}
				self.discoverer
					.register_address(uid, self.client_id, &lookup, deadline)
					.await
					.map_err(|e| vec![("registration", e.to_string(), host)])
			}))
			.await
		}))
		.await
		.map_err(describe_failures)
	}

	async fn local_to(&self, uid: &str, dests: Vec<SocketAddr>) -> Result<DiscoveryResult> {
		let discoverer_ref = &self.discoverer;
		let client_id = self.client_id;
		let mut futures = FuturesUnordered::new();
		for addr in dests {
			futures.push(async move {
				discoverer_ref
					.client_initiated_direct(uid, client_id, addr)
					.await
			})
		}

		let mut failure = Error::DiscoveryTimeout;
		let connect_result = loop {
			match futures.next().await {
				Some(Ok(good_result)) => break good_result,
				Some(Err(e)) => failure = e,
				None => return Err(failure),
			}
		};
		drop(futures);

		Ok(connect_result.into_result(self.discoverer.socket.clone()))
	}
}

#[async_trait::async_trait]
pub(crate) trait CameraDiscoverer: Send + Sync {
	async fn check_tcp(
		&self,
		addr: SocketAddr,
		channel_id: u8,
		connect_limit: Duration,
	) -> Result<()>;
	async fn get_registration(&self, uid: &str) -> std::result::Result<RegisterResult, String>;
	async fn local(
		&self,
		uid: &str,
		optional_addrs: Option<Vec<SocketAddr>>,
	) -> Result<DiscoveryResult>;
	async fn remote(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult>;
	async fn map(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult>;
	async fn relay(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult>;
}

#[async_trait::async_trait]
impl CameraDiscoverer for Discovery {
	// Send a dummy login: any Bc packet in reply means that TCP works.
	async fn check_tcp(
		&self,
		addr: SocketAddr,
		channel_id: u8,
		connect_limit: Duration,
	) -> Result<()> {
		let username = "admin";
		let password = Some("123456");
		let credentials = Credentials::new(username, password);
		let mut camera = timeout(connect_limit, tcp_source(addr, credentials, false)).await??;

		let md5_username = md5_string(username, Md5Trunc::ZeroLast);
		let md5_password = password
			.map(|p| md5_string(p, Md5Trunc::ZeroLast))
			.unwrap_or_else(|| EMPTY_LEGACY_PASSWORD.to_owned());

		camera
			.send(Bc {
				meta: BcMeta {
					msg_id: MSG_ID_LOGIN,
					channel_id,
					msg_num: 0,
					stream_type: 0,
					response_code: 0x00,
					class: 0x6514,
				},
				body: BcBody::LegacyMsg(LegacyMsg::LoginMsg {
					username: md5_username,
					password: md5_password,
				}),
			})
			.await?;

		let _bc: Bc = timeout(TCP_WAIT, camera.next())
			.await?
			.ok_or(Error::DroppedConnection)??; // Successful recv should mean a Bc packet if not then deser will fail
		Ok(())
	}

	/// `Err` says why each server did not help.
	async fn get_registration(&self, uid: &str) -> std::result::Result<RegisterResult, String> {
		self.register_via(uid, &P2P_RELAY_HOSTNAMES.map(|host| (host, 9999)))
			.await
	}

	async fn local(
		&self,
		uid: &str,
		mut optional_addrs: Option<Vec<SocketAddr>>,
	) -> Result<DiscoveryResult> {
		let mut dests = get_broadcasts(&[2015, 2018])?;
		if let Some(mut optional_addrs) = optional_addrs.take() {
			debug!("Also sending to {:?}", optional_addrs);
			dests.append(&mut optional_addrs);
		}
		self.local_to(uid, dests).await
	}

	// Once we are registered, race connecting to the camera and being connected to by it.
	// For networks where broadcasts do not reach the camera, but unicast does.
	async fn remote(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		trace!("Start remote");
		// Only the paths that have an address, and the first success wins: one that fails at once must
		// not end the other.
		if reg_result.dev.is_none() && reg_result.dmap.is_none() {
			return Err(Error::NoDev);
		}
		let mut attempts = vec![
			self.discoverer
				.device_initiated(reg_result, "local")
				.boxed(),
		];
		if reg_result.dev.is_some() {
			attempts.push(self.discoverer.client_initiated_dev(reg_result).boxed());
		}
		let (connect_result, _) = futures::future::select_ok(attempts).await?;
		trace!("connect_result: {:?}", connect_result);
		Ok(connect_result.into_result(self.discoverer.socket.clone()))
	}

	// Like `remote`, but the camera connects to us from its public address: for a camera behind
	// a NAT when we are reachable.
	async fn map(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		let connect_result = self.discoverer.device_initiated(reg_result, "map").await?;
		trace!("connect_result: {:?}", connect_result);
		Ok(connect_result.into_result(self.discoverer.socket.clone()))
	}

	// All traffic goes through Reolink's relay servers.
	async fn relay(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		let connect_result = self.discoverer.client_initiated_relay(reg_result).await?;
		trace!("connect_result: {:?}", connect_result);
		Ok(connect_result.into_result(self.discoverer.socket.clone()))
	}
}

fn get_broadcasts(ports: &[u16]) -> Result<Vec<SocketAddr>> {
	let mut broadcasts = vec![Ipv4Addr::BROADCAST];
	for iface in if_addrs::get_if_addrs()?.iter() {
		if let if_addrs::IfAddr::V4(ifacev4) = &iface.addr
			&& let Some(broadcast) = ifacev4.broadcast.as_ref()
		{
			broadcasts.push(*broadcast);
		}
	}
	let mut destinations: Vec<(Ipv4Addr, u16)> = broadcasts
		.iter()
		.flat_map(|&addr| {
			ports
				.iter()
				.map(|&port| (addr, port))
				.collect::<Vec<(Ipv4Addr, u16)>>()
		})
		.collect();
	debug!("Broadcasting to: {:?}", destinations);
	Ok(destinations
		.drain(..)
		.map(|(addr, port)| SocketAddr::new(addr.into(), port))
		.collect())
}

fn generate_tid() -> u32 {
	// Never 0: tid 0 means "listen to all" in `subscribe`. The full range keeps the tids of
	// parallel registrations from colliding.
	rand::random::<u32>().max(1)
}

fn generate_cid() -> i32 {
	rand::random()
}

async fn connect() -> Result<UdpSocket> {
	let mut ports: Vec<u16> = SEARCH_PORTS.collect();
	ports.shuffle(&mut rand::rng());

	let addrs: Vec<_> = ports
		.iter()
		.map(|&port| SocketAddr::from(([0, 0, 0, 0], port)))
		.collect();
	let socket = UdpSocket::bind(&addrs[..]).await?;
	socket.set_broadcast(true)?;

	Ok(socket)
}

#[cfg(test)]
pub(crate) mod test_support {
	use super::*;
	use std::sync::Mutex;

	pub(crate) enum Outcome {
		Ok,
		Err(Error),
		Hang,
	}

	impl Outcome {
		async fn resolve<T>(&self, found: T) -> Result<T> {
			match self {
				Outcome::Ok => Ok(found),
				Outcome::Err(e) => Err(e.clone()),
				Outcome::Hang => std::future::pending().await,
			}
		}

		async fn discovery(&self) -> Result<DiscoveryResult> {
			self.resolve(ok_discovery("127.0.0.1:9000".parse().unwrap()))
				.await
		}
	}

	#[derive(Default)]
	pub(crate) struct CallLog {
		pub entries: Mutex<Vec<(&'static str, String)>>,
	}

	impl CallLog {
		pub fn methods(&self) -> Vec<&'static str> {
			self.entries
				.lock()
				.unwrap()
				.iter()
				.map(|(m, _)| *m)
				.collect()
		}
	}

	pub(crate) struct ScriptedDiscoverer {
		pub log: Arc<CallLog>,
		pub on_check_tcp: Outcome,
		pub on_get_registration: Outcome,
		pub on_local: Outcome,
		pub on_remote: Outcome,
		pub on_map: Outcome,
		pub on_relay: Outcome,
		/// `check_tcp` at the address of [`Outcome::discovery`]
		pub on_tcp_again: Outcome,
	}

	fn dummy_socket() -> Arc<UdpSocket> {
		let std_sock = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral");
		std_sock.set_nonblocking(true).unwrap();
		Arc::new(UdpSocket::from_std(std_sock).expect("from_std"))
	}

	/// Panics if `camera` still gets packets. They would keep a battery camera awake. Needs a paused
	/// clock.
	pub(crate) async fn hears_nothing_more(camera: &std::net::UdpSocket) {
		camera.set_nonblocking(false).unwrap();
		camera
			.set_read_timeout(Some(Duration::from_millis(50)))
			.unwrap();
		let mut buf = [0u8; 2048];
		while camera.recv(&mut buf).is_ok() {}
		sleep(Duration::from_secs(5)).await;
		assert!(camera.recv(&mut buf).is_err(), "a task sends on");
	}

	pub fn ok_discovery(addr: SocketAddr) -> DiscoveryResult {
		DiscoveryResult {
			socket: dummy_socket(),
			addr,
			client_id: 1,
			camera_id: 2,
			tid: 0,
			nc: None,
			pl: None,
		}
	}

	#[tokio::test]
	async fn take_sigv3_handshake_yields_pair_once_then_none() {
		let addr: SocketAddr = "127.0.0.1:9000".parse().unwrap();
		let mut dr = DiscoveryResult {
			socket: dummy_socket(),
			addr,
			client_id: 1,
			camera_id: 2,
			tid: 0,
			nc: Some(42),
			pl: Some("V=1;P2=v3;P4=k".to_string()),
		};
		assert_eq!(
			dr.take_sigv3_handshake(),
			Some((42, "V=1;P2=v3;P4=k".to_string()))
		);
		assert_eq!(dr.take_sigv3_handshake(), None);
		assert_eq!(ok_discovery(addr).take_sigv3_handshake(), None);
	}

	pub fn dummy_reg_result() -> RegisterResult {
		RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		}
	}

	#[async_trait::async_trait]
	impl CameraDiscoverer for ScriptedDiscoverer {
		async fn check_tcp(
			&self,
			addr: SocketAddr,
			_channel_id: u8,
			connect_limit: Duration,
		) -> Result<()> {
			let (method, outcome) = if addr.ip().is_loopback() {
				("tcp_again", &self.on_tcp_again)
			} else {
				("check_tcp", &self.on_check_tcp)
			};
			self.log
				.entries
				.lock()
				.unwrap()
				.push((method, addr.to_string()));
			timeout(connect_limit, outcome.resolve(())).await?
		}
		async fn get_registration(&self, uid: &str) -> std::result::Result<RegisterResult, String> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("get_registration", uid.to_string()));
			let outcome = self.on_get_registration.resolve(dummy_reg_result());
			outcome.await.map_err(|e| e.to_string())
		}
		async fn local(
			&self,
			uid: &str,
			_optional_addrs: Option<Vec<SocketAddr>>,
		) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("local", uid.to_string()));
			self.on_local.discovery().await
		}
		async fn remote(&self, _r: &RegisterResult) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("remote", String::new()));
			self.on_remote.discovery().await
		}
		async fn map(&self, _r: &RegisterResult) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("map", String::new()));
			self.on_map.discovery().await
		}
		async fn relay(&self, _r: &RegisterResult) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("relay", String::new()));
			self.on_relay.discovery().await
		}
	}
}

#[cfg(test)]
mod internal_tests {
	use super::*;
	use crate::bc::codex::BcCodex;
	use bytes::BytesMut;
	use tokio::time::timeout as t_timeout;
	use tokio_util::codec::{Decoder, Encoder, Framed};

	// Real time: GitHub's macOS runner stalls loopback UDP for several seconds at a time.
	const T: Duration = Duration::from_millis(10_000);

	#[test]
	fn valid_addr_requires_a_host_and_a_port() {
		for (ip, port, want) in [
			("10.1.2.3", 1, true),
			("10.1.2.3", 0, false),
			("", 9999, false),
			// The servers send such an address for one that is not set.
			("10.1.2.0", 9999, false),
			("not-an-ip", 9999, false),
			("::1", 9999, false),
		] {
			let ip = ip.to_string();
			let addr = IpPort { ip, port };
			assert_eq!(valid_addr(&addr), want, "{addr:?}");
		}
	}

	#[test]
	fn generate_tid_uses_full_u32_range_and_skips_zero() {
		let mut seen_above_u8 = false;
		for _ in 0..1024 {
			let tid = generate_tid();
			assert!(tid > 0, "tid must be non-zero; got 0");
			if tid > 0xFF {
				seen_above_u8 = true;
			}
		}
		// All 1024 draws are below 256 with a probability of about 1e-7400.
		assert!(
			seen_above_u8,
			"generator stuck inside u8 range; collision rate regression"
		);
	}

	#[test]
	fn get_broadcasts_returns_at_least_global_broadcast() {
		let addrs = get_broadcasts(&[2015, 2018]).expect("broadcasts");
		let global_2015 = SocketAddr::new(Ipv4Addr::BROADCAST.into(), 2015);
		let global_2018 = SocketAddr::new(Ipv4Addr::BROADCAST.into(), 2018);
		assert!(
			addrs.contains(&global_2015),
			"missing global broadcast for port 2015"
		);
		assert!(
			addrs.contains(&global_2018),
			"missing global broadcast for port 2018"
		);
	}

	#[tokio::test]
	async fn connect_binds_to_broadcast_capable_socket() {
		let sock = t_timeout(T, connect()).await.unwrap().unwrap();
		assert!(sock.broadcast().unwrap(), "set_broadcast should be true");
		let port = sock.local_addr().unwrap().port();
		assert!(SEARCH_PORTS.contains(&port));
	}

	#[tokio::test]
	async fn a_tid_has_one_subscriber_at_a_time() {
		let d = Discoverer::new(false).await.unwrap();
		let first = d.subscribe(1234).await.expect("first");
		let second = d.subscribe(1234).await;
		assert!(
			matches!(second, Err(Error::SimultaneousSubscription { .. })),
			"{second:?}"
		);
		drop(first);
		d.subscribe(1234).await.expect("after the first ended");
	}

	// macOS hands the error of a closed port to the next `connect`, not to the receive.
	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn a_broken_discovery_socket_ends_every_wait_with_its_error() {
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();
		let heartbeat = UdpDiscovery {
			tid: 0,
			payload: UdpXml::C2dHb(C2dHb { cid: 1, did: 2 }),
		};
		// A connected socket gets the ICMP answer of a closed port with the next receive, unless
		// that answer comes too late and is dropped.
		let break_socket = async {
			loop {
				d.socket.connect("127.0.0.1:1").await.unwrap();
				let _ = d.socket.send(b"x").await;
				d.socket.connect(peer_addr).await.unwrap();
				peer.send_to(b"x", loopback_of(&d)).await.unwrap();
				sleep(Duration::from_millis(10)).await;
			}
		};
		let waits = futures::future::join(
			t_timeout(T, d.handle_incoming(|_, _| None::<()>)),
			t_timeout(T, d.retry_send(heartbeat, peer_addr, |_, _| None::<()>)),
		);
		let (incoming, reply) = tokio::select! {
			ended = waits => ended,
			() = break_socket => unreachable!(),
		};
		assert!(matches!(incoming, Ok(Err(Error::Io(_)))), "{incoming:?}");
		assert!(matches!(reply, Ok(Err(Error::Io(_)))), "{reply:?}");
	}

	async fn scripted_peer() -> (UdpSocket, SocketAddr) {
		let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let a = s.local_addr().unwrap();
		(s, a)
	}

	async fn peer_recv(peer: &UdpSocket) -> (BcUdp, SocketAddr) {
		let mut buf = [0u8; 2048];
		let (n, from) = t_timeout(T, peer.recv_from(&mut buf))
			.await
			.expect("peer recv timed out")
			.expect("peer recv io");
		let mut codec = BcUdpCodex::new();
		let mut bm = BytesMut::from(&buf[..n]);
		let pkt = codec.decode(&mut bm).unwrap().unwrap();
		(pkt, from)
	}

	async fn peer_send(peer: &UdpSocket, pkt: BcUdp, to: SocketAddr) {
		let mut codec = BcUdpCodex::new();
		let mut out = BytesMut::new();
		codec.encode(pkt, &mut out).unwrap();
		peer.send_to(&out, to).await.unwrap();
	}

	#[tokio::test]
	async fn client_initiated_direct_success_round_trip() {
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(true).await.unwrap();

		let uid = "TESTUID0001";
		let client_id = 0xABCDi32;

		let camera = tokio::spawn(async move {
			// It answers another client and has no free session at first.
			for (cid, rsp, did) in [
				(9999, 0, 11),
				(client_id, -3, -1),
				(client_id, -1, -1),
				(client_id, 0, 99),
			] {
				let (pkt, from) = peer_recv(&peer).await;
				let tid = match pkt {
					BcUdp::Discovery(UdpDiscovery { tid, payload }) => {
						match payload {
							UdpXml::C2dC(C2dC {
								uid: u, cid, lver, ..
							}) => {
								assert_eq!(u, "TESTUID0001");
								assert_eq!(lver, 3, "the camera then sends nc and pl");
								assert_eq!(cid, client_id);
							}
							other => panic!("unexpected payload: {other:?}"),
						}
						tid
					}
					other => panic!("unexpected packet: {other:?}"),
				};
				let reply = BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::D2cCr(D2cCr {
						rsp,
						cid,
						did,
						pl: Some("P2=v3".into()),
						nc: Some(5),
					}),
				});
				peer_send(&peer, reply, from).await;
			}
			// The session has not started, and the camera hears from us all the same.
			let mut beats = 0;
			while beats < 2 {
				if let (BcUdp::Discovery(UdpDiscovery { payload, .. }), _) = peer_recv(&peer).await
					&& matches!(payload, UdpXml::C2dHb(C2dHb { did: 99, .. }))
				{
					beats += 1;
				}
			}
			peer
		});

		let res = t_timeout(T, d.client_initiated_direct(uid, client_id, peer_addr))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.client_id, client_id);
		assert_eq!(res.camera_id, 99);
		assert_eq!(res.addr, peer_addr);
		assert_eq!((res.nc, res.pl.as_deref()), (Some(5), Some("P2=v3")));

		let camera = camera.await.unwrap().into_std().unwrap();
		tokio::time::pause();
		drop(d);
		test_support::hears_nothing_more(&camera).await;
	}

	#[tokio::test]
	async fn uid_lookup_success() {
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::C2mQ(C2mQ { uid, .. }),
				}) => {
					assert_eq!(uid, "UID-XYZ");
					tid
				}
				other => panic!("unexpected: {other:?}"),
			};
			let known = "127.0.0.1";
			for (reg, relay) in [("0.0.0.0", known), (known, "0.0.0.0"), (known, known)] {
				let reply = BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::M2cQr(M2cQr {
						reg: Some(IpPort {
							ip: reg.into(),
							port: 58200,
						}),
						relay: Some(IpPort {
							ip: relay.into(),
							port: 58100,
						}),
						log: None,
						t: None,
					}),
				});
				peer_send(&peer, reply, from).await;
			}
		});

		let res = t_timeout(T, d.uid_lookup("UID-XYZ", peer_addr))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.reg, "127.0.0.1:58200".parse().unwrap());
		assert_eq!(res.relay, "127.0.0.1:58100".parse().unwrap());
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn register_address_success() {
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();

		let lookup = UidLookupResults {
			reg: peer_addr,
			relay: peer_addr,
		};

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::C2rC(C2rC { cli, .. }),
				}) => {
					assert_eq!(cli.ip, "127.0.0.1", "the address that leads to the server");
					tid
				}
				other => panic!("unexpected: {other:?}"),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::R2cCr(R2cCr {
					dev: Some(IpPort {
						ip: "10.0.0.5".into(),
						port: 45678,
					}),
					dmap: Some(IpPort {
						ip: "10.0.0.6".into(),
						port: 45679,
					}),
					relay: Some(IpPort {
						ip: "10.0.0.7".into(),
						port: 45680,
					}),
					nat: "NULL".into(),
					sid: Some(42),
					rsp: 0,
					ac: 1,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		let res = d
			.register_address("UIDABC", 1000, &lookup, Instant::now() + T)
			.await
			.unwrap();
		assert_eq!(res.sid, 42);
		assert_eq!(res.client_id, 1000);
		assert!(res.dev.is_some());
		assert!(res.dmap.is_some());
		assert!(res.relay.is_some());
		camera.await.unwrap();
	}

	/// A camera that has just registered is found in the same round, so a refusal does not end it.
	#[tokio::test]
	async fn register_address_reports_a_refusal_when_the_time_is_up() {
		let dev = IpPort {
			ip: "10.0.0.5".into(),
			port: 45678,
		};
		for (rsp, dev, sid) in [(-1, Some(dev), Some(1)), (-3, None, None)] {
			let (peer, peer_addr) = scripted_peer().await;
			let d = Discoverer::new(false).await.unwrap();
			let lookup = UidLookupResults {
				reg: peer_addr,
				relay: peer_addr,
			};
			let row = format!("{dev:?}");
			let server = async {
				// The second request shows that the client went on, and had time to read the first answer.
				for _ in 0..2 {
					let (request, from) = peer_recv(&peer).await;
					let BcUdp::Discovery(UdpDiscovery { tid, .. }) = request else {
						panic!("unexpected: {request:?}");
					};
					let refusal = UdpXml::R2cCr(R2cCr {
						dev: dev.clone(),
						dmap: None,
						relay: None,
						nat: "NULL".into(),
						sid,
						rsp,
						ac: 0,
					});
					let refusal = UdpDiscovery {
						tid,
						payload: refusal,
					};
					peer_send(&peer, BcUdp::Discovery(refusal), from).await;
				}
				tokio::time::pause();
				std::future::pending::<()>().await;
			};
			tokio::select! {
				res = d.register_address("UIDABC", 1, &lookup, Instant::now() + T) => {
					assert!(matches!(res, Err(Error::RegisterError)), "{row}: {res:?}");
				}
				_ = server => unreachable!(),
			}
			tokio::time::resume();
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_registration_round_asks_an_address_once_and_ends_after_eight_seconds() {
		let (silent, addr) = scripted_peer().await;
		let d = Discovery::new(false).await.unwrap();
		let start = Instant::now();
		let relays = [("127.0.0.1", addr.port()); 2];
		let why = d.register_via("UID", &relays).await.unwrap_err();
		assert_eq!(why, "uid lookup failed for 127.0.0.1: no answer in time");
		assert_eq!(start.elapsed().as_secs(), 8);

		tokio::time::resume();
		let mut tids = vec![];
		while let Ok((packet, _)) = t_timeout(Duration::from_millis(200), peer_recv(&silent)).await
		{
			let BcUdp::Discovery(UdpDiscovery { tid, .. }) = packet else {
				panic!("unexpected: {packet:?}");
			};
			tids.push(tid);
		}
		assert!(!tids.is_empty());
		assert!(tids.iter().all(|tid| *tid == tids[0]), "{tids:?}");
	}

	#[tokio::test]
	async fn a_register_server_that_two_relays_name_is_asked_once() {
		let (first, first_addr) = scripted_peer().await;
		let (second, second_addr) = scripted_peer().await;
		let (register, register_addr) = scripted_peer().await;
		let d = Discovery::new(false).await.unwrap();
		let answer = async |peer: &UdpSocket, payload: UdpXml| {
			let (request, from) = peer_recv(peer).await;
			let BcUdp::Discovery(UdpDiscovery { tid, .. }) = request else {
				panic!("unexpected: {request:?}");
			};
			let reply = UdpDiscovery { tid, payload };
			peer_send(peer, BcUdp::Discovery(reply), from).await;
			tid
		};
		let address = Some(IpPort {
			ip: "127.0.0.1".into(),
			port: register_addr.port(),
		});
		let registration = |rsp, sid| {
			UdpXml::R2cCr(R2cCr {
				dev: address.clone(),
				dmap: None,
				relay: None,
				nat: "NULL".into(),
				sid,
				rsp,
				ac: 0,
			})
		};
		let servers = async {
			for relay in [&first, &second] {
				let servers = UdpXml::M2cQr(M2cQr {
					reg: address.clone(),
					relay: address.clone(),
					log: None,
					t: None,
				});
				answer(relay, servers).await;
			}
			// After a refusal the next packet is the repeat, or the request for the second relay.
			let refused = answer(&register, registration(-1, None)).await;
			let accepted = answer(&register, registration(0, Some(42))).await;
			assert_eq!(refused, accepted, "one request");
		};
		let relays = [first_addr, second_addr].map(|addr| ("127.0.0.1", addr.port()));
		let (found, ()) = tokio::join!(d.register_via("UID", &relays), servers);
		let found = found.unwrap();
		assert_eq!((found.reg, found.sid), (register_addr, 42));
	}

	#[test]
	fn equal_reasons_of_relays_are_one_entry() {
		let mut failures = P2P_RELAY_HOSTNAMES
			.map(|host| ("DNS lookup", "no such name".to_string(), host))
			.to_vec();
		assert_eq!(
			describe_failures(failures.clone()),
			"DNS lookup failed for p2p.reolink.com and 11 more: no such name"
		);
		failures[3].1 = "no answer in time".into();
		assert_eq!(
			describe_failures(failures),
			"DNS lookup failed for p2p3.reolink.com: no answer in time; \
			 DNS lookup failed for p2p.reolink.com and 10 more: no such name"
		);
	}

	#[tokio::test]
	async fn client_initiated_success() {
		let connect = async |conn: &'static str| {
			let (peer, peer_addr) = scripted_peer().await;
			let d = Discoverer::new(false).await.unwrap();
			let reg = RegisterResult {
				reg: peer_addr,
				dev: (conn == "local").then_some(peer_addr),
				dmap: None,
				relay: (conn == "relay").then_some(peer_addr),
				client_id: 500,
				sid: 1234,
			};

			let camera = tokio::spawn(async move {
				for answers in [
					vec![(1234, 500, -3, -1)],
					vec![(1, 500, 0, 8), (1234, 1, 0, 9), (1234, 500, 0, 7)],
				] {
					let (pkt, from) = peer_recv(&peer).await;
					let BcUdp::Discovery(UdpDiscovery { tid, payload }) = pkt else {
						panic!("{conn}: {pkt:?}");
					};
					let request = UdpXml::C2dT(C2dT {
						sid: 1234,
						conn: conn.into(),
						cid: 500,
						mtu: MTU,
					});
					assert_eq!(payload, request);
					for (sid, cid, rsp, did) in answers {
						let reply = BcUdp::Discovery(UdpDiscovery {
							tid,
							payload: UdpXml::D2cCfm(D2cCfm {
								sid,
								conn: conn.into(),
								rsp,
								cid,
								did,
							}),
						});
						peer_send(&peer, reply, from).await;
					}
				}
				peer
			});

			let found = async {
				match conn {
					"local" => d.client_initiated_dev(&reg).await,
					_ => d.client_initiated_relay(&reg).await,
				}
			};
			let found = t_timeout(T, found).await.expect(conn).expect(conn);
			assert_eq!((found.addr, found.camera_id), (peer_addr, 7), "{conn}");
			assert_eq!((found.client_id, found.sid), (500, 1234), "{conn}");

			// The five reports to the server do not hold back the session: four are still to come.
			drop(d);
			let returned = Instant::now();
			let server = camera.await.unwrap();
			for _ in 0..5 {
				let (pkt, _) = peer_recv(&server).await;
				let BcUdp::Discovery(UdpDiscovery { payload, .. }) = pkt else {
					panic!("{conn}: {pkt:?}");
				};
				assert_eq!(payload, report(conn));
			}
			assert!(returned.elapsed() > Duration::from_secs(1), "{conn}");
		};
		tokio::join!(connect("local"), connect("relay"));
	}

	/// What the register server hears about session 1234 of client 500 with camera 7
	fn report(conn: &str) -> UdpXml {
		UdpXml::C2rCfm(C2rCfm {
			sid: 1234,
			conn: conn.into(),
			rsp: 0,
			cid: 500,
			did: 7,
		})
	}

	/// `local_addr()` is `0.0.0.0`, which is not a valid send target.
	fn loopback_of(d: &Discoverer) -> SocketAddr {
		SocketAddr::from(([127, 0, 0, 1], d.local_addr().port()))
	}

	/// Play a camera that dials, and the register server behind the same address. The first `D2cT` can
	/// come before anyone listens. Once it is answered, the camera dials the other way too.
	async fn drive_device_initiated(peer: UdpSocket, d_addr: SocketAddr, conn: &'static str) {
		let tid = 0x4321u32;
		let packet = |payload| BcUdp::Discovery(UdpDiscovery { tid, payload });
		let dial = |tid, conn: &str| {
			let payload = UdpXml::D2cT(D2cT {
				sid: 1234,
				conn: conn.into(),
				cid: 500,
				did: 7,
			});
			BcUdp::Discovery(UdpDiscovery { tid, payload })
		};
		let accepted = packet(UdpXml::C2dA(C2dA {
			sid: 1234,
			conn: conn.into(),
			cid: 500,
			did: 7,
			mtu: MTU,
		}));
		loop {
			peer_send(&peer, dial(tid, conn), d_addr).await;
			let answer = t_timeout(Duration::from_millis(100), peer_recv(&peer)).await;
			match answer {
				Ok((
					BcUdp::Discovery(UdpDiscovery {
						payload: UdpXml::C2dT(_),
						..
					}),
					_,
				))
				| Err(_) => continue,
				Ok((answer, _)) => {
					assert_eq!(answer, accepted);
					break;
				}
			}
		}
		let confirm = |sid, cid| {
			packet(UdpXml::D2cCfm(D2cCfm {
				sid,
				conn: conn.into(),
				rsp: 0,
				cid,
				did: 7,
			}))
		};
		let other_way = if conn == "map" { "local" } else { "map" };
		for ignored in [dial(tid + 1, other_way), confirm(1, 500), confirm(1234, 1)] {
			peer_send(&peer, ignored, d_addr).await;
		}
		let next = loop {
			let (packet, _) = peer_recv(&peer).await;
			if !matches!(&packet, BcUdp::Discovery(d) if matches!(d.payload, UdpXml::C2dT(_))) {
				break packet;
			}
		};
		assert_eq!(next, accepted, "it asks for the confirmation again");
		peer_send(&peer, confirm(1234, 500), d_addr).await;
		loop {
			let (reported, _) = peer_recv(&peer).await;
			if let BcUdp::Discovery(UdpDiscovery {
				payload: payload @ UdpXml::C2rCfm(_),
				..
			}) = reported
			{
				assert_eq!(payload, report(conn));
				break;
			}
		}
	}

	#[tokio::test]
	async fn device_initiated_success() {
		for conn in ["local", "map"] {
			let (peer, peer_addr) = scripted_peer().await;
			let d = Discoverer::new(false).await.unwrap();
			let d_addr = loopback_of(&d);
			let reg = RegisterResult {
				reg: peer_addr,
				dev: None,
				dmap: Some(peer_addr),
				relay: None,
				client_id: 500,
				sid: 1234,
			};

			let camera = tokio::spawn(drive_device_initiated(peer, d_addr, conn));

			let found = t_timeout(T, async {
				tokio::select! {
					found = d.device_initiated(&reg, "local") => found,
					found = d.device_initiated(&reg, "map") => found,
				}
			});
			let found = found.await.expect(conn).expect(conn);
			assert_eq!((found.addr, found.camera_id), (peer_addr, 7), "{conn}");
			assert_eq!((found.client_id, found.sid), (500, 1234), "{conn}");
			assert_eq!((found.nc, found.pl), (None, None), "{conn}");
			camera.await.unwrap();
		}
	}

	#[tokio::test]
	async fn discovery_local_with_scripted_camera_succeeds() {
		let (peer, peer_addr) = scripted_peer().await;
		let discovery = Discovery::new(false).await.unwrap();

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let (tid, client_id) = match pkt {
				BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::C2dC(C2dC { cid, .. }),
				}) => (tid, cid),
				other => panic!("unexpected: {other:?}"),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::D2cCr(D2cCr {
					rsp: 0,
					cid: client_id,
					did: 7777,
					pl: Some("P2=v3".into()),
					nc: Some(5),
				}),
			});
			peer_send(&peer, reply, from).await;
			tid
		});

		// Longer than MAXIMUM_WAIT, for the loopback stalls described at `T`.
		let mut res = t_timeout(
			Duration::from_secs(30),
			discovery.local_to("UIDZ", vec![peer_addr]),
		)
		.await
		.unwrap()
		.unwrap();
		assert_eq!(res.addr, peer_addr);
		assert_eq!(res.camera_id, 7777);
		assert_eq!(res.tid, camera.await.unwrap());
		assert_eq!(res.take_sigv3_handshake(), Some((5, "P2=v3".into())));
	}

	#[tokio::test]
	async fn discovery_remote_errors_when_no_dev_no_response() {
		tokio::time::pause();
		let discovery = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let r = discovery.remote(&reg).await;
		assert!(matches!(r, Err(Error::NoDev)), "got {r:?}");
	}

	#[tokio::test]
	async fn a_dial_that_is_not_for_us_gets_no_answer() {
		for (case, waits_for, dials, own, known, sid, cid) in [
			("unknown address", "local", "local", false, false, 1234, 500),
			(
				"map from its own address",
				"map",
				"map",
				true,
				false,
				1234,
				500,
			),
			("another way", "map", "local", false, true, 1234, 500),
			("another session", "local", "local", false, true, 1, 500),
			("another client", "local", "local", false, true, 1234, 1),
		] {
			let (peer, peer_addr) = scripted_peer().await;
			let d = Discoverer::new(false).await.unwrap();
			let elsewhere = SocketAddr::from(([203, 0, 113, 45], 57933));
			let reg = RegisterResult {
				reg: peer_addr,
				dev: own.then_some(peer_addr),
				dmap: Some(if known { peer_addr } else { elsewhere }),
				relay: None,
				client_id: 500,
				sid: 1234,
			};
			let dial = UdpDiscovery {
				tid: 1,
				payload: UdpXml::D2cT(D2cT {
					sid,
					conn: dials.into(),
					cid,
					did: 7,
				}),
			};
			let answer = async {
				loop {
					peer_send(&peer, BcUdp::Discovery(dial.clone()), loopback_of(&d)).await;
					let answer = t_timeout(Duration::from_millis(50), peer_recv(&peer));
					if let Ok((answer, _)) = answer.await {
						break answer;
					}
				}
			};
			let accepted = async {
				tokio::select! {
					found = d.device_initiated(&reg, waits_for) => panic!("{case}: {found:?}"),
					answer = answer => panic!("{case}: {answer:?}"),
				}
			};
			let _ = t_timeout(Duration::from_millis(250), accepted).await;
		}
	}

	/// The camera dials from its own address or from its public one.
	#[tokio::test]
	async fn discovery_remote_accepts_a_camera_that_dials_us() {
		let elsewhere = SocketAddr::from(([203, 0, 113, 45], 57933));
		for known in ["public", "own", "both"] {
			let (peer, peer_addr) = scripted_peer().await;
			let discovery = Discovery::new(false).await.unwrap();
			let d_addr = loopback_of(&discovery.discoverer);
			let (dev, dmap) = match known {
				"public" => (None, Some(peer_addr)),
				"own" => (Some(peer_addr), None),
				_ => (Some(peer_addr), Some(elsewhere)),
			};
			let reg = RegisterResult {
				reg: peer_addr,
				dev,
				dmap,
				relay: None,
				client_id: 500,
				sid: 1234,
			};
			let camera = tokio::spawn(drive_device_initiated(peer, d_addr, "local"));
			let res = t_timeout(T, discovery.remote(&reg)).await;
			assert_eq!(res.expect(known).expect(known).camera_id, 7);
			camera.await.unwrap();
		}
	}

	#[tokio::test]
	async fn a_silent_relay_does_not_hold_back_a_camera_that_dials_us() {
		let (peer, peer_addr) = scripted_peer().await;
		let (_silent, relay) = scripted_peer().await;
		let discovery = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: peer_addr,
			dev: Some(peer_addr),
			dmap: None,
			relay: Some(relay),
			client_id: 500,
			sid: 1234,
		};
		let d_addr = loopback_of(&discovery.discoverer);
		let camera = tokio::spawn(drive_device_initiated(peer, d_addr, "local"));
		let found = t_timeout(T, async {
			tokio::select! {
				biased;
				found = discovery.relay(&reg) => found,
				found = discovery.remote(&reg) => found,
			}
		});
		assert_eq!(found.await.expect("in time").unwrap().addr, peer_addr);
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn discovery_relay_errors_without_relay_addr() {
		let discovery = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let r = t_timeout(T, discovery.relay(&reg)).await.unwrap();
		assert!(matches!(r, Err(Error::NoDev)), "got {r:?}");
	}

	#[tokio::test]
	async fn discovery_map_times_out_without_incoming_packet() {
		tokio::time::pause();
		let discovery = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: Some("127.0.0.1:9999".parse().unwrap()),
			relay: None,
			client_id: 1,
			sid: 42,
		};
		let fut = discovery.map(&reg);
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(30)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
	}

	#[tokio::test(start_paused = true)]
	async fn discovery_local_times_out_when_no_camera_answers() {
		let (_silent, addr) = scripted_peer().await;
		let d = Discovery::new(false).await.unwrap();
		let r = d.local_to("U", vec![addr]).await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
	}

	/// A refused login is a sign of a camera too.
	#[tokio::test]
	async fn check_tcp_wants_an_answer_to_its_login() {
		let discovery = Discovery::new(false).await.unwrap();
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		for answers in [true, false] {
			let camera = async {
				let (stream, _) = listener.accept().await.unwrap();
				if answers {
					let codec = BcCodex::new(Credentials::new("admin", None::<String>), false);
					let mut camera = Framed::new(stream, codec);
					let mut meta = camera.next().await.unwrap().unwrap().meta;
					assert_eq!(meta.msg_id, MSG_ID_LOGIN);
					(meta.response_code, meta.class) = (400, 0x6414);
					camera.send(Bc::new(meta, None, None)).await.unwrap();
				}
			};
			let check = t_timeout(T, discovery.check_tcp(addr, 0, TCP_WAIT));
			let (found, ()) = tokio::join!(check, camera);
			let found = found.unwrap();
			assert_eq!(found.is_ok(), answers, "{found:?}");
		}

		// Bound, but nobody listens.
		let closed = tokio::net::TcpSocket::new_v4().unwrap();
		closed.bind("127.0.0.1:0".parse().unwrap()).unwrap();
		let addr = closed.local_addr().unwrap();
		let found = t_timeout(T, discovery.check_tcp(addr, 0, TCP_WAIT)).await;
		assert!(matches!(found, Ok(Err(Error::Io(_)))), "{found:?}");
	}

	/// The reader drops what a full subscriber cannot take, so a flood of one tid delays no other.
	#[tokio::test]
	async fn discoverer_reader_survives_same_tid_flood() {
		let (peer, _) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();
		let _flooded = d.subscribe(1).await.unwrap();
		let mut other = d.subscribe(2).await.unwrap();
		let beat = |tid| {
			let payload = UdpXml::C2dHb(C2dHb { cid: 0, did: 0 });
			BcUdp::Discovery(UdpDiscovery { tid, payload })
		};
		for _ in 0..200 {
			peer_send(&peer, beat(1), loopback_of(&d)).await;
		}
		peer_send(&peer, beat(2), loopback_of(&d)).await;
		let (got, _) = t_timeout(T, other.recv())
			.await
			.expect("the reader waits for the flooded subscriber")
			.unwrap()
			.unwrap();
		assert_eq!(got.tid, 2);
	}
}
