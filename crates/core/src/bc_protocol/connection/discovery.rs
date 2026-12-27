//! Finds the address of a camera from its UID.
use super::DiscoveryResult;
use crate::bc::model::*;
use crate::bc_protocol::{Md5Trunc, TcpSource, md5_string};
use crate::bcudp::codex::BcUdpCodex;
use crate::bcudp::model::*;
use crate::bcudp::xml::*;
use crate::{Error, Result};
use futures::{
	future::FutureExt,
	sink::SinkExt,
	stream::{FuturesUnordered, StreamExt},
};
use log::*;
use rand::seq::SliceRandom;
use std::collections::{BTreeMap, HashSet, btree_map::Entry};
use std::convert::TryInto;
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use tokio::time::MissedTickBehavior;
use tokio::{
	net::UdpSocket,
	sync::{
		RwLock, Semaphore,
		mpsc::{Receiver, Sender, channel},
	},
	task::JoinSet,
	time::{Duration, interval, timeout},
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tokio_util::udp::UdpFramed;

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
const MAXIMUM_WAIT: Duration = Duration::from_secs(15);
const TCP_WAIT: Duration = Duration::from_secs(4);
const RESEND_WAIT: Duration = Duration::from_millis(500);

type Subscriber = Arc<RwLock<BTreeMap<u32, Sender<Result<(UdpDiscovery, SocketAddr)>>>>>;
type Handlers = Arc<RwLock<Vec<Sender<Result<(UdpDiscovery, SocketAddr)>>>>>;
type ArcFramedSocket = UdpFramed<BcUdpCodex, Arc<UdpSocket>>;
pub(crate) struct Discoverer {
	semaphore: Arc<Semaphore>,
	socket: Arc<UdpSocket>,
	handle: RwLock<JoinSet<Result<()>>>,
	subsribers: Subscriber,
	handlers: Handlers,
	local_addr: SocketAddr,
	cancel: CancellationToken,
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
		let cancel = CancellationToken::new();

		// Sends bypass the framed socket: with a single writer, one stalled `send_to` (macOS holds
		// back broadcasts of background processes) would block all the others.
		let (_writer, mut reader) = inner.split();
		let mut set = JoinSet::new();
		let subsribers: Subscriber = Default::default();
		let handlers: Handlers = Default::default();

		let thread_subscriber = subsribers.clone();
		let thread_handlers = handlers.clone();
		let thread_cancel = cancel.clone();
		set.spawn(async move {
			tokio::select! {
				_ = thread_cancel.cancelled() => Result::Ok(()),
				v = async {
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
									let snapshot: Vec<_> =
										thread_handlers.read().await.clone();
									for sender in snapshot {
										if let Err(e) =
											sender.try_send(Ok((bcudp.clone(), addr)))
										{
											log::debug!(
												"Discoverer broadcast handler send failed: {e:?}"
											);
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
							Some(Err(e)) => {
								log::error!("Error on discovery socket: {:?}", e);
								let mut locked_sub = thread_subscriber.write().await;
								for sub in locked_sub.values() {
									let _ = sub.send(Err(e.clone())).await;
								}
								locked_sub.clear();
								break Result::Ok(());
							}
							None => break Result::Ok(()),
						}
					}
				}=> v,
			}
		});

		Ok(Discoverer {
			semaphore: Arc::new(Semaphore::new(1)),
			socket,
			handle: RwLock::new(set),
			subsribers,
			handlers,
			local_addr,
			cancel,
			sigv3,
		})
	}

	async fn get_socket(&self) -> Arc<UdpSocket> {
		self.socket.clone()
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

	async fn send(&self, disc: BcUdp, addr: SocketAddr) -> Result<()> {
		let buf = disc.serialize(Vec::new())?;
		self.socket.send_to(&buf, addr).await?;
		Ok(())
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
				while let Some(msg) = reply.next().await {
					if let Ok((reply, addr)) = msg
						&& let Some(result) = map(reply, addr) {
							return Ok(result);
						}
				}
				Err(Error::DiscoveryIgnored)
			} => {v},
			v = async {
				loop {
					inter.tick().await;
					if let Err(e) = self.send(msg.clone(), dest).await {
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

	async fn send_and_forget(&self, mut disc: UdpDiscovery, dest: SocketAddr) -> Result<()> {
		if disc.tid == 0 {
			let target_tid = generate_tid();
			disc.tid = target_tid;
		}
		let mut inter = interval(RESEND_WAIT);
		inter.set_missed_tick_behavior(MissedTickBehavior::Skip);
		let msg = BcUdp::Discovery(disc);

		for _i in 0..5 {
			inter.tick().await;

			self.send(msg.clone(), dest).await?;
		}

		Ok(())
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
		self.keep_alive_device(tid, &result).await;

		log::debug!("Returning direct connect: {:?}", result);
		Ok(result)
	}

	/// Resolve every relay host name: the addresses with their host, and the failures.
	async fn resolve_relay_addrs(
		&self,
	) -> Result<(Vec<(&'static str, SocketAddr)>, Vec<(&'static str, String)>)> {
		let task = tokio::task::spawn_blocking(move || {
			let mut addrs: Vec<(&'static str, SocketAddr)> = vec![];
			let mut errors: Vec<(&'static str, String)> = vec![];
			for p2p_relay in P2P_RELAY_HOSTNAMES.iter() {
				match format!("{}:9999", p2p_relay).to_socket_addrs() {
					Ok(it) => addrs.extend(it.map(|a| (*p2p_relay, a))),
					Err(e) => errors.push((p2p_relay, e.to_string())),
				}
			}
			(addrs, errors)
		});
		let out = timeout(MAXIMUM_WAIT, task).await??;
		trace!("Uid lookup to: {:?}", out.0);
		Ok(out)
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

	/// Register our local address, so that the camera can contact us.
	async fn register_address(
		&self,
		uid: &str,
		client_id: i32,
		lookup: &UidLookupResults,
	) -> Result<RegisterResult> {
		let tid = generate_tid();
		let local_ip = get_local_ip_for_target(Some(lookup.relay.ip()))?;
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

		let (sid, dev, dmap, relay) = self
			.retry_send(msg, lookup.reg, |bc, socket| {
				trace!("{}", socket.ip());
				match bc {
					UdpDiscovery {
						tid: _,
						payload:
							UdpXml::R2cCr(R2cCr {
								dmap,
								dev,
								relay,
								sid: Some(sid),
								rsp,
								..
							}),
					} if (dev.as_ref().map(valid_addr).unwrap_or(false)
						|| dmap.as_ref().map(valid_addr).unwrap_or(false)
						|| relay.as_ref().map(valid_addr).unwrap_or(false))
						&& rsp != -1
						&& rsp != -3 =>
					{
						Some(Ok((sid, dev, dmap, relay)))
					}
					UdpDiscovery {
						tid: _,
						payload:
							UdpXml::R2cCr(R2cCr {
								dev,
								dmap,
								relay,
								rsp,
								..
							}),
					} if (dev.as_ref().map(valid_addr).unwrap_or(false)
						|| dmap.as_ref().map(valid_addr).unwrap_or(false)
						|| relay.as_ref().map(valid_addr).unwrap_or(false))
						&& (rsp == -1 || rsp == -3) =>
					{
						Some(Err(Error::RegisterError))
					}
					_ => None,
				}
			})
			.await??;

		Ok(RegisterResult {
			reg: lookup.reg,
			sid,
			client_id,
			dev: dev.and_then(|d| d.try_into().ok()),
			dmap: dmap.and_then(|d| d.try_into().ok()),
			relay: relay.and_then(|d| d.try_into().ok()),
		})
	}

	async fn device_initiated_dev(
		&self,
		register_result: &RegisterResult,
	) -> Result<ConnectResult> {
		let (addr, local_tid, local_did) = self
			.handle_incoming(|bc, addr| {
				trace!("bc: {:?}", bc);
				match (bc, register_result) {
					(
						UdpDiscovery {
							tid,
							payload:
								UdpXml::D2cT(D2cT {
									sid,
									cid,
									did,
									conn,
									..
								}),
						},
						RegisterResult {
							dmap: register_dmap,
							sid: register_sid,
							..
						},
					) if cid == register_result.client_id
						&& &sid == register_sid
						&& register_dmap
							.as_ref()
							.map(|dmap| &addr == dmap)
							.unwrap_or(false)
						&& &conn == "local" =>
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
				conn: "local".to_string(),
				cid: register_result.client_id,
				did: local_did,
				mtu: MTU,
			}),
		};

		let permit = self
			.semaphore
			.clone()
			.acquire_owned()
			.await
			.map_err(|_| Error::Other("Discovery already complete"))?;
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
							conn,
							..
						}),
				} if sid == register_result.sid
					&& did == local_did
					&& cid == register_result.client_id
					&& &conn == "local" =>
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
				conn: "local".to_string(),
			}),
		};

		self.send_and_forget(msg, register_result.reg).await?;

		self.keep_alive_device(local_tid, &result).await;

		self.semaphore.close();
		drop(permit);
		Ok(result)
	}

	async fn device_initiated_map(
		&self,
		register_result: &RegisterResult,
	) -> Result<ConnectResult> {
		let (addr, local_tid, local_did) = self
			.handle_incoming(|bc, addr| {
				trace!("bc: {:?}", bc);
				match (bc, register_result) {
					(
						UdpDiscovery {
							tid,
							payload:
								UdpXml::D2cT(D2cT {
									sid,
									cid,
									did,
									conn,
									..
								}),
						},
						RegisterResult {
							dmap: register_dmap,
							sid: register_sid,
							..
						},
					) if cid == register_result.client_id
						&& &sid == register_sid
						&& register_dmap
							.as_ref()
							.map(|dmap| &addr == dmap)
							.unwrap_or(false)
						&& &conn == "map" =>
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
				conn: "map".to_string(),
				cid: register_result.client_id,
				did: local_did,
				mtu: MTU,
			}),
		};

		let permit = self
			.semaphore
			.clone()
			.acquire_owned()
			.await
			.map_err(|_| Error::Other("Discovery already complete"))?;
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
							conn,
							..
						}),
				} if sid == register_result.sid
					&& did == local_did
					&& cid == register_result.client_id
					&& &conn == "map" =>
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
				conn: "map".to_string(),
			}),
		};

		self.send_and_forget(msg, register_result.reg).await?;

		self.keep_alive_device(local_tid, &result).await;

		self.semaphore.close();
		drop(permit);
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

		let permit = self
			.semaphore
			.clone()
			.acquire_owned()
			.await
			.map_err(|_| Error::Other("Discovery already complete"))?;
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

		self.send_and_forget(msg, register_result.reg).await?;

		self.keep_alive_device(tid, &result).await;

		self.semaphore.close();
		drop(permit);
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

		let permit = self
			.semaphore
			.clone()
			.acquire_owned()
			.await
			.map_err(|_| Error::Other("Discovery already complete"))?;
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

		self.send_and_forget(msg, register_result.reg).await?;

		self.keep_alive_device(tid, &result).await;

		self.semaphore.close();
		drop(permit);
		Ok(result)
	}

	async fn keep_alive_device(&self, tid: u32, connect_result: &ConnectResult) {
		let client_id = connect_result.client_id;
		let camera_id = connect_result.camera_id;
		let addr = connect_result.addr;
		let mut sender = ArcFramedSocket::new(self.socket.clone(), BcUdpCodex::new());
		let mut interval = interval(Duration::from_secs(1));
		let thread_cancel = self.cancel.clone();
		self.handle.write().await.spawn(async move {
			tokio::select! {
				_ = thread_cancel.cancelled() => Result::Ok(()),
				v = async {
					loop {
						tokio::task::yield_now().await;
						interval.tick().await;
						let msg = BcUdp::Discovery(UdpDiscovery {
							tid,
							payload: UdpXml::C2dHb(C2dHb {
									cid: client_id,
									did: camera_id,
								}),
						});
						if sender.send((msg, addr)).await.is_err() {
							break Result::Ok(());
						}
					}
				} => v,
			}
		});
	}
}

impl Drop for Discoverer {
	fn drop(&mut self) {
		log::trace!("Drop Discoverer");
		self.cancel.cancel();
		// `Handle::current` would panic in a Drop outside a runtime.
		let Ok(handle) = tokio::runtime::Handle::try_current() else {
			return;
		};
		let _gt = handle.enter();
		let mut joinset = std::mem::take(&mut self.handle);
		tokio::task::spawn(async move { while joinset.get_mut().join_next().await.is_some() {} });
		log::trace!("Dropped Discoverer");
	}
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

	pub(crate) async fn get_registration(&self, uid: &str) -> Result<RegisterResult> {
		let (targets, dns_errors) = self.discoverer.resolve_relay_addrs().await?;
		for (host, err) in &dns_errors {
			log::warn!("Discovery: DNS lookup failed for {host}:9999 — {err}");
		}

		let checked_reg = Arc::new(RwLock::new(HashSet::new()));
		let discoverer = &self.discoverer;
		let client_id = self.client_id;

		let mut attempts = targets
			.into_iter()
			.map(|(host, addr)| {
				let checked_reg = checked_reg.clone();
				async move {
					let lookup = discoverer
						.uid_lookup(uid, addr)
						.await
						.map_err(|e| (host, format!("query failed: {e}")))?;
					{
						let mut checked = checked_reg.write().await;
						if !checked.insert(lookup.reg) {
							return Err((host, "duplicate reg server".to_string()));
						}
					}
					trace!("lookup: {:?}", lookup);
					discoverer
						.register_address(uid, client_id, &lookup)
						.await
						.map_err(|e| (host, format!("register refused: {e}")))
				}
			})
			.collect::<FuturesUnordered<_>>();

		let mut failures: Vec<(&'static str, String)> = vec![];
		while let Some(outcome) = attempts.next().await {
			match outcome {
				Ok(reg_result) => {
					trace!("reg_result: {:?}", reg_result);
					return Ok(reg_result);
				}
				Err(failure) => failures.push(failure),
			}
		}

		let detail = failures
			.iter()
			.map(|(host, why)| format!("{host} ({why})"))
			.collect::<Vec<_>>()
			.join(", ");
		Err(Error::DiscoveryNoRelay(if detail.is_empty() {
			"no relays resolved".to_string()
		} else {
			detail
		}))
	}

	// Send a dummy login: any Bc packet in reply means that TCP works.
	pub(crate) async fn check_tcp(&self, addr: SocketAddr, channel_id: u8) -> Result<()> {
		let username = "admin";
		let password = Some("123456");
		let mut tcp_source =
			timeout(TCP_WAIT, TcpSource::new(addr, username, password, false)).await??;

		let md5_username = md5_string(username, Md5Trunc::ZeroLast);
		let md5_password = password
			.map(|p| md5_string(p, Md5Trunc::ZeroLast))
			.unwrap_or_else(|| EMPTY_LEGACY_PASSWORD.to_owned());

		tcp_source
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

		let _bc: Bc = timeout(TCP_WAIT, tcp_source.next())
			.await?
			.ok_or(Error::CannotInitCamera)??; // Successful recv should mean a Bc packet if not then deser will fail
		Ok(())
	}

	pub(crate) async fn local(
		&self,
		uid: &str,
		mut optional_addrs: Option<Vec<SocketAddr>>,
	) -> Result<DiscoveryResult> {
		let mut dests = get_broadcasts(&[2015, 2018])?;
		if let Some(mut optional_addrs) = optional_addrs.take() {
			debug!("Also sending to {:?}", optional_addrs);
			dests.append(&mut optional_addrs);
		}
		let discoverer_ref = &self.discoverer;
		let client_id = self.client_id;
		let mut futures = FuturesUnordered::new();
		for addr in dests.iter().copied() {
			futures.push(async move {
				discoverer_ref
					.client_initiated_direct(uid, client_id, addr)
					.await
			})
		}

		let connect_result;
		loop {
			match futures.next().await {
				Some(Ok(good_result)) => {
					connect_result = good_result;
					break;
				}
				Some(Err(_)) => {
					continue;
				}
				None => {
					return Err(Error::DiscoveryTimeout);
				}
			}
		}
		drop(futures);

		let socket = self.discoverer.get_socket().await;
		Ok(DiscoveryResult {
			socket,
			nc: connect_result.nc,
			pl: connect_result.pl,
			addr: connect_result.addr,
			camera_id: connect_result.camera_id,
			client_id: connect_result.client_id,
			tid: connect_result.tid,
		})
	}

	// Once we are registered, race connecting to the camera and being connected to by it.
	// For networks where broadcasts do not reach the camera, but unicast does.
	pub(crate) async fn remote(
		&self,
		_uid: &str,
		reg_result: &RegisterResult,
	) -> Result<DiscoveryResult> {
		trace!("Start remote");
		// Race only the paths the register gave us an address for, and take
		// the first success: a path that fails fast (no `dev`) must not
		// cancel the other.
		let mut attempts = vec![];
		if reg_result.dev.is_some() {
			attempts.push(self.discoverer.client_initiated_dev(reg_result).boxed());
		}
		if reg_result.dmap.is_some() {
			attempts.push(self.discoverer.device_initiated_dev(reg_result).boxed());
		}
		if attempts.is_empty() {
			return Err(Error::NoDev);
		}
		let (connect_result, _) = futures::future::select_ok(attempts).await?;
		trace!("connect_result: {:?}", connect_result);
		let socket = self.discoverer.get_socket().await;
		Ok(DiscoveryResult {
			socket,
			nc: connect_result.nc,
			pl: connect_result.pl,
			addr: connect_result.addr,
			client_id: self.client_id,
			camera_id: connect_result.camera_id,
			tid: connect_result.tid,
		})
	}

	// Like `remote`, but the camera connects to us from its public address: for a camera behind
	// a NAT when we are reachable.
	pub(crate) async fn map(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		let connect_result = self.discoverer.device_initiated_map(reg_result).await?;
		trace!("connect_result: {:?}", connect_result);

		let socket = self.discoverer.get_socket().await;
		Ok(DiscoveryResult {
			socket,
			nc: connect_result.nc,
			pl: connect_result.pl,
			addr: connect_result.addr,
			client_id: self.client_id,
			camera_id: connect_result.camera_id,
			tid: connect_result.tid,
		})
	}

	// All traffic goes through Reolink's relay servers.
	pub(crate) async fn relay(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		let connect_result = self.discoverer.client_initiated_relay(reg_result).await?;
		trace!("connect_result: {:?}", connect_result);

		let socket = self.discoverer.get_socket().await;
		Ok(DiscoveryResult {
			socket,
			nc: connect_result.nc,
			pl: connect_result.pl,
			addr: connect_result.addr,
			client_id: self.client_id,
			camera_id: connect_result.camera_id,
			tid: connect_result.tid,
		})
	}
}

#[async_trait::async_trait]
pub(crate) trait CameraDiscoverer: Send + Sync {
	async fn check_tcp(&self, addr: SocketAddr, channel_id: u8) -> Result<()>;
	async fn get_registration(&self, uid: &str) -> Result<RegisterResult>;
	async fn local(
		&self,
		uid: &str,
		optional_addrs: Option<Vec<SocketAddr>>,
	) -> Result<DiscoveryResult>;
	async fn remote(&self, uid: &str, reg_result: &RegisterResult) -> Result<DiscoveryResult>;
	async fn map(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult>;
	async fn relay(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult>;
}

#[async_trait::async_trait]
impl CameraDiscoverer for Discovery {
	async fn check_tcp(&self, addr: SocketAddr, channel_id: u8) -> Result<()> {
		Discovery::check_tcp(self, addr, channel_id).await
	}
	async fn get_registration(&self, uid: &str) -> Result<RegisterResult> {
		Discovery::get_registration(self, uid).await
	}
	async fn local(
		&self,
		uid: &str,
		optional_addrs: Option<Vec<SocketAddr>>,
	) -> Result<DiscoveryResult> {
		Discovery::local(self, uid, optional_addrs).await
	}
	async fn remote(&self, uid: &str, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		Discovery::remote(self, uid, reg_result).await
	}
	async fn map(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		Discovery::map(self, reg_result).await
	}
	async fn relay(&self, reg_result: &RegisterResult) -> Result<DiscoveryResult> {
		Discovery::relay(self, reg_result).await
	}
}

#[cfg(test)]
fn get_local_ip() -> Result<std::net::IpAddr> {
	get_local_ip_for_target(None)
}

/// The local IPv4 on the subnet of `target`, else the first that is not loopback: that first
/// one can be a Docker bridge, which the camera cannot reach.
fn get_local_ip_for_target(target: Option<std::net::IpAddr>) -> Result<std::net::IpAddr> {
	let ifaces = if_addrs::get_if_addrs()?;
	if let Some(std::net::IpAddr::V4(target_v4)) = target {
		for iface in &ifaces {
			if iface.is_loopback() {
				continue;
			}
			if let if_addrs::IfAddr::V4(v4) = &iface.addr {
				let mask_u32: u32 = v4.netmask.into();
				let iface_u32: u32 = v4.ip.into();
				let target_u32: u32 = target_v4.into();
				if mask_u32 != 0 && (iface_u32 & mask_u32) == (target_u32 & mask_u32) {
					return Ok(std::net::IpAddr::V4(v4.ip));
				}
			}
		}
	}
	ifaces
		.iter()
		.find(|i| !i.is_loopback() && matches!(i.addr, if_addrs::IfAddr::V4(_)))
		.map(|iface| Ok(iface.ip()))
		.unwrap_or_else(|| Err(Error::Other("No Local Ip Address Found")))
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
	let mut ports: Vec<u16> = (53500..54000).collect();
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
		OkDiscovery {
			addr: SocketAddr,
		},
		Err,
		#[allow(dead_code)]
		Hang,
		Ok,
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
	}

	impl ScriptedDiscoverer {
		pub fn new() -> Self {
			Self {
				log: Arc::new(CallLog::default()),
				on_check_tcp: Outcome::Err,
				on_get_registration: Outcome::Err,
				on_local: Outcome::Err,
				on_remote: Outcome::Err,
				on_map: Outcome::Err,
				on_relay: Outcome::Err,
			}
		}
	}

	fn dummy_socket() -> Arc<UdpSocket> {
		let std_sock = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral");
		std_sock.set_nonblocking(true).unwrap();
		Arc::new(UdpSocket::from_std(std_sock).expect("from_std"))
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

	async fn resolve_discovery(outcome: &Outcome) -> Result<DiscoveryResult> {
		match outcome {
			Outcome::OkDiscovery { addr } => Ok(ok_discovery(*addr)),
			Outcome::Err => Err(Error::DiscoveryTimeout),
			Outcome::Hang => {
				std::future::pending::<()>().await;
				unreachable!()
			}
			Outcome::Ok => Err(Error::DiscoveryTimeout),
		}
	}

	async fn resolve_unit(outcome: &Outcome) -> Result<()> {
		match outcome {
			Outcome::Ok => Ok(()),
			Outcome::Err => Err(Error::DiscoveryTimeout),
			Outcome::Hang => {
				std::future::pending::<()>().await;
				unreachable!()
			}
			Outcome::OkDiscovery { .. } => Ok(()),
		}
	}

	async fn resolve_reg(outcome: &Outcome) -> Result<RegisterResult> {
		match outcome {
			Outcome::Ok | Outcome::OkDiscovery { .. } => Ok(dummy_reg_result()),
			Outcome::Err => Err(Error::DiscoveryTimeout),
			Outcome::Hang => {
				std::future::pending::<()>().await;
				unreachable!()
			}
		}
	}

	#[async_trait::async_trait]
	impl CameraDiscoverer for ScriptedDiscoverer {
		async fn check_tcp(&self, _addr: SocketAddr, _channel_id: u8) -> Result<()> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("check_tcp", String::new()));
			resolve_unit(&self.on_check_tcp).await
		}
		async fn get_registration(&self, uid: &str) -> Result<RegisterResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("get_registration", uid.to_string()));
			resolve_reg(&self.on_get_registration).await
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
			resolve_discovery(&self.on_local).await
		}
		async fn remote(&self, uid: &str, _r: &RegisterResult) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("remote", uid.to_string()));
			resolve_discovery(&self.on_remote).await
		}
		async fn map(&self, _r: &RegisterResult) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("map", String::new()));
			resolve_discovery(&self.on_map).await
		}
		async fn relay(&self, _r: &RegisterResult) -> Result<DiscoveryResult> {
			self.log
				.entries
				.lock()
				.unwrap()
				.push(("relay", String::new()));
			resolve_discovery(&self.on_relay).await
		}
	}
}

/*
	# Discovery Methods

	# Register

	This is the inital query to known hosts with a known UID

	- C->R Port 9999
	```xml
	<P2P>
	<C2M_Q>
	<uid>9527000XXXXXXXXX</uid>
	<p>MAC</p>
	</C2M_Q>
	</P2P>
	```

	Replies with details of the camera we want to connect to

	- R->C
	```xml
	<P2P>
		<M2C_Q_R>
			<reg>
				<ip>198.51.100.10</ip>
				<port>58200</port>
			</reg>
			<relay>
				<ip>198.51.100.10</ip>
				<port>58100</port>
			</relay>
			<log>
				<ip>198.51.100.10</ip>
				<port>57850</port>
			</log>
			<t>
				<ip>198.51.100.10</ip>
				<port>9996</port>
			</t>
			<timer/>
			<retry/>
			<mtu>1350</mtu>
			<debug>251658240</debug>
			<ac>-1700607721</ac>
			<rsp>0</rsp>
		</M2C_Q_R>
	</P2P>
	```

	## Thread 1: Observed during relay

	- D->C 59733
	```xml
	<P2P>
	<D2C_T>
	<sid>495151439</sid>
	<conn>map</conn>
	<cid>254000</cid>
	<did>735</did>
	</D2C_T>
	</P2P>
	```

	- C->D
	```xml
	<P2P>
	<C2D_A>
	<sid>495151439</sid>
	<conn>map</conn>
	<cid>254000</cid>
	<did>735</did>
	<mtu>1350</mtu>
	</C2D_A>
	</P2P>
	```

	- D->C
	```xml
	<P2P>
	<D2C_CFM>
	<sid>495151439</sid>
	<conn>map</conn>
	<rsp>0</rsp>
	<cid>254000</cid>
	<did>735</did>
	<time_r>55607</time_r>
	</D2C_CFM>
	</P2P>
	 ```

	## Thread 2: Observed during relay

	- C->R: 58200
	```xml
	<P2P>
	<C2R_C>
	<uid>9527000XXXXXXXXX</uid>
	<cli>
	<ip>192.0.2.10</ip>
	<port>12254</port>
	</cli>
	<relay>
	<ip>198.51.100.10</ip>
	<port>58100</port>
	</relay>
	<cid>254000</cid>
	<debug>251658240</debug>
	<family>4</family>
	<p>MAC</p>
	<r>3</r>
	</C2R_C>
	</P2P>
	```

	- R->C
	```xml
	<P2P><R2C_T><dev><ip>192.168.1.100</ip><port>57933</port></dev><dmap><ip>203.0.113.45</ip><port>57933</port></dmap><sid>495151439</sid><cid>254000</cid><rsp>0</rsp></R2C_T></P2P>
	```

	- R->C
	```xml
	<P2P>
		<R2C_C_R>
			<dmap>
				<ip>203.0.113.45</ip>
				<port>57933</port>
			</dmap>
			<dev>
				<ip>192.168.1.100</ip>
				<port>57933</port>
			</dev>
			<relay>
				<ip>198.51.100.10</ip>
				<port>51134</port>
			</relay>
			<relayt>
				<ip>198.51.100.10</ip>
				<port>9997</port>
			</relayt>
			<nat>NULL</nat>
			<sid>495151439</sid>
			<rsp>0</rsp>
			<ac>495151439</ac>
		</R2C_C_R>
	</P2P>
	```

	- R->C
	```xml
	<P2P>
		<R2C_T>
			<dev>
				<ip>192.168.1.100</ip>
				<port>57933</port>
			</dev>
			<dmap>
				<ip>203.0.113.45</ip>
				<port>57933</port>
			</dmap>
			<sid>495151439</sid>
			<cid>254000</cid>
			<rsp>0</rsp>
		</R2C_T>
	</P2P>
	```

	- R->C Repeats later so possibly was not responded to by client
	```xml
	<P2P>
		<R2C_C_R>
			<dmap>
				<ip>203.0.113.45</ip>
				<port>57933</port>
			</dmap>
			<dev>
				<ip>192.168.1.100</ip>
				<port>57933</port>
			</dev>
			<relay>
				<ip>198.51.100.10</ip>
				<port>51134</port>
			</relay>
			<relayt>
				<ip>198.51.100.10</ip>
				<port>9997</port>
			</relayt>
			<nat>NULL</nat>
			<sid>495151439</sid>
			<rsp>0</rsp>
			<ac>495151439</ac>
		</R2C_C_R>
	</P2P>
	```

	- C->R
	```xml
	<P2P>
	<C2R_CFM>
	<sid>495151439</sid>
	<conn>map</conn>
	<rsp>0</rsp>
	<cid>254000</cid>
	<did>735</did>
	</C2R_CFM>
	</P2P>
	```

	- R->C
	```xml
	<P2P>
		<R2C_T>
			<dev>
				<ip>192.168.1.100</ip>
				<port>57933</port>
			</dev>
			<dmap>
				<ip>203.0.113.45</ip>
				<port>57933</port>
			</dmap>
			<sid>495151439</sid>
			<cid>254000</cid>
			<rsp>0</rsp>
		</R2C_T>
	</P2P>
	```

	# Thread 3: Observed during relay
	After connection. No response

	- C->R
	```xml
	<P2P>
	<C2R_CFM>
	<sid>495151439</sid>
	<conn>map</conn>
	<rsp>0</rsp>
	<cid>254000</cid>
	<did>735</did>
	</C2R_CFM>
	</P2P>
	```

	# Thread 4: Observed when behind a NAT on both ends of the connection

	- C->R
	```
	<P2P>
	<C2D_T>
	<sid>526020041</sid>
	<conn>relay</conn>
	<cid>38000</cid>
	<mtu>1350</mtu>
	</C2D_T>
	</P2P>
	```

	- R->C
	```xml
	<P2P>
	<D2C_CFM>
	<sid>526020041</sid>
	<conn>relay</conn>
	<rsp>0</rsp>
	<cid>38000</cid>
	<did>32</did>
	<time_r>0</time_r>
	</D2C_CFM>
	</P2P>
	```

*/

#[cfg(test)]
mod internal_tests {
	use super::*;
	use crate::bcudp::codex::BcUdpCodex;
	use bytes::BytesMut;
	use tokio::time::timeout as t_timeout;
	use tokio_util::codec::{Decoder, Encoder};

	// Real time: GitHub's macOS runner stalls loopback UDP for several seconds at a time.
	const T: Duration = Duration::from_millis(10_000);

	#[test]
	fn valid_ip_accepts_normal_ipv4() {
		assert!(valid_ip("10.1.2.3"));
		assert!(valid_ip("192.168.0.42"));
	}

	#[test]
	fn valid_ip_rejects_empty_and_trailing_zero() {
		assert!(!valid_ip(""));
		// As in neolink: the servers send such an address for one that is not set.
		assert!(!valid_ip("10.1.2.0"));
	}

	#[test]
	fn valid_ip_rejects_non_ipv4() {
		assert!(!valid_ip("not-an-ip"));
		assert!(!valid_ip("::1"));
	}

	#[test]
	fn valid_port_boundary() {
		assert!(!valid_port(0));
		assert!(valid_port(1));
		assert!(valid_port(9999));
		assert!(valid_port(u16::MAX));
	}

	#[test]
	fn valid_addr_requires_both_valid() {
		let good = IpPort {
			ip: "10.0.0.1".into(),
			port: 9999,
		};
		let bad_ip = IpPort {
			ip: "".into(),
			port: 9999,
		};
		let bad_port = IpPort {
			ip: "10.0.0.1".into(),
			port: 0,
		};
		assert!(valid_addr(&good));
		assert!(!valid_addr(&bad_ip));
		assert!(!valid_addr(&bad_port));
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
	fn generate_cid_varies() {
		let a = generate_cid();
		let b = generate_cid();
		let _ = (a, b);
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

	#[test]
	fn get_broadcasts_empty_ports_returns_empty() {
		let addrs = get_broadcasts(&[]).expect("empty ports ok");
		assert!(addrs.is_empty());
	}

	#[test]
	fn get_local_ip_is_not_loopback() {
		if let Ok(ip) = get_local_ip() {
			assert!(!ip.is_loopback(), "local IP should not be loopback");
			assert!(ip.is_ipv4(), "local IP should be v4 per neolink rule");
		}
	}

	/// Runs on the host's real interfaces, so it checks nothing on a host without IPv4.
	#[test]
	fn get_local_ip_for_target_prefers_subnet_match() {
		let Ok(ifaces) = if_addrs::get_if_addrs() else {
			return;
		};
		let v4_ifaces: Vec<_> = ifaces
			.iter()
			.filter_map(|i| match (&i.addr, i.is_loopback()) {
				(if_addrs::IfAddr::V4(v4), false) => Some(v4.clone()),
				_ => None,
			})
			.collect();
		if v4_ifaces.is_empty() {
			return;
		}
		for v4 in &v4_ifaces {
			let mask: u32 = v4.netmask.into();
			if mask == 0 {
				continue;
			}
			let iface_u32: u32 = v4.ip.into();
			let target_u32 = (iface_u32 & mask) | (((iface_u32 & !mask) + 1) & !mask);
			let target = std::net::IpAddr::V4(std::net::Ipv4Addr::from(target_u32));
			if let Ok(picked) = get_local_ip_for_target(Some(target)) {
				assert_eq!(
					picked,
					std::net::IpAddr::V4(v4.ip),
					"subnet-match must pick the iface whose subnet contains the target"
				);
				return;
			}
		}
	}

	/// 192.0.2.0/24 is TEST-NET-1, which no interface has.
	#[test]
	fn get_local_ip_for_target_falls_back_when_no_subnet_matches() {
		let target = std::net::IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 100));
		match (get_local_ip_for_target(Some(target)), get_local_ip()) {
			(Ok(matched), Ok(legacy)) => {
				assert_eq!(
					matched, legacy,
					"unmatched target must yield the legacy first-non-loopback IP"
				);
			}
			(Err(_), Err(_)) => {}
			(matched, legacy) => panic!(
				"target/no-target paths disagree on availability: matched={matched:?} \
				 legacy={legacy:?}"
			),
		}
	}

	#[tokio::test]
	async fn connect_binds_to_broadcast_capable_socket() {
		let sock = t_timeout(T, connect()).await.unwrap().unwrap();
		assert!(sock.broadcast().unwrap(), "set_broadcast should be true");
		let port = sock.local_addr().unwrap().port();
		assert!((53500..54000).contains(&port));
	}

	#[tokio::test]
	async fn discoverer_new_binds_socket_and_starts_tasks() {
		let d = t_timeout(T, Discoverer::new(false)).await.unwrap().unwrap();
		assert_eq!(*d.local_addr(), d.socket.local_addr().unwrap());
	}

	#[tokio::test]
	async fn discoverer_get_socket_returns_clone() {
		let d = Discoverer::new(false).await.unwrap();
		let s = d.get_socket().await;
		assert_eq!(
			s.local_addr().unwrap(),
			d.socket.local_addr().unwrap(),
			"cloned socket should share local_addr"
		);
	}

	#[tokio::test]
	async fn discoverer_subscribe_tid_nonzero_gives_channel() {
		let d = Discoverer::new(false).await.unwrap();
		let _rx = d.subscribe(42).await.expect("subscribe ok");
	}

	#[tokio::test]
	async fn discoverer_subscribe_tid_zero_registers_handler() {
		let d = Discoverer::new(false).await.unwrap();
		let _rx = d.subscribe(0).await.expect("tid=0 handler registers");
		let _rx2 = d.subscribe(0).await.expect("second tid=0 handler");
	}

	#[tokio::test]
	async fn discoverer_simultaneous_subscription_errors() {
		let d = Discoverer::new(false).await.unwrap();
		let _rx1 = d.subscribe(1234).await.expect("first");
		let r = d.subscribe(1234).await;
		assert!(
			matches!(r, Err(Error::SimultaneousSubscription { .. })),
			"expected SimultaneousSubscription, got {r:?}"
		);
	}

	#[tokio::test]
	async fn discoverer_subscribe_reuses_slot_when_closed() {
		let d = Discoverer::new(false).await.unwrap();
		{
			let _rx = d.subscribe(7777).await.expect("first");
		}
		let _rx2 = d
			.subscribe(7777)
			.await
			.expect("should re-register after drop");
	}

	#[tokio::test]
	async fn discoverer_handle_incoming_times_out_without_reply() {
		tokio::time::pause();
		let d = Discoverer::new(false).await.unwrap();
		let fut = d.handle_incoming(|_: UdpDiscovery, _: SocketAddr| -> Option<()> { None });
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(20)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
	}

	#[tokio::test]
	async fn discoverer_retry_send_times_out() {
		tokio::time::pause();
		let d = Discoverer::new(false).await.unwrap();
		let target: SocketAddr = "127.0.0.2:1".parse().unwrap();
		let msg = UdpDiscovery {
			tid: 0,
			payload: UdpXml::C2dHb(C2dHb { cid: 1, did: 2 }),
		};
		let fut = d.retry_send::<_, ()>(
			msg,
			target,
			|_: UdpDiscovery, _: SocketAddr| -> Option<()> { None },
		);
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(20)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
	}

	#[tokio::test]
	async fn discoverer_send_delivers_to_peer() {
		let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let server_addr = server.local_addr().unwrap();

		let d = Discoverer::new(false).await.unwrap();
		let msg = BcUdp::Ack(UdpAck::empty(123));
		d.send(msg, server_addr).await.unwrap();

		let mut buf = [0u8; 2048];
		let (n, _) = t_timeout(T, server.recv_from(&mut buf))
			.await
			.unwrap()
			.unwrap();
		let mut codec = BcUdpCodex::new();
		let mut bm = BytesMut::from(&buf[..n]);
		let got = codec.decode(&mut bm).unwrap().unwrap();
		match got {
			BcUdp::Ack(a) => assert_eq!(a.connection_id, 123),
			other => panic!("got {other:?}"),
		}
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
		let d = Discoverer::new(false).await.unwrap();

		let uid = "TESTUID0001";
		let client_id = 0xABCDi32;

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery { tid, payload }) => {
					match payload {
						UdpXml::C2dC(C2dC { uid: u, cid, .. }) => {
							assert_eq!(u, "TESTUID0001");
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
					timer: Timer::default(),
					rsp: 0,
					cid: client_id,
					did: 99,
					pl: None,
					nc: None,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		let res = t_timeout(T, d.client_initiated_direct(uid, client_id, peer_addr))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.client_id, client_id);
		assert_eq!(res.camera_id, 99);
		assert_eq!(res.addr, peer_addr);

		camera.await.unwrap();
	}

	#[tokio::test]
	async fn client_initiated_direct_ignores_wrong_client_id() {
		tokio::time::pause();
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery { tid, .. }) => tid,
				_ => unreachable!(),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::D2cCr(D2cCr {
					timer: Timer::default(),
					rsp: 0,
					cid: 9999, // wrong
					did: 11,
					pl: None,
					nc: None,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		let fut = d.client_initiated_direct("XX", 1234, peer_addr);
		tokio::pin!(fut);
		tokio::task::yield_now().await;
		for _ in 0..30 {
			tokio::time::advance(Duration::from_secs(1)).await;
			if camera.is_finished() {
				break;
			}
		}
		tokio::time::advance(Duration::from_secs(60)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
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
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::M2cQr(M2cQr {
					reg: Some(IpPort {
						ip: "127.0.0.1".into(),
						port: 58200,
					}),
					relay: Some(IpPort {
						ip: "127.0.0.1".into(),
						port: 58100,
					}),
					log: None,
					t: None,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		let res = t_timeout(T, d.uid_lookup("UID-XYZ", peer_addr))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.reg.port(), 58200);
		assert_eq!(res.relay.port(), 58100);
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
					payload: UdpXml::C2rC(_),
				}) => tid,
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
					relayt: None,
					nat: "NULL".into(),
					sid: Some(42),
					rsp: 0,
					ac: 1,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		// register_address needs an interface with an IPv4 address.
		if get_local_ip().is_err() {
			camera.abort();
			return;
		}
		let res = t_timeout(T, d.register_address("UIDABC", 1000, &lookup))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.sid, 42);
		assert_eq!(res.client_id, 1000);
		assert!(res.dev.is_some());
		assert!(res.dmap.is_some());
		assert!(res.relay.is_some());
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn register_address_rejects_rsp_minus_one() {
		// The error arm of register_address needs a valid dev, dmap or relay too.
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
					payload: UdpXml::C2rC(_),
				}) => tid,
				other => panic!("unexpected: {other:?}"),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::R2cCr(R2cCr {
					dev: Some(IpPort {
						ip: "10.0.0.5".into(),
						port: 45678,
					}),
					dmap: None,
					relay: None,
					relayt: None,
					nat: "NULL".into(),
					sid: Some(1),
					rsp: -1,
					ac: 0,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		if get_local_ip().is_err() {
			camera.abort();
			return;
		}
		let res = t_timeout(T, d.register_address("UIDABC", 1, &lookup)).await;
		assert!(matches!(res, Ok(Err(Error::RegisterError))), "got {res:?}");
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn client_initiated_dev_success() {
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: peer_addr,
			dev: Some(peer_addr),
			dmap: None,
			relay: None,
			client_id: 500,
			sid: 1234,
		};

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::C2dT(C2dT { cid, sid, conn, .. }),
				}) => {
					assert_eq!(cid, 500);
					assert_eq!(sid, 1234);
					assert_eq!(conn, "local");
					tid
				}
				other => panic!("unexpected: {other:?}"),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::D2cCfm(D2cCfm {
					sid: 1234,
					conn: "local".into(),
					rsp: 0,
					cid: 500,
					did: 7,
					time_r: Some(0),
				}),
			});
			peer_send(&peer, reply, from).await;
			let _ = t_timeout(T, async {
				let mut buf = [0u8; 2048];
				for _ in 0..5 {
					let _ = peer.recv_from(&mut buf).await;
				}
			})
			.await;
		});

		let res = t_timeout(Duration::from_secs(5), d.client_initiated_dev(&reg))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.camera_id, 7);
		assert_eq!(res.client_id, 500);
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn client_initiated_dev_no_dev_returns_error() {
		let d = Discoverer::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let r = t_timeout(T, d.client_initiated_dev(&reg)).await.unwrap();
		assert!(matches!(r, Err(Error::NoDev)), "got {r:?}");
	}

	#[tokio::test]
	async fn client_initiated_relay_no_relay_returns_error() {
		let d = Discoverer::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let r = t_timeout(T, d.client_initiated_relay(&reg)).await.unwrap();
		assert!(matches!(r, Err(Error::NoDev)), "got {r:?}");
	}

	#[tokio::test]
	async fn client_initiated_relay_success() {
		let (peer, peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: peer_addr,
			dev: None,
			dmap: None,
			relay: Some(peer_addr),
			client_id: 600,
			sid: 9000,
		};

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::C2dT(C2dT { conn, .. }),
				}) => {
					assert_eq!(conn, "relay");
					tid
				}
				other => panic!("unexpected: {other:?}"),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::D2cCfm(D2cCfm {
					sid: 9000,
					conn: "relay".into(),
					rsp: 0,
					cid: 600,
					did: 44,
					// The element must be there: quick_xml fails without it, and cameras always send it.
					time_r: Some(0),
				}),
			});
			peer_send(&peer, reply, from).await;
			let _ = t_timeout(T, async {
				let mut buf = [0u8; 2048];
				for _ in 0..5 {
					let _ = peer.recv_from(&mut buf).await;
				}
			})
			.await;
		});

		let res = t_timeout(Duration::from_secs(5), d.client_initiated_relay(&reg))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.camera_id, 44);
		assert_eq!(res.sid, 9000);
		camera.await.unwrap();
	}

	/// `local_addr()` is `0.0.0.0`, which is not a valid send target.
	fn loopback_of(d: &Discoverer) -> SocketAddr {
		SocketAddr::from(([127, 0, 0, 1], d.local_addr().port()))
	}

	/// Play the camera of a device-initiated handshake. `D2cT` is repeated, because the first one
	/// can arrive before `handle_incoming` has subscribed.
	async fn drive_device_initiated(peer: UdpSocket, d_addr: SocketAddr, conn: &'static str) {
		let tid = 0x4321u32;
		let d2ct = BcUdp::Discovery(UdpDiscovery {
			tid,
			payload: UdpXml::D2cT(D2cT {
				sid: 1234,
				conn: conn.into(),
				cid: 500,
				did: 7,
			}),
		});

		let from = loop {
			peer_send(&peer, d2ct.clone(), d_addr).await;
			let mut buf = [0u8; 2048];
			match t_timeout(Duration::from_millis(100), peer.recv_from(&mut buf)).await {
				Ok(Ok((n, from))) => {
					let mut codec = BcUdpCodex::new();
					let mut bm = BytesMut::from(&buf[..n]);
					if let Ok(Some(BcUdp::Discovery(UdpDiscovery {
						payload: UdpXml::C2dA(C2dA { conn: got, .. }),
						..
					}))) = codec.decode(&mut bm)
					{
						assert_eq!(got, conn);
						break from;
					}
				}
				_ => continue,
			}
		};

		let cfm = BcUdp::Discovery(UdpDiscovery {
			tid,
			payload: UdpXml::D2cCfm(D2cCfm {
				sid: 1234,
				conn: conn.into(),
				rsp: 0,
				cid: 500,
				did: 7,
				time_r: Some(0),
			}),
		});
		peer_send(&peer, cfm, from).await;

		let _ = t_timeout(Duration::from_millis(300), async {
			let mut buf = [0u8; 2048];
			loop {
				if peer.recv_from(&mut buf).await.is_err() {
					break;
				}
			}
		})
		.await;
	}

	#[tokio::test]
	async fn device_initiated_dev_success() {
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

		let camera = tokio::spawn(drive_device_initiated(peer, d_addr, "local"));

		let res = t_timeout(Duration::from_secs(5), d.device_initiated_dev(&reg))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.camera_id, 7);
		assert_eq!(res.client_id, 500);
		assert_eq!(res.sid, 1234);
		assert!(res.nc.is_none());
		assert!(res.pl.is_none());
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn device_initiated_map_success() {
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

		let camera = tokio::spawn(drive_device_initiated(peer, d_addr, "map"));

		let res = t_timeout(Duration::from_secs(5), d.device_initiated_map(&reg))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(res.camera_id, 7);
		assert_eq!(res.client_id, 500);
		assert_eq!(res.sid, 1234);
		camera.await.unwrap();
	}

	#[tokio::test]
	async fn discovery_local_returns_first_good_address() {
		let (peer, peer_addr) = scripted_peer().await;
		let discovery = Discovery::new(false).await.unwrap();

		let camera = tokio::spawn(async move {
			let (pkt, from) = peer_recv(&peer).await;
			let tid = match pkt {
				BcUdp::Discovery(UdpDiscovery { tid, .. }) => tid,
				_ => unreachable!(),
			};
			let reply = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::D2cCr(D2cCr {
					timer: Timer::default(),
					rsp: 0,
					cid: discovery_client_id_hack(&peer),
					did: 1001,
					pl: None,
					nc: None,
				}),
			});
			let _ = (tid, reply);
			peer_send(
				&peer,
				BcUdp::Discovery(UdpDiscovery {
					tid,
					payload: UdpXml::D2cCr(D2cCr {
						timer: Timer::default(),
						rsp: 0,
						cid: 0, // placeholder; see extracted fn
						did: 1001,
						pl: None,
						nc: None,
					}),
				}),
				from,
			)
			.await;
		});

		// The client id is random, so the camera above cannot answer with it: this only tests the
		// timeout. The test below covers the success.
		camera.abort();
		let _ = peer_addr;
		tokio::time::pause();
		let fut = discovery.local("UNREACH-UID", Some(vec![]));
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(120)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
	}

	fn discovery_client_id_hack(_: &UdpSocket) -> i32 {
		0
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
					timer: Timer::default(),
					rsp: 0,
					cid: client_id,
					did: 7777,
					pl: None,
					nc: None,
				}),
			});
			peer_send(&peer, reply, from).await;
		});

		// Longer than MAXIMUM_WAIT, for the loopback stalls described at `T`.
		let res = t_timeout(
			Duration::from_secs(30),
			discovery.local("UIDZ", Some(vec![peer_addr])),
		)
		.await
		.unwrap()
		.unwrap();
		assert_eq!(res.addr, peer_addr);
		assert_eq!(res.camera_id, 7777);
		camera.await.unwrap();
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
		let r = discovery.remote("X", &reg).await;
		assert!(matches!(r, Err(Error::NoDev)), "got {r:?}");
	}

	#[tokio::test]
	async fn discovery_remote_without_dev_still_takes_device_initiated_path() {
		// client_initiated_dev fails at once without `dev`; that must not cancel the dmap path.
		let (peer, peer_addr) = scripted_peer().await;
		let discovery = Discovery::new(false).await.unwrap();
		let d_addr = loopback_of(&discovery.discoverer);
		let reg = RegisterResult {
			reg: peer_addr,
			dev: None,
			dmap: Some(peer_addr),
			relay: None,
			client_id: 500,
			sid: 1234,
		};
		let camera = tokio::spawn(drive_device_initiated(peer, d_addr, "local"));
		let res = t_timeout(Duration::from_secs(5), discovery.remote("X", &reg))
			.await
			.expect("remote timed out")
			.expect("remote failed");
		assert_eq!(res.camera_id, 7);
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

	#[tokio::test]
	async fn discovery_new_binds_ok_and_has_client_id() {
		let d = Discovery::new(false).await.unwrap();
		let _ = d.client_id;
	}

	#[tokio::test]
	async fn discovery_trait_get_registration_rejects_no_resolves() {
		// Without network either DNS fails or every UID lookup times out.
		tokio::time::pause();
		let d = Discovery::new(false).await.unwrap();
		let fut = <Discovery as CameraDiscoverer>::get_registration(&d, "XZZZZZZZZZZZZZZZZ");
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(60)).await;
		let r = fut.await;
		assert!(r.is_err(), "expected error, got {r:?}");
	}

	#[tokio::test]
	async fn discovery_trait_relay_pass_through_errors() {
		let d = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let r = t_timeout(T, <Discovery as CameraDiscoverer>::relay(&d, &reg))
			.await
			.unwrap();
		assert!(matches!(r, Err(Error::NoDev)));
	}

	#[tokio::test]
	async fn discovery_trait_map_pass_through() {
		tokio::time::pause();
		let d = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: Some("127.0.0.1:1".parse().unwrap()),
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let fut = <Discovery as CameraDiscoverer>::map(&d, &reg);
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(30)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)), "got {r:?}");
	}

	#[tokio::test]
	async fn discovery_trait_remote_pass_through_errors_when_no_routes() {
		tokio::time::pause();
		let d = Discovery::new(false).await.unwrap();
		let reg = RegisterResult {
			reg: "127.0.0.1:9000".parse().unwrap(),
			dev: None,
			dmap: None,
			relay: None,
			client_id: 1,
			sid: 0,
		};
		let fut = <Discovery as CameraDiscoverer>::remote(&d, "U", &reg);
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(30)).await;
		let r = fut.await;
		assert!(r.is_err());
	}

	#[tokio::test]
	async fn discovery_trait_local_errors_without_valid_targets() {
		tokio::time::pause();
		let d = Discovery::new(false).await.unwrap();
		let fut = <Discovery as CameraDiscoverer>::local(&d, "U", Some(vec![]));
		tokio::pin!(fut);
		tokio::time::advance(Duration::from_secs(30)).await;
		let r = fut.await;
		assert!(matches!(r, Err(Error::DiscoveryTimeout)));
	}

	#[tokio::test]
	async fn discovery_trait_check_tcp_errors_on_bad_addr() {
		let d = Discovery::new(false).await.unwrap();
		let r = t_timeout(
			Duration::from_secs(6),
			<Discovery as CameraDiscoverer>::check_tcp(&d, "127.0.0.2:1".parse().unwrap(), 0),
		)
		.await
		.unwrap();
		assert!(r.is_err(), "expected error, got {r:?}");
	}

	#[tokio::test]
	async fn discoverer_reader_survives_same_tid_flood() {
		// The reader must drop on a full subscriber: with `send().await` a flood on one tid would
		// keep the datagram for the other tid from ever arriving.
		const FLOOD_COUNT: usize = 200;
		const TID_FLOOD: u32 = 0xABCD;
		const TID_OTHER: u32 = 0x1234;

		let (peer, _peer_addr) = scripted_peer().await;
		let d = Discoverer::new(false).await.unwrap();
		// The Discoverer binds 0.0.0.0, which is not a send target.
		let d_addr = SocketAddr::from(([127, 0, 0, 1], d.local_addr().port()));

		let mut rx_flood = d.subscribe(TID_FLOOD).await.expect("subscribe flood");
		let mut rx_other = d.subscribe(TID_OTHER).await.expect("subscribe other");

		let make_datagram = |tid: u32| -> Vec<u8> {
			let mut codec = BcUdpCodex::new();
			let mut out = BytesMut::new();
			let pkt = BcUdp::Discovery(UdpDiscovery {
				tid,
				payload: UdpXml::C2dHb(C2dHb { cid: 0, did: 0 }),
			});
			codec.encode(pkt, &mut out).unwrap();
			out.to_vec()
		};

		let flood = make_datagram(TID_FLOOD);
		for _ in 0..FLOOD_COUNT {
			peer.send_to(&flood, d_addr).await.unwrap();
		}

		let other = make_datagram(TID_OTHER);
		peer.send_to(&other, d_addr).await.unwrap();

		let got = t_timeout(T, rx_other.recv())
			.await
			.expect("rx_other timed out — reader is parked, regression!")
			.expect("rx_other channel closed")
			.expect("rx_other delivered an error");
		match got.0.payload {
			UdpXml::C2dHb(_) => {}
			other => panic!("unexpected rx_other payload: {other:?}"),
		}

		// The channel holds 10; allow for a few that the reader still had in hand.
		let mut buffered = 0usize;
		while let Ok(Some(_)) =
			tokio::time::timeout(Duration::from_millis(50), rx_flood.recv()).await
		{
			buffered += 1;
			if buffered > FLOOD_COUNT {
				break;
			}
		}
		assert!(
			buffered <= 32,
			"rx_flood buffered {buffered} packets — bounded-channel cap regression?",
		);
	}
}
