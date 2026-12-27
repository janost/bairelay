//! Connections to a camera over TCP and UDP, and the routing of its messages.
use crate::bcudp::model::BcUdp;
use crate::{Error, Result};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use tokio::net::UdpSocket;

mod bcconn;
mod bcsub;
pub(crate) mod discovery;
#[cfg(any(test, feature = "test-util"))]
pub mod mock;
mod tcpsource;
#[cfg(not(feature = "fuzz-api"))]
mod udpsource;
/// Public only so that the fuzz harness can reach `UdpFlowState` and `REORDER_CAP`.
#[cfg(feature = "fuzz-api")]
pub mod udpsource;

pub(crate) use self::{
	bcconn::BcConnection, bcconn::*, bcsub::BcSubscription, discovery::CameraDiscoverer,
	discovery::Discovery, discovery::RegisterResult, discovery::TCP_WAIT, tcpsource::tcp_source,
	udpsource::udp_source,
};

async fn send(socket: &UdpSocket, msg: &BcUdp, dest: SocketAddr) -> Result<()> {
	socket.send_to(&msg.serialize(Vec::new())?, dest).await?;
	Ok(())
}

/// The local address that the system uses to reach `peer`. `connect()` on a UDP socket makes the
/// kernel pick it and sends nothing.
pub fn local_ip_towards(peer: SocketAddr) -> std::io::Result<IpAddr> {
	let any: IpAddr = if peer.is_ipv4() {
		Ipv4Addr::UNSPECIFIED.into()
	} else {
		Ipv6Addr::UNSPECIFIED.into()
	};
	let socket = std::net::UdpSocket::bind((any, 0))?;
	socket.connect(peer)?;
	Ok(socket.local_addr()?.ip())
}

/// Windows reports the closed port of an earlier `send_to` as an error of the next receive.
fn is_port_unreachable(e: &Error) -> bool {
	matches!(e, Error::Io(e) if e.kind() == std::io::ErrorKind::ConnectionReset)
}

#[derive(Debug)]
pub(crate) struct DiscoveryResult {
	pub(super) socket: Arc<UdpSocket>,
	pub(super) addr: SocketAddr,
	pub(super) client_id: i32,
	pub(super) camera_id: i32,
	/// The heartbeats reuse this discovery tid, as the official client does.
	pub(super) tid: u32,
	/// sigV3 login nonce from the `D2C_C_R` handshake (account cameras only).
	pub(super) nc: Option<i64>,
	/// sigV3 ECDHE offer (`pl` line) from the handshake (account cameras only).
	pub(super) pl: Option<String>,
}

impl DiscoveryResult {
	pub(crate) fn get_addr(&self) -> &SocketAddr {
		&self.addr
	}

	/// The sigV3 `(nonce, pl)` of an account camera; a second call gives `None`.
	pub(crate) fn take_sigv3_handshake(&mut self) -> Option<(i64, String)> {
		match (self.nc.take(), self.pl.take()) {
			(Some(nc), Some(pl)) => Some((nc, pl)),
			_ => None,
		}
	}
}
