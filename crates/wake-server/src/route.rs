//! The address to put into replies when the bind address is a wildcard: an Argus ignores a reply
//! that names `0.0.0.0`. `connect()` on a UDP socket makes the kernel pick it, without any I/O.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};

/// Asks the kernel at each call, because the host's address can change. Falls back to loopback when
/// that fails: a wake works without the relay address.
pub fn advertise_ip(bind: IpAddr, peer: SocketAddr) -> IpAddr {
	if !bind.is_unspecified() {
		return bind;
	}
	let (any, loopback): (IpAddr, IpAddr) = if peer.is_ipv4() {
		(Ipv4Addr::UNSPECIFIED.into(), Ipv4Addr::LOCALHOST.into())
	} else {
		(Ipv6Addr::UNSPECIFIED.into(), Ipv6Addr::LOCALHOST.into())
	};
	let probe = || -> io::Result<IpAddr> {
		let socket = UdpSocket::bind((any, 0))?;
		socket.connect(peer)?;
		Ok(socket.local_addr()?.ip())
	};
	probe().unwrap_or_else(|e| {
		tracing::warn!(
			%peer, fallback = %loopback, error = %e,
			"advertise_ip: probe failed; falling back to loopback (camera will likely fail to reach us)",
		);
		loopback
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn concrete_bind_is_returned_as_is() {
		let bind: IpAddr = "192.168.1.50".parse().unwrap();
		let peer: SocketAddr = "203.0.113.10:9999".parse().unwrap();
		assert_eq!(advertise_ip(bind, peer), bind);
	}

	#[test]
	fn loopback_peer_resolves_to_loopback() {
		let bind: IpAddr = Ipv4Addr::UNSPECIFIED.into();
		let peer: SocketAddr = "127.0.0.1:9999".parse().unwrap();
		let ip = advertise_ip(bind, peer);
		assert!(!ip.is_unspecified(), "advertise_ip returned wildcard");
		assert!(ip.is_loopback(), "expected loopback, got {ip}");
	}

	#[test]
	fn ipv6_loopback_peer_resolves_to_v6_loopback() {
		let bind: IpAddr = Ipv6Addr::UNSPECIFIED.into();
		let peer: SocketAddr = "[::1]:9999".parse().unwrap();
		let ip = advertise_ip(bind, peer);
		assert!(!ip.is_unspecified(), "advertise_ip returned ::");
		assert!(ip.is_loopback(), "expected v6 loopback, got {ip}");
	}
}
