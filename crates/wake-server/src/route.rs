//! The address to put into replies when the bind address is a wildcard: an Argus ignores a reply
//! that names `0.0.0.0`.

use bairelay_neolink_core::bc_protocol::connection::local_ip_towards;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Asks the kernel at each call, because the host's address can change. Falls back to loopback when
/// that fails: a wake works without the relay address.
pub fn advertise_ip(bind: IpAddr, peer: SocketAddr) -> IpAddr {
	if !bind.is_unspecified() {
		return bind;
	}
	let peer = SocketAddr::new(peer.ip().to_canonical(), peer.port());
	local_ip_towards(peer).unwrap_or_else(|e| {
		let loopback: IpAddr = if peer.is_ipv4() {
			Ipv4Addr::LOCALHOST.into()
		} else {
			Ipv6Addr::LOCALHOST.into()
		};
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
	fn a_wildcard_bind_gives_the_address_that_routes_to_the_peer() {
		for (bind, peer) in [("0.0.0.0", "127.0.0.1"), ("::", "::1")] {
			let peer: IpAddr = peer.parse().unwrap();
			let ip = advertise_ip(bind.parse().unwrap(), (peer, 9999).into());
			assert_eq!(ip, peer);
		}
	}
}
