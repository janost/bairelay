//! Discovery method selection for UID cameras

use serde::{Deserialize, Serialize};

/// Discovery methods that are allowed for a camera with a UID
#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DiscoveryMethods {
	/// Only connect to known addresses over TCP
	#[serde(alias = "none")]
	None,
	/// Broadcast on the local network; Reolink's servers are not contacted
	#[serde(alias = "local")]
	Local,
	/// `Local`, and ask Reolink's servers for the address; the traffic stays direct
	#[serde(alias = "remote")]
	Remote,
	/// `Remote`, and let the camera connect to us from its public address
	#[serde(alias = "map")]
	Map,
	/// `Map`, and let the traffic run through Reolink's servers
	#[serde(alias = "relay")]
	Relay,
	/// Only map and relay, the two that work for cellular cameras
	#[serde(alias = "cellular")]
	Cellular,
	/// Like `Relay`, for a camera bound to a Reolink account: logs in with a cloud token and
	/// needs `cloud_account` and `cloud_password`
	#[serde(alias = "cloud")]
	Cloud,
	#[doc(hidden)]
	#[serde(alias = "debug")]
	/// Used for debugging it is set to whatever the dev is currently testing
	Debug,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiscoveryFlags {
	pub local: bool,
	pub remote: bool,
	pub map: bool,
	pub relay: bool,
}

/// Each method includes the ones before it. `Cellular` leaves out local and remote: they do
/// not work through the NAT of a carrier.
pub(crate) fn discovery_flags_for(method: DiscoveryMethods) -> DiscoveryFlags {
	match method {
		DiscoveryMethods::None => DiscoveryFlags {
			local: false,
			remote: false,
			map: false,
			relay: false,
		},
		DiscoveryMethods::Local => DiscoveryFlags {
			local: true,
			remote: false,
			map: false,
			relay: false,
		},
		DiscoveryMethods::Remote => DiscoveryFlags {
			local: true,
			remote: true,
			map: false,
			relay: false,
		},
		DiscoveryMethods::Map => DiscoveryFlags {
			local: true,
			remote: true,
			map: true,
			relay: false,
		},
		DiscoveryMethods::Relay | DiscoveryMethods::Cloud => DiscoveryFlags {
			local: true,
			remote: true,
			map: true,
			relay: true,
		},
		DiscoveryMethods::Cellular => DiscoveryFlags {
			local: false,
			remote: false,
			map: true,
			relay: true,
		},
		DiscoveryMethods::Debug => DiscoveryFlags {
			local: false,
			remote: false,
			map: true,
			relay: false,
		},
	}
}

#[cfg(test)]
mod discovery_flags_tests {
	use super::*;

	#[test]
	fn none_disables_everything() {
		let f = discovery_flags_for(DiscoveryMethods::None);
		assert!(!f.local && !f.remote && !f.map && !f.relay);
	}

	#[test]
	fn local_enables_only_local() {
		let f = discovery_flags_for(DiscoveryMethods::Local);
		assert!(f.local);
		assert!(!f.remote && !f.map && !f.relay);
	}

	#[test]
	fn remote_enables_local_and_remote() {
		let f = discovery_flags_for(DiscoveryMethods::Remote);
		assert!(f.local && f.remote);
		assert!(!f.map && !f.relay);
	}

	#[test]
	fn map_enables_local_remote_map() {
		let f = discovery_flags_for(DiscoveryMethods::Map);
		assert!(f.local && f.remote && f.map);
		assert!(!f.relay);
	}

	#[test]
	fn relay_enables_all_four() {
		let f = discovery_flags_for(DiscoveryMethods::Relay);
		assert!(f.local && f.remote && f.map && f.relay);
	}

	#[test]
	fn cellular_skips_local_and_remote() {
		let f = discovery_flags_for(DiscoveryMethods::Cellular);
		assert!(!f.local && !f.remote);
		assert!(f.map && f.relay);
	}

	#[test]
	fn debug_enables_only_map() {
		let f = discovery_flags_for(DiscoveryMethods::Debug);
		assert!(!f.local && !f.remote && !f.relay);
		assert!(f.map);
	}

	#[test]
	fn level_inclusivity_monotonic_through_relay() {
		let ladder = [
			DiscoveryMethods::None,
			DiscoveryMethods::Local,
			DiscoveryMethods::Remote,
			DiscoveryMethods::Map,
			DiscoveryMethods::Relay,
		];
		for pair in ladder.windows(2) {
			let lower = discovery_flags_for(pair[0]);
			let upper = discovery_flags_for(pair[1]);
			assert!(
				(!lower.local || upper.local)
					&& (!lower.remote || upper.remote)
					&& (!lower.map || upper.map)
					&& (!lower.relay || upper.relay),
				"monotonicity broken between {:?} and {:?}",
				pair[0],
				pair[1],
			);
		}
	}
}
