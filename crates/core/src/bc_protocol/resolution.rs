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
	fn discovery_flags_per_method() {
		for (method, want) in [
			(DiscoveryMethods::None, [false, false, false, false]),
			(DiscoveryMethods::Local, [true, false, false, false]),
			(DiscoveryMethods::Remote, [true, true, false, false]),
			(DiscoveryMethods::Map, [true, true, true, false]),
			(DiscoveryMethods::Relay, [true, true, true, true]),
			(DiscoveryMethods::Cloud, [true, true, true, true]),
			(DiscoveryMethods::Cellular, [false, false, true, true]),
			(DiscoveryMethods::Debug, [false, false, true, false]),
		] {
			let DiscoveryFlags {
				local,
				remote,
				map,
				relay,
			} = discovery_flags_for(method);
			assert_eq!([local, remote, map, relay], want, "{method:?}");
		}
	}
}
