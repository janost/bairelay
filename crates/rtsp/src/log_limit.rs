//! One log line per minute for each address and kind, so that a client cannot fill the log.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

const INTERVAL: Duration = Duration::from_secs(60);

const MAX_PAIRS: usize = 256;

#[derive(PartialEq, Eq, Hash)]
enum Key {
	Pair(IpAddr, String),
	/// For the pairs beyond `MAX_PAIRS`. The hosts of a /24 differ in this byte, so one that takes
	/// many addresses cannot hide the lines about the others.
	LastByte(u8),
}

struct Logged {
	at: Instant,
	left_out: u64,
}

#[derive(Default)]
pub struct LogLimit(Mutex<HashMap<Key, Logged>>);

impl LogLimit {
	/// `None`: not now. Otherwise the number of lines left out since the last one.
	/// `kind` is a fixed text or a configured name: a text from a client would have no limit.
	pub fn due(&self, peer: IpAddr, kind: &str) -> Option<u64> {
		let mut keys = self.0.lock().expect("log limit lock poisoned");
		let now = Instant::now();
		let network = network(peer);
		let mut key = Key::Pair(network, kind.to_string());
		if keys.len() >= MAX_PAIRS && !keys.contains_key(&key) {
			keys.retain(|_, logged| now - logged.at < INTERVAL);
			if keys.len() >= MAX_PAIRS {
				key = Key::LastByte(match network {
					IpAddr::V4(ip) => ip.octets()[3],
					IpAddr::V6(ip) => ip.octets()[7],
				});
			}
		}
		let first = Logged {
			at: now,
			left_out: 0,
		};
		match keys.entry(key) {
			Entry::Vacant(entry) => {
				entry.insert(first);
				Some(0)
			}
			Entry::Occupied(mut entry) if now - entry.get().at < INTERVAL => {
				entry.get_mut().left_out += 1;
				None
			}
			Entry::Occupied(mut entry) => Some(entry.insert(first).left_out),
		}
	}
}

/// One host can take every address of its /64.
fn network(peer: IpAddr) -> IpAddr {
	match peer.to_canonical() {
		IpAddr::V6(ip) => Ipv6Addr::from_bits(ip.to_bits() >> 64 << 64).into(),
		ip => ip,
	}
}

/// Takes the answer of [`LogLimit::due`]. A line that is not due is written at debug.
#[macro_export]
macro_rules! log_limited {
	($due:expr, $level:ident, $($line:tt)+) => {
		match $due {
			Some(left_out) => ::tracing::$level!(
				left_out = (left_out > 0).then_some(left_out),
				$($line)+
			),
			None => ::tracing::debug!($($line)+),
		}
	};
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test(start_paused = true)]
	async fn an_address_gets_one_line_per_kind_and_minute_with_the_count_of_the_others() {
		let limit = LogLimit::default();
		for (secs_later, peer, kind, line) in [
			(0, "10.0.0.1", "path", Some(0)),
			(0, "10.0.0.1", "path", None),
			(0, "10.0.0.1", "login", Some(0)),
			(0, "10.0.0.2", "path", Some(0)),
			(0, "::ffff:10.0.0.1", "path", None),
			(0, "fd00::1", "path", Some(0)),
			(0, "fd00::2:0:0:1", "path", None),
			(0, "fd00:0:0:1::1", "path", Some(0)),
			(59, "10.0.0.1", "path", None),
			(1, "10.0.0.1", "path", Some(3)),
			(59, "10.0.0.1", "path", None),
			// The count waits for the next line.
			(3600, "10.0.0.1", "path", Some(1)),
			(60, "10.0.0.1", "path", Some(0)),
		] {
			tokio::time::advance(Duration::from_secs(secs_later)).await;
			let due = limit.due(peer.parse().unwrap(), kind);
			assert_eq!(due, line, "{peer} {kind} {secs_later} s later");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_full_table_has_a_bound_and_hides_no_other_host() {
		let limit = LogLimit::default();
		let player: IpAddr = "192.168.1.200".parse().unwrap();
		let mut lines = vec![];
		for _ in 0..180 {
			let mut flood = 0;
			for host in 1..200 {
				let peer = IpAddr::from([192, 168, 1, host]);
				for kind in ["path", "track", "camera name", "transport"] {
					flood += usize::from(limit.due(peer, kind).is_some());
				}
			}
			lines.push((flood, limit.due(player, "login")));
			tokio::time::advance(Duration::from_secs(1)).await;
		}
		assert!(limit.0.lock().unwrap().len() <= MAX_PAIRS + 256);
		for minute in lines.chunks(60) {
			let flood: usize = minute.iter().map(|(flood, _)| flood).sum();
			assert!(flood <= MAX_PAIRS + 256, "{flood}");
			let player = minute.iter().filter(|(_, due)| due.is_some()).count();
			assert_eq!(player, 1, "{minute:?}");
		}
		tokio::time::advance(INTERVAL).await;
		for kind in ["login", "path"] {
			assert_eq!(limit.due(player, kind), Some(0), "{kind}, after the flood");
		}
	}
}
