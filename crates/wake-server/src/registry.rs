use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy)]
pub struct SessionAnchor {
	/// Echoed back by the camera in `D2R_R`.
	pub token: u64,
	/// Echoed back by the server in `R2D_R_R`.
	pub ac: u32,
	pub issued_at: Instant,
}

/// By configured UID.
#[derive(Default)]
pub struct SessionAnchors {
	by_uid: Mutex<HashMap<String, SessionAnchor>>,
}

impl SessionAnchors {
	pub fn new() -> Self {
		Self::default()
	}

	/// The same pair again while it is fresh. A new one voids the reply before it, so a host that
	/// knows the UID could keep the camera from signing in.
	pub fn issue(&self, uid: &str, now: Instant, stale_after: Duration) -> SessionAnchor {
		let mut by_uid = self.by_uid.lock().expect("SessionAnchors mutex poisoned");
		let (token, ac) = by_uid
			.get(uid)
			.filter(|a| now.saturating_duration_since(a.issued_at) <= stale_after)
			.map_or_else(rand::random, |a| (a.token, a.ac));
		let anchor = SessionAnchor {
			token,
			ac,
			issued_at: now,
		};
		by_uid.insert(uid.to_string(), anchor);
		anchor
	}

	pub fn lookup(&self, uid: &str, now: Instant, stale_after: Duration) -> Option<SessionAnchor> {
		self.by_uid
			.lock()
			.expect("SessionAnchors mutex poisoned")
			.get(uid)
			.copied()
			.filter(|a| now.saturating_duration_since(a.issued_at) <= stale_after)
	}
}

#[derive(Debug, Clone)]
pub struct CameraEntry {
	/// The heartbeat's UDP source; the wake burst goes here.
	pub addr: SocketAddr,
	pub last_seen: Instant,
	/// Set by the first [`Upsert::Moved`]: two senders that take turns must not fill the log.
	moved: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Upsert {
	New,
	Refreshed,
	/// The first heartbeat from another IP than the one before. The port can change with the NAT.
	Moved {
		from: SocketAddr,
	},
}

/// By configured UID.
#[derive(Default)]
pub struct CameraRegistry {
	cameras: Mutex<HashMap<String, CameraEntry>>,
}

impl CameraRegistry {
	pub fn new() -> Self {
		Self::default()
	}

	/// The last heartbeat wins: if the first address stayed, a forger who comes first would lock the
	/// camera out for good.
	pub fn upsert(&self, uid: &str, addr: SocketAddr, now: Instant) -> Upsert {
		let mut map = self.cameras.lock().expect("CameraRegistry mutex poisoned");
		let Some(entry) = map.get_mut(uid) else {
			let entry = CameraEntry {
				addr,
				last_seen: now,
				moved: false,
			};
			map.insert(uid.to_string(), entry);
			return Upsert::New;
		};
		let from = std::mem::replace(&mut entry.addr, addr);
		entry.last_seen = now;
		if entry.moved || from.ip() == addr.ip() {
			return Upsert::Refreshed;
		}
		entry.moved = true;
		Upsert::Moved { from }
	}

	pub fn purge_stale(&self, now: Instant, stale_after: Duration) -> Vec<String> {
		let mut map = self.cameras.lock().expect("CameraRegistry mutex poisoned");
		let stale: Vec<String> = map
			.iter()
			.filter(|(_, e)| now.saturating_duration_since(e.last_seen) > stale_after)
			.map(|(uid, _)| uid.clone())
			.collect();
		for uid in &stale {
			map.remove(uid);
		}
		stale
	}

	pub fn lookup_fresh(
		&self,
		uid: &str,
		now: Instant,
		stale_after: Duration,
	) -> Option<CameraEntry> {
		self.cameras
			.lock()
			.expect("CameraRegistry mutex poisoned")
			.get(uid)
			.filter(|e| now.saturating_duration_since(e.last_seen) <= stale_after)
			.cloned()
	}

	/// The UIDs of all cameras behind `ip`: a camera's push connection comes from the IP of its
	/// heartbeats, and cameras behind one NAT share it.
	pub fn lookup_by_ip(
		&self,
		ip: std::net::IpAddr,
		now: Instant,
		stale_after: Duration,
	) -> Vec<String> {
		let map = self.cameras.lock().expect("CameraRegistry mutex poisoned");
		map.iter()
			.filter(|(_, e)| {
				e.addr.ip().to_canonical() == ip
					&& now.saturating_duration_since(e.last_seen) <= stale_after
			})
			.map(|(uid, _)| uid.clone())
			.collect()
	}

	pub fn len(&self) -> usize {
		self.cameras
			.lock()
			.expect("CameraRegistry mutex poisoned")
			.len()
	}

	/// Convenience pair to `len()`; clippy expects it whenever `len()` exists.
	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::net::SocketAddr;

	fn addr(s: &str) -> SocketAddr {
		s.parse().unwrap()
	}
	fn now() -> Instant {
		Instant::now()
	}

	const CAM: &str = "9527000TESTCAM01";
	const STALE: Duration = Duration::from_secs(60);

	#[test]
	fn upsert_keeps_the_last_sender_and_reports_the_first_move_to_another_ip() {
		let reg = CameraRegistry::new();
		let t = now();
		assert!(reg.is_empty() && reg.lookup_fresh(CAM, t, STALE).is_none());
		let moved = Upsert::Moved {
			from: addr("10.0.0.1:2"),
		};
		for (beat, from, expected) in [
			(1, "10.0.0.1:1", Upsert::New),
			(2, "10.0.0.1:2", Upsert::Refreshed),
			(3, "10.0.0.2:3", moved),
			(4, "10.0.0.1:2", Upsert::Refreshed),
			(5, "10.0.0.2:3", Upsert::Refreshed),
		] {
			// Each heartbeat comes before the last one is stale.
			let now = t + Duration::from_secs(50 * beat);
			assert_eq!(reg.upsert(CAM, addr(from), now), expected, "{from}");
			let entry = reg.lookup_fresh(CAM, now, STALE).unwrap();
			assert_eq!(entry.addr, addr(from));
			assert_eq!(reg.len(), 1);
		}
		reg.upsert("UID2", addr("10.0.0.3:1"), t);
		assert_eq!(reg.len(), 2);
	}

	#[test]
	fn a_camera_is_found_until_it_is_stale() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert(CAM, addr("10.0.0.1:5000"), t);
		reg.upsert("UID2", addr("10.0.0.2:6000"), t);
		let by_ip = |ip: &str, now| reg.lookup_by_ip(ip.parse().unwrap(), now, STALE);
		let (edge, past) = (t + STALE, t + STALE + Duration::from_millis(1));
		assert!(reg.lookup_fresh(CAM, edge, STALE).is_some());
		assert!(reg.lookup_fresh(CAM, past, STALE).is_none());
		assert_eq!(by_ip("10.0.0.2", edge), ["UID2"]);
		assert!(by_ip("10.0.0.2", past).is_empty());
		assert!(by_ip("10.0.0.9", t).is_empty());
	}

	#[test]
	fn purge_stale_evicts_only_stale_cameras_and_returns_their_uids() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("OLD", addr("10.0.0.1:1"), t);
		reg.upsert(CAM, addr("10.0.0.2:2"), t + Duration::from_secs(50));
		assert!(reg.purge_stale(t + STALE, STALE).is_empty());
		let later = t + Duration::from_secs(80);
		assert_eq!(reg.purge_stale(later, STALE), ["OLD"]);
		assert_eq!(reg.len(), 1);
		assert!(reg.lookup_fresh(CAM, later, STALE).is_some());
	}

	#[test]
	fn a_pair_is_issued_and_accepted_only_while_it_is_fresh() {
		let anchors = SessionAnchors::new();
		let t = now();
		let past = Duration::from_millis(1);
		let token_at = |now| anchors.lookup(CAM, now, STALE).map(|a| a.token);
		let first = anchors.issue(CAM, t, STALE).token;
		assert_eq!(token_at(t + STALE), Some(first));
		assert_eq!(token_at(t + STALE + past), None);

		assert_eq!(anchors.issue(CAM, t + STALE, STALE).token, first);
		// The query at `t + STALE` made the pair younger.
		assert_eq!(anchors.issue(CAM, t + STALE * 2, STALE).token, first);
		assert_ne!(anchors.issue(CAM, t + STALE * 3 + past, STALE).token, first);
	}
}
