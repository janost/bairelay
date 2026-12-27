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

	pub fn issue(&self, uid: &str, token: u64, ac: u32, now: Instant) {
		self.by_uid
			.lock()
			.expect("SessionAnchors mutex poisoned")
			.insert(
				uid.to_string(),
				SessionAnchor {
					token,
					ac,
					issued_at: now,
				},
			);
	}

	pub fn lookup(&self, uid: &str, now: Instant, stale_after: Duration) -> Option<SessionAnchor> {
		self.by_uid
			.lock()
			.expect("SessionAnchors mutex poisoned")
			.get(uid)
			.copied()
			.filter(|a| now.saturating_duration_since(a.issued_at) <= stale_after)
	}

	pub fn len(&self) -> usize {
		self.by_uid
			.lock()
			.expect("SessionAnchors mutex poisoned")
			.len()
	}

	/// True when no anchors are held (clippy `len_without_is_empty`).
	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}
}

#[derive(Debug, Clone)]
pub struct CameraEntry {
	/// The heartbeat's UDP source; the wake burst goes here.
	pub addr: SocketAddr,
	pub token: u64,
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
	pub fn upsert(&self, uid: &str, addr: SocketAddr, token: u64, now: Instant) -> Upsert {
		let mut map = self.cameras.lock().expect("CameraRegistry mutex poisoned");
		let Some(entry) = map.get_mut(uid) else {
			let entry = CameraEntry {
				addr,
				token,
				last_seen: now,
				moved: false,
			};
			map.insert(uid.to_string(), entry);
			return Upsert::New;
		};
		let from = std::mem::replace(&mut entry.addr, addr);
		entry.token = token;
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

	/// A camera's push connection comes from the IP of its heartbeats.
	pub fn lookup_by_ip(
		&self,
		ip: std::net::IpAddr,
		now: Instant,
		stale_after: Duration,
	) -> Option<(String, CameraEntry)> {
		let map = self.cameras.lock().expect("CameraRegistry mutex poisoned");
		map.iter()
			.find(|(_, e)| {
				e.addr.ip() == ip && now.saturating_duration_since(e.last_seen) <= stale_after
			})
			.map(|(uid, e)| (uid.clone(), e.clone()))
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

	#[test]
	fn upsert_then_lookup_returns_entry() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 42, t);
		let e = reg
			.lookup_fresh("9527000TESTCAM01", t, Duration::from_secs(60))
			.unwrap();
		assert_eq!(e.addr, addr("10.0.0.1:5000"));
		assert_eq!(e.token, 42);
	}

	#[test]
	fn lookup_missing_returns_none() {
		let reg = CameraRegistry::new();
		assert!(
			reg.lookup_fresh("NOPE", now(), Duration::from_secs(60))
				.is_none()
		);
	}

	#[test]
	fn upsert_overwrites_address_and_token() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 42, t);
		let t2 = t + Duration::from_secs(1);
		reg.upsert("9527000TESTCAM01", addr("10.0.0.2:6000"), 99, t2);
		let e = reg
			.lookup_fresh("9527000TESTCAM01", t2, Duration::from_secs(60))
			.unwrap();
		assert_eq!(e.addr, addr("10.0.0.2:6000"));
		assert_eq!(e.token, 99);
	}

	#[test]
	fn lookup_returns_none_past_ttl() {
		let reg = CameraRegistry::new();
		let inserted = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 1, inserted);
		let later = inserted + Duration::from_secs(120);
		let stale = Duration::from_secs(60);
		assert!(reg.lookup_fresh("9527000TESTCAM01", later, stale).is_none());
	}

	#[test]
	fn lookup_at_ttl_boundary_returns_some() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 1, t);
		let stale = Duration::from_secs(60);
		let on_edge = t + stale;
		assert!(
			reg.lookup_fresh("9527000TESTCAM01", on_edge, stale)
				.is_some()
		);
	}

	#[test]
	fn is_empty_returns_true_when_unpopulated_then_false_after_upsert() {
		let reg = CameraRegistry::new();
		assert!(reg.is_empty());
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 1, now());
		assert!(!reg.is_empty());
	}

	#[test]
	fn lookup_by_ip_finds_entry_when_ip_matches() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 1, t);
		reg.upsert("UID2", addr("10.0.0.2:6000"), 2, t);
		let (uid, entry) = reg
			.lookup_by_ip("10.0.0.2".parse().unwrap(), t, Duration::from_secs(60))
			.expect("entry for 10.0.0.2");
		assert_eq!(uid, "UID2");
		assert_eq!(entry.token, 2);
	}

	#[test]
	fn lookup_by_ip_returns_none_when_no_ip_matches() {
		let reg = CameraRegistry::new();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 1, now());
		assert!(
			reg.lookup_by_ip("10.0.0.9".parse().unwrap(), now(), Duration::from_secs(60))
				.is_none()
		);
	}

	#[test]
	fn lookup_by_ip_skips_stale_entries() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:5000"), 1, t);
		let later = t + Duration::from_secs(120);
		assert!(
			reg.lookup_by_ip("10.0.0.1".parse().unwrap(), later, Duration::from_secs(60))
				.is_none()
		);
	}

	#[test]
	fn len_tracks_distinct_uids() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("A", addr("10.0.0.1:1"), 1, t);
		reg.upsert("B", addr("10.0.0.2:2"), 2, t);
		reg.upsert("A", addr("10.0.0.3:3"), 3, t);
		assert_eq!(reg.len(), 2);
	}

	#[test]
	fn upsert_reports_a_new_uid_and_the_first_move_to_another_ip() {
		let reg = CameraRegistry::new();
		let t = now();
		for (from, expected) in [
			("10.0.0.1:1", Upsert::New),
			("10.0.0.1:2", Upsert::Refreshed),
			(
				"10.0.0.2:3",
				Upsert::Moved {
					from: addr("10.0.0.1:2"),
				},
			),
			("10.0.0.1:2", Upsert::Refreshed),
			("10.0.0.2:3", Upsert::Refreshed),
		] {
			let got = reg.upsert("9527000TESTCAM01", addr(from), 1, t);
			assert_eq!(got, expected, "{from}");
		}
	}

	#[test]
	fn an_anchor_past_its_age_is_not_accepted() {
		let anchors = SessionAnchors::new();
		let t = now();
		let stale = Duration::from_secs(60);
		anchors.issue("9527000TESTCAM01", 1, 2, t);
		let ac_at = |now| anchors.lookup("9527000TESTCAM01", now, stale).map(|a| a.ac);
		assert_eq!(ac_at(t + stale), Some(2));
		assert_eq!(ac_at(t + stale + Duration::from_millis(1)), None);
	}

	#[test]
	fn purge_stale_evicts_only_past_ttl_and_returns_uids() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("OLD", addr("10.0.0.1:1"), 1, t);
		reg.upsert(
			"9527000TESTFRESH",
			addr("10.0.0.2:2"),
			2,
			t + Duration::from_secs(50),
		);
		let later = t + Duration::from_secs(80);
		let evicted = reg.purge_stale(later, Duration::from_secs(60));
		assert_eq!(evicted, vec!["OLD".to_string()]);
		assert_eq!(reg.len(), 1);
		assert!(
			reg.lookup_fresh("9527000TESTFRESH", later, Duration::from_secs(60))
				.is_some()
		);
	}

	#[test]
	fn purge_stale_is_noop_when_nothing_is_stale() {
		let reg = CameraRegistry::new();
		let t = now();
		reg.upsert("9527000TESTCAM01", addr("10.0.0.1:1"), 1, t);
		assert!(reg.purge_stale(t, Duration::from_secs(60)).is_empty());
		assert_eq!(reg.len(), 1);
	}
}
