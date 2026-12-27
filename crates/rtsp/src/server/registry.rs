use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::buffer::VideoBurst;
use crate::server::transport::Transport;

/// Holds the send loop back until PLAY (RFC 2326 §10.5) and hands it the burst that `RTP-Info`
/// describes. RTP between two SETUPs broke the RECORD pipe of go2rtc's `ffmpeg:` source.
pub struct PlayGate {
	open: AtomicBool,
	notify: Notify,
	replay: Mutex<Option<VideoBurst>>,
}

impl PlayGate {
	pub fn new() -> Self {
		Self {
			open: AtomicBool::new(false),
			notify: Notify::new(),
			replay: Mutex::new(None),
		}
	}

	pub fn is_open(&self) -> bool {
		self.open.load(Ordering::SeqCst)
	}

	/// Only the first call has an effect: a repeated PLAY must not replay again.
	pub fn open(&self, replay: Option<VideoBurst>) {
		{
			let mut slot = self.replay.lock().expect("replay lock poisoned");
			if self.is_open() {
				return;
			}
			*slot = replay;
			self.open.store(true, Ordering::SeqCst);
		}
		self.notify.notify_waiters();
	}

	pub async fn wait(&self) -> Option<VideoBurst> {
		// `notified()` registers for `notify_waiters` on creation, so an
		// `open` between this line and the flag check is not lost.
		let notified = self.notify.notified();
		if !self.is_open() {
			notified.await;
		}
		self.replay.lock().expect("replay lock poisoned").take()
	}
}

impl Default for PlayGate {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackKind {
	Video,
	Audio,
}

pub struct TrackEntry {
	pub kind: TrackKind,
	pub transport: Arc<dyn Transport>,
	pub ssrc: u32,
	/// Chosen at SETUP, because PLAY reports it in `RTP-Info` before any packet is sent.
	pub initial_seq: u16,
	/// The SETUP request URI, echoed as `url=` in `RTP-Info`.
	pub control_uri: String,
}

pub struct SessionEntry {
	pub cancel: CancellationToken,
	/// Holds the camera's wake lock until the entry is dropped.
	pub subscription: crate::provider::SubscriptionHandle,
	/// What the first SETUP asked for, before any fallback from `Extern` to `Sub`.
	pub path: crate::url::ResolvedPath,
	pub last_activity: Mutex<Instant>,
	/// Shared with the send loop, which sees the tracks that a later SETUP appends.
	pub tracks: Arc<Mutex<Vec<TrackEntry>>>,
	pub play: Arc<PlayGate>,
}

impl SessionEntry {
	pub fn new(
		cancel: CancellationToken,
		subscription: crate::provider::SubscriptionHandle,
		path: crate::url::ResolvedPath,
		tracks: Vec<TrackEntry>,
	) -> Self {
		Self {
			cancel,
			subscription,
			path,
			last_activity: Mutex::new(Instant::now()),
			tracks: Arc::new(Mutex::new(tracks)),
			play: Arc::new(PlayGate::new()),
		}
	}

	pub fn append_track(&self, track: TrackEntry) {
		self.tracks
			.lock()
			.expect("tracks lock poisoned")
			.push(track);
	}
}

impl Drop for SessionEntry {
	fn drop(&mut self) {
		self.cancel.cancel();
	}
}

pub struct SessionRegistry {
	entries: Mutex<HashMap<String, SessionEntry>>,
}

impl SessionRegistry {
	pub fn new() -> Self {
		Self {
			entries: Mutex::new(HashMap::new()),
		}
	}

	pub fn insert(&self, id: String, entry: SessionEntry) {
		self.entries
			.lock()
			.expect("registry lock poisoned")
			.insert(id, entry);
	}

	pub fn remove(&self, id: &str) -> Option<SessionEntry> {
		let entry = self
			.entries
			.lock()
			.expect("registry lock poisoned")
			.remove(id)?;
		entry.cancel.cancel();
		Some(entry)
	}

	pub fn clear(&self) {
		let entries: HashMap<String, SessionEntry> =
			std::mem::take(&mut self.entries.lock().expect("registry lock poisoned"));
		for (_, entry) in entries {
			entry.cancel.cancel();
		}
	}

	pub fn contains(&self, id: &str) -> bool {
		self.entries
			.lock()
			.expect("registry lock poisoned")
			.contains_key(id)
	}

	pub fn is_empty(&self) -> bool {
		self.entries
			.lock()
			.expect("registry lock poisoned")
			.is_empty()
	}

	pub fn path(&self, id: &str) -> Option<crate::url::ResolvedPath> {
		let entries = self.entries.lock().expect("registry lock poisoned");
		entries.get(id).map(|e| e.path.clone())
	}

	/// Runs `f` under the registry lock, so `f` must not call the registry.
	pub fn with_entry<R>(&self, id: &str, f: impl FnOnce(&SessionEntry) -> R) -> Option<R> {
		let entries = self.entries.lock().expect("registry lock poisoned");
		entries.get(id).map(f)
	}

	pub fn tracks_arc(&self, id: &str) -> Option<Arc<Mutex<Vec<TrackEntry>>>> {
		let entries = self.entries.lock().expect("registry lock poisoned");
		entries.get(id).map(|e| Arc::clone(&e.tracks))
	}

	/// Does nothing when the session is unknown.
	pub fn append_track(&self, id: &str, track: TrackEntry) {
		let entries = self.entries.lock().expect("registry lock poisoned");
		if let Some(entry) = entries.get(id) {
			entry.append_track(track);
		}
	}

	pub fn touch(&self, id: &str) {
		let entries = self.entries.lock().expect("registry lock poisoned");
		if let Some(entry) = entries.get(id) {
			*entry
				.last_activity
				.lock()
				.expect("last_activity lock poisoned") = Instant::now();
		}
	}

	pub fn touch_all(&self) {
		let now = Instant::now();
		let entries = self.entries.lock().expect("registry lock poisoned");
		for entry in entries.values() {
			*entry
				.last_activity
				.lock()
				.expect("last_activity lock poisoned") = now;
		}
	}

	/// Returns the IDs of the removed sessions. Their entries are dropped after the lock is
	/// released, because that drop also releases the wake lock.
	pub fn sweep_expired(&self, max_idle: Duration) -> Vec<String> {
		let expired: Vec<(String, SessionEntry)> = {
			let mut entries = self.entries.lock().expect("registry lock poisoned");
			let expired_ids: Vec<String> = entries
				.iter()
				.filter_map(|(id, entry)| {
					let last = *entry
						.last_activity
						.lock()
						.expect("last_activity lock poisoned");
					if last.elapsed() > max_idle {
						Some(id.clone())
					} else {
						None
					}
				})
				.collect();
			expired_ids
				.into_iter()
				.filter_map(|id| entries.remove(&id).map(|e| (id, e)))
				.collect()
		};
		let mut removed_ids = Vec::with_capacity(expired.len());
		for (id, entry) in expired {
			entry.cancel.cancel();
			removed_ids.push(id);
		}
		removed_ids
	}
}

impl Default for SessionRegistry {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
pub(crate) mod tests {
	use super::*;
	use std::sync::Arc;
	use tokio_util::sync::CancellationToken;

	pub(crate) fn stub_path() -> crate::url::ResolvedPath {
		crate::url::ResolvedPath {
			camera: "cam".into(),
			stream: crate::url::StreamKind::Main,
		}
	}

	pub(crate) fn stub_subscription() -> crate::provider::SubscriptionHandle {
		use crate::buffer::LastFrameBuffer;
		use crate::provider::{Frame, SubscriptionHandle};
		use crate::sdp::SdpParams;

		let (_tx, rx) = tokio::sync::broadcast::channel::<Frame>(1);
		SubscriptionHandle {
			frames: rx,
			sdp_params: SdpParams {
				server_ip: "0".into(),
				session_id: "0".into(),
				session_name: "test".into(),
				video: None,
				audio: None,
			},
			last_frame: Arc::new(LastFrameBuffer::new()),
			guard: Box::new(()),
		}
	}

	#[test]
	fn registry_compiles() {
		let _ = SessionRegistry::new();
	}

	#[test]
	fn session_entry_new_holds_initial_tracks() {
		let cancel = CancellationToken::new();
		let track = TrackEntry {
			kind: TrackKind::Video,
			transport: crate::server::transport::noop_transport_for_tests(),
			ssrc: 0x1234_5678,
			initial_seq: 0,
			control_uri: String::new(),
		};
		let entry = SessionEntry::new(cancel, stub_subscription(), stub_path(), vec![track]);
		assert_eq!(entry.tracks.lock().expect("tracks lock").len(), 1);
		assert_eq!(
			entry.tracks.lock().expect("tracks lock")[0].kind,
			TrackKind::Video,
		);
	}

	#[test]
	fn session_entry_append_track_grows_list() {
		let cancel = CancellationToken::new();
		let video = TrackEntry {
			kind: TrackKind::Video,
			transport: crate::server::transport::noop_transport_for_tests(),
			ssrc: 0xAAAA,
			initial_seq: 0,
			control_uri: String::new(),
		};
		let audio = TrackEntry {
			kind: TrackKind::Audio,
			transport: crate::server::transport::noop_transport_for_tests(),
			ssrc: 0xBBBB,
			initial_seq: 0,
			control_uri: String::new(),
		};
		let entry = SessionEntry::new(cancel, stub_subscription(), stub_path(), vec![video]);
		entry.append_track(audio);
		let tracks = entry.tracks.lock().expect("tracks lock");
		assert_eq!(tracks.len(), 2);
		assert_eq!(tracks[0].kind, TrackKind::Video);
		assert_eq!(tracks[1].kind, TrackKind::Audio);
	}

	fn track() -> TrackEntry {
		TrackEntry {
			kind: TrackKind::Video,
			transport: crate::server::transport::noop_transport_for_tests(),
			ssrc: 0xABCDEF01,
			initial_seq: 0,
			control_uri: String::new(),
		}
	}

	#[test]
	fn sweep_expired_removes_and_cancels_stale_entries() {
		let registry = SessionRegistry::new();
		let cancel = CancellationToken::new();
		let entry = SessionEntry::new(
			cancel.clone(),
			stub_subscription(),
			stub_path(),
			vec![track()],
		);
		registry.insert("sess-1".to_string(), entry);

		let removed = registry.sweep_expired(Duration::from_nanos(0));
		assert_eq!(removed, vec!["sess-1".to_string()]);
		assert!(cancel.is_cancelled(), "expired entry's cancel token fires");
	}

	#[tokio::test(start_paused = true)]
	async fn touch_all_refreshes_every_session() {
		let registry = SessionRegistry::new();
		for id in ["a", "b"] {
			let entry = SessionEntry::new(
				CancellationToken::new(),
				stub_subscription(),
				stub_path(),
				vec![],
			);
			registry.insert(id.to_string(), entry);
		}
		tokio::time::advance(Duration::from_millis(30)).await;
		registry.touch_all();
		assert!(registry.sweep_expired(Duration::from_millis(20)).is_empty());
		tokio::time::advance(Duration::from_millis(30)).await;
		assert_eq!(registry.sweep_expired(Duration::from_millis(20)).len(), 2);
	}

	#[test]
	fn sweep_expired_keeps_recent_entries() {
		let registry = SessionRegistry::new();
		let cancel = CancellationToken::new();
		let entry = SessionEntry::new(
			cancel.clone(),
			stub_subscription(),
			stub_path(),
			vec![track()],
		);
		registry.insert("sess-recent".to_string(), entry);

		let removed = registry.sweep_expired(Duration::from_secs(3600));
		assert!(removed.is_empty());
		assert!(!cancel.is_cancelled());
	}

	#[test]
	fn registry_default_matches_new() {
		let r: SessionRegistry = Default::default();
		assert!(r.sweep_expired(Duration::from_secs(0)).is_empty());
	}

	#[test]
	fn clear_drops_all_entries_and_fires_each_cancel_token() {
		let registry = SessionRegistry::new();
		let cancel_a = CancellationToken::new();
		let cancel_b = CancellationToken::new();
		registry.insert(
			"sess-a".to_string(),
			SessionEntry::new(
				cancel_a.clone(),
				stub_subscription(),
				stub_path(),
				vec![track()],
			),
		);
		registry.insert(
			"sess-b".to_string(),
			SessionEntry::new(
				cancel_b.clone(),
				stub_subscription(),
				stub_path(),
				vec![track()],
			),
		);
		assert!(registry.contains("sess-a"));
		assert!(registry.contains("sess-b"));

		registry.clear();

		assert!(!registry.contains("sess-a"));
		assert!(!registry.contains("sess-b"));
		assert!(registry.is_empty());
		assert!(cancel_a.is_cancelled(), "sess-a cancel token must fire");
		assert!(cancel_b.is_cancelled(), "sess-b cancel token must fire");
	}

	#[test]
	fn clear_on_empty_registry_is_noop() {
		let registry = SessionRegistry::new();
		registry.clear();
		assert!(registry.is_empty());
	}
}
