use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::buffer::{LastFrameBuffer, VideoBurst};
use crate::provider::SessionGuard;
use crate::server::transport::Transport;

/// Holds the send loop back until PLAY (RFC 2326 §10.5) and hands it the burst that `RTP-Info`
/// describes. RTP between two SETUPs broke the RECORD pipe of go2rtc's `ffmpeg:` source.
pub struct PlayGate {
	open: AtomicBool,
	paused: AtomicBool,
	notify: Notify,
	replay: Mutex<Option<VideoBurst>>,
}

impl PlayGate {
	pub fn new() -> Self {
		Self {
			open: AtomicBool::new(false),
			paused: AtomicBool::new(false),
			notify: Notify::new(),
			replay: Mutex::new(None),
		}
	}

	pub fn is_open(&self) -> bool {
		self.open.load(Ordering::SeqCst)
	}

	pub fn is_paused(&self) -> bool {
		self.paused.load(Ordering::SeqCst)
	}

	pub fn pause(&self) {
		self.paused.store(true, Ordering::SeqCst);
	}

	/// A later call only ends a pause: a repeated PLAY must not replay again.
	pub fn open(&self, replay: Option<VideoBurst>) {
		self.paused.store(false, Ordering::SeqCst);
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
	pub last_frame: Arc<LastFrameBuffer>,
	_guard: SessionGuard,
	/// What the first SETUP asked for, before any fallback from `Extern` to `Sub`.
	pub path: crate::url::ResolvedPath,
	pub has_audio: bool,
	pub last_activity: Mutex<Instant>,
	/// One of each kind. Shared with the send loop, which sees the tracks that a later SETUP adds.
	pub tracks: Arc<Mutex<Vec<TrackEntry>>>,
	pub play: Arc<PlayGate>,
}

impl SessionEntry {
	pub fn new(
		cancel: CancellationToken,
		last_frame: Arc<LastFrameBuffer>,
		guard: SessionGuard,
		path: crate::url::ResolvedPath,
		has_audio: bool,
		tracks: Vec<TrackEntry>,
	) -> Self {
		Self {
			cancel,
			last_frame,
			_guard: guard,
			path,
			has_audio,
			last_activity: Mutex::new(Instant::now()),
			tracks: Arc::new(Mutex::new(tracks)),
			play: Arc::new(PlayGate::new()),
		}
	}

	pub fn has_track(&self, kind: TrackKind) -> bool {
		let tracks = self.tracks.lock().expect("tracks lock poisoned");
		tracks.iter().any(|t| t.kind == kind)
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

	pub fn len(&self) -> usize {
		self.entries.lock().expect("registry lock poisoned").len()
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

	/// Replaces the track of the same kind, which closes its sockets. Does nothing when the session
	/// is unknown.
	pub fn set_track(&self, id: &str, track: TrackEntry) {
		self.with_entry(id, |entry| {
			let mut tracks = entry.tracks.lock().expect("tracks lock poisoned");
			tracks.retain(|t| t.kind != track.kind);
			tracks.push(track);
		});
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

	/// Renews the sessions whose player sent RTCP over UDP since `last_call`. Counts from there,
	/// so that a player that vanishes is swept no later than one that sent a request.
	pub fn touch_alive(&self, last_call: Instant) {
		let entries = self.entries.lock().expect("registry lock poisoned");
		for entry in entries.values() {
			let tracks = entry.tracks.lock().expect("tracks lock poisoned");
			// Not `any`: it stops at the first track, and the reports for the other would count later.
			let alive = tracks.iter().filter(|t| t.transport.client_alive()).count() > 0;
			if alive {
				let mut last_activity = entry
					.last_activity
					.lock()
					.expect("last_activity lock poisoned");
				*last_activity = last_call.max(*last_activity);
			}
		}
	}

	/// Returns the cameras of the removed sessions. Their entries are dropped after the lock is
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
		let mut cameras = Vec::with_capacity(expired.len());
		for (_, entry) in expired {
			entry.cancel.cancel();
			cameras.push(entry.path.camera.clone());
		}
		cameras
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

	pub(crate) fn stub_entry(cancel: CancellationToken, tracks: Vec<TrackEntry>) -> SessionEntry {
		let path = crate::url::ResolvedPath {
			camera: "cam".into(),
			stream: crate::url::StreamKind::Main,
		};
		SessionEntry::new(
			cancel,
			Arc::new(LastFrameBuffer::new()),
			Box::new(()),
			path,
			true,
			tracks,
		)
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
		let entry = stub_entry(cancel.clone(), vec![track()]);
		registry.insert("sess-1".to_string(), entry);

		let removed = registry.sweep_expired(Duration::from_nanos(0));
		assert_eq!(removed, ["cam"]);
		assert!(cancel.is_cancelled(), "expired entry's cancel token fires");
	}

	#[tokio::test(start_paused = true)]
	async fn touch_all_refreshes_every_session() {
		let registry = SessionRegistry::new();
		for id in ["a", "b"] {
			let entry = stub_entry(CancellationToken::new(), vec![]);
			registry.insert(id.to_string(), entry);
		}
		tokio::time::advance(Duration::from_millis(30)).await;
		registry.touch_all();
		assert!(registry.sweep_expired(Duration::from_millis(20)).is_empty());
		tokio::time::advance(Duration::from_millis(30)).await;
		assert_eq!(registry.sweep_expired(Duration::from_millis(20)).len(), 2);
	}

	#[test]
	fn clear_drops_all_entries_and_fires_each_cancel_token() {
		let registry = SessionRegistry::new();
		let cancel_a = CancellationToken::new();
		let cancel_b = CancellationToken::new();
		registry.insert(
			"sess-a".to_string(),
			stub_entry(cancel_a.clone(), vec![track()]),
		);
		registry.insert(
			"sess-b".to_string(),
			stub_entry(cancel_b.clone(), vec![track()]),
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
}
