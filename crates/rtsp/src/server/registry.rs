use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::buffer::{LastFrameBuffer, VideoBurst};
use crate::provider::SessionGuard;
use crate::server::transport::Transport;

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

/// What the connection shares with the send loops of a session.
#[derive(Default)]
pub struct SessionShared {
	pub cancel: CancellationToken,
	/// One of each kind. The send loops see the tracks that a later SETUP adds.
	pub tracks: Mutex<Vec<TrackEntry>>,
	pub paused: AtomicBool,
}

pub struct SessionEntry {
	pub shared: Arc<SessionShared>,
	/// The first PLAY takes it and starts the send loops with the burst that `RTP-Info` describes.
	/// RTP between two SETUPs broke the RECORD pipe of go2rtc's `ffmpeg:` source.
	pub play: Option<oneshot::Sender<Option<VideoBurst>>>,
	pub last_frame: Arc<LastFrameBuffer>,
	_guard: SessionGuard,
	/// What the first SETUP asked for, before any fallback from `Extern` to `Sub`.
	pub path: crate::url::ResolvedPath,
	pub has_audio: bool,
	last_activity: Instant,
}

impl SessionEntry {
	pub fn new(
		shared: Arc<SessionShared>,
		play: oneshot::Sender<Option<VideoBurst>>,
		last_frame: Arc<LastFrameBuffer>,
		guard: SessionGuard,
		path: crate::url::ResolvedPath,
		has_audio: bool,
	) -> Self {
		Self {
			shared,
			play: Some(play),
			last_frame,
			_guard: guard,
			path,
			has_audio,
			last_activity: Instant::now(),
		}
	}

	pub fn has_track(&self, kind: TrackKind) -> bool {
		let tracks = self.shared.tracks.lock().expect("tracks lock poisoned");
		tracks.iter().any(|t| t.kind == kind)
	}
}

impl Drop for SessionEntry {
	fn drop(&mut self) {
		self.shared.cancel.cancel();
	}
}

/// Entries are dropped after the lock is released, because that drop also releases the wake lock.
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

	pub fn remove(&self, id: &str) -> bool {
		let entry = self
			.entries
			.lock()
			.expect("registry lock poisoned")
			.remove(id);
		entry.is_some()
	}

	pub fn clear(&self) {
		let _entries = std::mem::take(&mut *self.entries.lock().expect("registry lock poisoned"));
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
	pub fn with_entry<R>(&self, id: &str, f: impl FnOnce(&mut SessionEntry) -> R) -> Option<R> {
		let mut entries = self.entries.lock().expect("registry lock poisoned");
		entries.get_mut(id).map(f)
	}

	/// Replaces the track of the same kind, which closes its sockets. Does nothing when the session
	/// is unknown.
	pub fn set_track(&self, id: &str, track: TrackEntry) {
		self.with_entry(id, |entry| {
			let mut tracks = entry.shared.tracks.lock().expect("tracks lock poisoned");
			tracks.retain(|t| t.kind != track.kind);
			tracks.push(track);
		});
	}

	pub fn touch(&self, id: &str) {
		self.with_entry(id, |entry| entry.last_activity = Instant::now());
	}

	pub fn touch_all(&self) {
		let now = Instant::now();
		let mut entries = self.entries.lock().expect("registry lock poisoned");
		for entry in entries.values_mut() {
			entry.last_activity = now;
		}
	}

	/// Renews the sessions whose player sent RTCP over UDP since `last_call`. Counts from there,
	/// so that a player that vanishes is swept no later than one that sent a request.
	pub fn touch_alive(&self, last_call: Instant) {
		let mut entries = self.entries.lock().expect("registry lock poisoned");
		for entry in entries.values_mut() {
			let tracks = entry.shared.tracks.lock().expect("tracks lock poisoned");
			// Not `any`: it stops at the first track, and the reports for the other would count later.
			let alive = tracks.iter().filter(|t| t.transport.client_alive()).count() > 0;
			if alive {
				entry.last_activity = entry.last_activity.max(last_call);
			}
		}
	}

	/// Returns the cameras of the removed sessions.
	pub fn sweep_expired(&self, max_idle: Duration) -> Vec<String> {
		let expired: Vec<(String, SessionEntry)> = self
			.entries
			.lock()
			.expect("registry lock poisoned")
			.extract_if(|_, entry| entry.last_activity.elapsed() > max_idle)
			.collect();
		let cameras = expired.iter().map(|(_, entry)| entry.path.camera.clone());
		cameras.collect()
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

	pub(crate) fn stub_entry(
		tracks: Vec<TrackEntry>,
	) -> (SessionEntry, oneshot::Receiver<Option<VideoBurst>>) {
		let shared = SessionShared {
			tracks: Mutex::new(tracks),
			..Default::default()
		};
		let path = crate::url::ResolvedPath {
			camera: "cam".into(),
			stream: crate::url::StreamKind::Main,
		};
		let (play, started) = oneshot::channel();
		let last_frame = Arc::new(LastFrameBuffer::new());
		let entry = SessionEntry::new(Arc::new(shared), play, last_frame, Box::new(()), path, true);
		(entry, started)
	}

	fn insert(registry: &SessionRegistry, id: &str) -> CancellationToken {
		let (entry, _) = stub_entry(vec![]);
		let cancel = entry.shared.cancel.clone();
		registry.insert(id.to_string(), entry);
		cancel
	}

	#[test]
	fn sweep_expired_removes_and_cancels_stale_entries() {
		let registry = SessionRegistry::new();
		let cancel = insert(&registry, "sess-1");
		let removed = registry.sweep_expired(Duration::from_nanos(0));
		assert_eq!(removed, ["cam"]);
		assert!(cancel.is_cancelled(), "expired entry's cancel token fires");
	}

	#[tokio::test(start_paused = true)]
	async fn touch_all_refreshes_every_session() {
		let registry = SessionRegistry::new();
		for id in ["a", "b"] {
			insert(&registry, id);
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
		let cancels = ["sess-a", "sess-b"].map(|id| insert(&registry, id));
		registry.clear();
		assert!(registry.is_empty());
		assert!(cancels.iter().all(CancellationToken::is_cancelled));
	}
}
