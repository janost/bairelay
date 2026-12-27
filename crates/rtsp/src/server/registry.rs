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
	/// See [`crate::provider::SubscriptionHandle::outdated`].
	pub outdated: CancellationToken,
	/// One of each kind. The send loops see the tracks that a later SETUP adds.
	pub tracks: Mutex<Vec<TrackEntry>>,
	pub paused: AtomicBool,
	pub clock: Mutex<SessionClock>,
}

/// The timestamps of a session are those of the stream, unless that is behind the start that PLAY
/// gave: a camera that was silent then sends its backlog. The session stays ahead by `shift`.
#[derive(Default)]
pub struct SessionClock {
	/// 0 without sound.
	audio_rate: u32,
	/// The time that picture and sound of the stream had at PLAY, until the first live picture.
	start: Option<(u32, u32)>,
	/// In ticks of 90 kHz.
	shift: u32,
}

impl SessionClock {
	pub fn new(audio_rate: u32) -> Self {
		Self {
			audio_rate,
			..Default::default()
		}
	}

	/// Returns the `rtptime` of picture and sound. `live` is the time that the stream has now.
	pub fn play(&mut self, burst: &VideoBurst, live: u32) -> (u32, u32) {
		// No picture may have followed the start before a PAUSE yet.
		self.video(live);
		let since_burst = live.wrapping_sub(burst.captured_pts_90khz).cast_signed();
		let audio_at = |ticks: i64| burst.audio_pts.wrapping_add(self.samples(ticks));
		let start = (live, audio_at(since_burst.into()));
		// A burst that still waits in the pacer keeps its time: its P-frames follow it at once, and
		// ffmpeg would show the first picture for as long as the step to them.
		let moved = self.shift.wrapping_add(since_burst.max(0).cast_unsigned());
		let video = burst.captured_pts_90khz.wrapping_add(moved);
		let audio = audio_at(moved.into()).max(1);
		self.start = Some(start);
		(video, audio)
	}

	pub fn video(&mut self, pts: u32) -> u32 {
		if let Some((start, _)) = self.start.take() {
			// 1 ms after the start, the finest step that Matroska and FLV can store.
			let behind = start.wrapping_add(90).wrapping_sub(pts).cast_signed();
			self.shift = self.shift.wrapping_add(behind.max(0).cast_unsigned());
		}
		pts.wrapping_add(self.shift)
	}

	/// `None` for sound from before the start: the shift is not known before the first picture.
	pub fn audio(&self, pts: u32) -> Option<u32> {
		let after = |(_, start)| pts.wrapping_sub(start).cast_signed() >= 0;
		self.start
			.is_none_or(after)
			.then(|| pts.wrapping_add(self.samples(self.shift.into())))
	}

	fn samples(&self, ticks: i64) -> u32 {
		(ticks * i64::from(self.audio_rate) / 90_000) as u32
	}
}

pub struct SessionEntry {
	pub shared: Arc<SessionShared>,
	/// The first PLAY takes it and starts the send loops with the burst that `RTP-Info` describes and
	/// its PTS. RTP between two SETUPs broke the RECORD pipe of go2rtc's `ffmpeg:` source.
	pub play: Option<oneshot::Sender<Option<(VideoBurst, u32)>>>,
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
		play: oneshot::Sender<Option<(VideoBurst, u32)>>,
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
	) -> (SessionEntry, oneshot::Receiver<Option<(VideoBurst, u32)>>) {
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
	fn a_pause_does_not_take_the_session_back_behind_its_start() {
		let burst = VideoBurst {
			codec: crate::codec::VideoCodec::H264,
			iframe_nals: vec![],
			captured_pts_90khz: 900_000,
			audio_pts: 80_001,
		};
		let mut clock = SessionClock::new(8_000);
		// In a silence of the camera. Its backlog comes during the pause.
		assert_eq!(clock.play(&burst, 2_700_000), (2_700_000, 240_001));
		assert_eq!(clock.play(&burst, 1_000_000), (2_700_090, 240_009));
		assert_eq!(clock.video(1_003_600), 2_703_690);
		assert_eq!(clock.audio(89_000), Some(89_000 + 151_119));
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
