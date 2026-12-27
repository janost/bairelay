//! No RTCP Sender Reports: each one made mpv and ffmpeg re-anchor their clock, which showed as an
//! audio-video hitch.

use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::{broadcast, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::buffer::VideoBurst;
use crate::provider::Frame;
use crate::rtp::RtpCounters;
use crate::server::registry::{SessionRegistry, SessionShared, TrackKind};
use crate::server::transport::Transport;

struct RuntimeTrack {
	transport: Arc<dyn Transport>,
	counters: RtpCounters,
}

/// About 16 KB of video. Sound takes its turn after each write, and one write per packet costs
/// several times the CPU.
pub const PACKETS_PER_WRITE: usize = 12;

/// Stops only between two writes: half a `$` frame would corrupt the next RTSP response.
async fn send_all(
	packets: &[Vec<u8>],
	transport: &Arc<dyn Transport>,
	cancel: &CancellationToken,
) -> io::Result<()> {
	for batch in packets.chunks(PACKETS_PER_WRITE) {
		if cancel.is_cancelled() {
			break;
		}
		transport.send_packets(batch).await?;
	}
	Ok(())
}

async fn dispatch_one(
	frame: &Frame,
	track: &mut RuntimeTrack,
	cancel: &CancellationToken,
) -> io::Result<()> {
	let packets = crate::server::packetizer::dispatch(frame, &mut track.counters);
	send_all(&packets, &track.transport, cancel).await
}

/// `None` until a SETUP has added a track of this kind; for audio that can be after PLAY.
fn build_runtime_for_kind(shared: &SessionShared, kind: TrackKind) -> Option<RuntimeTrack> {
	let tracks = shared.tracks.lock().expect("tracks lock poisoned");
	let entry = tracks.iter().find(|t| t.kind == kind)?;
	Some(RuntimeTrack {
		transport: Arc::clone(&entry.transport),
		counters: RtpCounters::new(entry.ssrc, entry.initial_seq),
	})
}

/// Video and audio have a loop each: in a shared loop every 4K IDR held the audio back for up to
/// 1.4 s. When one loop ends by itself, the session ends and cancels `connection`.
pub async fn run(
	frames: broadcast::Receiver<Frame>,
	shared: Arc<SessionShared>,
	sessions: Arc<SessionRegistry>,
	session_id: String,
	play: oneshot::Receiver<Option<(VideoBurst, u32)>>,
	connection: CancellationToken,
) {
	let started = tokio::time::Instant::now();
	send_until_the_end(frames, shared, play, connection).await;
	sessions.remove(&session_id);
	tracing::info!(secs = started.elapsed().as_secs(), "RTSP session ended");
}

async fn send_until_the_end(
	mut frames: broadcast::Receiver<Frame>,
	shared: Arc<SessionShared>,
	play: oneshot::Receiver<Option<(VideoBurst, u32)>>,
	connection: CancellationToken,
) {
	// The session has ended before PLAY.
	let Ok(replay) = play.await else {
		return;
	};

	// The replay covers the start, and a receiver from SETUP would lag when PLAY comes late.
	frames = frames.resubscribe();
	let audio_frames = frames.resubscribe();
	let mut joinset = tokio::task::JoinSet::new();
	let video = video_dispatch_loop(frames, replay, Arc::clone(&shared));
	joinset.spawn(video.in_current_span());
	let audio = audio_dispatch_loop(audio_frames, Arc::clone(&shared));
	joinset.spawn(audio.in_current_span());

	// `cancel` is checked first, because it ends the loops too.
	tokio::select! {
		biased;
		_ = shared.cancel.cancelled() => {}
		_ = shared.outdated.cancelled() => connection.cancel(),
		ended = joinset.join_next() => {
			if let Some(Ok(Err(e))) = ended {
				tracing::info!(error = %e, "cannot write to the player; its session ends");
			}
			connection.cancel();
		}
	}
	shared.cancel.cancel();
	while joinset.join_next().await.is_some() {}
}

/// `None` ends the session, also after a lag: the decoder has lost frames that it needs, so the
/// client must reconnect. A loop that waits for a keyframe needs none of them: `may_lag`.
async fn next_frame(
	frames: &mut broadcast::Receiver<Frame>,
	cancel: &CancellationToken,
	kind: &'static str,
	may_lag: bool,
) -> Option<Frame> {
	loop {
		let recv = tokio::select! {
			biased;
			_ = cancel.cancelled() => return None,
			recv = frames.recv() => recv,
		};
		match recv {
			Ok(f) => return Some(f),
			Err(broadcast::error::RecvError::Lagged(_)) if may_lag => {}
			Err(broadcast::error::RecvError::Lagged(n)) => {
				tracing::warn!(missed = n, kind, "subscriber lagged; dropping session");
				return None;
			}
			Err(broadcast::error::RecvError::Closed) => return None,
		}
	}
}

async fn video_dispatch_loop(
	mut frames: broadcast::Receiver<Frame>,
	replay: Option<(VideoBurst, u32)>,
	shared: Arc<SessionShared>,
) -> io::Result<()> {
	let mut track: Option<RuntimeTrack> = build_runtime_for_kind(&shared, TrackKind::Video);

	// While set, live P-frames lack their reference: only a keyframe after this timestamp goes out.
	let mut awaiting_live_keyframe: Option<u32> = None;
	if let Some(t) = track.as_mut()
		&& let Some((burst, pts)) = replay
	{
		let sent = replay_burst(&burst, pts, t, &shared.cancel).await?;
		// An empty burst must not hold live P-frames back until the next IDR.
		awaiting_live_keyframe = sent.then_some(burst.captured_pts_90khz);
	}

	while let Some(mut frame) = next_frame(
		&mut frames,
		&shared.cancel,
		"video",
		awaiting_live_keyframe.is_some(),
	)
	.await
	{
		let Frame::Video {
			keyframe,
			pts_90khz,
			..
		} = &mut frame
		else {
			continue;
		};
		let (keyframe, pts) = (*keyframe, *pts_90khz);

		let step = |before: u32| pts.wrapping_sub(before).cast_signed();
		if shared.paused.load(Ordering::Relaxed) {
			// Only forward: the pacer can still hold frames that are older than the replay.
			if awaiting_live_keyframe.is_none_or(|before| step(before) > 0) {
				awaiting_live_keyframe = Some(pts);
			}
			continue;
		}
		*pts_90khz = shared.clock.lock().expect("clock lock poisoned").video(pts);

		if track.is_none() {
			track = build_runtime_for_kind(&shared, TrackKind::Video);
		}
		let Some(track) = track.as_mut() else {
			continue;
		};

		if let Some(before) = awaiting_live_keyframe {
			if !keyframe || step(before) < 0 {
				continue;
			}
			awaiting_live_keyframe = None;
			// The pacer sends a keyframe after it was stored: this is the one just replayed.
			if step(before) == 0 {
				continue;
			}
		}

		dispatch_one(&frame, track, &shared.cancel).await?;
	}
	Ok(())
}

async fn audio_dispatch_loop(
	mut frames: broadcast::Receiver<Frame>,
	shared: Arc<SessionShared>,
) -> io::Result<()> {
	let mut track: Option<RuntimeTrack> = build_runtime_for_kind(&shared, TrackKind::Audio);

	while let Some(mut frame) = next_frame(&mut frames, &shared.cancel, "audio", false).await {
		let Frame::Audio { pts, .. } = &mut frame else {
			continue;
		};
		if shared.paused.load(Ordering::Relaxed) {
			continue;
		}
		let moved = shared
			.clock
			.lock()
			.expect("clock lock poisoned")
			.audio(*pts);
		let Some(moved) = moved else {
			continue;
		};
		*pts = moved;

		if track.is_none() {
			track = build_runtime_for_kind(&shared, TrackKind::Audio);
		}
		let Some(track) = track.as_mut() else {
			continue;
		};

		dispatch_one(&frame, track, &shared.cancel).await?;
	}
	Ok(())
}

/// Not from 0: the jump to the live pts made go2rtc drop the feed. Sends no parameter sets: go2rtc
/// packed them into an HEVC AP that its own depayloader cannot split.
async fn replay_burst(
	burst: &VideoBurst,
	pts: u32,
	track: &mut RuntimeTrack,
	cancel: &CancellationToken,
) -> io::Result<bool> {
	let pkts = crate::server::packetizer::packetize_video(
		burst.codec,
		&burst.iframe_nals,
		pts,
		&mut track.counters,
	);
	send_all(&pkts, &track.transport, cancel).await?;
	Ok(!pkts.is_empty())
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::Mutex;
	use std::time::Duration;

	use crate::codec::VideoCodec;
	use crate::provider::{AudioPayload, Frame};
	use crate::server::registry::TrackEntry;
	use crate::server::registry::tests::stub_entry;
	use crate::server::transport::noop_transport_for_tests;
	use bytes::Bytes;

	fn track(kind: TrackKind, ssrc: u32) -> TrackEntry {
		TrackEntry {
			kind,
			transport: noop_transport_for_tests(),
			ssrc,
			initial_seq: 0,
			control_uri: String::new(),
		}
	}

	fn video_frame(keyframe: bool, pts: u32) -> Frame {
		Frame::Video {
			codec: VideoCodec::H264,
			nals: vec![Bytes::from_static(if keyframe {
				&[0x65, 0xaa, 0xbb]
			} else {
				&[0x41, 0xaa, 0xbb]
			})],
			pts_90khz: pts,
			keyframe,
		}
	}

	fn burst(pts: u32) -> VideoBurst {
		VideoBurst {
			codec: VideoCodec::H264,
			iframe_nals: vec![Bytes::from_static(&[0x65, 0xaa, 0xbb, 0xcc])],
			captured_pts_90khz: pts,
			audio_pts: 1,
		}
	}

	fn audio_frame(pts: u32) -> Frame {
		Frame::Audio {
			payload: AudioPayload::G711Ulaw {
				samples: Bytes::from_static(&[0x7f; 160]),
			},
			pts,
		}
	}

	struct Fixture {
		tx: broadcast::Sender<Frame>,
		rx: broadcast::Receiver<Frame>,
		shared: Arc<SessionShared>,
		started: oneshot::Receiver<Option<(VideoBurst, u32)>>,
		/// Holds one session, "sess".
		sessions: Arc<SessionRegistry>,
		connection: CancellationToken,
	}

	impl Fixture {
		fn new(tracks: Vec<TrackEntry>, capacity: usize) -> Self {
			let (tx, rx) = broadcast::channel::<Frame>(capacity);
			let (entry, started) = stub_entry(tracks);
			let shared = Arc::clone(&entry.shared);
			let sessions = Arc::new(SessionRegistry::new());
			sessions.insert("sess".to_string(), entry);
			Self {
				tx,
				rx,
				shared,
				started,
				sessions,
				connection: CancellationToken::new(),
			}
		}

		/// Keep the returned sender alive: dropping it closes the broadcast.
		fn spawn(self) -> (broadcast::Sender<Frame>, tokio::task::JoinHandle<()>) {
			let handle = tokio::spawn(run(
				self.rx,
				self.shared,
				self.sessions,
				"sess".to_string(),
				self.started,
				self.connection,
			));
			(self.tx, handle)
		}
	}

	fn play(sessions: &SessionRegistry, replay: Option<VideoBurst>) {
		let play = sessions.with_entry("sess", |e| e.play.take()).unwrap();
		let replay = replay.map(|burst| (burst.clone(), burst.captured_pts_90khz));
		play.unwrap().send(replay).unwrap();
	}

	async fn yield_many(n: usize) {
		for _ in 0..n {
			tokio::task::yield_now().await;
		}
	}

	async fn join(handle: tokio::task::JoinHandle<()>, what: &str) {
		tokio::time::timeout(Duration::from_millis(500), handle)
			.await
			.unwrap_or_else(|_| panic!("run did not exit: {what}"))
			.unwrap();
	}

	#[derive(Default)]
	struct Recorder {
		sent: Mutex<Vec<Vec<u8>>>,
		/// Held by a test that plays a slow client.
		link: tokio::sync::Mutex<()>,
	}
	#[async_trait::async_trait]
	impl Transport for Recorder {
		async fn send_packets(&self, packets: &[Vec<u8>]) -> std::io::Result<()> {
			let _link = self.link.lock().await;
			self.sent.lock().unwrap().extend_from_slice(packets);
			Ok(())
		}
	}
	impl Recorder {
		fn track(self: &Arc<Self>, kind: TrackKind) -> TrackEntry {
			let transport = Arc::clone(self) as Arc<dyn Transport>;
			TrackEntry {
				transport,
				..track(kind, 1)
			}
		}

		fn timestamps(&self) -> Vec<u32> {
			let sent = self.sent.lock().unwrap();
			let timestamp = |p: &Vec<u8>| u32::from_be_bytes(p[4..8].try_into().unwrap());
			sent.iter().map(timestamp).collect()
		}
	}

	#[tokio::test(start_paused = true)]
	async fn live_video_goes_on_where_the_replayed_keyframe_leaves_off() {
		const KEY: bool = true;
		const T: u32 = 900_000;
		for (case, replayed, live, sent) in [
			(
				"the live copy of the replay comes later",
				T,
				vec![(KEY, T), (false, T + 3_600)],
				vec![T, T + 3_600],
			),
			(
				"P-frames of the GOP before",
				T,
				vec![(false, T + 3_600), (KEY, T + 7_200), (false, T + 10_800)],
				vec![T, T + 7_200, T + 10_800],
			),
			(
				"a keyframe older than the replay",
				T,
				vec![
					(KEY, T - 7_200),
					(false, T - 3_600),
					(KEY, T),
					(false, T + 1),
				],
				vec![T, T + 1],
			),
			(
				"the timestamp wraps",
				u32::MAX,
				vec![(KEY, u32::MAX - 1), (false, u32::MAX), (KEY, 1), (false, 2)],
				vec![u32::MAX, 1, 2],
			),
		] {
			let rec = Arc::new(Recorder::default());
			let fx = Fixture::new(vec![rec.track(TrackKind::Video)], 32);
			play(&fx.sessions, Some(burst(replayed)));
			let cancel = fx.shared.cancel.clone();
			let connection = fx.connection.clone();
			let (tx, handle) = fx.spawn();
			yield_many(8).await;
			for (keyframe, pts) in live {
				tx.send(video_frame(keyframe, pts)).unwrap();
			}
			yield_many(8).await;
			assert_eq!(rec.timestamps(), sent, "{case}");
			cancel.cancel();
			join(handle, case).await;
			assert!(!connection.is_cancelled(), "TEARDOWN keeps the connection");
		}
	}

	#[tokio::test]
	async fn run_exits_when_the_session_ends_before_play() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 32);
		fx.sessions.clear();
		let (_tx, handle) = fx.spawn();
		join(handle, "ended before PLAY").await;
	}

	#[tokio::test(start_paused = true)]
	async fn a_late_play_gets_the_replay_and_then_live_video() {
		for (replay, sent) in [
			(Some(burst(12_345)), vec![12_345, 15_945]),
			(None, vec![15_945]),
		] {
			let rec = Arc::new(Recorder::default());
			let mut video = rec.track(TrackKind::Video);
			video.initial_seq = 4242;
			let fx = Fixture::new(vec![video], 2);
			let sessions = Arc::clone(&fx.sessions);
			let cancel = fx.shared.cancel.clone();
			let (tx, handle) = fx.spawn();

			for pts in 0..10 {
				tx.send(video_frame(true, pts)).unwrap();
				yield_many(8).await;
			}
			assert!(rec.timestamps().is_empty(), "media before PLAY");

			play(&sessions, replay);
			yield_many(8).await;
			tx.send(video_frame(true, 15_945)).unwrap();
			yield_many(8).await;
			assert_eq!(rec.timestamps(), sent);
			assert_eq!(rec.sent.lock().unwrap()[0][2..4], 4242u16.to_be_bytes());
			cancel.cancel();
			join(handle, "cancel after PLAY").await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_pause_drops_media_and_play_goes_on_with_a_keyframe() {
		let (video, audio) = (Arc::new(Recorder::default()), Arc::new(Recorder::default()));
		let tracks = vec![video.track(TrackKind::Video), audio.track(TrackKind::Audio)];
		let fx = Fixture::new(tracks, 32);
		let shared = Arc::clone(&fx.shared);
		let pause = |on| shared.paused.store(on, Ordering::Relaxed);
		play(&fx.sessions, Some(burst(90_000)));
		let (tx, handle) = fx.spawn();
		yield_many(8).await;
		let send = async |first_pts: u32, keyframe| {
			tx.send(video_frame(keyframe, first_pts)).unwrap();
			tx.send(video_frame(false, first_pts + 1)).unwrap();
			tx.send(audio_frame(first_pts)).unwrap();
			yield_many(8).await;
		};

		// The pacer can still hold frames that are older than the replay.
		pause(true);
		send(70_000, true).await;
		pause(false);
		send(80_000, true).await;
		assert_eq!(video.timestamps(), [90_000]);
		assert_eq!(audio.timestamps(), [80_000]);

		send(100_000, true).await;
		pause(true);
		send(110_000, true).await;
		assert_eq!(video.timestamps()[1..], [100_000, 100_001]);
		assert_eq!(audio.timestamps()[1..], [100_000]);

		pause(false);
		send(120_000, false).await;
		send(130_000, true).await;
		assert_eq!(video.timestamps()[3..], [130_000, 130_001]);
		assert_eq!(audio.timestamps()[2..], [120_000, 130_000]);
		shared.cancel.cancel();
		join(handle, "cancel").await;
	}

	#[tokio::test(start_paused = true)]
	async fn run_picks_up_audio_track_appended_after_play() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 32);
		play(&fx.sessions, None);
		let shared = Arc::clone(&fx.shared);
		let (tx, handle) = fx.spawn();
		// Audio before the track exists is dropped without ending the task.
		tx.send(audio_frame(0)).unwrap();
		yield_many(8).await;
		let rec = Arc::new(Recorder::default());
		let audio = rec.track(TrackKind::Audio);
		shared.tracks.lock().unwrap().push(audio);
		tx.send(audio_frame(160)).unwrap();
		yield_many(8).await;
		assert_eq!(rec.timestamps(), [160]);
		shared.cancel.cancel();
		join(handle, "cancel").await;
	}

	#[tokio::test]
	async fn run_exits_on_broadcast_closed() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 32);
		play(&fx.sessions, None);
		let sessions = Arc::clone(&fx.sessions);
		let (tx, handle) = fx.spawn();
		drop(tx);
		join(handle, "broadcast closed").await;
		assert!(sessions.is_empty());
	}

	#[tokio::test(start_paused = true)]
	async fn a_lag_ends_the_session_unless_the_next_keyframe_covers_it() {
		for (replay, sent) in [(None, vec![1]), (Some(burst(1)), vec![1, 1_000])] {
			let goes_on = replay.is_some();
			let rec = Arc::new(Recorder::default());
			let fx = Fixture::new(vec![rec.track(TrackKind::Video)], 2);
			play(&fx.sessions, replay);
			let cancel = fx.shared.cancel.clone();
			let sessions = Arc::clone(&fx.sessions);
			let (tx, handle) = fx.spawn();

			let slow = rec.link.lock().await;
			yield_many(8).await;
			tx.send(video_frame(true, 1)).unwrap();
			yield_many(8).await;
			for pts in 2..12 {
				tx.send(video_frame(false, pts)).unwrap();
				yield_many(8).await;
			}
			drop(slow);
			yield_many(8).await;
			let _ = tx.send(video_frame(true, 1_000));
			yield_many(8).await;
			assert_eq!(rec.timestamps(), sent);
			assert_eq!(sessions.is_empty(), !goes_on);
			cancel.cancel();
			join(handle, "after a lag").await;
		}
	}

	#[tokio::test]
	async fn a_cancel_stops_a_keyframe_after_the_write_in_progress() {
		let rec = Arc::new(Recorder::default());
		let transport = Arc::clone(&rec) as Arc<dyn Transport>;
		let cancel = CancellationToken::new();
		let keyframe = vec![vec![0u8; 12]; 360];
		let slow = rec.link.lock().await;
		let stop = async {
			cancel.cancel();
			drop(slow);
		};
		let (sent, ()) = tokio::join!(send_all(&keyframe, &transport, &cancel), stop);
		sent.unwrap();
		assert_eq!(rec.timestamps().len(), PACKETS_PER_WRITE);
	}

	struct FailingTransport;
	#[async_trait::async_trait]
	impl Transport for FailingTransport {
		async fn send_packets(&self, _: &[Vec<u8>]) -> std::io::Result<()> {
			Err(std::io::Error::other("boom"))
		}
	}

	#[tokio::test(start_paused = true)]
	async fn run_exits_when_a_live_send_fails() {
		for (kind, frame) in [
			(TrackKind::Video, video_frame(true, 0)),
			(TrackKind::Audio, audio_frame(0)),
		] {
			let mut failing = track(kind, 1);
			failing.transport = Arc::new(FailingTransport);
			let fx = Fixture::new(vec![failing], 32);
			play(&fx.sessions, None);
			let connection = fx.connection.clone();
			let (tx, handle) = fx.spawn();
			// The loops see only frames sent after the start.
			yield_many(8).await;
			tx.send(frame).unwrap();
			join(handle, &format!("{kind:?} send failed")).await;
			assert!(connection.is_cancelled(), "{kind:?}");
		}
	}

	fn failing_track() -> RuntimeTrack {
		RuntimeTrack {
			transport: Arc::new(FailingTransport),
			counters: RtpCounters::new(1, 0),
		}
	}

	#[tokio::test]
	async fn replay_burst_errs_on_failing_transport() {
		for (codec, header) in [
			(VideoCodec::H264, vec![0x65u8]),
			(VideoCodec::H265, vec![0x26u8, 0x01]),
		] {
			// Large IDR forces the FU path.
			let mut big = header;
			big.extend(vec![0xaa; 5000]);
			let burst = VideoBurst {
				codec,
				iframe_nals: vec![big.into()],
				..burst(0)
			};
			let res =
				replay_burst(&burst, 0, &mut failing_track(), &CancellationToken::new()).await;
			assert!(res.is_err());
		}
	}
}
