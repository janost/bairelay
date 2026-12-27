//! No RTCP Sender Reports: each one made mpv and ffmpeg re-anchor their clock, which showed as an
//! audio-video hitch.

use std::sync::{Arc, Mutex};

use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::buffer::VideoBurst;
use crate::provider::Frame;
use crate::rtp::RtpCounters;
use crate::server::registry::{PlayGate, SessionRegistry, TrackEntry, TrackKind};
use crate::server::transport::Transport;

struct RuntimeTrack {
	transport: Arc<dyn Transport>,
	counters: RtpCounters,
}

/// Stops only between packets: half a `$` frame would corrupt the next RTSP response.
async fn send_all(
	packets: &[Vec<u8>],
	transport: &Arc<dyn Transport>,
	cancel: &CancellationToken,
) -> Result<(), ()> {
	for pkt in packets {
		if cancel.is_cancelled() || transport.send_rtp(pkt).await.is_err() {
			return Err(());
		}
	}
	Ok(())
}

async fn dispatch_one(
	frame: &Frame,
	track: &mut RuntimeTrack,
	cancel: &CancellationToken,
) -> Result<(), ()> {
	let packets = crate::server::packetizer::dispatch(frame, &mut track.counters);
	send_all(&packets, &track.transport, cancel).await
}

/// `None` until a SETUP has added a track of this kind; for audio that can be after PLAY.
fn build_runtime_for_kind(
	shared: &Arc<Mutex<Vec<TrackEntry>>>,
	kind: TrackKind,
) -> Option<RuntimeTrack> {
	let guard = shared.lock().expect("session tracks lock poisoned");
	let entry = guard.iter().find(|t| t.kind == kind)?;
	Some(RuntimeTrack {
		transport: Arc::clone(&entry.transport),
		counters: RtpCounters {
			ssrc: entry.ssrc,
			seq: entry.initial_seq,
		},
	})
}

/// Video and audio have a loop each: in a shared loop every 4K IDR held the audio back for up to
/// 1.4 s. When one loop ends by itself, the session ends and cancels `connection`.
pub async fn run(
	frames: broadcast::Receiver<Frame>,
	session_tracks: Arc<Mutex<Vec<TrackEntry>>>,
	sessions: Arc<SessionRegistry>,
	session_id: String,
	play: Arc<PlayGate>,
	cancel: CancellationToken,
	connection: CancellationToken,
) {
	let replay = tokio::select! {
		_ = cancel.cancelled() => {
			let _ = sessions.remove(&session_id);
			return;
		}
		replay = play.wait() => replay,
	};

	// Video keeps the original receiver and with it the frames sent since SETUP; audio starts now.
	let audio_frames = frames.resubscribe();
	let mut joinset = tokio::task::JoinSet::new();

	{
		let session_tracks = Arc::clone(&session_tracks);
		let cancel = cancel.clone();
		joinset.spawn(async move {
			video_dispatch_loop(frames, replay, session_tracks, cancel).await;
		});
	}
	{
		let session_tracks = Arc::clone(&session_tracks);
		let cancel = cancel.clone();
		joinset.spawn(async move {
			audio_dispatch_loop(audio_frames, session_tracks, cancel).await;
		});
	}

	// `cancel` is checked first, because it ends the loops too.
	tokio::select! {
		biased;
		_ = cancel.cancelled() => {}
		_ = joinset.join_next() => connection.cancel(),
	}
	cancel.cancel();
	while joinset.join_next().await.is_some() {}

	let _ = sessions.remove(&session_id);
}

/// `None` ends the session, also after a lag: the decoder has lost frames that it needs, so the
/// client must reconnect.
async fn next_frame(
	frames: &mut broadcast::Receiver<Frame>,
	cancel: &CancellationToken,
	kind: &'static str,
) -> Option<Frame> {
	tokio::select! {
		biased;
		_ = cancel.cancelled() => None,
		recv = frames.recv() => match recv {
			Ok(f) => Some(f),
			Err(broadcast::error::RecvError::Lagged(n)) => {
				tracing::warn!(missed = n, kind, "subscriber lagged; dropping session");
				None
			}
			Err(broadcast::error::RecvError::Closed) => None,
		},
	}
}

async fn video_dispatch_loop(
	mut frames: broadcast::Receiver<Frame>,
	replay: Option<VideoBurst>,
	session_tracks: Arc<Mutex<Vec<TrackEntry>>>,
	cancel: CancellationToken,
) {
	let mut track: Option<RuntimeTrack> = build_runtime_for_kind(&session_tracks, TrackKind::Video);

	let mut awaiting_live_keyframe = false;
	if let Some(t) = track.as_mut()
		&& let Some(burst) = replay
	{
		match replay_burst(&burst, t, &cancel).await {
			Ok(sent) => {
				// An empty burst must not hold live P-frames back until the next IDR.
				awaiting_live_keyframe = sent;
			}
			Err(()) => return,
		}
	}

	while let Some(frame) = next_frame(&mut frames, &cancel, "video").await {
		if !matches!(frame, Frame::Video { .. }) {
			continue;
		}

		if track.is_none() {
			track = build_runtime_for_kind(&session_tracks, TrackKind::Video);
		}
		let Some(track) = track.as_mut() else {
			continue;
		};

		// The burst is from an earlier GOP: P-frames before the next live IDR lack their reference.
		if awaiting_live_keyframe {
			match &frame {
				Frame::Video { keyframe: true, .. } => awaiting_live_keyframe = false,
				_ => continue,
			}
		}

		if dispatch_one(&frame, track, &cancel).await.is_err() {
			return;
		}
	}
}

async fn audio_dispatch_loop(
	mut frames: broadcast::Receiver<Frame>,
	session_tracks: Arc<Mutex<Vec<TrackEntry>>>,
	cancel: CancellationToken,
) {
	let mut track: Option<RuntimeTrack> = build_runtime_for_kind(&session_tracks, TrackKind::Audio);

	while let Some(frame) = next_frame(&mut frames, &cancel, "audio").await {
		if !matches!(frame, Frame::Audio { .. }) {
			continue;
		}

		if track.is_none() {
			track = build_runtime_for_kind(&session_tracks, TrackKind::Audio);
		}
		let Some(track) = track.as_mut() else {
			continue;
		};

		if dispatch_one(&frame, track, &cancel).await.is_err() {
			return;
		}
	}
}

/// Keeps the camera's pts: a jump from 0 to the live pts made go2rtc drop the feed. Sends no
/// parameter sets: go2rtc packed them into an HEVC AP that its own depayloader cannot split.
async fn replay_burst(
	burst: &VideoBurst,
	track: &mut RuntimeTrack,
	cancel: &CancellationToken,
) -> Result<bool, ()> {
	let pkts = crate::server::packetizer::packetize_video(
		burst.codec,
		&burst.iframe_nals,
		burst.captured_pts_90khz,
		true,
		&mut track.counters,
	);
	send_all(&pkts, &track.transport, cancel).await?;
	Ok(!pkts.is_empty())
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::time::Duration;

	use crate::codec::VideoCodec;
	use crate::provider::{AudioPayload, Frame};
	use crate::server::registry::SessionEntry;
	use crate::server::registry::tests::{stub_path, stub_subscription};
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
			nals: vec![Bytes::from_static(&[0x65, 0xaa, 0xbb])],
			pts_90khz: pts,
			keyframe,
			access_unit_end: true,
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
		tracks: Arc<Mutex<Vec<TrackEntry>>>,
		cancel: CancellationToken,
		play: Arc<PlayGate>,
		/// Holds one session, "sess".
		sessions: Arc<SessionRegistry>,
		connection: CancellationToken,
	}

	impl Fixture {
		fn new(tracks: Vec<TrackEntry>, capacity: usize) -> Self {
			let (tx, rx) = broadcast::channel::<Frame>(capacity);
			let cancel = CancellationToken::new();
			let entry = SessionEntry::new(cancel.clone(), stub_subscription(), stub_path(), tracks);
			let (tracks, play) = (Arc::clone(&entry.tracks), Arc::clone(&entry.play));
			let sessions = Arc::new(SessionRegistry::new());
			sessions.insert("sess".to_string(), entry);
			Self {
				tx,
				rx,
				tracks,
				cancel,
				play,
				sessions,
				connection: CancellationToken::new(),
			}
		}

		/// Keep the returned sender alive: dropping it closes the broadcast.
		fn spawn(self) -> (broadcast::Sender<Frame>, tokio::task::JoinHandle<()>) {
			let handle = tokio::spawn(run(
				self.rx,
				self.tracks,
				self.sessions,
				"sess".to_string(),
				self.play,
				self.cancel,
				self.connection,
			));
			(self.tx, handle)
		}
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
	struct Recorder(Mutex<Vec<Vec<u8>>>);
	#[async_trait::async_trait]
	impl Transport for Recorder {
		async fn send_rtp(&self, p: &[u8]) -> std::io::Result<()> {
			self.0.lock().unwrap().push(p.to_vec());
			Ok(())
		}
	}

	#[tokio::test(start_paused = true)]
	async fn run_dispatches_video_frame_and_cancels_cleanly() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 0xdead_beef)], 32);
		fx.play.open(None);
		let cancel = fx.cancel.clone();
		let connection = fx.connection.clone();
		let (tx, handle) = fx.spawn();
		tx.send(video_frame(true, 90_000)).unwrap();
		yield_many(8).await;
		cancel.cancel();
		join(handle, "cancel").await;
		assert!(!connection.is_cancelled(), "TEARDOWN keeps the connection");
	}

	#[tokio::test]
	async fn run_cancels_before_play_fires() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 32);
		fx.cancel.cancel();
		let (_tx, handle) = fx.spawn();
		join(handle, "cancel before PLAY").await;
	}

	#[tokio::test(start_paused = true)]
	async fn nothing_is_sent_before_play_then_replay_starts_at_initial_seq() {
		let rec = Arc::new(Recorder::default());
		let mut video = track(TrackKind::Video, 0x0101_0101);
		video.transport = Arc::clone(&rec) as Arc<dyn Transport>;
		video.initial_seq = 4242;
		let fx = Fixture::new(vec![video], 32);
		let play = Arc::clone(&fx.play);
		let cancel = fx.cancel.clone();
		let (tx, handle) = fx.spawn();

		tx.send(video_frame(true, 1)).unwrap();
		yield_many(8).await;
		assert!(rec.0.lock().unwrap().is_empty(), "media before PLAY");

		play.open(Some(VideoBurst {
			codec: VideoCodec::H264,
			iframe_nals: vec![Bytes::from_static(&[0x65, 0xaa, 0xbb, 0xcc])],
			captured_pts_90khz: 12_345,
		}));
		yield_many(8).await;
		{
			let sent = rec.0.lock().unwrap();
			let first = sent.first().expect("replay sent");
			assert_eq!(u16::from_be_bytes([first[2], first[3]]), 4242);
			assert_eq!(
				u32::from_be_bytes([first[4], first[5], first[6], first[7]]),
				12_345
			);
		}
		cancel.cancel();
		join(handle, "cancel after replay").await;
	}

	#[tokio::test(start_paused = true)]
	async fn run_picks_up_audio_track_appended_after_play() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 32);
		fx.play.open(None);
		let tracks = Arc::clone(&fx.tracks);
		let cancel = fx.cancel.clone();
		let (tx, handle) = fx.spawn();
		// Audio before the track exists is dropped without ending the task.
		tx.send(audio_frame(0)).unwrap();
		yield_many(8).await;
		let rec = Arc::new(Recorder::default());
		let mut audio = track(TrackKind::Audio, 2);
		audio.transport = Arc::clone(&rec) as Arc<dyn Transport>;
		tracks.lock().unwrap().push(audio);
		tx.send(audio_frame(160)).unwrap();
		yield_many(8).await;
		assert_eq!(rec.0.lock().unwrap().len(), 1);
		cancel.cancel();
		join(handle, "cancel").await;
	}

	#[tokio::test]
	async fn run_exits_on_broadcast_closed() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 32);
		fx.play.open(None);
		let sessions = Arc::clone(&fx.sessions);
		let (tx, handle) = fx.spawn();
		drop(tx);
		join(handle, "broadcast closed").await;
		assert!(sessions.is_empty());
	}

	#[tokio::test]
	async fn run_exits_on_broadcast_lagged() {
		let fx = Fixture::new(vec![track(TrackKind::Video, 1)], 2);
		fx.play.open(None);
		for i in 0..10 {
			let _ = fx.tx.send(video_frame(false, i));
		}
		let sessions = Arc::clone(&fx.sessions);
		let (_tx, handle) = fx.spawn();
		join(handle, "lagged").await;
		assert!(sessions.is_empty());
	}

	#[tokio::test]
	async fn send_all_stops_at_packet_boundary_once_cancelled() {
		let rec = Arc::new(Recorder::default());
		let transport: Arc<dyn Transport> = Arc::clone(&rec) as Arc<dyn Transport>;
		let cancel = CancellationToken::new();
		cancel.cancel();
		assert!(
			send_all(&[vec![0u8; 12]], &transport, &cancel)
				.await
				.is_err()
		);
		assert!(rec.0.lock().unwrap().is_empty());
	}

	struct FailingTransport;
	#[async_trait::async_trait]
	impl Transport for FailingTransport {
		async fn send_rtp(&self, _: &[u8]) -> std::io::Result<()> {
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
			fx.play.open(None);
			let connection = fx.connection.clone();
			let (tx, handle) = fx.spawn();
			// The audio loop sees only frames sent after the start.
			yield_many(8).await;
			tx.send(frame).unwrap();
			join(handle, &format!("{kind:?} send failed")).await;
			assert!(connection.is_cancelled(), "{kind:?}");
		}
	}

	fn failing_track() -> RuntimeTrack {
		RuntimeTrack {
			transport: Arc::new(FailingTransport),
			counters: RtpCounters { ssrc: 1, seq: 0 },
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
				captured_pts_90khz: 0,
			};
			let res = replay_burst(&burst, &mut failing_track(), &CancellationToken::new()).await;
			assert!(res.is_err());
		}
	}
}
