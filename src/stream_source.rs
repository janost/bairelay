//! Live media source per (camera, stream kind): one Baichuan video stream, translated to
//! [`Frame`]s and broadcast to every RTSP session.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use bairelay_rtsp::buffer::{LastFrameBuffer, VideoBurst};
use bairelay_rtsp::codec::VideoCodec;
use bairelay_rtsp::codec::nal::{H264NalType, H265NalType, is_decodable_nal, split_annex_b};
use bairelay_rtsp::provider::Frame;
use bairelay_rtsp::sdp::{AudioParams, SdpParams, VideoParams};
use bairelay_rtsp::url::StreamKind as RtspStreamKind;

use bairelay_neolink_core::Error as CoreError;
use bairelay_neolink_core::bc_protocol::{BcCamera, StreamKind as CoreStreamKind, VideoStream};
use bairelay_neolink_core::bcmedia::model::{
	BcMedia, BcMediaAac, BcMediaAdpcm, BcMediaIframe, BcMediaPframe, VideoType,
};

use crate::audio_presence::{AUDIO_WAIT, AudioPresence, VIDEO_WITHOUT_AUDIO};
use crate::bcmedia_dump::{BcMediaDumpConfig, FrameDumper};
use crate::locks::{MutexPoisonRecover as _, RwLockPoisonRecover as _};

/// What [`VideoStream::get_data`] returns.
type PacketResult = Result<Result<BcMedia, CoreError>, CoreError>;

/// Video and audio frames, 1 to 2 s. Small on purpose: a session ends when it lags, and a longer
/// queue would only hide a slow client.
const BROADCAST_CAPACITY: usize = 64;

const SDP_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The most that `Bridging` can lag behind the silence.
const GAP_DETECTION_TICK: Duration = Duration::from_millis(200);

/// Keeps clients from timing out. A 4K keyframe has 200 to 500 KB, and each client gets it.
const REPLAY_INTERVAL: Duration = Duration::from_secs(1);

/// A longer step of the camera's clock from one video frame to the next is lost media.
const MEDIA_HOLE: Duration = Duration::from_secs(1);

/// The reader and the pacers of a running stream take over each change.
#[derive(Clone, Default)]
pub struct SourceTuning {
	/// `Duration::MAX` turns bridging off. Never add it to an `Instant`: that panics.
	pub gap_threshold: Duration,
	/// Pacer startup buffer; zero disables pacing.
	pub stream_latency: Duration,
	/// Time without a subscriber after which the reader ends itself.
	pub idle_grace: Duration,
	pub stall: StallGuard,
}

/// Ends a reader without video for `timeout`, also when the camera never answered the start:
/// subscribers see the channel close, and the next SETUP calls `start_video` again.
#[derive(Clone, Default)]
pub struct StallGuard {
	pub timeout: Duration,
	/// Shared by every source of one camera.
	pub budget: Arc<StallBudget>,
}

/// Per-camera cap on stall restarts. Past it a stalled reader keeps running, so that a camera
/// whose streams keep wedging is not flooded with starts and stops.
#[derive(Debug, Default)]
pub struct StallBudget {
	restarts: Mutex<std::collections::VecDeque<tokio::time::Instant>>,
}

impl StallBudget {
	pub const MAX: usize = 3;
	pub const WINDOW: Duration = Duration::from_secs(60);

	pub fn try_take(&self, now: tokio::time::Instant) -> bool {
		let mut restarts = self.restarts.lock_recover();
		while restarts
			.front()
			.is_some_and(|&t| now.saturating_duration_since(t) >= Self::WINDOW)
		{
			restarts.pop_front();
		}
		if restarts.len() >= Self::MAX {
			return false;
		}
		restarts.push_back(now);
		true
	}
}

/// `Bridging`: no video from the camera for longer than `gap_threshold`. The reader then replays
/// the last keyframe and drops live audio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GapState {
	Live,
	Bridging,
}

pub struct StreamSource {
	/// Weak, so that the channel closes when the reader and the pacers exit: subscribers then see
	/// `Closed` instead of waiting on a dead source.
	tx: broadcast::WeakSender<Frame>,
	last_frame: Arc<LastFrameBuffer>,
	sdp_params: Arc<RwLock<SdpParams>>,
	/// See [`Self::outdated`].
	outdated: Arc<Mutex<CancellationToken>>,
	/// The first `await_audio` sets it, right after the first keyframe.
	audio_deadline: std::sync::OnceLock<tokio::time::Instant>,
	cancel: CancellationToken,
	// `stop_and_wait` takes it, so that the next `start_video` cannot overlap this reader's stop.
	// `Drop` only cancels.
	task: Mutex<Option<JoinHandle<()>>>,
}

/// The state of the reader of one stream, which turns the camera's packets into frames. Its
/// [`StreamSource`] shares `tx`, `last_frame`, `sdp_params` and `cancel`.
struct Translator {
	camera_name: String,
	rtsp_kind: RtspStreamKind,
	tx: broadcast::Sender<Frame>,
	/// `None` without pacing: frames then go straight to `tx`.
	audio_pace_tx: Option<PaceQueue>,
	video_pace_tx: Option<PaceQueue>,
	last_frame: Arc<LastFrameBuffer>,
	sdp_params: Arc<RwLock<SdpParams>>,
	outdated: Arc<Mutex<CancellationToken>>,
	cancel: CancellationToken,
	/// The first packet turns it into `dumper`.
	bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	dumper: Option<FrameDumper>,
	audio_presence: Arc<RwLock<AudioPresence>>,
	state: StreamTranslatorState,
	tuning: watch::Receiver<SourceTuning>,
	gap_state: GapState,
	last_live_frame_at: tokio::time::Instant,
	/// When the last video frame or replay went out, and its PTS.
	last_emitted: Option<(tokio::time::Instant, u32)>,
}

impl Translator {
	fn new(
		camera_name: String,
		rtsp_kind: RtspStreamKind,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
		audio_presence: Arc<RwLock<AudioPresence>>,
		tuning: watch::Receiver<SourceTuning>,
	) -> Self {
		let (tx, _) = broadcast::channel::<Frame>(BROADCAST_CAPACITY);
		let cancel = CancellationToken::new();
		let last_frame = Arc::new(LastFrameBuffer::new());
		let (audio_pace_tx, video_pace_tx) = spawn_pacers(&tx, &last_frame, &cancel, &tuning);
		let audio = audio_presence.read_recover().params();
		let state = StreamTranslatorState {
			audio_rate: audio.as_ref().map_or(0, |audio| audio.sample_rate),
			..Default::default()
		};
		let sdp_params = SdpParams {
			session_name: format!("{camera_name}/{rtsp_kind}"),
			video: None,
			audio,
		};
		Self {
			camera_name,
			rtsp_kind,
			tx,
			audio_pace_tx,
			video_pace_tx,
			last_frame,
			sdp_params: Arc::new(RwLock::new(sdp_params)),
			outdated: Arc::default(),
			cancel,
			bcmedia_dump,
			dumper: None,
			audio_presence,
			state,
			tuning,
			gap_state: GapState::Live,
			last_live_frame_at: tokio::time::Instant::now(),
			last_emitted: None,
		}
	}

	/// For the next SETUP of this stream and for the next stream. `None` when the camera sends none.
	fn set_audio(&self, audio: Option<AudioParams>) {
		let known = self.sdp_params.read_recover().audio.clone();
		if known != audio {
			self.sdp_params.write_recover().audio = audio.clone();
			// ffmpeg and mpv show no picture until the sound that the SDP promised has come.
			if known.is_some() && !self.state.has_audio {
				tracing::info!(
					"the sound of the camera has changed; players that wait for the old one are disconnected"
				);
				std::mem::take(&mut *self.outdated.lock_recover()).cancel();
			}
		}
		let presence = audio.map_or(AudioPresence::Absent, AudioPresence::Present);
		if *self.audio_presence.read_recover() != presence {
			*self.audio_presence.write_recover() = presence;
		}
	}
}

/// `detected_codec` is the first I-frame's tag until a parameter set says otherwise; `aac_aot`
/// limits the warnings about an AAC type to one.
#[derive(Debug, Default)]
struct StreamTranslatorState {
	detected_codec: Option<VideoCodec>,
	/// In samples at `audio_rate`.
	audio_pts_next: u32,
	audio_rate: u32,
	audio_since_video: Duration,
	has_audio: bool,
	video_without_audio: Duration,
	aac_aot: Option<u8>,
	last_video_raw_us: Option<u32>,
	video_us: u64,
	/// PTS of the last replay; `None` again with the next keyframe of the camera.
	replayed_to_90khz: Option<u32>,
	/// There was no room for a frame that the next P-frames refer to.
	reference_lost: bool,
	video_room: VideoRoom,
	video_drops: PacerDrops,
	audio_drops: PacerDrops,
}

/// Frames that found no room.
#[derive(Debug, Default)]
struct PacerDrops {
	since_warning: u64,
	warned_at: Option<tokio::time::Instant>,
}

impl PacerDrops {
	const WARNING_INTERVAL: Duration = Duration::from_secs(60);

	fn record(&mut self, kind: &'static str) {
		self.since_warning += 1;
		if self
			.warned_at
			.is_none_or(|t| t.elapsed() >= Self::WARNING_INTERVAL)
		{
			tracing::warn!(
				kind,
				dropped = self.since_warning,
				"too much waits to be sent; dropping frames"
			);
			self.since_warning = 0;
			self.warned_at = Some(tokio::time::Instant::now());
		}
	}
}

impl StreamTranslatorState {
	/// The frames until the next keyframe refer to it.
	fn lose_video_frame(&mut self) {
		self.reference_lost = true;
		self.video_drops.record("video");
	}

	/// The camera's u32 µs clock wraps every 71.6 min, so it is widened before the conversion. A
	/// step back (reordering, clock reset) holds the time instead of adding most of 2^32.
	fn video_pts_90khz(&mut self, raw_us: u32) -> u32 {
		self.video_us = match self.last_video_raw_us {
			None => u64::from(raw_us),
			Some(prev) => {
				let delta = raw_us.wrapping_sub(prev);
				let delta = if delta > 1 << 31 { 0 } else { delta };
				let step = Duration::from_micros(delta.into());
				if step > MEDIA_HOLE {
					self.skip_audio(step.saturating_sub(self.audio_since_video));
				} else if !self.has_audio {
					self.video_without_audio += step;
				}
				self.video_us.wrapping_add(u64::from(delta))
			}
		};
		self.audio_since_video = Duration::ZERO;
		self.last_video_raw_us = Some(raw_us);
		(self.video_us.wrapping_mul(9) / 100) as u32
	}

	/// The replays follow the wall clock, so a camera that sends its backlog is behind them. Video
	/// and audio then move forward together.
	fn keyframe_pts_90khz(&mut self, raw_us: u32) -> u32 {
		let pts = self.video_pts_90khz(raw_us);
		let Some(replayed_to) = self.replayed_to_90khz.take() else {
			return pts;
		};
		let behind = replayed_to.wrapping_sub(pts);
		if behind > 1 << 31 {
			return pts;
		}
		// 1 ms past the replay, the finest step that Matroska and FLV can store.
		let shift = Duration::from_micros(u64::from(behind) * 100 / 9 + 1_000);
		self.skip_audio(shift);
		self.video_us += shift.as_micros() as u64;
		(self.video_us.wrapping_mul(9) / 100) as u32
	}

	/// The PTS of an audio packet. Call it for dropped packets too, they count as time.
	fn audio_pts(&mut self, samples: u32, rate: u32) -> u32 {
		self.has_audio = true;
		self.audio_rate = rate;
		self.audio_since_video += media_time(samples, rate);
		let pts = self.audio_pts_next;
		self.audio_pts_next = pts.wrapping_add(samples);
		pts
	}

	fn skip_audio(&mut self, time: Duration) {
		self.audio_pts_next = self.audio_pts_next.wrapping_add(self.audio_samples(time));
	}

	fn audio_samples(&self, time: Duration) -> u32 {
		(time.as_micros() * u128::from(self.audio_rate) / 1_000_000) as u32
	}
}

impl StreamSource {
	pub fn start(
		camera: Arc<BcCamera>,
		camera_name: String,
		kind: RtspStreamKind,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
		audio_presence: Arc<RwLock<AudioPresence>>,
		tuning: watch::Receiver<SourceTuning>,
	) -> Arc<Self> {
		let translator = Translator::new(camera_name, kind, bcmedia_dump, audio_presence, tuning);
		Self::spawn(translator, |translator| reader_task(camera, translator))
	}

	fn spawn<F>(translator: Translator, run: impl FnOnce(Translator) -> F) -> Arc<Self>
	where
		F: Future<Output = ()> + Send + 'static,
	{
		let (tx, cancel) = (translator.tx.downgrade(), translator.cancel.clone());
		let last_frame = Arc::clone(&translator.last_frame);
		let sdp_params = Arc::clone(&translator.sdp_params);
		let outdated = Arc::clone(&translator.outdated);
		// No parent: the viewer that opens the stream would be named on its lines to the end.
		let span = tracing::error_span!(
			parent: None,
			"camera",
			name = %translator.camera_name,
			stream = ?translator.rtsp_kind
		);
		let task = tokio::spawn(run(translator).instrument(span));
		Arc::new(Self {
			tx,
			last_frame,
			sdp_params,
			outdated,
			audio_deadline: std::sync::OnceLock::new(),
			cancel,
			task: Mutex::new(Some(task)),
		})
	}

	#[cfg(test)]
	pub(crate) fn start_with_packet_source<S>(
		camera_name: String,
		kind: RtspStreamKind,
		gap_threshold: Duration,
		mut source: S,
	) -> Arc<Self>
	where
		S: VideoStream + 'static,
	{
		let mut translator = Translator::for_test(gap_threshold);
		(translator.camera_name, translator.rtsp_kind) = (camera_name, kind);
		Self::spawn(translator, |mut translator| async move {
			let _stop_on_exit = translator.cancel.clone().drop_guard();
			drive_translator_loop(&mut translator, &mut source).await;
		})
	}

	/// On a dead source the receiver is already closed.
	pub fn subscribe(&self) -> broadcast::Receiver<Frame> {
		match self.tx.upgrade() {
			Some(tx) => tx.subscribe(),
			None => broadcast::channel(1).1,
		}
	}

	/// A dead source never produces another frame and must be replaced.
	pub fn is_alive(&self) -> bool {
		!self.cancel.is_cancelled()
	}

	/// `video` is `None` until the first keyframe. `audio` is that of the last stream until the first
	/// usable packet of this one.
	pub fn sdp_params(&self) -> SdpParams {
		self.sdp_params.read_recover().clone()
	}

	/// Cancelled when the audio of the SDP turns out wrong. Take it before you read the SDP.
	pub fn outdated(&self) -> CancellationToken {
		self.outdated.lock_recover().clone()
	}

	/// Waits for the parameter sets of the first I-frame.
	pub async fn await_sdp_ready(&self, timeout: Duration) -> Result<(), &'static str> {
		if self.await_sdp(timeout, |p| p.video.is_some()).await {
			Ok(())
		} else if self.is_alive() {
			Err("SDP video parameters not ready")
		} else {
			Err("the camera ended the stream before the first keyframe")
		}
	}

	/// `false` when no audio came or the stream ended. All calls together wait `AUDIO_WAIT`.
	pub async fn await_audio(&self) -> bool {
		let now = tokio::time::Instant::now();
		let deadline = *self.audio_deadline.get_or_init(|| now + AUDIO_WAIT);
		self.await_sdp(deadline.saturating_duration_since(now), |p| {
			p.audio.is_some()
		})
		.await
	}

	async fn await_sdp(&self, timeout: Duration, ready: fn(&SdpParams) -> bool) -> bool {
		let poll = async {
			while !ready(&self.sdp_params.read_recover()) {
				tokio::time::sleep(SDP_POLL_INTERVAL).await;
			}
		};
		tokio::select! {
			biased;
			polled = tokio::time::timeout(timeout, poll) => polled.is_ok(),
			_ = self.cancel.cancelled() => false,
		}
	}

	pub fn last_frame(&self) -> Arc<LastFrameBuffer> {
		Arc::clone(&self.last_frame)
	}

	/// The reader still stops the camera's stream before it exits.
	pub fn stop(&self) {
		self.cancel.cancel();
	}

	/// Waits until the reader has stopped the camera's stream and dropped its `Arc<BcCamera>`;
	/// otherwise it races the next `start_video`. After `Err` the reader runs on, detached.
	pub async fn stop_and_wait(
		&self,
		timeout: Duration,
	) -> Result<(), tokio::time::error::Elapsed> {
		self.cancel.cancel();
		let handle = self.task.lock_recover().take();
		if let Some(h) = handle {
			match tokio::time::timeout(timeout, h).await {
				Ok(_) => Ok(()),
				Err(e) => Err(e),
			}
		} else {
			Ok(())
		}
	}
}

impl Drop for StreamSource {
	fn drop(&mut self) {
		self.cancel.cancel();
	}
}

#[cfg(test)]
impl Translator {
	/// Without pacers, and never ends by itself.
	fn for_test(gap_threshold: Duration) -> Self {
		Self::for_test_with(SourceTuning::for_test(gap_threshold, Duration::ZERO).subscribe())
	}

	fn for_test_with(tuning: watch::Receiver<SourceTuning>) -> Self {
		let audio_presence = Arc::new(RwLock::new(AudioPresence::Unknown));
		Self::new(
			"test".into(),
			RtspStreamKind::Main,
			None,
			audio_presence,
			tuning,
		)
	}
}

#[cfg(test)]
impl SourceTuning {
	fn for_test(gap_threshold: Duration, stream_latency: Duration) -> watch::Sender<Self> {
		watch::Sender::new(Self {
			gap_threshold,
			stream_latency,
			idle_grace: Duration::MAX,
			stall: StallGuard {
				timeout: Duration::MAX,
				budget: Arc::default(),
			},
		})
	}
}

#[cfg(test)]
impl StreamSource {
	pub(crate) fn start_inert_for_test() -> Arc<Self> {
		Self::start_inert_for_test_with_gap(Duration::from_secs(1))
	}

	pub(crate) fn start_inert_for_test_with_gap(gap_threshold: Duration) -> Arc<Self> {
		Self::start_fed_for_test(gap_threshold).0
	}

	pub(crate) fn subscribers(&self) -> usize {
		self.tx.upgrade().map_or(0, |tx| tx.receiver_count())
	}

	pub(crate) fn set_sdp_params_for_test(&self, params: SdpParams) {
		*self.sdp_params.write_recover() = params;
	}

	/// A source that gets its packets from the returned sender. It stays silent when that is dropped.
	pub(crate) fn start_fed_for_test(
		gap_threshold: Duration,
	) -> (Arc<Self>, mpsc::UnboundedSender<BcMedia>) {
		let (packets, rx) = mpsc::unbounded_channel();
		let source = Self::start_with_packet_source(
			"test".to_string(),
			RtspStreamKind::Main,
			gap_threshold,
			PacketChannel(rx),
		);
		(source, packets)
	}
}

#[cfg(test)]
struct PacketChannel(mpsc::UnboundedReceiver<BcMedia>);

#[cfg(test)]
#[async_trait::async_trait]
impl VideoStream for PacketChannel {
	async fn get_data(&mut self) -> PacketResult {
		match self.0.recv().await {
			Some(packet) => Ok(Ok(packet)),
			None => std::future::pending().await,
		}
	}
	async fn shutdown(&mut self) -> Result<(), CoreError> {
		Ok(())
	}
}

fn map_stream_kind(kind: RtspStreamKind) -> CoreStreamKind {
	match kind {
		RtspStreamKind::Main => CoreStreamKind::Main,
		RtspStreamKind::Sub => CoreStreamKind::Sub,
		RtspStreamKind::Extern => CoreStreamKind::Extern,
	}
}

/// One permit for each byte of video that a stream may hold: its last keyframe, and what waits in
/// the pacer or for a viewer. By count alone, 364 frames of the largest size would take 5.8 GB.
#[derive(Debug)]
struct VideoRoom(Arc<Semaphore>);

impl Default for VideoRoom {
	fn default() -> Self {
		Self(Arc::new(Semaphore::new(MAX_VIDEO_BYTES)))
	}
}

impl VideoRoom {
	/// Copies the NAL units of a frame, so that they do not hold the memory of a dropped one.
	/// `None` without room for them.
	fn copy(&self, nals: &[&[u8]]) -> Option<Vec<Bytes>> {
		struct Copied {
			data: Vec<u8>,
			/// Free again with the last clone of the last NAL unit.
			_share: OwnedSemaphorePermit,
		}
		impl AsRef<[u8]> for Copied {
			fn as_ref(&self) -> &[u8] {
				&self.data
			}
		}

		let data = nals.concat();
		let share = Arc::clone(&self.0).try_acquire_many_owned(data.len() as u32);
		let mut rest = Bytes::from_owner(Copied {
			data,
			_share: share.ok()?,
		});
		Some(nals.iter().map(|n| rest.split_to(n.len())).collect())
	}
}

#[derive(Debug)]
struct PacedFrame {
	frame: Frame,
	arrived_at: tokio::time::Instant,
	/// Shows [`PaceQueue::is_empty`] that the frame is not sent yet.
	_waiting: Arc<()>,
}

/// The way into one pacer.
struct PaceQueue {
	tx: mpsc::Sender<PacedFrame>,
	waiting: Arc<()>,
}

impl PaceQueue {
	fn new(slots: usize) -> (Self, mpsc::Receiver<PacedFrame>) {
		let (tx, rx) = mpsc::channel(slots);
		let waiting = Arc::default();
		(Self { tx, waiting }, rx)
	}

	/// Also counts the frame that the pacer holds until its time.
	fn is_empty(&self) -> bool {
		Arc::strong_count(&self.waiting) == 1
	}
}

/// Audio comes up to 500 ms late behind 4K keyframes on the same connection (Argus), and mpv
/// underruns without this cushion. Longer video gaps do not matter to it, so it is a cap.
const AUDIO_PACER_INITIAL_LATENCY: Duration = Duration::from_millis(500);

/// An Argus GOP is 2 s, so a longer step is a clock reset or a pause, not a frame interval.
const PACER_MAX_STEP: Duration = Duration::from_secs(5);

/// A step that is longer than the wait for its frame by more than this is a clock jump, or lost
/// media that the frame before did not count yet.
const PACER_MAX_JUMP: Duration = Duration::from_secs(1);

/// Two GOPs of an Argus: the first frame of its burst waits least, the last one 1.1 s longer.
const BACKLOG_WINDOW: Duration = Duration::from_secs(5);

const BACKLOG_TOLERANCE: Duration = Duration::from_millis(250);

/// The delay that a short stall leaves hides the next one, so it goes only when no frame needed it for
/// so long. Else a hiccup every 8 s would stop the picture each time.
const SPARE_AFTER: Duration = Duration::from_secs(60);

/// For a frame that arrives after its due time. The full latency would freeze the picture for that
/// long after a stall that is only a little longer.
const LATE_FRAME_WAIT: Duration = Duration::from_millis(250);

/// The part of a step that a pacer with a backlog leaves out: one half and one tenth.
const VIDEO_CATCH_UP: u32 = 2;
const AUDIO_CATCH_UP: u32 = 10;

/// Zero latency means no pacers: frames then go out as the camera delivers them.
fn spawn_pacers(
	tx: &broadcast::Sender<Frame>,
	last_frame: &Arc<LastFrameBuffer>,
	cancel: &CancellationToken,
	tuning: &watch::Receiver<SourceTuning>,
) -> (Option<PaceQueue>, Option<PaceQueue>) {
	if tuning.borrow().stream_latency.is_zero() {
		return (None, None);
	}
	let (audio_queue, audio_rx) = PaceQueue::new(AUDIO_PACER_QUEUE);
	let audio = PaceSchedule::new(AUDIO_PACER_INITIAL_LATENCY, AUDIO_CATCH_UP);
	tokio::spawn(media_pacer_task(
		audio_rx,
		tx.clone(),
		Arc::clone(last_frame),
		tuning.clone(),
		cancel.clone(),
		audio,
	));
	let (video_queue, video_rx) = PaceQueue::new(VIDEO_PACER_QUEUE);
	let video = PaceSchedule::new(Duration::MAX, VIDEO_CATCH_UP);
	tokio::spawn(media_pacer_task(
		video_rx,
		tx.clone(),
		Arc::clone(last_frame),
		tuning.clone(),
		cancel.clone(),
		video,
	));
	(Some(audio_queue), Some(video_queue))
}

/// Each frame is due one PTS step after the one before. Argus cameras deliver a 2 s GOP in 0.9 s
/// and then pause, which players would show as a stall.
struct PaceSchedule {
	max_latency: Duration,
	latency: Duration,
	catch_up: u32,
	/// Arrival, due time and PTS of the last frame.
	last: Option<(tokio::time::Instant, tokio::time::Instant, u32)>,
	/// When each frame of the last [`BACKLOG_WINDOW`] was scheduled, and its delay.
	delays: std::collections::VecDeque<(tokio::time::Instant, Duration)>,
	/// Start of the running [`SPARE_AFTER`], and the least that a frame since then waited beyond the
	/// latency.
	spare: Option<(tokio::time::Instant, Duration)>,
	/// What is still to go of the delay that no frame of the last [`SPARE_AFTER`] needed.
	surplus: Duration,
}

impl PaceSchedule {
	fn new(max_latency: Duration, catch_up: u32) -> Self {
		Self {
			max_latency,
			latency: max_latency,
			catch_up,
			last: None,
			delays: std::collections::VecDeque::new(),
			spare: None,
			surplus: Duration::ZERO,
		}
	}

	fn due(&mut self, item: &PacedFrame) -> tokio::time::Instant {
		let now = tokio::time::Instant::now();
		self.delays.retain(|&(at, _)| now - at <= BACKLOG_WINDOW);
		let (pts, rate) = frame_clock(&item.frame);
		let cushion = item.arrived_at + self.latency;
		let (due, step) = match self.last {
			Some((last_arrived_at, last_due, last_pts)) => {
				let step = media_time(pts.wrapping_sub(last_pts), rate);
				let jump = step.saturating_sub(item.arrived_at - last_arrived_at);
				let regular = step <= PACER_MAX_STEP && jump <= PACER_MAX_JUMP;
				if regular && last_due + step >= item.arrived_at {
					(last_due + step, step)
				} else if regular {
					// The frames that the camera held back bring the rest of the latency.
					let wait = self.latency.min(LATE_FRAME_WAIT);
					(item.arrived_at + wait, Duration::ZERO)
				} else {
					// Only a new cushion hides the next pause.
					(last_due.max(cushion), Duration::ZERO)
				}
			}
			None => (cushion, Duration::ZERO),
		};
		let delay = due - item.arrived_at;
		self.delays.push_back((now, delay));
		let cut = self.excess(now, delay).min(step / self.catch_up);
		for (_, delay) in &mut self.delays {
			*delay -= cut;
		}
		self.surplus = self.surplus.saturating_sub(cut);
		self.last = Some((item.arrived_at, due - cut, pts));
		due - cut
	}

	/// The time beyond the latency that can go, with `delay` as that of the last frame.
	fn excess(&mut self, now: tokio::time::Instant, delay: Duration) -> Duration {
		let unused = delay.saturating_sub(self.latency);
		let (since, least) = self.spare.get_or_insert((now, unused));
		*least = unused.min(*least);
		if now - *since >= SPARE_AFTER {
			self.surplus = *least;
			self.spare = None;
		}

		let smallest = self.delays.iter().map(|&(_, delay)| delay).min();
		let beyond = smallest.unwrap_or_default().saturating_sub(self.latency);
		if beyond > BACKLOG_TOLERANCE {
			beyond
		} else {
			beyond.min(self.surplus)
		}
	}
}

/// PTS and clock rate.
fn frame_clock(frame: &Frame) -> (u32, u32) {
	use bairelay_rtsp::provider::AudioPayload;
	match frame {
		Frame::Video { pts_90khz, .. } => (*pts_90khz, 90_000),
		Frame::Audio { payload, pts } => match payload {
			AudioPayload::Aac { sample_rate, .. } => (*pts, *sample_rate),
			AudioPayload::G711Ulaw { .. } => (*pts, 8_000),
		},
	}
}

/// In nanoseconds: microseconds would lose 1 s of a 30 fps stream per day.
fn media_time(ticks: u32, rate: u32) -> Duration {
	Duration::from_nanos(u64::from(ticks) * 1_000_000_000 / u64::from(rate))
}

async fn media_pacer_task(
	mut rx: mpsc::Receiver<PacedFrame>,
	broadcast: broadcast::Sender<Frame>,
	last_frame: Arc<LastFrameBuffer>,
	tuning: watch::Receiver<SourceTuning>,
	cancel: CancellationToken,
	mut schedule: PaceSchedule,
) {
	loop {
		let item = tokio::select! {
			biased;
			_ = cancel.cancelled() => return,
			it = rx.recv() => match it {
				Some(it) => it,
				None => return, // all senders dropped, source is winding down
			},
		};
		schedule.latency = tuning.borrow().stream_latency.min(schedule.max_latency);
		let due = schedule.due(&item);
		if let Frame::Video { pts_90khz, .. } = item.frame {
			last_frame.set_live_pts(due, pts_90khz);
		}
		tokio::select! {
			biased;
			_ = cancel.cancelled() => return,
			_ = tokio::time::sleep_until(due) => {}
		}
		// Fails only without subscribers.
		let _ = broadcast.send(item.frame);
	}
}

/// 4 s of audio at 50 packets/s.
const AUDIO_PACER_QUEUE: usize = 200;

/// 10 s of video at 30 fps.
const VIDEO_PACER_QUEUE: usize = 300;

/// Two frames of the largest size that the parser accepts. A full pacer and a viewer that is about
/// to lag hold 29 MB of a 16 Mbit/s stream.
const MAX_VIDEO_BYTES: usize = 32 * 1024 * 1024;

/// Replays the cached keyframe while `Bridging`. Its PTS is the last one sent plus the wall time
/// since then; parameter sets stay out because the SDP carries them.
fn emit_replay_frame_if_bridging(t: &mut Translator) {
	if t.gap_state != GapState::Bridging {
		return;
	}
	let Some(mut burst) = t.last_frame.video_snapshot() else {
		return;
	};

	if burst.iframe_nals.is_empty() {
		return;
	}

	let now = tokio::time::Instant::now();
	let synth_pts = match t.last_emitted {
		Some((last_at, last_pts)) => {
			let delta = now.saturating_duration_since(last_at);
			if delta < REPLAY_INTERVAL {
				return;
			}
			last_pts.wrapping_add((delta.as_nanos().saturating_mul(90_000) / 1_000_000_000) as u32)
		}
		// Without an earlier send no time has passed: the first replay starts at the keyframe's own
		// PTS, like the replay at PLAY in `session_task`.
		None => burst.captured_pts_90khz,
	};
	t.last_emitted = Some((now, synth_pts));
	t.state.replayed_to_90khz = Some(synth_pts);

	let frame = Frame::Video {
		codec: burst.codec,
		nals: burst.iframe_nals.clone(),
		pts_90khz: synth_pts,
		keyframe: true,
	};
	// A client that plays now starts here: from the keyframe's own time it would jump.
	let moved = media_time(synth_pts.wrapping_sub(burst.captured_pts_90khz), 90_000);
	burst.audio_pts = burst
		.audio_pts
		.wrapping_add(t.state.audio_samples(moved))
		.max(1);
	burst.captured_pts_90khz = synth_pts;
	t.last_frame.replace_video(burst);
	let _ = t.tx.send(frame);
}

async fn reader_task(camera: Arc<BcCamera>, mut translator: Translator) {
	// Marks the source dead on every exit, so that `CameraHandle::stream_source` replaces it.
	let alive = translator.cancel.clone().drop_guard();
	let kind = map_stream_kind(translator.rtsp_kind);
	let mut stream = match camera.start_video(kind).await {
		Ok(stream) => stream,
		Err(e) => {
			tracing::error!(error = %e, "start_video failed");
			return;
		}
	};
	drive_translator_loop(&mut translator, &mut stream).await;
	// Now rather than after the stop, which can take 2 s.
	drop((translator, alive));
	let _ = stream.shutdown().await;
}

async fn drive_translator_loop<S: VideoStream>(t: &mut Translator, source: &mut S) {
	let mut gap_ticker = tokio::time::interval(GAP_DETECTION_TICK);
	gap_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	let mut stall_cap_logged = false;
	let mut idle_since = None;

	loop {
		tokio::select! {
			_ = t.cancel.cancelled() => {
				tracing::debug!("stream reader cancelled");
				break;
			}
			_ = gap_ticker.tick() => {
				let tuning = t.tuning.borrow().clone();
				if t.tx.receiver_count() > 0 {
					idle_since = None;
				} else if idle_since.get_or_insert_with(tokio::time::Instant::now).elapsed()
					>= tuning.idle_grace
				{
					tracing::debug!("no viewer for {}s; ending the stream", tuning.idle_grace.as_secs());
					break;
				}
				let now = tokio::time::Instant::now();
				let silence = now.saturating_duration_since(t.last_live_frame_at);
				if silence > tuning.gap_threshold {
					t.gap_state = GapState::Bridging;
				}
				// Replays do not go through the pacer and would overtake the frames in it.
				if t.video_pace_tx.as_ref().is_none_or(PaceQueue::is_empty) {
					emit_replay_frame_if_bridging(t);
				}
				if silence >= tuning.stall.timeout {
					if tuning.stall.budget.try_take(now) {
						tracing::warn!(
							"no video frame for {}s; ending the stream so clients reconnect to a fresh one",
							tuning.stall.timeout.as_secs()
						);
						break;
					}
					if !stall_cap_logged {
						stall_cap_logged = true;
						tracing::warn!(
							"no video frame for {}s, but this camera already had {} stall restarts in the last {}s; holding the stream until the limit frees up",
							tuning.stall.timeout.as_secs(),
							StallBudget::MAX,
							StallBudget::WINDOW.as_secs()
						);
					}
				}
			}
			result = source.get_data() => {
				if !process_stream_result(t, result) {
					break;
				}
			}
		}
	}

	if let Some(d) = &mut t.dumper {
		d.flush();
	}
}

/// Returns `false` when the stream is over.
fn process_stream_result(t: &mut Translator, result: PacketResult) -> bool {
	match result {
		Ok(Ok(packet)) => {
			// First, so that a bug further down cannot lose captured bytes.
			maybe_capture_packet(t, &packet);

			// Counts as life even when every NAL in it gets filtered out, as in a packet that holds
			// only Reolink's metadata.
			if matches!(packet, BcMedia::Iframe(_) | BcMedia::Pframe(_)) {
				t.last_live_frame_at = tokio::time::Instant::now();
			}

			if let Some(pts_90khz) = apply_bcmedia_packet(t, &packet) {
				t.gap_state = GapState::Live;
				t.last_emitted = Some((tokio::time::Instant::now(), pts_90khz));
			}
			true
		}
		// The inner error is a lost connection too: unparsable data is skipped further down.
		Ok(Err(e)) | Err(e) => {
			// A normal shutdown ends the stream this way too.
			if t.cancel.is_cancelled() {
				tracing::debug!(error = %e, "stream finished (cancel)");
			} else {
				tracing::warn!(error = %e, "stream finished unexpectedly");
			}
			false
		}
	}
}

fn maybe_capture_packet(t: &mut Translator, packet: &BcMedia) {
	if let Some(config) = t.bcmedia_dump.take() {
		match FrameDumper::create(&config, &t.camera_name, t.rtsp_kind) {
			Ok(d) => t.dumper = Some(d),
			Err(e) => {
				tracing::warn!(
					error = %e,
					root = %config.root.display(),
					"failed to initialise BcMedia capture; disabling for this source"
				);
			}
		}
	}
	if let Some(d) = &mut t.dumper {
		d.write_frame(packet);
	}
}

/// Returns the PTS of the video frame that it sent, if any.
fn apply_bcmedia_packet(t: &mut Translator, packet: &BcMedia) -> Option<u32> {
	let sent = match packet {
		BcMedia::Iframe(iframe) => handle_iframe(t, iframe),
		BcMedia::Pframe(pframe) => handle_pframe(t, pframe),
		BcMedia::Aac(aac) => {
			handle_aac(t, aac);
			None
		}
		BcMedia::Adpcm(adpcm) => {
			handle_adpcm(t, adpcm);
			None
		}
		BcMedia::InfoV1(_) | BcMedia::InfoV2(_) => None,
	};
	if !t.state.has_audio && t.state.video_without_audio >= VIDEO_WITHOUT_AUDIO {
		t.set_audio(None);
	}
	sent
}

fn handle_iframe(t: &mut Translator, iframe: &BcMediaIframe) -> Option<u32> {
	let Some(nals) = split_annex_b(&iframe.data) else {
		tracing::debug!("I-frame has too many NAL units; dropping");
		return None;
	};
	if nals.is_empty() {
		return None;
	}

	// The first NAL does not tell: an HEVC access unit can start with Reolink's type 62, whose
	// header byte reads as H.264.
	let tagged = match iframe.video_type {
		VideoType::H264 => VideoCodec::H264,
		VideoType::H265 => VideoCodec::H265,
	};
	let evidence = nals.iter().find_map(|n| parameter_set_codec(n));
	let codec = evidence.or(t.state.detected_codec).unwrap_or(tagged);
	if t.state.detected_codec != Some(codec) {
		if evidence.is_some_and(|c| c != tagged) {
			tracing::warn!(
				?tagged,
				?codec,
				"I-frame parameter sets contradict the BcMedia codec tag; following the parameter sets"
			);
		}
		t.state.detected_codec = Some(codec);
	}

	let nals = decodable_nals(&nals, codec);
	if nals.is_empty() {
		return None;
	}
	let Some(mut nals) = t.state.video_room.copy(&nals) else {
		t.state.keyframe_pts_90khz(iframe.microseconds);
		t.state.lose_video_frame();
		return None;
	};

	let (iframe_nals, sps_bytes, pps_bytes, vps_bytes) = extract_iframe_parts(codec, &nals);

	if let (Some(sps), Some(pps)) = (sps_bytes.as_ref(), pps_bytes.as_ref()) {
		let video_params = VideoParams {
			codec,
			sps: sps.clone(),
			pps: pps.clone(),
			vps: vps_bytes.clone(),
		};
		t.sdp_params.write_recover().video = Some(video_params);
	}

	// The parameter sets go out in the SDP only. In-band, Home Assistant's `ffmpeg:` re-publish
	// packs them into an HEVC AP (type 48), which go2rtc cannot take apart.
	nals.retain(|n| !is_parameter_set_nal(n, codec));
	if nals.is_empty() {
		tracing::debug!(
			"I-frame access unit had no slice NALs after parameter-set strip; dropping"
		);
		return None;
	}

	let pts_90khz = t.state.keyframe_pts_90khz(iframe.microseconds);
	t.last_frame.replace_video(VideoBurst {
		codec,
		iframe_nals,
		captured_pts_90khz: pts_90khz,
		audio_pts: t.state.audio_pts_next.max(1),
	});
	if t.video_pace_tx.is_none() {
		// Only for keyframes: an Argus sends the rest of a GOP faster than it plays.
		t.last_frame
			.set_live_pts(tokio::time::Instant::now(), pts_90khz);
	}
	let frame = Frame::Video {
		codec,
		nals,
		pts_90khz,
		keyframe: true,
	};
	t.state.reference_lost = false;
	if !dispatch_paced(t.video_pace_tx.as_ref(), &t.tx, frame) {
		t.state.lose_video_frame();
	}
	Some(pts_90khz)
}

/// Slices come last: the packetizer puts the marker bit on the last NAL, and strict decoders need it
/// on a slice.
fn decodable_nals<'a>(nals: &[&'a [u8]], codec: VideoCodec) -> Vec<&'a [u8]> {
	let (mut ordered, slices): (Vec<&[u8]>, Vec<&[u8]>) = nals
		.iter()
		.filter(|n| is_decodable_nal(n, codec))
		.partition(|n| !is_slice_nal(n, codec));
	ordered.extend(slices);
	ordered
}

/// H.265 goes first: its parameter-set header bytes (0x40, 0x42, 0x44) never read as H.264 ones,
/// and those (0x67, 0x68) never as H.265 ones.
fn parameter_set_codec(nal: &[u8]) -> Option<VideoCodec> {
	let &b0 = nal.first()?;
	if b0 & 0x80 != 0 {
		return None;
	}
	let h265 = H265NalType::from_header_byte(b0);
	if matches!(h265, H265NalType::VPS | H265NalType::SPS | H265NalType::PPS)
		&& nal.get(1).is_some_and(|b| b & 0x07 >= 1)
	{
		return Some(VideoCodec::H265);
	}
	let h264 = H264NalType::from_header_byte(b0);
	matches!(h264, H264NalType::SPS | H264NalType::PPS).then_some(VideoCodec::H264)
}

fn is_parameter_set_nal(nal: &[u8], codec: VideoCodec) -> bool {
	match codec {
		VideoCodec::H264 => {
			let ty = H264NalType::from_header_byte(nal[0]);
			matches!(ty, H264NalType::SPS | H264NalType::PPS)
		}
		VideoCodec::H265 => {
			let ty = H265NalType::from_header_byte(nal[0]);
			matches!(ty, H265NalType::VPS | H265NalType::SPS | H265NalType::PPS)
		}
	}
}

fn is_slice_nal(nal: &[u8], codec: VideoCodec) -> bool {
	match codec {
		VideoCodec::H264 => {
			let ty = H264NalType::from_header_byte(nal[0]);
			// 2..=4 are data partitions A to C.
			matches!(ty, 1..=5)
		}
		VideoCodec::H265 => {
			let ty = H265NalType::from_header_byte(nal[0]);
			// Trailing and leading pictures, then BLA, IDR and CRA.
			matches!(ty, 0..=9 | 16..=21)
		}
	}
}

#[allow(clippy::type_complexity)]
fn extract_iframe_parts(
	codec: VideoCodec,
	nals: &[Bytes],
) -> (
	Vec<Bytes>,      // iframe_nals
	Option<Vec<u8>>, // sps
	Option<Vec<u8>>, // pps
	Option<Vec<u8>>, // vps (H.265 only)
) {
	let mut iframe_nals = Vec::new();
	let mut sps: Option<Vec<u8>> = None;
	let mut pps: Option<Vec<u8>> = None;
	let mut vps: Option<Vec<u8>> = None;

	for nal in nals {
		match codec {
			VideoCodec::H264 => {
				let ty = H264NalType::from_header_byte(nal[0]);
				match ty {
					H264NalType::SPS => {
						sps = Some(nal.to_vec());
					}
					H264NalType::PPS => {
						pps = Some(nal.to_vec());
					}
					H264NalType::IDR_SLICE => {
						iframe_nals.push(nal.clone());
					}
					_ => {}
				}
			}
			VideoCodec::H265 => {
				let ty = H265NalType::from_header_byte(nal[0]);
				match ty {
					H265NalType::VPS => {
						vps = Some(nal.to_vec());
					}
					H265NalType::SPS => {
						sps = Some(nal.to_vec());
					}
					H265NalType::PPS => {
						pps = Some(nal.to_vec());
					}
					H265NalType::IDR_W_RADL
					| H265NalType::IDR_N_LP
					| H265NalType::CRA
					| H265NalType::BLA_W_LP => {
						iframe_nals.push(nal.clone());
					}
					_ => {}
				}
			}
		}
	}

	(iframe_nals, sps, pps, vps)
}

fn handle_pframe(t: &mut Translator, pframe: &BcMediaPframe) -> Option<u32> {
	let codec = match t.state.detected_codec {
		Some(c) => c,
		None => {
			// No I-frame yet, so no client could decode it.
			return None;
		}
	};
	let Some(nals) = split_annex_b(&pframe.data) else {
		tracing::debug!("P-frame has too many NAL units; dropping");
		return None;
	};
	let nals = decodable_nals(&nals, codec);
	if nals.is_empty() {
		return None;
	}

	let pts_90khz = t.state.video_pts_90khz(pframe.microseconds);
	// A replayed keyframe has made the decoder forget the pictures that this one refers to.
	if t.state.replayed_to_90khz.is_some() || t.state.reference_lost {
		return None;
	}
	let Some(nals) = t.state.video_room.copy(&nals) else {
		t.state.lose_video_frame();
		return None;
	};
	let frame = Frame::Video {
		codec,
		nals,
		pts_90khz,
		keyframe: false,
	};
	if !dispatch_paced(t.video_pace_tx.as_ref(), &t.tx, frame) {
		t.state.lose_video_frame();
	}
	Some(pts_90khz)
}

/// `false` when the pacer has no room and the frame is lost.
fn dispatch_paced(queue: Option<&PaceQueue>, tx: &broadcast::Sender<Frame>, frame: Frame) -> bool {
	let Some(queue) = queue else {
		let _ = tx.send(frame);
		return true;
	};
	let item = PacedFrame {
		frame,
		arrived_at: tokio::time::Instant::now(),
		_waiting: Arc::clone(&queue.waiting),
	};
	let sent = queue.tx.try_send(item);
	!matches!(sent, Err(mpsc::error::TrySendError::Full(_)))
}

fn handle_aac(t: &mut Translator, aac: &BcMediaAac) {
	use bairelay_rtsp::codec::AudioCodec;
	use bairelay_rtsp::codec::aac::{build_audio_specific_config_hex, parse_adts};
	use bairelay_rtsp::provider::AudioPayload;

	/// Audio Object Type of ADTS profile 1.
	const AAC_LC: u8 = 2;
	const AAC_LC_FRAME_SAMPLES: u32 = 1024;

	let Some(header) = parse_adts(&aac.data) else {
		tracing::debug!("ADTS header parse failed; dropping AAC packet");
		return;
	};

	// With 0 channels the layout is inside the AAC body (a PCE), which nothing here can parse.
	if header.aot != AAC_LC || header.channels == 0 {
		if t.state.aac_aot != Some(header.aot) {
			tracing::warn!(
				aot = header.aot,
				channels = header.channels,
				"unsupported AAC type or channel layout; dropping its packets"
			);
			t.state.aac_aot = Some(header.aot);
		}
		return;
	}

	// Some firmwares send bytes past `frame_length`.
	let au_end = header.frame_length.min(aac.data.len());
	let au_data = Bytes::copy_from_slice(&aac.data[header.header_len..au_end]);
	if au_data.is_empty() {
		// Presence stays as it is: a client that waits for audio would get none.
		tracing::debug!("AAC packet with empty body; dropping");
		return;
	}

	t.set_audio(Some(AudioParams {
		codec: AudioCodec::Aac,
		sample_rate: header.sample_rate,
		channels: header.channels,
		asc_hex: build_audio_specific_config_hex(header.aot, header.sample_rate, header.channels),
	}));

	if t.state.aac_aot != Some(header.aot) {
		tracing::debug!(
			aot = header.aot,
			sample_rate = header.sample_rate,
			channels = header.channels,
			aac_frames = header.aac_frames,
			"AAC stream parameters"
		);
		t.state.aac_aot = Some(header.aot);
	}
	// One ADTS packet can hold up to 4 AAC frames, and the RTP time must cover all of them.
	let samples = AAC_LC_FRAME_SAMPLES * u32::from(header.aac_frames);
	let pts = t.state.audio_pts(samples, header.sample_rate);

	// No sound over a frozen picture.
	if t.gap_state == GapState::Bridging {
		return;
	}

	let frame = Frame::Audio {
		payload: AudioPayload::Aac {
			au_data,
			sample_rate: header.sample_rate,
		},
		pts,
	};

	if !dispatch_paced(t.audio_pace_tx.as_ref(), &t.tx, frame) {
		t.state.audio_drops.record("audio");
	}
}

/// Every block starts with its own predictor and step index, so a new decoder per packet is right.
fn handle_adpcm(t: &mut Translator, adpcm: &BcMediaAdpcm) {
	use bairelay_rtsp::codec::AudioCodec;
	use bairelay_rtsp::codec::g711::encode as g711_encode;
	use bairelay_rtsp::provider::AudioPayload;
	use bairelay_rtsp::transcode::{adpcm::AdpcmDecoder, resample::decimate_16_to_8};

	let mut dec = AdpcmDecoder::new();
	let pcm_16k = match dec.decode_block(&adpcm.data) {
		Ok(p) => p,
		Err(e) => {
			tracing::debug!(error = ?e, "ADPCM decode failed; dropping packet");
			return;
		}
	};

	if pcm_16k.is_empty() {
		tracing::debug!("ADPCM block decoded to zero samples; dropping");
		return;
	}

	let pcm_8k = decimate_16_to_8(&pcm_16k);
	if pcm_8k.is_empty() {
		tracing::debug!("ADPCM block too short after decimation; dropping");
		return;
	}

	let ulaw = bytes::Bytes::from(g711_encode(&pcm_8k));

	t.set_audio(Some(AudioParams {
		codec: AudioCodec::G711Ulaw,
		sample_rate: 8_000,
		channels: 1,
		asc_hex: None,
	}));

	let sample_count = ulaw.len() as u32;
	let pts = t.state.audio_pts(sample_count, 8_000);

	if t.gap_state == GapState::Bridging {
		return;
	}

	let frame = Frame::Audio {
		payload: AudioPayload::G711Ulaw { samples: ulaw },
		pts,
	};
	if !dispatch_paced(t.audio_pace_tx.as_ref(), &t.tx, frame) {
		t.state.audio_drops.record("audio");
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bcmedia::model::{BcMediaIframe, BcMediaPframe, VideoType};

	/// Sends `(arrival, PTS)` in ms through the pacers of `latency`; returns `(sent, PTS)`.
	async fn paced(latency: u64, audio: bool, frames: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
		let (tx, mut rx) = broadcast::channel(BROADCAST_CAPACITY);
		let cancel = CancellationToken::new();
		let latency = Duration::from_millis(latency);
		let last_frame = Arc::default();
		let tuning = SourceTuning::for_test(Duration::MAX, latency).subscribe();
		let (audio_queue, video_queue) = spawn_pacers(&tx, &last_frame, &cancel, &tuning);
		let start = tokio::time::Instant::now();
		tokio::spawn(async move {
			for (arrival, pts) in frames {
				tokio::time::sleep_until(start + Duration::from_millis(arrival)).await;
				let (queue, frame) = if audio {
					(&audio_queue, audio_frame(pts as u32 * 8))
				} else {
					(&video_queue, video_frame(pts as u32 * 90))
				};
				assert!(dispatch_paced(queue.as_ref(), &tx, frame));
			}
		});
		let mut sent = Vec::new();
		loop {
			let pts = match rx.recv().await {
				Ok(Frame::Video { pts_90khz, .. }) => pts_90khz / 90,
				Ok(Frame::Audio { pts, .. }) => pts / 8,
				Err(broadcast::error::RecvError::Closed) => return sent,
				Err(lag) => panic!("a viewer lost frames: {lag}"),
			};
			sent.push((start.elapsed().as_millis() as u64, pts.into()));
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_frame_leaves_one_pts_step_after_the_one_before() {
		for (frames, sent) in [
			(
				[(0, 0), (0, 1_000), (0, 1_040), (0, 1_080)],
				[200, 1_200, 1_240, 1_280],
			),
			// The camera sets its clock forward by an hour.
			(
				[(0, 0), (40, 40), (80, 3_600_000), (120, 3_600_040)],
				[200, 240, 280, 320],
			),
			// The same jump in the middle of a backlog.
			(
				[(0, 0), (0, 900), (0, 3_600_000), (0, 3_600_040)],
				[200, 1_100, 1_100, 1_140],
			),
			// After 4 s of lost media the first packet does not have the new time yet.
			(
				[(0, 0), (4_040, 40), (4_080, 4_080), (4_120, 4_120)],
				[200, 4_240, 4_280, 4_320],
			),
		] {
			let expected = std::iter::zip(sent, frames.map(|(_, pts)| pts));
			let expected = expected.collect::<Vec<_>>();
			assert_eq!(paced(200, false, frames.to_vec()).await, expected);
		}

		// A pause of more than 5 s ends the delay of a backlog at once.
		let sent = paced(200, true, vec![(0, 0), (0, 900), (6_100, 7_000)]).await;
		assert_eq!(sent, [(200, 0), (1_100, 900), (6_300, 7_000)]);

		// The pacer itself wakes up late.
		let arrived_at = tokio::time::Instant::now();
		let mut schedule = PaceSchedule::new(Duration::from_millis(200), VIDEO_CATCH_UP);
		for (pts, due) in [(0, 200), (3_600, 240)] {
			let item = PacedFrame {
				frame: video_frame(pts),
				arrived_at,
				_waiting: Arc::default(),
			};
			assert_eq!(schedule.due(&item) - arrived_at, Duration::from_millis(due));
			tokio::time::advance(Duration::from_secs(1)).await;
		}
	}

	#[tokio::test(start_paused = true)]
	async fn pacing_survives_bursts_stalls_and_pauses() {
		// 25 fps for 80 s. An Argus sends each GOP of 2 s in 0.9 s.
		let steady = (0..80_000).step_by(40).map(|pts| (pts, pts));
		let argus = |change: fn(u64) -> (u64, u64)| {
			let frames = steady.clone().map(move |(_, pts)| {
				let (moved, lost) = change(pts - pts % 2_000 * 11 / 20);
				(moved, pts + lost)
			});
			frames.collect::<Vec<_>>()
		};
		// Nothing arrives for some seconds, then all of it.
		let stall = |at| match at {
			6_000..10_750 => (10_750, 0),
			_ => (at, 0),
		};
		// 4 s without media while the backlog of the stall is still being worked off.
		let stall_and_hole = |at| match at {
			6_000..10_500 => (10_500, 0),
			17_000.. => (at + 4_000, 4_000),
			_ => (at, 0),
		};
		let pause = |at| match at {
			0..6_000 => (at, 0),
			_ => (at + 7_000, 7_000),
		};
		// The longest silence behind the video pacer at 1500 ms, the audio pacer at 1500 ms and the
		// audio pacer at 200 ms.
		for (name, frames, silences, backlog) in [
			("steady", steady.clone().collect(), [40, 40, 40], false),
			("bursts", argus(|at| (at, 0)), [40, 40, 40], false),
			("stall", argus(stall), [3_540, 4_540, 4_790], true),
			(
				"stall, hole",
				argus(stall_and_hole),
				[3_530, 4_290, 4_540],
				true,
			),
			("pause", argus(pause), [7_040, 7_040, 7_040], false),
		] {
			let pacers = [
				(1_500, false, 1_500, 20),
				(1_500, true, 500, 36),
				(200, true, 200, 36),
			];
			for ((stream_latency, audio, latency, shortest), silence) in
				std::iter::zip(pacers, silences)
			{
				let row = format!("{name}, audio: {audio}, {latency} ms");
				let sent = paced(stream_latency, audio, frames.clone()).await;
				assert_eq!(sent.len(), frames.len(), "{row}");
				assert_eq!(sent[0].0, latency, "{row}");
				let gaps = || sent.windows(2).map(|pair| pair[1].0 - pair[0].0);
				let shortest = if backlog { shortest } else { 40 };
				assert_eq!(gaps().min(), Some(shortest), "{row}");
				assert_eq!(gaps().max(), Some(silence), "{row}");
				let (at, pts) = sent[sent.len() - 1];
				let delay = at - pts;
				assert!((latency..=latency + 250).contains(&delay), "{row}: {delay}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn the_delay_of_a_hiccup_goes_when_nothing_needs_it_for_a_minute() {
		for (case, hiccups, stops, at_end) in [
			("one hiccup", &[10][..], 1, 200),
			("each hides the next one", &[10, 40, 70, 100, 130], 1, 450),
			("again after the delay went", &[10, 130, 140, 150], 2, 450),
		] {
			let frames = (0..160_000).step_by(40).map(|pts| {
				let hiccup = hiccups.iter().map(|secs| secs * 1_000);
				let mut late = hiccup.filter(|at| (*at..at + 350).contains(&pts));
				(late.next().map_or(pts, |at| at + 350), pts)
			});
			let sent = paced(200, false, frames.collect()).await;
			let long = sent.windows(2).filter(|pair| pair[1].0 - pair[0].0 > 100);
			assert_eq!(long.count(), stops, "{case}");
			let delay = |time: usize| sent[time / 40].0 - sent[time / 40].1;
			assert_eq!((delay(60_000), delay(159_960)), (450, at_end), "{case}");
		}
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_cancelled_pacer_exits_and_sends_nothing() {
		for waiting_frames in [0, 1] {
			let (tx, mut rx) = broadcast::channel::<Frame>(4);
			let (queue, pace_rx) = PaceQueue::new(4);
			let cancel = CancellationToken::new();
			let schedule = PaceSchedule::new(AUDIO_PACER_INITIAL_LATENCY, AUDIO_CATCH_UP);
			let pacer = tokio::spawn(media_pacer_task(
				pace_rx,
				tx.clone(),
				Arc::default(),
				SourceTuning::for_test(Duration::MAX, AUDIO_PACER_INITIAL_LATENCY).subscribe(),
				cancel.clone(),
				schedule,
			));
			for _ in 0..waiting_frames {
				dispatch_paced(Some(&queue), &tx, audio_frame(0));
			}
			tokio::time::sleep(AUDIO_PACER_INITIAL_LATENCY / 2).await;
			cancel.cancel();
			tokio::time::timeout(Duration::from_secs(1), pacer)
				.await
				.unwrap_or_else(|_| panic!("{waiting_frames} frames wait"))
				.unwrap();
			assert!(rx.try_recv().is_err(), "{waiting_frames} frames wait");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn the_reader_fills_a_gap_unless_that_is_off() {
		for (threshold, filled) in [(Duration::from_secs(1), true), (Duration::MAX, false)] {
			let (src, packets) = StreamSource::start_fed_for_test(threshold);
			let mut rx = src.subscribe();
			packets.send(h264_iframe(1_000_000)).unwrap();
			packets.send(h264_pframe(2_000_000)).unwrap();
			assert_eq!(must_recv_video(&mut rx).await, 90_000);
			assert!(rx.recv().await.is_ok());
			tokio::time::sleep(Duration::from_secs(3)).await;
			let replay = rx.try_recv();
			assert_eq!(replay.is_ok(), filled, "{replay:?}");
			// The P-frame came 1 s before its time.
			assert_eq!(src.last_frame().live_pts(), Some(90_000 + 270_000));
		}
	}

	fn fake_burst_with_pts_90khz(pts: u32) -> VideoBurst {
		VideoBurst {
			codec: VideoCodec::H265,
			iframe_nals: vec![Bytes::from_static(&[0x26, 0x01, 0xaf, 0x08, 0x46])],
			captured_pts_90khz: pts,
			audio_pts: 1,
		}
	}

	async fn must_recv_video(rx: &mut broadcast::Receiver<Frame>) -> u32 {
		let frame = tokio::time::timeout(Duration::from_millis(50), rx.recv())
			.await
			.expect("timed out waiting for Frame::Video")
			.expect("broadcast closed before Frame::Video arrived");
		match frame {
			Frame::Video {
				pts_90khz,
				keyframe,
				..
			} => {
				assert!(keyframe, "replay frames must be flagged as keyframes");
				pts_90khz
			}
			other => panic!("expected Frame::Video, got {other:?}"),
		}
	}

	#[tokio::test(start_paused = true)]
	async fn replays_move_the_stored_picture_on_also_without_a_viewer() {
		let (mut t, _) = translator();
		t.gap_state = GapState::Bridging;
		t.last_frame
			.replace_video(fake_burst_with_pts_90khz(90_000));
		for stored_pts in [90_000, 180_000] {
			emit_replay_frame_if_bridging(&mut t);
			let stored = t.last_frame.video_snapshot().unwrap();
			assert_eq!(stored.captured_pts_90khz, stored_pts);
			tokio::time::advance(REPLAY_INTERVAL).await;
		}

		let mut rx = t.tx.subscribe();
		t.last_frame.replace_video(VideoBurst {
			iframe_nals: Vec::new(),
			..fake_burst_with_pts_90khz(270_000)
		});
		emit_replay_frame_if_bridging(&mut t);
		assert!(rx.try_recv().is_err(), "a burst without a picture");
	}

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn replays_start_at_the_pts_of_the_burst_and_follow_the_clock() {
		let src = StreamSource::start_inert_for_test_with_gap(Duration::from_millis(200));
		src.last_frame()
			.replace_video(fake_burst_with_pts_90khz(7_500_000));
		let mut rx = src.subscribe();
		// The age of the source must not show in the PTS.
		tokio::time::advance(Duration::from_millis(500)).await;
		tokio::task::yield_now().await;
		assert_eq!(must_recv_video(&mut rx).await, 7_500_000);
		tokio::time::advance(Duration::from_millis(800)).await;
		tokio::task::yield_now().await;
		assert!(rx.try_recv().is_err(), "one replay per second");
		tokio::time::advance(Duration::from_millis(200)).await;
		tokio::task::yield_now().await;
		assert_eq!(must_recv_video(&mut rx).await, 7_500_000 + 90_000);
	}

	#[tokio::test(start_paused = true)]
	async fn after_a_replay_the_stream_goes_on_with_a_keyframe_and_later_timestamps() {
		// After 5 s of silence the camera sends its backlog, or goes on after a hole of 5.46 s, of
		// which one audio packet covers 2 ms.
		for (camera_us, backlog, hole) in [(2_000_000, true, 0), (6_500_000, false, 5_458 * 8)] {
			let (src, camera) = StreamSource::start_fed_for_test(Duration::from_secs(1));
			let mut rx = src.subscribe();
			let mut send = async |packet| {
				camera.send(packet).unwrap();
				tokio::time::sleep(Duration::from_millis(1)).await;
				let frames = std::iter::from_fn(|| rx.try_recv().ok());
				let key_and_pts = |frame| match frame {
					Frame::Video {
						keyframe,
						pts_90khz,
						..
					} => (keyframe, pts_90khz),
					Frame::Audio { pts, .. } => (false, pts),
				};
				frames.map(key_and_pts).collect::<Vec<_>>()
			};
			assert_eq!(send(h264_iframe(1_000_000)).await, [(true, 90_000)]);
			assert_eq!(send(adpcm_packet()).await, [(false, 0)]);

			tokio::time::sleep(Duration::from_secs(5)).await;
			let replays = send(h264_pframe(camera_us - 40_000)).await;
			assert!(replays.iter().all(|(key, _)| *key), "{replays:?}");
			let last_replay = replays.last().unwrap().1;
			// What a client gets that plays now: picture and sound have moved by the same time.
			let start = src.last_frame().video_snapshot().unwrap();
			let sound = 1 + (last_replay - 90_000) * 8 / 90;
			assert_eq!(
				(start.captured_pts_90khz, start.audio_pts),
				(last_replay, sound)
			);
			assert_eq!(
				send(adpcm_packet()).await,
				[],
				"sound over a frozen picture"
			);

			let [(true, resumed)] = send(h264_iframe(camera_us)).await[..] else {
				panic!("expected one keyframe");
			};
			assert!(resumed > last_replay, "{last_replay} -> {resumed}");
			let shift = resumed - camera_us / 100 * 9;
			assert_eq!(shift > 0, backlog, "{shift}");
			let next = send(h264_pframe(camera_us + 40_000)).await;
			assert_eq!(next, [(false, resumed + 3_600)]);
			let audio = send(adpcm_packet()).await;
			assert_eq!(audio, [(false, 2 * 16 + hole + shift * 8 / 90)]);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn replays_do_not_overtake_the_backlog_of_the_gap_before() {
		let tuning = SourceTuning::for_test(Duration::from_secs(3), Duration::from_millis(1_500));
		let mut t = Translator::for_test_with(tuning.subscribe());
		let mut rx = t.tx.subscribe();
		let last_frame = Arc::clone(&t.last_frame);
		let (camera, packets) = mpsc::unbounded_channel();
		tokio::spawn(async move {
			drive_translator_loop(&mut t, &mut PacketChannel(packets)).await;
		});

		camera.send(h264_iframe(0)).unwrap();
		// The pacer sends it after 1.5 s.
		for (sleep, pts) in [(500, -90_000), (2_000, 90_000)] {
			tokio::time::sleep(Duration::from_millis(sleep)).await;
			assert_eq!(last_frame.live_pts().map(u32::cast_signed), Some(pts));
		}
		tokio::time::sleep(Duration::from_millis(2_000)).await;
		for i in 1..=9 {
			camera.send(h264_iframe(i * 500_000)).unwrap();
		}
		// The backlog leaves until 9.7 s after the start, the gap after it began at 4.5 s.
		tokio::time::sleep(Duration::from_millis(6_500)).await;

		let sent = std::iter::from_fn(|| rx.try_recv().ok()).map(|frame| match frame {
			Frame::Video { pts_90khz, .. } => pts_90khz,
			other => panic!("expected Frame::Video, got {other:?}"),
		});
		let sent = sent.collect::<Vec<_>>();
		assert_eq!(sent.len(), 1 + 2 + 9 + 2);
		assert!(sent.is_sorted(), "{sent:?}");
	}

	#[test]
	fn audio_follows_the_camera_clock_over_lost_media() {
		for (packet, step, rate) in [(aac_packet(), 1024, 16_000), (adpcm_packet(), 16, 8_000)] {
			for (video_step_us, packets, expected) in [
				// Two packets came before the media stopped.
				(5_000_000, 2, 5 * rate),
				// Audio went on without video.
				(1_500_000, 1_000, 1_000 * step),
				// An Argus sends its audio in bursts up to 2 s apart.
				(1_000_000, 0, 0),
			] {
				let (mut t, _) = translator();
				let last_frame = Arc::clone(&t.last_frame);
				let stored_audio_pts = || last_frame.video_snapshot().unwrap().audio_pts;
				apply_bcmedia_packet(&mut t, &h264_iframe(500_000));
				assert_eq!(stored_audio_pts(), 1, "ffmpeg ignores rtptime=0");
				// The camera's first audio packet tells the rate of the audio clock.
				apply_bcmedia_packet(&mut t, &packet);
				apply_bcmedia_packet(&mut t, &h264_iframe(500_000));
				for _ in 0..packets {
					apply_bcmedia_packet(&mut t, &packet);
				}
				apply_bcmedia_packet(&mut t, &h264_iframe(500_000 + video_step_us));
				let mut rx = t.tx.subscribe();
				apply_bcmedia_packet(&mut t, &packet);
				match rx.try_recv() {
					Ok(Frame::Audio { pts, .. }) => {
						assert_eq!(pts, step + expected, "{video_step_us} µs, {packet:?}");
						assert_eq!(stored_audio_pts(), pts, "{video_step_us} µs, {packet:?}");
					}
					other => panic!("expected Frame::Audio, got {other:?}"),
				}
			}
		}
	}

	#[test]
	fn audio_pts_counts_the_packets_dropped_while_bridging() {
		for (packet, step) in [(aac_packet(), 1024), (adpcm_packet(), 16)] {
			let (mut t, mut rx) = translator();
			let mut send = |state| {
				t.gap_state = state;
				apply_bcmedia_packet(&mut t, &packet);
				match rx.try_recv() {
					Ok(Frame::Audio { pts, .. }) => Some(pts),
					other => {
						assert!(other.is_err(), "{other:?}");
						None
					}
				}
			};
			let (live, bridging) = (GapState::Live, GapState::Bridging);
			assert_eq!(send(bridging), None, "{packet:?}");
			let sent = [live, live, bridging, bridging, live].map(send);
			let expected = [Some(step), Some(2 * step), None, None, Some(5 * step)];
			assert_eq!(sent, expected, "{packet:?}");
		}
	}

	#[test]
	fn video_pts_first_frame_maps_raw_micros() {
		let pts = |us| StreamTranslatorState::default().video_pts_90khz(us);
		assert_eq!(pts(1_000_000), 90_000);
		assert_eq!(pts(0), 0);
		assert_eq!(pts(100), 9);
	}

	#[test]
	fn video_pts_stays_monotonic_across_the_micros_wrap() {
		let mut s = StreamTranslatorState::default();
		let frame_us = 33_333u32;
		let before = s.video_pts_90khz(u32::MAX - 10_000);
		let after = s.video_pts_90khz((u32::MAX - 10_000).wrapping_add(frame_us));
		// 33 333 µs is 2 999.97 ticks; integer division lands on either side.
		assert!((2_999..=3_000).contains(&after.wrapping_sub(before)));
		assert!(after > before);
	}

	#[test]
	fn video_pts_holds_on_a_backward_step() {
		let mut s = StreamTranslatorState::default();
		let t = s.video_pts_90khz(10_000_000);
		assert_eq!(s.video_pts_90khz(9_000_000), t);
		assert_eq!(s.video_pts_90khz(9_100_000), t + 9_000);
	}

	fn synthetic_h265_iframe_bytes() -> Vec<u8> {
		let mut out = Vec::new();
		// VPS (type 32) → byte0 = 0x40.
		out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
		out.extend_from_slice(&[0x40, 0x01, 0x0c, 0x01, 0xff]);
		// SPS (type 33) → byte0 = 0x42.
		out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
		out.extend_from_slice(&[0x42, 0x01, 0x01, 0x60, 0x00]);
		// PPS (type 34) → byte0 = 0x44.
		out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
		out.extend_from_slice(&[0x44, 0x01, 0xc1, 0x72]);
		// IDR_W_RADL (type 19) → byte0 = 0x26.
		out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
		out.extend_from_slice(&[0x26, 0x01, 0xaf, 0x08, 0x46]);
		out
	}

	fn codec_after_iframe(tag: VideoType, data: Vec<u8>) -> Option<VideoCodec> {
		let iframe = BcMediaIframe {
			video_type: tag,
			microseconds: 0,
			time: None,
			data,
		};
		let (mut t, _) = translator();
		handle_iframe(&mut t, &iframe);
		t.state.detected_codec
	}

	/// The header byte of type 62 reads as an H.264 NAL.
	#[test]
	fn codec_follows_the_tag_when_a_type_62_nal_leads() {
		let mut data = vec![0x00, 0x00, 0x00, 0x01, 0x7C, 0x01, 0xAB, 0xCD];
		data.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x26, 0x01, 0xaf, 0x08]);
		assert_eq!(
			codec_after_iframe(VideoType::H265, data),
			Some(VideoCodec::H265)
		);
	}

	#[test]
	fn codec_follows_parameter_sets_over_the_tag() {
		assert_eq!(
			codec_after_iframe(VideoType::H264, synthetic_h265_iframe_bytes()),
			Some(VideoCodec::H265)
		);
	}

	fn synthetic_h265_pframe_bytes() -> Vec<u8> {
		let mut out = Vec::new();
		// TRAIL_R (type 1) → byte0 = 0x02.
		out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
		out.extend_from_slice(&[0x02, 0x01, 0xd0, 0x21, 0x3c]);
		out
	}

	#[test]
	fn video_without_a_usable_nal_or_codec_is_dropped() {
		let iframe = |video_type, data| {
			BcMedia::Iframe(BcMediaIframe {
				video_type,
				microseconds: 0,
				time: None,
				data,
			})
		};
		let pframe = |video_type, data| {
			BcMedia::Pframe(BcMediaPframe {
				video_type,
				microseconds: 0,
				data,
			})
		};
		let (h264, h265) = (VideoCodec::H264, VideoCodec::H265);
		let type_62 = vec![0x00, 0x00, 0x01, 0x7C, 0x01, 0xAB, 0xCD];
		let type_0 = vec![0x00, 0x00, 0x01, 0x80, 0x00];
		for (case, codec, packet) in [
			(
				"P-frame before an I-frame",
				None,
				pframe(VideoType::H265, synthetic_h265_pframe_bytes()),
			),
			(
				"P-frame without data",
				Some(h264),
				pframe(VideoType::H264, vec![]),
			),
			(
				"P-frame of metadata only",
				Some(h265),
				pframe(VideoType::H265, type_62),
			),
			(
				"I-frame without data",
				None,
				iframe(VideoType::H265, vec![]),
			),
			(
				"I-frame of an unknown NAL",
				None,
				iframe(VideoType::H264, type_0),
			),
			(
				"I-frame of parameter sets only",
				None,
				iframe(VideoType::H264, vec![0, 0, 1, 0x67, 0, 0, 1, 0x68]),
			),
		] {
			let (mut t, mut rx) = translator();
			t.state.detected_codec = codec;
			assert_eq!(apply_bcmedia_packet(&mut t, &packet), None, "{case}");
			assert!(rx.try_recv().is_err(), "{case}");
			assert!(t.last_frame.video_snapshot().is_none(), "{case}");
		}
	}

	#[test]
	fn apply_bcmedia_packet_translates_iframe_then_pframe() {
		let (mut t, mut rx) = translator();
		let iframe = BcMedia::Iframe(BcMediaIframe {
			video_type: VideoType::H265,
			microseconds: 0,
			time: Some(1_700_000_000),
			data: synthetic_h265_iframe_bytes(),
		});
		let mut slice_then_sei = synthetic_h265_pframe_bytes();
		slice_then_sei.extend_from_slice(&[0x00, 0x00, 0x01, 0x4e, 0x01, 0x05]);
		let pframe = BcMedia::Pframe(BcMediaPframe {
			video_type: VideoType::H265,
			microseconds: 33_333,
			data: slice_then_sei,
		});
		assert_eq!(apply_bcmedia_packet(&mut t, &iframe), Some(0));
		assert!(apply_bcmedia_packet(&mut t, &pframe).is_some());

		let detected = t.state.detected_codec;
		assert_eq!(detected, Some(VideoCodec::H265));
		assert!(t.last_frame.video_snapshot().is_some());
		let sdp = t.sdp_params.read().unwrap().video.clone().unwrap();
		assert_eq!(sdp.codec, VideoCodec::H265);
		assert!(sdp.vps.is_some(), "VPS must be captured for H.265");
		assert!(!sdp.sps.is_empty(), "SPS must be captured");
		assert!(!sdp.pps.is_empty(), "PPS must be captured");

		for (keyframe, headers) in [(true, &[0x26][..]), (false, &[0x4e, 0x02])] {
			match rx.try_recv() {
				Ok(Frame::Video {
					codec,
					keyframe: sent_as_keyframe,
					nals,
					..
				}) => {
					assert_eq!(codec, VideoCodec::H265);
					assert_eq!(sent_as_keyframe, keyframe);
					assert_eq!(nals.iter().map(|n| n[0]).collect::<Vec<_>>(), headers);
				}
				other => panic!("expected Frame::Video, got {other:?}"),
			}
		}
	}

	#[test]
	fn apply_bcmedia_packet_emits_aac_frame_and_updates_sdp_and_presence() {
		use bairelay_neolink_core::bcmedia::model::BcMediaAac;
		use bairelay_rtsp::codec::AudioCodec;
		use bairelay_rtsp::provider::AudioPayload;

		let (mut t, mut rx) = translator();

		// ADTS: AAC-LC, 16 kHz, mono, two raw frames, frame_length 16 (7-byte header, 9-byte body),
		// and two bytes behind it.
		let mut data = vec![0xFF, 0xF9, 0x60, 0x40, 0x02, 0x00, 0xFD];
		data.extend_from_slice(&[0xAA; 9 + 2]);
		let aac = BcMedia::Aac(BcMediaAac { data });

		apply_bcmedia_packet(&mut t, &aac);

		let sdp = t.sdp_params.read().unwrap();
		let audio = sdp.audio.as_ref().expect("audio SDP populated");
		assert_eq!(audio.codec, AudioCodec::Aac);
		assert_eq!(audio.sample_rate, 16_000);
		assert_eq!(audio.channels, 1);
		assert_eq!(audio.asc_hex.as_deref(), Some("1408"));

		match rx.try_recv().expect("audio frame broadcast") {
			Frame::Audio {
				payload: AudioPayload::Aac { au_data, .. },
				..
			} => assert_eq!(au_data.len(), 9),
			other => panic!("expected AAC audio frame, got {other:?}"),
		}

		assert_eq!(t.state.audio_pts_next, 2 * 1024);
		let presence = AudioPresence::Present(audio.clone());
		assert_eq!(*t.audio_presence.read().unwrap(), presence);
	}

	#[test]
	fn apply_bcmedia_packet_transcodes_adpcm_to_g711_and_updates_presence() {
		use bairelay_neolink_core::bcmedia::model::BcMediaAdpcm;
		use bairelay_rtsp::codec::AudioCodec;
		use bairelay_rtsp::provider::AudioPayload;

		let (mut t, mut rx) = translator();

		let data = vec![0u8; 4 + 16];
		let pkt = BcMedia::Adpcm(BcMediaAdpcm { data });

		apply_bcmedia_packet(&mut t, &pkt);

		let sdp = t.sdp_params.read().unwrap();
		let audio = sdp.audio.as_ref().expect("audio SDP populated");
		assert_eq!(audio.codec, AudioCodec::G711Ulaw);
		assert_eq!(audio.sample_rate, 8_000);
		assert_eq!(audio.channels, 1);
		assert!(audio.asc_hex.is_none());

		match rx.try_recv().expect("audio frame broadcast") {
			Frame::Audio {
				payload: AudioPayload::G711Ulaw { samples },
				..
			} => {
				assert!(!samples.is_empty(), "at least one sample");
				for (i, &b) in samples.iter().enumerate() {
					assert_eq!(
						b, 0xFFu8,
						"sample {i} should be µ-law silence 0xFF, got {b:#x}"
					);
				}
			}
			other => panic!("expected G.711 audio frame, got {other:?}"),
		}

		let presence = AudioPresence::Present(audio.clone());
		assert_eq!(*t.audio_presence.read().unwrap(), presence);
	}

	#[test]
	fn a_stream_starts_with_the_sound_of_the_last_one_and_corrects_it() {
		use AudioPresence::{Absent, Present, Unknown};

		let sound = |packet| {
			let (mut t, _) = translator();
			apply_bcmedia_packet(&mut t, &packet);
			t.sdp_params.read().unwrap().audio.clone().unwrap()
		};
		let (aac, g711) = (sound(aac_packet()), sound(adpcm_packet()));
		let video = |secs: u32| (1..=secs * 25).map(|n| h264_pframe(n * 40_000)).collect();
		let less_than_4_s = || (1..100).map(|n| h264_pframe(n * 40_000)).collect();
		for (case, before, packets, after, disconnects) in [
			(
				"too early to tell",
				Unknown,
				less_than_4_s(),
				Unknown,
				false,
			),
			("no sound", Unknown, video(4), Absent, false),
			(
				"sound switched off",
				Present(aac.clone()),
				video(4),
				Absent,
				true,
			),
			(
				"lost media does not count",
				Present(aac.clone()),
				vec![h264_pframe(10_000_000)],
				Present(aac.clone()),
				false,
			),
			(
				"sound switched on",
				Absent,
				vec![aac_packet()],
				Present(aac.clone()),
				false,
			),
			(
				"another format",
				Present(aac.clone()),
				vec![adpcm_packet()],
				Present(g711.clone()),
				true,
			),
			(
				"another format in the middle",
				Present(aac.clone()),
				vec![aac_packet(), adpcm_packet()],
				Present(g711),
				false,
			),
			(
				"sound that pauses",
				Unknown,
				[vec![aac_packet()], video(10)].concat(),
				Present(aac.clone()),
				false,
			),
		] {
			let tuning = SourceTuning::for_test(Duration::MAX, Duration::ZERO).subscribe();
			let known = Arc::new(RwLock::new(before));
			let stream = RtspStreamKind::Main;
			let mut t = Translator::new("test".into(), stream, None, Arc::clone(&known), tuning);
			let in_sdp = |t: &Translator| t.sdp_params.read().unwrap().audio.clone();
			assert_eq!(in_sdp(&t), known.read().unwrap().params(), "{case}");
			let outdated = t.outdated.lock().unwrap().clone();
			apply_bcmedia_packet(&mut t, &h264_iframe(0));
			for packet in packets {
				apply_bcmedia_packet(&mut t, &packet);
			}
			assert_eq!(outdated.is_cancelled(), disconnects, "{case}");
			assert!(!t.outdated.lock().unwrap().is_cancelled(), "{case}");
			assert_eq!(*known.read().unwrap(), after, "{case}");
			assert_eq!(in_sdp(&t), after.params(), "{case}");
			if case == "lost media does not count" {
				assert_eq!(
					t.state.audio_pts_next,
					10 * 16_000,
					"the sound was lost too"
				);
			}
		}
	}

	#[test]
	fn unusable_audio_is_dropped_without_a_trace() {
		use bairelay_neolink_core::bcmedia::model::{BcMediaAac, BcMediaAdpcm};

		let aac = |byte_2, byte_3| {
			let mut data = vec![0xFF, 0xF9, byte_2, byte_3, 0x02, 0x00, 0xFC];
			data.extend_from_slice(&[0xAA; 9]);
			BcMedia::Aac(BcMediaAac { data })
		};
		let header_only = vec![0xFF, 0xF9, 0x60, 0x40, 0x00, 0xE0, 0xFC];
		for (case, packet) in [
			(
				"AAC without a body",
				BcMedia::Aac(BcMediaAac { data: header_only }),
			),
			("AAC Main", aac(0x20, 0x40)),
			("AAC without a channel config", aac(0x60, 0x00)),
			(
				"no ADTS header",
				BcMedia::Aac(BcMediaAac { data: vec![0; 3] }),
			),
			("empty ADPCM", BcMedia::Adpcm(BcMediaAdpcm { data: vec![] })),
		] {
			let (mut t, mut rx) = translator();
			assert_eq!(apply_bcmedia_packet(&mut t, &packet), None, "{case}");
			assert!(rx.try_recv().is_err(), "{case}");
			assert_eq!(t.state.audio_pts_next, 0, "{case}");
			assert_eq!(
				*t.audio_presence.read().unwrap(),
				AudioPresence::Unknown,
				"{case}"
			);
			assert!(t.sdp_params.read().unwrap().audio.is_none(), "{case}");
		}
	}

	#[tokio::test]
	async fn stream_source_await_sdp_ready_returns_when_video_set() {
		let src = StreamSource::start_inert_for_test();
		src.set_sdp_params_for_test(SdpParams {
			session_name: "unit".to_string(),
			video: Some(bairelay_rtsp::sdp::VideoParams {
				codec: bairelay_rtsp::codec::VideoCodec::H264,
				sps: vec![],
				pps: vec![],
				vps: None,
			}),
			audio: None,
		});
		src.await_sdp_ready(Duration::from_millis(100))
			.await
			.expect("video sdp ready");
	}

	#[tokio::test]
	async fn stream_source_await_sdp_ready_times_out_without_video() {
		let src = StreamSource::start_inert_for_test();
		assert!(
			src.await_sdp_ready(Duration::from_millis(50))
				.await
				.is_err()
		);
	}

	#[test]
	fn is_parameter_set_nal_follows_the_codec() {
		let (h264, h265) = (VideoCodec::H264, VideoCodec::H265);
		for (codec, header, expected) in [
			(h264, 0x67, true),  // SPS
			(h264, 0x68, true),  // PPS
			(h264, 0x65, false), // IDR
			(h265, 0x40, true),  // VPS
			(h265, 0x42, true),  // SPS
			(h265, 0x44, true),  // PPS
			(h265, 0x26, false), // IDR_W_RADL
		] {
			let got = is_parameter_set_nal(&[header, 0x01], codec);
			assert_eq!(got, expected, "{codec:?} {header:#x}");
		}
	}

	#[test]
	fn is_slice_nal_follows_the_codec() {
		let h264 = |ty: u8| is_slice_nal(&[0x60 | ty, 0x00], VideoCodec::H264);
		let h265 = |ty: u8| is_slice_nal(&[ty << 1, 0x01], VideoCodec::H265);
		for (ty, expected) in [(1, true), (5, true), (6, false), (7, false), (8, false)] {
			assert_eq!(h264(ty), expected, "H.264 type {ty}");
		}
		for (ty, expected) in [
			(0, true),
			(9, true),
			(10, false),
			(15, false),
			(16, true),
			(21, true),
			(22, false),
			(32, false),
		] {
			assert_eq!(h265(ty), expected, "H.265 type {ty}");
		}
	}

	#[test]
	fn extract_iframe_parts_sorts_by_nal_type() {
		let (sps, pps) = ([0x67, 0x42], [0x68, 0xCE]);
		let nals = [&sps[..], &pps, &[0x06, 0x00], &[0x65, 0xAA]].map(Bytes::copy_from_slice);
		assert_eq!(
			extract_iframe_parts(VideoCodec::H264, &nals),
			(
				vec![nals[3].clone()],
				Some(sps.into()),
				Some(pps.into()),
				None
			),
		);

		let (vps, sps, pps) = ([0x40, 0x01, 0x0C], [0x42, 0x01, 0x02], [0x44, 0x01, 0xC0]);
		let nals =
			[&[0x02, 0x01][..], &vps, &sps, &pps, &[0x26, 0x01, 0xAF]].map(Bytes::copy_from_slice);
		assert_eq!(
			extract_iframe_parts(VideoCodec::H265, &nals),
			(
				vec![nals[4].clone()],
				Some(sps.into()),
				Some(pps.into()),
				Some(vps.into())
			),
		);
	}

	#[test]
	fn handle_iframe_drops_h265_unspec62_and_multilayer_nals() {
		let (mut t, mut rx) = translator();
		let iframe = bairelay_neolink_core::bcmedia::model::BcMediaIframe {
			video_type: bairelay_neolink_core::bcmedia::model::VideoType::H265,
			microseconds: 0,
			data: vec![
				// VPS (type 32, byte 0x40, byte 1 0x01)
				0x00, 0x00, 0x01, 0x40, 0x01, 0x0C, 0x01, // SPS (type 33, byte 0x42)
				0x00, 0x00, 0x01, 0x42, 0x01, 0x02, 0x03, 0x04,
				// PPS (type 34, byte 0x44)
				0x00, 0x00, 0x01, 0x44, 0x01, 0xC0,
				// UNSPEC62 (byte 0x7C, byte 1 0x01) — Reolink proprietary metadata.
				0x00, 0x00, 0x01, 0x7C, 0x01, 0xDE, 0xAD, 0xBE, 0xEF,
				// IDR_W_RADL with nuh_layer_id 33 (bytes 0x27 0x09): the layer check drops it.
				0x00, 0x00, 0x01, 0x27, 0x09, 0xCA, 0xFE,
				// Standard IDR_W_RADL (byte 0x26, byte 1 0x01) — survives.
				0x00, 0x00, 0x01, 0x26, 0x01, 0xAA, 0xBB,
			],
			time: None,
		};
		let pts = handle_iframe(&mut t, &iframe).expect("Some");
		assert_eq!(t.state.detected_codec, Some(VideoCodec::H265));
		let frame = rx.try_recv().expect("frame broadcast");
		match frame {
			Frame::Video {
				codec,
				nals,
				keyframe,
				pts_90khz,
				..
			} => {
				assert_eq!(codec, VideoCodec::H265);
				assert!(keyframe);
				assert_eq!(pts_90khz, pts);
				assert_eq!(
					nals.len(),
					1,
					"expected single IDR after filter, got {nals:?}"
				);
				let only = &nals[0];
				assert_eq!(
					only[0], 0x26,
					"first byte should be standard IDR_W_RADL header"
				);
				assert_eq!(only[1], 0x01, "second byte should be layer_id=0, tid+1=1");
			}
			Frame::Audio { .. } => panic!("expected video frame, got audio"),
		}
	}

	#[test]
	fn handle_pframe_drops_h265_unspec62_nals() {
		let (mut t, mut rx) = translator();
		let pframe = bairelay_neolink_core::bcmedia::model::BcMediaPframe {
			video_type: bairelay_neolink_core::bcmedia::model::VideoType::H265,
			microseconds: 0,
			data: vec![
				// UNSPEC62 (Reolink proprietary) — must be dropped.
				0x00, 0x00, 0x01, 0x7C, 0x01, 0xDE, 0xAD,
				// Standard TRAIL_R slice (type 1, byte 0x02) — survives.
				0x00, 0x00, 0x01, 0x02, 0x01, 0x11, 0x22,
			],
		};
		t.state.detected_codec = Some(VideoCodec::H265);
		let pts = handle_pframe(&mut t, &pframe).expect("Some");
		let frame = rx.try_recv().expect("frame broadcast");
		match frame {
			Frame::Video {
				codec,
				nals,
				keyframe,
				pts_90khz,
				..
			} => {
				assert_eq!(codec, VideoCodec::H265);
				assert!(!keyframe);
				assert_eq!(pts_90khz, pts);
				assert_eq!(nals.len(), 1, "only standard slice should remain");
				assert_eq!(nals[0][0], 0x02);
			}
			Frame::Audio { .. } => panic!("expected video frame"),
		}
	}

	#[tokio::test(start_paused = true)]
	async fn audio_does_not_count_as_live_video() {
		let (mut t, _rx) = translator();
		let before = t.last_live_frame_at;
		tokio::time::advance(Duration::from_secs(1)).await;
		let end = Err(CoreError::StreamFinished);
		let mut source = ScriptedSource {
			queue: [Ok(Ok(adpcm_packet())), end].into(),
		};
		drive_translator_loop(&mut t, &mut source).await;
		assert_eq!(t.last_live_frame_at, before);
	}

	struct ScriptedSource {
		queue: std::collections::VecDeque<PacketResult>,
	}

	#[async_trait::async_trait]
	impl VideoStream for ScriptedSource {
		async fn get_data(&mut self) -> PacketResult {
			match self.queue.pop_front() {
				Some(r) => r,
				// Only `cancel` ends the loop now.
				None => std::future::pending().await,
			}
		}
		async fn shutdown(&mut self) -> Result<(), CoreError> {
			Ok(())
		}
	}

	/// A translator without pacers, and a receiver of its frames.
	fn translator() -> (Translator, broadcast::Receiver<Frame>) {
		let translator = Translator::for_test(Duration::MAX);
		let rx = translator.tx.subscribe();
		(translator, rx)
	}

	/// SPS, PPS, IDR and SEI, in this order.
	fn h264_iframe(microseconds: u32) -> BcMedia {
		BcMedia::Iframe(BcMediaIframe {
			video_type: VideoType::H264,
			microseconds,
			time: None,
			data: vec![
				0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1f, 0xff, 0x00, 0x00, 0x01, 0x68, 0xce, 0x38,
				0x80, 0x00, 0x00, 0x01, 0x65, 0xaa, 0xbb, 0x00, 0x00, 0x01, 0x06, 0x05,
			],
		})
	}

	fn h264_pframe(microseconds: u32) -> BcMedia {
		BcMedia::Pframe(BcMediaPframe {
			video_type: VideoType::H264,
			microseconds,
			data: vec![0x00, 0x00, 0x01, 0x41, 0xaa],
		})
	}

	/// AAC-LC, 16 kHz, mono, 9 bytes of body.
	fn aac_packet() -> BcMedia {
		let mut data = vec![0xFF, 0xF9, 0x60, 0x40, 0x02, 0x00, 0xFC];
		data.extend_from_slice(&[0xAA; 9]);
		BcMedia::Aac(bairelay_neolink_core::bcmedia::model::BcMediaAac { data })
	}

	/// Silence; 16 samples at 8 kHz.
	fn adpcm_packet() -> BcMedia {
		let data = vec![0; 4 + 16];
		BcMedia::Adpcm(bairelay_neolink_core::bcmedia::model::BcMediaAdpcm { data })
	}

	#[tokio::test(start_paused = true)]
	async fn drive_translator_loop_ends_on_media_stall_within_budget() {
		const STALL: Duration = Duration::from_secs(30);
		let budget = Arc::new(StallBudget::default());
		let spawn_loop = |gap_threshold| {
			let (mut t, rx) = translator();
			let tuning = SourceTuning::for_test(gap_threshold, Duration::ZERO);
			tuning.send_modify(|tuning| {
				tuning.stall = StallGuard {
					timeout: STALL,
					budget: Arc::clone(&budget),
				}
			});
			t.tuning = tuning.subscribe();
			let queue = [Ok(Ok(h264_iframe(0)))].into();
			let mut source = ScriptedSource { queue };
			let reader = tokio::spawn(async move {
				drive_translator_loop(&mut t, &mut source).await;
			});
			(reader, rx)
		};

		// The repeated pictures do not count as video.
		let (first, rx) = spawn_loop(Duration::from_secs(20));
		tokio::time::sleep(STALL - Duration::from_secs(1)).await;
		assert!(!first.is_finished(), "no restart before the timeout");
		assert!(rx.len() > 5, "{rx:?}");
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert!(first.is_finished(), "stall ends the reader");

		// Spend the rest of the cap, then stall a fourth source.
		assert!(budget.try_take(tokio::time::Instant::now()));
		assert!(budget.try_take(tokio::time::Instant::now()));
		let (capped, _rx) = spawn_loop(Duration::MAX);
		tokio::time::sleep(STALL + Duration::from_secs(5)).await;
		assert!(!capped.is_finished(), "past the cap the reader is held");
		// The first restart, ~30 s in, leaves the window at ~90 s.
		tokio::time::sleep(StallBudget::WINDOW).await;
		assert!(capped.is_finished(), "ends once the cap frees up");
	}

	#[tokio::test(start_paused = true)]
	async fn a_running_stream_takes_over_new_values() {
		let ms = Duration::from_millis;
		let tuning = SourceTuning::for_test(ms(3_000), ms(1_500));
		let mut t = Translator::for_test_with(tuning.subscribe());
		let mut rx = t.tx.subscribe();
		let (camera, packets) = mpsc::unbounded_channel();
		tokio::spawn(async move {
			drive_translator_loop(&mut t, &mut PacketChannel(packets)).await;
		});
		let start = tokio::time::Instant::now();
		tokio::spawn(async move {
			for i in 0..400 {
				tokio::time::sleep_until(start + ms(40) * i).await;
				camera.send(h264_iframe(i * 40_000)).unwrap();
				if i == 100 {
					// The camera turns out to run on mains power.
					let mains = SourceTuning::for_test(Duration::MAX, ms(200));
					tuning.send_replace(mains.borrow().clone());
				}
			}
		});

		let mut delays = vec![];
		for _ in 0..400 {
			let Ok(Frame::Video { pts_90khz, .. }) = rx.recv().await else {
				panic!("a viewer lost frames");
			};
			delays.push(start.elapsed().as_millis() - u128::from(pts_90khz / 90));
		}
		let repeat = tokio::time::timeout(ms(10_000), rx.recv()).await;
		assert!(repeat.is_err(), "{repeat:?}");
		assert_eq!((delays[0], delays[60]), (1_500, 1_500));
		assert!((200..=450).contains(&delays[399]), "{}", delays[399]);
	}

	#[tokio::test(start_paused = true)]
	async fn a_stream_ends_when_nobody_has_watched_for_the_grace() {
		let (mut t, viewer) = translator();
		let tuning = SourceTuning::for_test(Duration::MAX, Duration::ZERO);
		tuning.send_modify(|tuning| tuning.idle_grace = Duration::from_secs(10));
		t.tuning = tuning.subscribe();
		let tx = t.tx.clone();
		let reader = tokio::spawn(async move {
			let queue = std::collections::VecDeque::new();
			drive_translator_loop(&mut t, &mut ScriptedSource { queue }).await;
		});
		tokio::time::sleep(Duration::from_secs(60)).await;
		assert!(!reader.is_finished(), "it has a viewer");

		drop(viewer);
		tokio::time::sleep(Duration::from_secs(9)).await;
		let next_viewer = tx.subscribe();
		tokio::time::sleep(Duration::from_secs(1)).await;
		drop(next_viewer);
		tokio::time::sleep(Duration::from_secs(9)).await;
		assert!(!reader.is_finished(), "the grace starts again");
		tokio::time::sleep(Duration::from_millis(1_500)).await;
		assert!(reader.is_finished());
	}

	#[tokio::test]
	async fn drive_translator_loop_exits_on_cancel() {
		let (mut t, _rx) = translator();
		let mut source = ScriptedSource {
			queue: std::collections::VecDeque::new(),
		};
		t.cancel.cancel();
		tokio::time::timeout(
			Duration::from_millis(500),
			drive_translator_loop(&mut t, &mut source),
		)
		.await
		.expect("cancel must exit loop");
	}

	#[tokio::test(start_paused = true)]
	async fn main_and_sub_each_keep_their_own_keyframe() {
		let h264 = vec![
			0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1f, 0xff, 0x00, 0x00, 0x01, 0x68, 0xce, 0x38,
			0x80, 0x00, 0x00, 0x01, 0x65, 0xaa, 0xbb, 0xcc,
		];
		let start = |kind, video_type, data| {
			let iframe = BcMedia::Iframe(BcMediaIframe {
				video_type,
				microseconds: 1_000_000,
				time: None,
				data,
			});
			StreamSource::start_with_packet_source(
				"cam-x".to_string(),
				kind,
				Duration::from_secs(5),
				ScriptedSource {
					queue: std::collections::VecDeque::from([Ok(Ok(iframe))]),
				},
			)
		};
		let sub = start(RtspStreamKind::Sub, VideoType::H264, h264);
		let mut sub_rx = sub.subscribe();
		tokio::time::sleep(Duration::from_millis(50)).await;
		let main = start(
			RtspStreamKind::Main,
			VideoType::H265,
			synthetic_h265_iframe_bytes(),
		);
		tokio::time::sleep(Duration::from_millis(50)).await;

		assert!(matches!(sub_rx.try_recv(), Ok(Frame::Video { .. })));
		for (source, codec) in [(sub, VideoCodec::H264), (main, VideoCodec::H265)] {
			assert_eq!(source.sdp_params().video.unwrap().codec, codec);
			let replayed_on_play = source.last_frame().video_snapshot().unwrap();
			assert_eq!(replayed_on_play.codec, codec);
		}
	}

	#[tokio::test]
	async fn ended_stream_marks_the_source_dead_and_closes_subscribers() {
		let mut queue = std::collections::VecDeque::new();
		queue.push_back(Err(CoreError::StreamFinished));
		let src = StreamSource::start_with_packet_source(
			"cam-x".to_string(),
			RtspStreamKind::Main,
			Duration::from_secs(5),
			ScriptedSource { queue },
		);
		let mut rx = src.subscribe();
		let waited = src.await_sdp_ready(Duration::from_secs(15));
		let waited = tokio::time::timeout(Duration::from_secs(1), waited)
			.await
			.expect("the wait must end with the stream");
		assert!(waited.unwrap_err().contains("ended the stream"));
		let got = tokio::time::timeout(Duration::from_secs(2), rx.recv())
			.await
			.expect("a subscriber of a dead source must not hang");
		assert!(matches!(got, Err(broadcast::error::RecvError::Closed)));
		assert!(!src.is_alive());
		assert!(matches!(
			src.subscribe().try_recv(),
			Err(broadcast::error::TryRecvError::Closed)
		));
	}

	#[tokio::test]
	async fn drive_translator_loop_forwards_a_keyframe_and_ends_with_the_connection() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let (mut t, mut rx) = translator();
		t.gap_state = GapState::Bridging;
		let lost = Ok(Err(CoreError::Other("link lost")));
		let mut source = ScriptedSource {
			queue: [Ok(Ok(h264_iframe(1_000_000))), lost].into(),
		};
		tokio::time::timeout(
			Duration::from_millis(500),
			drive_translator_loop(&mut t, &mut source),
		)
		.await
		.expect("the loop ends with the connection");

		match rx.try_recv() {
			Ok(Frame::Video { nals, .. }) => {
				let headers = nals.iter().map(|n| n[0]).collect::<Vec<_>>();
				assert_eq!(headers, [0x06, 0x65], "the slice goes last");
			}
			other => panic!("expected Frame::Video, got {other:?}"),
		}
		assert_eq!(t.gap_state, GapState::Live);
		assert_eq!(t.last_emitted.map(|(_, pts)| pts), Some(90_000));
		let logs = logs.text();
		assert!(logs.contains("stream finished unexpectedly"), "{logs}");
		assert!(logs.contains("link lost"), "{logs}");
	}

	fn video_frame(pts_90khz: u32) -> Frame {
		Frame::Video {
			codec: VideoCodec::H264,
			nals: vec![Bytes::from_static(&[0x41, 0xaa])],
			pts_90khz,
			keyframe: false,
		}
	}

	fn audio_frame(pts: u32) -> Frame {
		Frame::Audio {
			payload: bairelay_rtsp::provider::AudioPayload::G711Ulaw {
				samples: bytes::Bytes::new(),
			},
			pts,
		}
	}

	#[tokio::test(start_paused = true)]
	async fn after_a_dropped_frame_only_a_keyframe_goes_on() {
		let (mut t, _rx) = translator();
		let (queue, mut waiting) = PaceQueue::new(1);
		t.video_pace_tx = Some(queue);
		let (camera, packets) = mpsc::unbounded_channel();
		tokio::spawn(async move {
			drive_translator_loop(&mut t, &mut PacketChannel(packets)).await;
		});
		for (packets, queued) in [
			// The second one finds the queue full.
			([h264_iframe(0), h264_pframe(40_000)], Some(0)),
			([h264_pframe(80_000), h264_pframe(120_000)], None),
			([h264_pframe(160_000), h264_iframe(200_000)], Some(18_000)),
			// Here it is the keyframe.
			([h264_pframe(240_000), h264_iframe(280_000)], Some(21_600)),
			([h264_pframe(320_000), h264_pframe(360_000)], None),
		] {
			for packet in packets {
				camera.send(packet).unwrap();
			}
			tokio::time::sleep(Duration::from_millis(1)).await;
			let pts = waiting
				.try_recv()
				.ok()
				.map(|item| frame_clock(&item.frame).0);
			assert_eq!(pts, queued);
		}
	}

	#[test]
	fn a_paced_frame_reaches_the_broadcast_only_without_a_pacer() {
		let (full, _rx) = PaceQueue::new(1);
		let (closed, _) = PaceQueue::new(1);
		let (tx, _) = broadcast::channel(1);
		assert!(dispatch_paced(Some(&full), &tx, video_frame(0)));
		let cancel = CancellationToken::new();
		let tuning = SourceTuning::for_test(Duration::MAX, Duration::ZERO).subscribe();
		let (none, _) = spawn_pacers(&tx, &Arc::default(), &cancel, &tuning);
		for (name, queue, taken, sent) in [
			("full", Some(&full), false, false),
			("closed", Some(&closed), true, false),
			("none", none.as_ref(), true, true),
		] {
			let mut rx = tx.subscribe();
			assert_eq!(dispatch_paced(queue, &tx, video_frame(0)), taken, "{name}");
			assert_eq!(rx.try_recv().is_ok(), sent, "{name}");
		}
	}

	/// Two packets of half the limit fill it. The last keyframe counts too.
	#[tokio::test(start_paused = true)]
	async fn video_that_a_viewer_does_not_read_takes_a_limited_number_of_bytes() {
		const HALF: usize = MAX_VIDEO_BYTES / 2;
		for latency in [Duration::ZERO, Duration::from_millis(200)] {
			let tuning = SourceTuning::for_test(Duration::MAX, latency).subscribe();
			let mut t = Translator::for_test_with(tuning);
			let mut viewer = t.tx.subscribe();
			let mut second = 0;
			for (packets, received) in [
				(&[(true, HALF), (false, HALF), (false, 1)][..], &[1, 2][..]),
				// The first one refers to the lost one.
				(
					&[(false, 1), (true, HALF), (true, HALF), (true, HALF)],
					&[5, 6],
				),
				(&[(false, 1), (true, HALF)], &[9]),
			] {
				for &(keyframe, bytes) in packets {
					second += 1;
					let mut data = vec![0xaa; 3 + bytes];
					let header = if keyframe { 0x65 } else { 0x41 };
					data[..4].copy_from_slice(&[0, 0, 1, header]);
					let (video_type, microseconds) = (VideoType::H264, second * 1_000_000);
					let packet = if keyframe {
						BcMedia::Iframe(BcMediaIframe {
							video_type,
							microseconds,
							time: None,
							data,
						})
					} else {
						BcMedia::Pframe(BcMediaPframe {
							video_type,
							microseconds,
							data,
						})
					};
					apply_bcmedia_packet(&mut t, &packet);
					tokio::time::sleep(Duration::from_secs(1)).await;
				}
				let read = std::iter::from_fn(|| viewer.try_recv().ok());
				let read = read.map(|frame| frame_clock(&frame).0 / 90_000);
				assert_eq!(read.collect::<Vec<_>>(), received, "{latency:?}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn each_pacer_of_each_stream_warns_of_its_own_drops_once_a_minute() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let mut waiting = vec![];
		let mut stream = || {
			let (mut t, _) = translator();
			for queue in [&mut t.audio_pace_tx, &mut t.video_pace_tx] {
				let (full_after_one, rx) = PaceQueue::new(1);
				*queue = Some(full_after_one);
				waiting.push(rx);
			}
			t
		};
		let (mut first, mut second) = (stream(), stream());
		for packet in [aac_packet(), h264_iframe(0)] {
			for _ in 0..4 {
				apply_bcmedia_packet(&mut first, &packet);
			}
			for _ in 0..2 {
				apply_bcmedia_packet(&mut second, &packet);
			}
		}
		tokio::time::advance(Duration::from_secs(60)).await;
		apply_bcmedia_packet(&mut first, &h264_iframe(0));

		let logs = logs.text();
		let warnings = logs
			.lines()
			.filter_map(|l| l.split_once("dropping frames "));
		let warnings = warnings.map(|(_, fields)| fields).collect::<Vec<_>>();
		let (audio, video) = (r#"kind="audio" dropped=1"#, r#"kind="video" dropped=1"#);
		let after_a_minute = r#"kind="video" dropped=3"#;
		assert_eq!(
			warnings,
			[audio, audio, video, video, after_a_minute],
			"{logs}"
		);
	}
}
