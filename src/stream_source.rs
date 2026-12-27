//! Live media source per (camera, stream kind): one Baichuan video stream, translated to
//! [`Frame`]s and broadcast to every RTSP session.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use bairelay_rtsp::buffer::{LastFrameBuffer, VideoBurst};
use bairelay_rtsp::codec::VideoCodec;
use bairelay_rtsp::codec::nal::{H264NalType, H265NalType, is_decodable_nal, split_annex_b};
use bairelay_rtsp::provider::Frame;
use bairelay_rtsp::sdp::{SdpParams, VideoParams};
use bairelay_rtsp::url::StreamKind as RtspStreamKind;

use bairelay_neolink_core::bc_protocol::{BcCamera, StreamKind as CoreStreamKind};
use bairelay_neolink_core::bcmedia::model::{BcMedia, BcMediaIframe, BcMediaPframe, VideoType};

use crate::bcmedia_dump::{BcMediaDumpConfig, FrameDumper};

/// Video and audio frames, 1 to 2 s. Small on purpose: a session ends when it lags, and a longer
/// queue would only hide a slow client.
const BROADCAST_CAPACITY: usize = 64;

const STOP_VIDEO_TIMEOUT: Duration = Duration::from_secs(5);

const SDP_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The most that `Bridging` can lag behind the silence.
const GAP_DETECTION_TICK: Duration = Duration::from_millis(200);

/// Keeps clients from timing out. A 4K keyframe has 200 to 500 KB, and each client gets it.
const REPLAY_INTERVAL: Duration = Duration::from_secs(1);

/// A longer step of the camera's clock from one video frame to the next is lost media.
const MEDIA_HOLE: Duration = Duration::from_secs(1);

/// Silence after which a [`StallGuard`] ends the reader.
pub const MEDIA_STALL_TIMEOUT: Duration = Duration::from_secs(30);

pub struct SourceTuning {
	/// `Duration::MAX` turns bridging off. Never add it to an `Instant`: that panics.
	pub gap_threshold: Duration,
	/// Pacer startup buffer; zero disables pacing.
	pub stream_latency: Duration,
	pub start_video_timeout: Duration,
	/// Time without a subscriber after which the reader ends itself.
	pub idle_grace: Duration,
	pub stall: Option<StallGuard>,
}

/// Ends a reader without video for `timeout`: subscribers see the channel close, and the next
/// SETUP calls `start_video` again. With bridging the replays keep the clients fed instead.
#[derive(Clone)]
pub struct StallGuard {
	pub timeout: Duration,
	/// Shared by every source of one camera.
	pub budget: Arc<StallBudget>,
}

/// Per-camera cap on stall restarts. Past it a stalled reader keeps running, so that a camera
/// whose streams keep wedging is not flooded with `start_video` / `stop_video`.
#[derive(Debug, Default)]
pub struct StallBudget {
	restarts: Mutex<std::collections::VecDeque<tokio::time::Instant>>,
}

impl StallBudget {
	pub const MAX: usize = 3;
	pub const WINDOW: Duration = Duration::from_secs(60);

	pub fn try_take(&self, now: tokio::time::Instant) -> bool {
		let mut restarts = lock_recover(&self.restarts);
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

/// Takes the guard even when poisoned: the values behind these locks stay valid after a panic,
/// and `expect` would spread one panic to every other holder.
pub(crate) fn lock_recover<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn rlock_recover<T>(m: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
	m.read().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn wlock_recover<T>(m: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
	m.write().unwrap_or_else(|e| e.into_inner())
}

pub(crate) trait RwLockPoisonRecover<T> {
	fn read_recover(&self) -> std::sync::RwLockReadGuard<'_, T>;
	fn write_recover(&self) -> std::sync::RwLockWriteGuard<'_, T>;
}

impl<T> RwLockPoisonRecover<T> for RwLock<T> {
	fn read_recover(&self) -> std::sync::RwLockReadGuard<'_, T> {
		rlock_recover(self)
	}
	fn write_recover(&self) -> std::sync::RwLockWriteGuard<'_, T> {
		wlock_recover(self)
	}
}

pub(crate) trait MutexPoisonRecover<T> {
	fn lock_recover(&self) -> std::sync::MutexGuard<'_, T>;
}

impl<T> MutexPoisonRecover<T> for Mutex<T> {
	fn lock_recover(&self) -> std::sync::MutexGuard<'_, T> {
		lock_recover(self)
	}
}

/// `Bridging`: no video from the camera for longer than `gap_threshold`. The reader then replays
/// the last keyframe and drops live audio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GapState {
	Live,
	Bridging,
}

pub struct StreamSource {
	/// Weak, so that the channel closes when the reader and the pacers exit: subscribers then see
	/// `Closed` instead of waiting on a dead source.
	tx: broadcast::WeakSender<Frame>,
	last_frame: Arc<LastFrameBuffer>,
	sdp_params: Arc<RwLock<SdpParams>>,
	/// The first `await_audio` sets it, right after the first keyframe.
	audio_deadline: std::sync::OnceLock<tokio::time::Instant>,
	cancel: CancellationToken,
	// `stop_and_wait` takes it, so that the next `start_video` cannot overlap this reader's
	// `stop_video`. `Drop` only cancels.
	task: Mutex<Option<JoinHandle<()>>>,
	gap_state: Arc<Mutex<GapState>>,
}

/// State that a [`StreamSource`] shares with its reader. `last_live_frame_at` starts at now, so a
/// source begins `Live`; both `last_emit*` fields are `None` until the first broadcast.
struct StreamSourceParts {
	tx: broadcast::Sender<Frame>,
	last_frame: Arc<LastFrameBuffer>,
	sdp_params: Arc<RwLock<SdpParams>>,
	translator_state: Arc<Mutex<StreamTranslatorState>>,
	cancel: CancellationToken,
	gap_state: Arc<Mutex<GapState>>,
	last_live_frame_at: Arc<Mutex<tokio::time::Instant>>,
	last_emitted_pts_90khz: Arc<Mutex<Option<u32>>>,
	last_emit_wallclock_at: Arc<Mutex<Option<tokio::time::Instant>>>,
}

impl StreamSourceParts {
	fn new(camera_name: &str, kind: RtspStreamKind) -> Self {
		let (tx, _) = broadcast::channel::<Frame>(BROADCAST_CAPACITY);
		let sdp_params: Arc<RwLock<SdpParams>> = Arc::new(RwLock::new(SdpParams {
			session_name: format!("{camera_name}/{kind}"),
			video: None,
			audio: None,
		}));
		Self {
			tx,
			last_frame: Arc::new(LastFrameBuffer::new()),
			sdp_params,
			translator_state: Arc::new(Mutex::new(StreamTranslatorState::default())),
			cancel: CancellationToken::new(),
			gap_state: Arc::new(Mutex::new(GapState::Live)),
			last_live_frame_at: Arc::new(Mutex::new(tokio::time::Instant::now())),
			last_emitted_pts_90khz: Arc::new(Mutex::new(None)),
			last_emit_wallclock_at: Arc::new(Mutex::new(None)),
		}
	}

	fn into_source(self, task: JoinHandle<()>) -> Arc<StreamSource> {
		Arc::new(StreamSource {
			tx: self.tx.downgrade(),
			last_frame: self.last_frame,
			sdp_params: self.sdp_params,
			audio_deadline: std::sync::OnceLock::new(),
			cancel: self.cancel,
			task: Mutex::new(Some(task)),
			gap_state: self.gap_state,
		})
	}
}

struct ReaderTaskArgs {
	camera: Arc<BcCamera>,
	camera_name: String,
	rtsp_kind: RtspStreamKind,
	core_kind: CoreStreamKind,
	tx: broadcast::Sender<Frame>,
	/// `None` without pacing: frames then go straight to `tx`.
	audio_pace_tx: Option<mpsc::Sender<PacedFrame>>,
	video_pace_tx: Option<VideoPaceQueue>,
	last_frame: Arc<LastFrameBuffer>,
	sdp_params: Arc<RwLock<SdpParams>>,
	cancel: CancellationToken,
	bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	audio_presence: Arc<RwLock<crate::audio_presence::AudioPresence>>,
	translator_state: Arc<Mutex<StreamTranslatorState>>,
	gap_threshold: Duration,
	gap_state: Arc<Mutex<GapState>>,
	last_live_frame_at: Arc<Mutex<tokio::time::Instant>>,
	last_emitted_pts_90khz: Arc<Mutex<Option<u32>>>,
	last_emit_wallclock_at: Arc<Mutex<Option<tokio::time::Instant>>>,
	start_video_timeout: Duration,
	idle_grace: Duration,
	stall: Option<StallGuard>,
}

/// `detected_codec` is the first I-frame's tag until a parameter set says otherwise; `aac_aot`
/// limits the warnings about an AAC type to one.
#[derive(Debug, Default)]
pub struct StreamTranslatorState {
	pub detected_codec: Option<VideoCodec>,
	/// In samples at `audio_rate`.
	audio_pts_next: u32,
	audio_rate: u32,
	audio_since_video: Duration,
	pub aac_aot: Option<u8>,
	last_video_raw_us: Option<u32>,
	video_us: u64,
	/// PTS of the last replay; `None` again with the next keyframe of the camera.
	replayed_to_90khz: Option<u32>,
	/// The pacer had no room for a frame that the next P-frames refer to.
	reference_lost: bool,
}

impl StreamTranslatorState {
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
		self.audio_rate = rate;
		self.audio_since_video += media_time(samples, rate);
		let pts = self.audio_pts_next;
		self.audio_pts_next = pts.wrapping_add(samples);
		pts
	}

	fn skip_audio(&mut self, time: Duration) {
		let samples = time.as_micros() * u128::from(self.audio_rate) / 1_000_000;
		self.audio_pts_next = self.audio_pts_next.wrapping_add(samples as u32);
	}
}

impl StreamSource {
	pub fn start(
		camera: Arc<BcCamera>,
		camera_name: String,
		kind: RtspStreamKind,
		bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
		audio_presence: Arc<RwLock<crate::audio_presence::AudioPresence>>,
		tuning: SourceTuning,
	) -> Arc<Self> {
		let SourceTuning {
			gap_threshold,
			stream_latency,
			start_video_timeout,
			idle_grace,
			stall,
		} = tuning;
		let parts = StreamSourceParts::new(&camera_name, kind);
		let core_kind = map_stream_kind(kind);

		let (audio_pace_tx, video_pace_tx) = spawn_pacers(&parts.tx, &parts.cancel, stream_latency);

		let reader_args = ReaderTaskArgs {
			camera: Arc::clone(&camera),
			camera_name: camera_name.clone(),
			rtsp_kind: kind,
			core_kind,
			tx: parts.tx.clone(),
			audio_pace_tx,
			video_pace_tx,
			last_frame: Arc::clone(&parts.last_frame),
			sdp_params: Arc::clone(&parts.sdp_params),
			cancel: parts.cancel.clone(),
			bcmedia_dump: bcmedia_dump.clone(),
			audio_presence: Arc::clone(&audio_presence),
			translator_state: Arc::clone(&parts.translator_state),
			gap_threshold,
			gap_state: Arc::clone(&parts.gap_state),
			last_live_frame_at: Arc::clone(&parts.last_live_frame_at),
			last_emitted_pts_90khz: Arc::clone(&parts.last_emitted_pts_90khz),
			last_emit_wallclock_at: Arc::clone(&parts.last_emit_wallclock_at),
			start_video_timeout,
			idle_grace,
			stall,
		};
		// No parent: the viewer that opens the stream would be named on its lines to the end.
		let span =
			tracing::error_span!(parent: None, "camera", name = %camera_name, stream = ?kind);
		let task = tokio::spawn(reader_task(reader_args).instrument(span));
		parts.into_source(task)
	}

	#[cfg(any(test, feature = "test-util"))]
	#[allow(private_bounds)]
	pub(crate) fn start_with_packet_source<S>(
		camera_name: String,
		kind: RtspStreamKind,
		gap_threshold: Duration,
		source: S,
	) -> Arc<Self>
	where
		S: PacketSource + 'static,
	{
		let parts = StreamSourceParts::new(&camera_name, kind);
		let core_kind = map_stream_kind(kind);
		let args = TranslatorLoopArgs {
			camera_name: camera_name.clone(),
			rtsp_kind: kind,
			core_kind,
			tx: parts.tx.clone(),
			audio_pace_tx: None,
			video_pace_tx: None,
			last_frame: Arc::clone(&parts.last_frame),
			sdp_params: Arc::clone(&parts.sdp_params),
			cancel: parts.cancel.clone(),
			bcmedia_dump: None,
			audio_presence: Arc::new(RwLock::new(crate::audio_presence::AudioPresence::Unknown)),
			translator_state: Arc::clone(&parts.translator_state),
			gap_threshold,
			gap_state: Arc::clone(&parts.gap_state),
			last_live_frame_at: Arc::clone(&parts.last_live_frame_at),
			last_emitted_pts_90khz: Arc::clone(&parts.last_emitted_pts_90khz),
			last_emit_wallclock_at: Arc::clone(&parts.last_emit_wallclock_at),
			idle_grace: Duration::MAX,
			stall: None,
		};
		let stop_on_exit = parts.cancel.clone().drop_guard();
		let task = tokio::spawn(async move {
			let _stop_on_exit = stop_on_exit;
			let mut s = source;
			drive_translator_loop(args, &mut s).await;
		});
		parts.into_source(task)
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

	/// `video` and `audio` are `None` until the first usable packet of each.
	pub fn sdp_params(&self) -> SdpParams {
		rlock_recover(&self.sdp_params).clone()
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
		let deadline = *self
			.audio_deadline
			.get_or_init(|| now + crate::audio_presence::AUDIO_WAIT);
		self.await_sdp(deadline.saturating_duration_since(now), |p| {
			p.audio.is_some()
		})
		.await
	}

	async fn await_sdp(&self, timeout: Duration, ready: fn(&SdpParams) -> bool) -> bool {
		let poll = async {
			while !ready(&rlock_recover(&self.sdp_params)) {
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

	pub fn gap_state(&self) -> GapState {
		*lock_recover(&self.gap_state)
	}

	/// The reader still sends `stop_video` before it exits.
	pub fn stop(&self) {
		self.cancel.cancel();
	}

	/// Waits until the reader has sent `stop_video` and dropped its `Arc<BcCamera>`; otherwise it
	/// races the next session's `start_video`. After `Err` the reader runs on, detached.
	pub async fn stop_and_wait(
		&self,
		timeout: Duration,
	) -> Result<(), tokio::time::error::Elapsed> {
		self.cancel.cancel();
		let handle = lock_recover(&self.task).take();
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
		*wlock_recover(&self.sdp_params) = params;
	}
}

/// Public behind `test-util` because `tests/fixture_replay.rs` uses it.
#[cfg(any(test, feature = "test-util"))]
impl StreamSource {
	/// A source that gets its packets from the returned sender. It stays silent when that is dropped.
	pub fn start_fed_for_test(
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

#[cfg(any(test, feature = "test-util"))]
struct PacketChannel(mpsc::UnboundedReceiver<BcMedia>);

#[cfg(any(test, feature = "test-util"))]
#[async_trait::async_trait]
impl PacketSource for PacketChannel {
	async fn get_data(
		&mut self,
	) -> Result<
		std::result::Result<BcMedia, bairelay_neolink_core::Error>,
		bairelay_neolink_core::Error,
	> {
		match self.0.recv().await {
			Some(packet) => Ok(Ok(packet)),
			None => std::future::pending().await,
		}
	}
}

fn map_stream_kind(kind: RtspStreamKind) -> CoreStreamKind {
	match kind {
		RtspStreamKind::Main => CoreStreamKind::Main,
		RtspStreamKind::Sub => CoreStreamKind::Sub,
		RtspStreamKind::Extern => CoreStreamKind::Extern,
	}
}

#[derive(Debug)]
pub struct PacedFrame {
	frame: Frame,
	arrived_at: tokio::time::Instant,
	/// The frame's share of the video budget, free again when the frame is sent or dropped.
	_budget: Option<OwnedSemaphorePermit>,
}

/// Sender of the video pacer. `budget` holds one permit per byte: 300 frames of the largest size
/// that the parser accepts would take 4.8 GB.
pub struct VideoPaceQueue {
	tx: mpsc::Sender<PacedFrame>,
	budget: Arc<Semaphore>,
}

impl VideoPaceQueue {
	fn new(slots: usize) -> (Self, mpsc::Receiver<PacedFrame>) {
		let (tx, rx) = mpsc::channel(slots);
		let budget = Arc::new(Semaphore::new(VIDEO_PACER_BYTES));
		(Self { tx, budget }, rx)
	}

	/// Also counts the frame that the pacer holds until its time.
	fn is_empty(&self) -> bool {
		self.budget.available_permits() == VIDEO_PACER_BYTES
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

/// The part of a step that a pacer with a backlog leaves out: one half and one tenth.
const VIDEO_CATCH_UP: u32 = 2;
const AUDIO_CATCH_UP: u32 = 10;

/// Zero latency means no pacers: frames then go out as the camera delivers them.
fn spawn_pacers(
	tx: &broadcast::Sender<Frame>,
	cancel: &CancellationToken,
	latency: Duration,
) -> (Option<mpsc::Sender<PacedFrame>>, Option<VideoPaceQueue>) {
	if latency.is_zero() {
		return (None, None);
	}
	let (audio_tx, audio_rx) = mpsc::channel(AUDIO_PACER_QUEUE);
	let audio = PaceSchedule::new(latency.min(AUDIO_PACER_INITIAL_LATENCY), AUDIO_CATCH_UP);
	tokio::spawn(media_pacer_task(
		audio_rx,
		tx.clone(),
		cancel.clone(),
		audio,
	));
	let (video_queue, video_rx) = VideoPaceQueue::new(VIDEO_PACER_QUEUE);
	let video = PaceSchedule::new(latency, VIDEO_CATCH_UP);
	tokio::spawn(media_pacer_task(
		video_rx,
		tx.clone(),
		cancel.clone(),
		video,
	));
	(Some(audio_tx), Some(video_queue))
}

/// Each frame is due one PTS step after the one before. Argus cameras deliver a 2 s GOP in 0.9 s
/// and then pause, which players would show as a stall.
struct PaceSchedule {
	latency: Duration,
	catch_up: u32,
	/// Arrival, due time and PTS of the last frame.
	last: Option<(tokio::time::Instant, tokio::time::Instant, u32)>,
	/// When each frame of the last [`BACKLOG_WINDOW`] was scheduled, and its delay.
	delays: std::collections::VecDeque<(tokio::time::Instant, Duration)>,
}

impl PaceSchedule {
	fn new(latency: Duration, catch_up: u32) -> Self {
		Self {
			latency,
			catch_up,
			last: None,
			delays: std::collections::VecDeque::new(),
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
				} else {
					// Only a new cushion hides the next pause.
					(last_due.max(cushion), Duration::ZERO)
				}
			}
			None => (cushion, Duration::ZERO),
		};
		self.delays.push_back((now, due - item.arrived_at));
		let cut = self.backlog().min(step / self.catch_up);
		for (_, delay) in &mut self.delays {
			*delay -= cut;
		}
		self.last = Some((item.arrived_at, due - cut, pts));
		due - cut
	}

	/// The time that every frame of the window waited beyond the latency.
	fn backlog(&self) -> Duration {
		let smallest = self.delays.iter().map(|&(_, delay)| delay).min();
		let beyond = smallest.unwrap_or_default().saturating_sub(self.latency);
		if beyond > BACKLOG_TOLERANCE {
			beyond
		} else {
			Duration::ZERO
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
		tokio::select! {
			biased;
			_ = cancel.cancelled() => return,
			_ = tokio::time::sleep_until(schedule.due(&item)) => {}
		}
		// Fails only without subscribers.
		let _ = broadcast.send(item.frame);
	}
}

/// 4 s of audio at 50 packets/s.
const AUDIO_PACER_QUEUE: usize = 200;

/// 10 s of video at 30 fps.
const VIDEO_PACER_QUEUE: usize = 300;

/// Two frames of the largest size that the parser accepts; 5 s of video at 50 Mbit/s.
const VIDEO_PACER_BYTES: usize = 32 * 1024 * 1024;

fn check_gap_and_update_state(
	last_live_frame_at: &Mutex<tokio::time::Instant>,
	gap_state: &Mutex<GapState>,
	gap_threshold: Duration,
) {
	let last = *lock_recover(last_live_frame_at);
	if last.elapsed() > gap_threshold {
		*lock_recover(gap_state) = GapState::Bridging;
	}
}

/// Replays the cached keyframe while `Bridging`. Its PTS is the last one sent plus the wall time
/// since then; parameter sets stay out because the SDP carries them.
fn emit_replay_frame_if_bridging(
	tx: &broadcast::Sender<Frame>,
	last_frame: &Arc<LastFrameBuffer>,
	translator_state: &Mutex<StreamTranslatorState>,
	gap_state: &Mutex<GapState>,
	last_emitted_pts_90khz: &Mutex<Option<u32>>,
	last_emit_wallclock_at: &Mutex<Option<tokio::time::Instant>>,
) {
	if *lock_recover(gap_state) != GapState::Bridging {
		return;
	}
	if tx.receiver_count() == 0 {
		return;
	}
	let Some(burst) = last_frame.video_snapshot() else {
		return;
	};

	if burst.iframe_nals.is_empty() {
		return;
	}

	// Without an earlier send no time has passed: the first replay starts at the keyframe's own
	// PTS, like the replay at PLAY in `session_task`.
	let now = tokio::time::Instant::now();
	let delta_90khz = {
		let last_at_opt = *lock_recover(last_emit_wallclock_at);
		match last_at_opt {
			Some(last_at) => {
				let delta = now.saturating_duration_since(last_at);
				if delta < REPLAY_INTERVAL {
					return;
				}
				(delta.as_nanos().saturating_mul(90_000) / 1_000_000_000) as u32
			}
			None => 0,
		}
	};
	let synth_pts = {
		let mut pts_guard = lock_recover(last_emitted_pts_90khz);
		let base = pts_guard.unwrap_or(burst.captured_pts_90khz);
		let synth = base.wrapping_add(delta_90khz);
		*pts_guard = Some(synth);
		synth
	};
	*lock_recover(last_emit_wallclock_at) = Some(now);
	lock_recover(translator_state).replayed_to_90khz = Some(synth_pts);

	let frame = Frame::Video {
		codec: burst.codec,
		nals: burst.iframe_nals,
		pts_90khz: synth_pts,
		keyframe: true,
	};
	let _ = tx.send(frame);
}

async fn reader_task(args: ReaderTaskArgs) {
	let ReaderTaskArgs {
		camera,
		camera_name,
		rtsp_kind,
		core_kind,
		tx,
		audio_pace_tx,
		video_pace_tx,
		last_frame,
		sdp_params,
		cancel,
		bcmedia_dump,
		audio_presence,
		translator_state,
		gap_threshold,
		gap_state,
		last_live_frame_at,
		last_emitted_pts_90khz,
		last_emit_wallclock_at,
		start_video_timeout,
		idle_grace,
		stall,
	} = args;
	// Marks the source dead on every exit, so that `CameraHandle::stream_source` replaces it.
	let _stop_on_exit = cancel.clone().drop_guard();
	let start_video_future =
		tokio::time::timeout(start_video_timeout, camera.start_video(core_kind, 0));
	let stream_data = tokio::select! {
		_ = cancel.cancelled() => {
			tracing::debug!(camera = %camera_name, stream = ?core_kind,
				"stream reader cancelled before start_video completed");
			return;
		}
		result = start_video_future => match result {
			Ok(Ok(s)) => s,
			Ok(Err(e)) => {
				tracing::error!(camera = %camera_name, stream = ?core_kind, error = %e,
					"start_video failed");
				return;
			}
			Err(_) => {
				// The camera may be streaming all the same, and without a `StreamData` nothing here
				// can stop it. Only the end of the session does.
				tracing::error!(camera = %camera_name, stream = ?core_kind,
					"start_video timed out; camera-side preview may still be active (battery drain risk)");
				return;
			}
		},
	};

	let translator = TranslatorLoopArgs {
		camera_name: camera_name.clone(),
		rtsp_kind,
		core_kind,
		tx,
		audio_pace_tx,
		video_pace_tx,
		last_frame,
		sdp_params,
		cancel: cancel.clone(),
		bcmedia_dump,
		audio_presence,
		translator_state,
		gap_threshold,
		gap_state,
		last_live_frame_at,
		last_emitted_pts_90khz,
		last_emit_wallclock_at,
		idle_grace,
		stall,
	};
	// Own task, so that a panic in the translator still reaches `stop_video` below.
	let translator_camera = camera_name.clone();
	let translator_kind = core_kind;
	let translate = async move {
		let mut source = StreamDataSource(stream_data);
		drive_translator_loop(translator, &mut source).await;
	};
	let translator_handle = tokio::spawn(translate.in_current_span());
	match translator_handle.await {
		Ok(()) => {}
		Err(e) if e.is_panic() => {
			tracing::error!(camera = %translator_camera, stream = ?translator_kind,
				"translator task panicked; calling stop_video to release camera battery path");
		}
		Err(e) => {
			tracing::warn!(camera = %translator_camera, stream = ?translator_kind, error = %e,
				"translator task ended unexpectedly");
		}
	}
	// Now rather than after `stop_video`, which can take 5 s.
	cancel.cancel();

	// No cancel arm: `cancel` has fired by now and would skip `stop_video`.
	match tokio::time::timeout(STOP_VIDEO_TIMEOUT, camera.stop_video(core_kind)).await {
		Ok(Ok(())) => {}
		Ok(Err(e)) => {
			tracing::debug!(camera = %camera_name, error = %e,
				"stop_video returned error (camera may already be off)");
		}
		Err(_) => {
			tracing::warn!(camera = %camera_name, "stop_video timed out");
		}
	}
}

struct TranslatorLoopArgs {
	camera_name: String,
	rtsp_kind: RtspStreamKind,
	core_kind: CoreStreamKind,
	tx: broadcast::Sender<Frame>,
	audio_pace_tx: Option<mpsc::Sender<PacedFrame>>,
	video_pace_tx: Option<VideoPaceQueue>,
	last_frame: Arc<LastFrameBuffer>,
	sdp_params: Arc<RwLock<SdpParams>>,
	cancel: CancellationToken,
	bcmedia_dump: Option<Arc<BcMediaDumpConfig>>,
	audio_presence: Arc<RwLock<crate::audio_presence::AudioPresence>>,
	translator_state: Arc<Mutex<StreamTranslatorState>>,
	gap_threshold: Duration,
	gap_state: Arc<Mutex<GapState>>,
	last_live_frame_at: Arc<Mutex<tokio::time::Instant>>,
	last_emitted_pts_90khz: Arc<Mutex<Option<u32>>>,
	last_emit_wallclock_at: Arc<Mutex<Option<tokio::time::Instant>>>,
	idle_grace: Duration,
	stall: Option<StallGuard>,
}

/// Lets tests script the packets.
#[async_trait::async_trait]
trait PacketSource: Send {
	async fn get_data(
		&mut self,
	) -> Result<
		std::result::Result<BcMedia, bairelay_neolink_core::Error>,
		bairelay_neolink_core::Error,
	>;
}

struct StreamDataSource(bairelay_neolink_core::bc_protocol::StreamData);

#[async_trait::async_trait]
impl PacketSource for StreamDataSource {
	async fn get_data(
		&mut self,
	) -> Result<
		std::result::Result<BcMedia, bairelay_neolink_core::Error>,
		bairelay_neolink_core::Error,
	> {
		self.0.get_data().await
	}
}

async fn drive_translator_loop<S: PacketSource>(args: TranslatorLoopArgs, source: &mut S) {
	let TranslatorLoopArgs {
		camera_name,
		rtsp_kind,
		core_kind,
		tx,
		audio_pace_tx,
		video_pace_tx,
		last_frame,
		sdp_params,
		cancel,
		bcmedia_dump,
		audio_presence,
		translator_state,
		gap_threshold,
		gap_state,
		last_live_frame_at,
		last_emitted_pts_90khz,
		last_emit_wallclock_at,
		idle_grace,
		stall,
	} = args;

	let mut dumper: Option<FrameDumper> = None;
	let mut dumper_init_failed = false;
	let mut gap_ticker = tokio::time::interval(GAP_DETECTION_TICK);
	gap_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	// Not from source creation: `start_video` may have taken most of its timeout.
	let loop_started = tokio::time::Instant::now();
	let mut stall_cap_logged = false;
	let mut idle_since = None;

	loop {
		tokio::select! {
			_ = cancel.cancelled() => {
				tracing::debug!(camera = %camera_name, stream = ?core_kind,
					"stream reader cancelled");
				break;
			}
			_ = gap_ticker.tick() => {
				if tx.receiver_count() > 0 {
					idle_since = None;
				} else if idle_since.get_or_insert_with(tokio::time::Instant::now).elapsed()
					>= idle_grace
				{
					tracing::debug!(camera = %camera_name, stream = ?core_kind,
						"no viewer for {}s; ending the stream", idle_grace.as_secs());
					break;
				}
				check_gap_and_update_state(&last_live_frame_at, &gap_state, gap_threshold);
				// Replays do not go through the pacer and would overtake the frames in it.
				if video_pace_tx.as_ref().is_none_or(VideoPaceQueue::is_empty) {
					emit_replay_frame_if_bridging(
						&tx,
						&last_frame,
						&translator_state,
						&gap_state,
						&last_emitted_pts_90khz,
						&last_emit_wallclock_at,
					);
				}
				if let Some(stall) = &stall {
					let video_at = (*lock_recover(&last_live_frame_at)).max(loop_started);
					let now = tokio::time::Instant::now();
					if now.saturating_duration_since(video_at) >= stall.timeout {
						if stall.budget.try_take(now) {
							tracing::warn!(camera = %camera_name, stream = ?core_kind,
								"no video frame for {}s; ending the stream so clients reconnect to a fresh one",
								stall.timeout.as_secs());
							break;
						}
						if !stall_cap_logged {
							stall_cap_logged = true;
							tracing::warn!(camera = %camera_name, stream = ?core_kind,
								"no video frame for {}s, but this camera already had {} stall restarts in the last {}s; holding the stream until the limit frees up",
								stall.timeout.as_secs(), StallBudget::MAX, StallBudget::WINDOW.as_secs());
						}
					}
				}
			}
			result = source.get_data() => {
				if !process_stream_result(
					result,
					&camera_name,
					rtsp_kind,
					&tx,
					audio_pace_tx.as_ref(),
					video_pace_tx.as_ref(),
					&last_frame,
					&sdp_params,
					&audio_presence,
					&translator_state,
					&gap_state,
					&last_live_frame_at,
					&last_emitted_pts_90khz,
					&last_emit_wallclock_at,
					bcmedia_dump.as_ref(),
					&mut dumper,
					&mut dumper_init_failed,
					&cancel,
				) {
					break;
				}
			}
		}
	}

	if let Some(d) = &mut dumper {
		d.flush();
	}
}

/// Returns `false` when the stream is over.
#[allow(clippy::too_many_arguments)]
fn process_stream_result(
	result: Result<
		std::result::Result<BcMedia, bairelay_neolink_core::Error>,
		bairelay_neolink_core::Error,
	>,
	camera_name: &str,
	rtsp_kind: RtspStreamKind,
	tx: &broadcast::Sender<Frame>,
	audio_pace_tx: Option<&mpsc::Sender<PacedFrame>>,
	video_pace_tx: Option<&VideoPaceQueue>,
	last_frame: &Arc<LastFrameBuffer>,
	sdp_params: &Arc<RwLock<SdpParams>>,
	audio_presence: &Arc<RwLock<crate::audio_presence::AudioPresence>>,
	translator_state: &Arc<Mutex<StreamTranslatorState>>,
	gap_state: &Arc<Mutex<GapState>>,
	last_live_frame_at: &Arc<Mutex<tokio::time::Instant>>,
	last_emitted_pts_90khz: &Arc<Mutex<Option<u32>>>,
	last_emit_wallclock_at: &Arc<Mutex<Option<tokio::time::Instant>>>,
	bcmedia_dump: Option<&Arc<BcMediaDumpConfig>>,
	dumper: &mut Option<FrameDumper>,
	dumper_init_failed: &mut bool,
	cancel: &CancellationToken,
) -> bool {
	match result {
		Ok(Ok(packet)) => {
			// First, so that a bug further down cannot lose fixture bytes.
			if let Some(dump_cfg) = bcmedia_dump {
				maybe_capture_packet(
					dump_cfg,
					camera_name,
					rtsp_kind,
					&packet,
					dumper,
					dumper_init_failed,
				);
			}

			// Counts as life even when every NAL in it gets filtered out, as in a packet that holds
			// only Reolink's metadata.
			if matches!(packet, BcMedia::Iframe(_) | BcMedia::Pframe(_)) {
				*lock_recover(last_live_frame_at) = tokio::time::Instant::now();
			}

			let broadcast_pts = {
				let mut s = lock_recover(translator_state);
				apply_bcmedia_packet(
					&packet,
					tx,
					audio_pace_tx,
					video_pace_tx,
					last_frame,
					sdp_params,
					audio_presence,
					&mut s,
					gap_state,
				)
			};

			if let Some(pts_90khz) = broadcast_pts {
				let now = tokio::time::Instant::now();
				let mut g = lock_recover(gap_state);
				*g = GapState::Live;
				drop(g);
				*lock_recover(last_emitted_pts_90khz) = Some(pts_90khz);
				*lock_recover(last_emit_wallclock_at) = Some(now);
			}
			true
		}
		// The inner error is a lost connection too: unparsable data is skipped further down.
		Ok(Err(e)) | Err(e) => {
			// A normal shutdown ends the stream this way too.
			if cancel.is_cancelled() {
				tracing::debug!(camera = %camera_name, error = %e,
					"stream finished (cancel)");
			} else {
				tracing::warn!(camera = %camera_name, error = %e,
					"stream finished unexpectedly");
			}
			false
		}
	}
}

fn maybe_capture_packet(
	config: &Arc<BcMediaDumpConfig>,
	camera_name: &str,
	kind: RtspStreamKind,
	packet: &BcMedia,
	dumper: &mut Option<FrameDumper>,
	init_failed: &mut bool,
) {
	if dumper.is_none() && !*init_failed {
		match FrameDumper::create(config, camera_name, kind) {
			Ok(d) => *dumper = Some(d),
			Err(e) => {
				tracing::warn!(
					camera = %camera_name,
					stream = ?kind,
					error = %e,
					root = %config.root.display(),
					"failed to initialise BcMedia capture; disabling for this source"
				);
				*init_failed = true;
			}
		}
	}
	if let Some(d) = dumper {
		d.write_frame(packet);
	}
}

/// Returns the PTS of the video frame that it sent, if any. Use one `state` for all packets of a
/// stream: codec detection and the audio PTS depend on it.
#[allow(clippy::too_many_arguments)]
pub fn apply_bcmedia_packet(
	packet: &BcMedia,
	tx: &broadcast::Sender<Frame>,
	audio_pace_tx: Option<&mpsc::Sender<PacedFrame>>,
	video_pace_tx: Option<&VideoPaceQueue>,
	last_frame: &Arc<LastFrameBuffer>,
	sdp_params: &Arc<RwLock<SdpParams>>,
	audio_presence: &Arc<RwLock<crate::audio_presence::AudioPresence>>,
	state: &mut StreamTranslatorState,
	gap_state: &Mutex<GapState>,
) -> Option<u32> {
	match packet {
		BcMedia::Iframe(iframe) => {
			handle_iframe(iframe, tx, video_pace_tx, last_frame, sdp_params, state)
		}
		BcMedia::Pframe(pframe) => handle_pframe(pframe, tx, video_pace_tx, state),
		BcMedia::Aac(aac) => {
			handle_aac(
				aac,
				tx,
				audio_pace_tx,
				sdp_params,
				audio_presence,
				state,
				gap_state,
			);
			None
		}
		BcMedia::Adpcm(adpcm) => {
			handle_adpcm(
				adpcm,
				tx,
				audio_pace_tx,
				sdp_params,
				audio_presence,
				state,
				gap_state,
			);
			None
		}
		BcMedia::InfoV1(_) | BcMedia::InfoV2(_) => None,
	}
}

fn handle_iframe(
	iframe: &BcMediaIframe,
	tx: &broadcast::Sender<Frame>,
	video_pace_tx: Option<&VideoPaceQueue>,
	last_frame: &Arc<LastFrameBuffer>,
	sdp_params: &Arc<RwLock<SdpParams>>,
	state: &mut StreamTranslatorState,
) -> Option<u32> {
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
	let codec = evidence.or(state.detected_codec).unwrap_or(tagged);
	if state.detected_codec != Some(codec) {
		if evidence.is_some_and(|c| c != tagged) {
			tracing::warn!(
				?tagged,
				?codec,
				"I-frame parameter sets contradict the BcMedia codec tag; following the parameter sets"
			);
		}
		state.detected_codec = Some(codec);
	}

	let mut nals = decodable_nals(&nals, codec);
	if nals.is_empty() {
		return None;
	}

	let (iframe_nals, sps_bytes, pps_bytes, vps_bytes) = extract_iframe_parts(codec, &nals);

	if let (Some(sps), Some(pps)) = (sps_bytes.as_ref(), pps_bytes.as_ref()) {
		let video_params = VideoParams {
			codec,
			sps: sps.clone(),
			pps: pps.clone(),
			vps: vps_bytes.clone(),
		};
		if let Ok(mut guard) = sdp_params.write() {
			guard.video = Some(video_params);
		}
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

	let pts_90khz = state.keyframe_pts_90khz(iframe.microseconds);
	last_frame.replace_video(VideoBurst {
		codec,
		iframe_nals,
		captured_pts_90khz: pts_90khz,
		audio_pts: state.audio_pts_next.max(1),
	});
	let frame = Frame::Video {
		codec,
		nals,
		pts_90khz,
		keyframe: true,
	};
	state.reference_lost = !dispatch_paced_video(video_pace_tx, tx, frame);
	Some(pts_90khz)
}

/// Slices come last: the packetizer puts the marker bit on the last NAL, and strict decoders need it
/// on a slice. Copies each NAL, so that a kept one does not hold the memory of a dropped one.
fn decodable_nals(nals: &[&[u8]], codec: VideoCodec) -> Vec<Bytes> {
	let (mut ordered, slices): (Vec<Bytes>, Vec<Bytes>) = nals
		.iter()
		.filter(|n| is_decodable_nal(n, codec))
		.map(|n| Bytes::copy_from_slice(n))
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
	if nal.is_empty() {
		return false;
	}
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
	if nal.is_empty() {
		return false;
	}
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
		if nal.is_empty() {
			continue;
		}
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

fn handle_pframe(
	pframe: &BcMediaPframe,
	tx: &broadcast::Sender<Frame>,
	video_pace_tx: Option<&VideoPaceQueue>,
	state: &mut StreamTranslatorState,
) -> Option<u32> {
	let codec = match state.detected_codec {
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

	let pts_90khz = state.video_pts_90khz(pframe.microseconds);
	// A replayed keyframe has made the decoder forget the pictures that this one refers to.
	if state.replayed_to_90khz.is_some() || state.reference_lost {
		return None;
	}
	let frame = Frame::Video {
		codec,
		nals,
		pts_90khz,
		keyframe: false,
	};
	state.reference_lost = !dispatch_paced_video(video_pace_tx, tx, frame);
	Some(pts_90khz)
}

/// Warns at most once a minute for both pacers, with the number of drops since the last warning.
fn record_pacer_overflow(kind: &'static str) {
	use std::sync::atomic::{AtomicU64, Ordering};

	const WINDOW_NS: u64 = 60 * 1_000_000_000;

	static ANCHOR: std::sync::OnceLock<tokio::time::Instant> = std::sync::OnceLock::new();
	static LAST_LOGGED_NS: AtomicU64 = AtomicU64::new(0);
	static SUPPRESSED: AtomicU64 = AtomicU64::new(0);

	let anchor = *ANCHOR.get_or_init(tokio::time::Instant::now);
	let now_ns = anchor.elapsed().as_nanos() as u64;

	let prev = LAST_LOGGED_NS.load(Ordering::Relaxed);
	let should_log = prev == 0 || now_ns.saturating_sub(prev) >= WINDOW_NS;
	if should_log
		&& LAST_LOGGED_NS
			.compare_exchange(prev, now_ns, Ordering::Relaxed, Ordering::Relaxed)
			.is_ok()
	{
		let suppressed = SUPPRESSED.swap(0, Ordering::Relaxed);
		tracing::warn!(
			kind = kind,
			suppressed_since_last = suppressed,
			"pacer queue full; dropping frame"
		);
	} else {
		SUPPRESSED.fetch_add(1, Ordering::Relaxed);
	}
}

/// `false` when the pacer has no room and the frame is lost.
fn dispatch_paced_video(
	video_pace_tx: Option<&VideoPaceQueue>,
	tx: &broadcast::Sender<Frame>,
	frame: Frame,
) -> bool {
	let Some(queue) = video_pace_tx else {
		let _ = tx.send(frame);
		return true;
	};
	let bytes = match &frame {
		Frame::Video { nals, .. } => nals.iter().map(|n| n.len()).sum::<usize>(),
		Frame::Audio { .. } => 0,
	};
	let permit = Arc::clone(&queue.budget).try_acquire_many_owned(bytes as u32);
	let sent = permit.is_ok_and(|permit| {
		let item = PacedFrame {
			frame,
			arrived_at: tokio::time::Instant::now(),
			_budget: Some(permit),
		};
		!matches!(
			queue.tx.try_send(item),
			Err(mpsc::error::TrySendError::Full(_))
		)
	});
	if !sent {
		record_pacer_overflow("video");
	}
	sent
}

/// `None` means drop the frame: a guessed step makes the RTP clock drift. ADTS can only name types
/// 1 to 4, so HE-AAC (5 and 29) does not get here today.
pub(crate) fn aac_samples_per_au(aot: u8) -> Option<u32> {
	match aot {
		2 => Some(1024),
		5 | 29 => Some(2048),
		_ => None,
	}
}

fn handle_aac(
	aac: &bairelay_neolink_core::bcmedia::model::BcMediaAac,
	tx: &broadcast::Sender<Frame>,
	audio_pace_tx: Option<&mpsc::Sender<PacedFrame>>,
	sdp_params: &Arc<RwLock<SdpParams>>,
	audio_presence: &Arc<RwLock<crate::audio_presence::AudioPresence>>,
	state: &mut StreamTranslatorState,
	gap_state: &Mutex<GapState>,
) {
	use bairelay_rtsp::codec::AudioCodec;
	use bairelay_rtsp::codec::aac::{build_audio_specific_config_hex, parse_adts};
	use bairelay_rtsp::provider::AudioPayload;
	use bairelay_rtsp::sdp::AudioParams;

	let Some(header) = parse_adts(&aac.data) else {
		tracing::debug!("ADTS header parse failed; dropping AAC packet");
		return;
	};

	// The channel layout is inside the AAC body (a PCE), which nothing here can parse, and players
	// would show 0 channels.
	if header.channels == 0 {
		if state.aac_aot != Some(header.aot) {
			tracing::warn!(
				aot = header.aot,
				"handle_aac: PCE-specified channel config (channels=0); dropping AAC packet"
			);
			state.aac_aot = Some(header.aot);
		}
		return;
	}

	let read_sdp = || rlock_recover(sdp_params);
	let write_sdp = || wlock_recover(sdp_params);

	// Read first, to keep the write lock off the hot path.
	let needs_sdp_write = read_sdp().audio.is_none();
	if needs_sdp_write {
		if let Some(asc) =
			build_audio_specific_config_hex(header.aot, header.sample_rate, header.channels)
		{
			let mut w = write_sdp();
			if w.audio.is_none() {
				w.audio = Some(AudioParams {
					codec: AudioCodec::Aac,
					sample_rate: header.sample_rate,
					channels: header.channels,
					asc_hex: Some(asc),
				});
			}
		} else {
			tracing::warn!(
				sample_rate = header.sample_rate,
				channels = header.channels,
				"AAC sample_rate/channels unsupported for AudioSpecificConfig"
			);
		}
	}

	let header_len = header.header_len;
	if aac.data.len() < header_len || header.frame_length < header_len {
		tracing::debug!(
			frame_length = header.frame_length,
			data_len = aac.data.len(),
			"AAC frame_length/data too small for ADTS header; dropping"
		);
		return;
	}
	let payload = &aac.data[header_len..];
	// Some firmwares send bytes past `frame_length`.
	let au_bytes_len = header
		.frame_length
		.saturating_sub(header_len)
		.min(payload.len());
	if au_bytes_len == 0 {
		// Presence stays as it is: a client that waits for audio would get none.
		tracing::debug!("AAC packet with empty body; dropping");
		return;
	}
	let au_data = bytes::Bytes::copy_from_slice(&payload[..au_bytes_len]);

	let samples_per_au = match aac_samples_per_au(header.aot) {
		Some(n) => n,
		None => {
			if state.aac_aot != Some(header.aot) {
				tracing::warn!(
					aot = header.aot,
					"handle_aac: unsupported AudioObjectType; dropping AAC packet"
				);
				state.aac_aot = Some(header.aot);
			}
			return;
		}
	};
	if state.aac_aot != Some(header.aot) {
		tracing::debug!(
			aot = header.aot,
			sample_rate = header.sample_rate,
			channels = header.channels,
			samples_per_au,
			aac_frames = header.aac_frames,
			"AAC stream parameters"
		);
		state.aac_aot = Some(header.aot);
	}
	// One ADTS packet can hold up to 4 AAC frames, and the RTP time must cover all of them.
	let pts_step = samples_per_au.saturating_mul(header.aac_frames as u32);

	let pts = state.audio_pts(pts_step, header.sample_rate);

	// No sound over a frozen picture.
	if *lock_recover(gap_state) == GapState::Bridging {
		return;
	}

	let frame = Frame::Audio {
		payload: AudioPayload::Aac {
			au_data,
			sample_rate: header.sample_rate,
		},
		pts,
	};

	dispatch_paced_audio(audio_pace_tx, tx, frame);

	// Presence means that the camera sends audio, whether or not anybody listens.
	*wlock_recover(audio_presence) = crate::audio_presence::AudioPresence::Present;
}

fn dispatch_paced_audio(
	audio_pace_tx: Option<&mpsc::Sender<PacedFrame>>,
	tx: &broadcast::Sender<Frame>,
	frame: Frame,
) {
	let Some(pace_tx) = audio_pace_tx else {
		let _ = tx.send(frame);
		return;
	};
	let sent = pace_tx.try_send(PacedFrame {
		frame,
		arrived_at: tokio::time::Instant::now(),
		_budget: None,
	});
	if matches!(sent, Err(mpsc::error::TrySendError::Full(_))) {
		record_pacer_overflow("audio");
	}
}

/// Every block starts with its own predictor and step index, so a new decoder per packet is right.
fn handle_adpcm(
	adpcm: &bairelay_neolink_core::bcmedia::model::BcMediaAdpcm,
	tx: &broadcast::Sender<Frame>,
	audio_pace_tx: Option<&mpsc::Sender<PacedFrame>>,
	sdp_params: &Arc<RwLock<SdpParams>>,
	audio_presence: &Arc<RwLock<crate::audio_presence::AudioPresence>>,
	state: &mut StreamTranslatorState,
	gap_state: &Mutex<GapState>,
) {
	use bairelay_rtsp::codec::AudioCodec;
	use bairelay_rtsp::codec::g711::encode as g711_encode;
	use bairelay_rtsp::provider::AudioPayload;
	use bairelay_rtsp::sdp::AudioParams;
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

	let read_sdp = || rlock_recover(sdp_params);
	let write_sdp = || wlock_recover(sdp_params);
	if read_sdp().audio.is_none() {
		let mut w = write_sdp();
		if w.audio.is_none() {
			w.audio = Some(AudioParams {
				codec: AudioCodec::G711Ulaw,
				sample_rate: 8_000,
				channels: 1,
				asc_hex: None,
			});
		}
	}

	let sample_count = ulaw.len() as u32;
	let pts = state.audio_pts(sample_count, 8_000);

	if *lock_recover(gap_state) == GapState::Bridging {
		return;
	}

	let frame = Frame::Audio {
		payload: AudioPayload::G711Ulaw { samples: ulaw },
		pts,
	};
	dispatch_paced_audio(audio_pace_tx, tx, frame);

	*wlock_recover(audio_presence) = crate::audio_presence::AudioPresence::Present;
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bcmedia::model::{BcMediaIframe, BcMediaPframe, VideoType};

	fn live_gap_state() -> Mutex<GapState> {
		Mutex::new(GapState::Live)
	}

	/// Sends `(arrival, PTS)` in ms through the pacers of `latency`; returns `(sent, PTS)`.
	async fn paced(latency: u64, audio: bool, frames: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
		let (tx, mut rx) = broadcast::channel(BROADCAST_CAPACITY);
		let cancel = CancellationToken::new();
		let latency = Duration::from_millis(latency);
		let (audio_queue, video_queue) = spawn_pacers(&tx, &cancel, latency);
		let start = tokio::time::Instant::now();
		tokio::spawn(async move {
			for (arrival, pts) in frames {
				tokio::time::sleep_until(start + Duration::from_millis(arrival)).await;
				if audio {
					let frame = audio_frame(pts as u32 * 8);
					dispatch_paced_audio(audio_queue.as_ref(), &tx, frame);
				} else {
					let frame = video_frame(pts as u32 * 90);
					assert!(dispatch_paced_video(video_queue.as_ref(), &tx, frame));
				}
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
				_budget: None,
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
		for (name, frames, silence, backlog) in [
			("steady", steady.clone().collect(), 40, false),
			("bursts", argus(|at| (at, 0)), 40, false),
			("stall", argus(stall), 4_790, true),
			("stall and hole", argus(stall_and_hole), 4_540, true),
			("pause", argus(pause), 7_040, false),
		] {
			for (stream_latency, audio, latency, shortest) in [
				(1_500, false, 1_500, 20),
				(1_500, true, 500, 36),
				(200, true, 200, 36),
			] {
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

	#[tokio::test(flavor = "current_thread", start_paused = true)]
	async fn a_cancelled_pacer_exits_and_sends_nothing() {
		for waiting_frames in [0, 1] {
			let (tx, mut rx) = broadcast::channel::<Frame>(4);
			let (pace_tx, pace_rx) = mpsc::channel::<PacedFrame>(4);
			let cancel = CancellationToken::new();
			let schedule = PaceSchedule::new(AUDIO_PACER_INITIAL_LATENCY, AUDIO_CATCH_UP);
			let pacer = tokio::spawn(media_pacer_task(
				pace_rx,
				tx.clone(),
				cancel.clone(),
				schedule,
			));
			for _ in 0..waiting_frames {
				dispatch_paced_audio(Some(&pace_tx), &tx, audio_frame(0));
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
		for (threshold, state) in [
			(Duration::from_secs(1), GapState::Bridging),
			(Duration::MAX, GapState::Live),
		] {
			let (src, packets) = StreamSource::start_fed_for_test(threshold);
			let mut rx = src.subscribe();
			packets.send(h264_iframe(1_000_000)).unwrap();
			assert_eq!(must_recv_video(&mut rx).await, 90_000);
			tokio::time::sleep(Duration::from_secs(3)).await;
			assert_eq!(src.gap_state(), state);
			let replay = rx.try_recv();
			assert_eq!(replay.is_ok(), state == GapState::Bridging, "{replay:?}");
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
	async fn bridging_replay_skips_without_subscribers_or_a_picture() {
		let (tx, _) = broadcast::channel::<Frame>(4);
		let last_frame = Arc::new(LastFrameBuffer::new());
		last_frame.replace_video(fake_burst_with_pts_90khz(90_000));
		let gap_state = Mutex::new(GapState::Bridging);
		let state = Mutex::default();
		let last_pts = Mutex::new(None);
		let last_at = Mutex::new(None);
		let tick = || {
			emit_replay_frame_if_bridging(&tx, &last_frame, &state, &gap_state, &last_pts, &last_at)
		};

		tick();
		assert_eq!(*last_pts.lock().unwrap(), None);
		assert!(last_at.lock().unwrap().is_none());

		let mut rx = tx.subscribe();
		tick();
		assert!(matches!(rx.try_recv(), Ok(Frame::Video { .. })));
		assert_eq!(*last_pts.lock().unwrap(), Some(90_000));

		last_frame.replace_video(VideoBurst {
			iframe_nals: Vec::new(),
			..fake_burst_with_pts_90khz(180_000)
		});
		tokio::time::advance(REPLAY_INTERVAL).await;
		tick();
		assert!(rx.try_recv().is_err(), "a burst without a picture");
		assert_eq!(*last_pts.lock().unwrap(), Some(90_000));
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
			assert_eq!(src.gap_state(), GapState::Bridging);

			let [(true, resumed)] = send(h264_iframe(camera_us)).await[..] else {
				panic!("expected one keyframe");
			};
			assert_eq!(src.gap_state(), GapState::Live);
			assert!(resumed > last_replay, "{last_replay} -> {resumed}");
			let shift = resumed - camera_us / 100 * 9;
			assert_eq!(shift > 0, backlog, "{shift}");
			let next = send(h264_pframe(camera_us + 40_000)).await;
			assert_eq!(next, [(false, resumed + 3_600)]);
			let audio = send(adpcm_packet()).await;
			assert_eq!(audio, [(false, 16 + hole + shift * 8 / 90)]);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn replays_do_not_overtake_the_backlog_of_the_gap_before() {
		let (mut args, mut rx) = translator();
		args.gap_threshold = Duration::from_secs(3);
		let latency = Duration::from_millis(1_500);
		args.video_pace_tx = spawn_pacers(&args.tx, &args.cancel, latency).1;
		let (camera, packets) = mpsc::unbounded_channel();
		tokio::spawn(async move {
			drive_translator_loop(args, &mut PacketChannel(packets)).await;
		});

		camera.send(h264_iframe(0)).unwrap();
		tokio::time::sleep(Duration::from_millis(4_500)).await;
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
				let (args, _) = translator();
				let stored_audio_pts = || args.last_frame.video_snapshot().unwrap().audio_pts;
				apply(&args, &h264_iframe(500_000));
				assert_eq!(stored_audio_pts(), 1, "ffmpeg ignores rtptime=0");
				// The camera's first audio packet tells the rate of the audio clock.
				apply(&args, &packet);
				apply(&args, &h264_iframe(500_000));
				for _ in 0..packets {
					apply(&args, &packet);
				}
				apply(&args, &h264_iframe(500_000 + video_step_us));
				let mut rx = args.tx.subscribe();
				apply(&args, &packet);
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
		use crate::audio_presence::AudioPresence;

		for (packet, step) in [(aac_packet(), 1024), (adpcm_packet(), 16)] {
			let (args, mut rx) = translator();
			let mut send = |state| {
				*args.gap_state.lock().unwrap() = state;
				apply(&args, &packet);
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
			let presence = *args.audio_presence.read().unwrap();
			assert_eq!(presence, AudioPresence::Unknown, "{packet:?}");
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
		let (tx, _rx) = broadcast::channel::<Frame>(4);
		let sdp_params = Arc::new(RwLock::new(SdpParams {
			session_name: "unit".to_string(),
			video: None,
			audio: None,
		}));
		let mut state = StreamTranslatorState::default();
		let iframe = BcMediaIframe {
			video_type: tag,
			microseconds: 0,
			time: None,
			data,
		};
		handle_iframe(
			&iframe,
			&tx,
			None,
			&Arc::new(LastFrameBuffer::new()),
			&sdp_params,
			&mut state,
		);
		state.detected_codec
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
			let (args, mut rx) = translator();
			args.translator_state.lock().unwrap().detected_codec = codec;
			assert_eq!(apply(&args, &packet), None, "{case}");
			assert!(rx.try_recv().is_err(), "{case}");
			assert!(!args.last_frame.has_video(), "{case}");
		}
	}

	#[test]
	fn apply_bcmedia_packet_translates_iframe_then_pframe() {
		let (args, mut rx) = translator();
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
		assert_eq!(apply(&args, &iframe), Some(0));
		assert!(apply(&args, &pframe).is_some());

		let detected = args.translator_state.lock().unwrap().detected_codec;
		assert_eq!(detected, Some(VideoCodec::H265));
		assert!(args.last_frame.has_video());
		let sdp = args.sdp_params.read().unwrap().video.clone().unwrap();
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
		use crate::audio_presence::AudioPresence;
		use bairelay_neolink_core::bcmedia::model::BcMediaAac;
		use bairelay_rtsp::codec::AudioCodec;
		use bairelay_rtsp::provider::AudioPayload;

		let (tx, mut rx) = broadcast::channel::<Frame>(8);
		let last_frame = Arc::new(LastFrameBuffer::new());
		let sdp_params = Arc::new(RwLock::new(SdpParams {
			session_name: "unit".to_string(),
			video: None,
			audio: None,
		}));
		let presence = Arc::new(RwLock::new(AudioPresence::Unknown));
		let mut state = StreamTranslatorState::default();

		// ADTS: AAC-LC, 16 kHz, mono, frame_length 16 (7-byte header, 9-byte body).
		let mut data = vec![0xFF, 0xF9, 0x60, 0x40, 0x02, 0x00, 0xFC];
		data.extend_from_slice(&[0xAA; 9]);
		let aac = BcMedia::Aac(BcMediaAac { data });

		apply_bcmedia_packet(
			&aac,
			&tx,
			None,
			None,
			&last_frame,
			&sdp_params,
			&presence,
			&mut state,
			&live_gap_state(),
		);

		let sdp = sdp_params.read().unwrap();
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

		assert_eq!(*presence.read().unwrap(), AudioPresence::Present);
	}

	#[test]
	fn apply_bcmedia_packet_transcodes_adpcm_to_g711_and_updates_presence() {
		use crate::audio_presence::AudioPresence;
		use bairelay_neolink_core::bcmedia::model::BcMediaAdpcm;
		use bairelay_rtsp::codec::AudioCodec;
		use bairelay_rtsp::provider::AudioPayload;

		let (tx, mut rx) = broadcast::channel::<Frame>(8);
		let last_frame = Arc::new(LastFrameBuffer::new());
		let sdp_params = Arc::new(RwLock::new(SdpParams {
			session_name: "unit".to_string(),
			video: None,
			audio: None,
		}));
		let presence = Arc::new(RwLock::new(AudioPresence::Unknown));
		let mut state = StreamTranslatorState::default();

		let data = vec![0u8; 4 + 16];
		let pkt = BcMedia::Adpcm(BcMediaAdpcm { data });

		apply_bcmedia_packet(
			&pkt,
			&tx,
			None,
			None,
			&last_frame,
			&sdp_params,
			&presence,
			&mut state,
			&live_gap_state(),
		);

		let sdp = sdp_params.read().unwrap();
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

		assert_eq!(*presence.read().unwrap(), AudioPresence::Present);
	}

	#[test]
	fn unusable_audio_is_dropped_without_a_trace() {
		use crate::audio_presence::AudioPresence;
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
			let (args, mut rx) = translator();
			assert_eq!(apply(&args, &packet), None, "{case}");
			assert!(rx.try_recv().is_err(), "{case}");
			let state = args.translator_state.lock().unwrap();
			assert_eq!(state.audio_pts_next, 0, "{case}");
			let presence = *args.audio_presence.read().unwrap();
			assert_eq!(presence, AudioPresence::Unknown, "{case}");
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
		let (tx, mut rx) = broadcast::channel::<Frame>(4);
		let last_frame = Arc::new(LastFrameBuffer::new());
		let sdp_params = Arc::new(RwLock::new(SdpParams {
			session_name: "unit".to_string(),
			video: None,
			audio: None,
		}));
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
		let mut s = StreamTranslatorState::default();
		let pts =
			handle_iframe(&iframe, &tx, None, &last_frame, &sdp_params, &mut s).expect("Some");
		assert_eq!(s.detected_codec, Some(VideoCodec::H265));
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
		let (tx, mut rx) = broadcast::channel::<Frame>(4);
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
		let mut s = StreamTranslatorState {
			detected_codec: Some(VideoCodec::H265),
			..Default::default()
		};
		let pts = handle_pframe(&pframe, &tx, None, &mut s).expect("Some");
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
		let (args, _rx) = translator();
		let live_at = Arc::clone(&args.last_live_frame_at);
		let before = *live_at.lock().unwrap();
		tokio::time::advance(Duration::from_secs(1)).await;
		let end = Err(bairelay_neolink_core::Error::StreamFinished);
		let mut source = ScriptedSource {
			queue: [Ok(Ok(adpcm_packet())), end].into(),
		};
		drive_translator_loop(args, &mut source).await;
		assert_eq!(*live_at.lock().unwrap(), before);
	}

	struct ScriptedSource {
		queue: std::collections::VecDeque<
			Result<
				std::result::Result<BcMedia, bairelay_neolink_core::Error>,
				bairelay_neolink_core::Error,
			>,
		>,
	}

	#[async_trait::async_trait]
	impl PacketSource for ScriptedSource {
		async fn get_data(
			&mut self,
		) -> Result<
			std::result::Result<BcMedia, bairelay_neolink_core::Error>,
			bairelay_neolink_core::Error,
		> {
			match self.queue.pop_front() {
				Some(r) => r,
				// Only `cancel` ends the loop now.
				None => std::future::pending().await,
			}
		}
	}

	fn translator_args(
		tx: broadcast::Sender<Frame>,
		last_frame: Arc<LastFrameBuffer>,
		gap_threshold: Duration,
		cancel: CancellationToken,
	) -> TranslatorLoopArgs {
		TranslatorLoopArgs {
			camera_name: "cam1".to_string(),
			rtsp_kind: RtspStreamKind::Main,
			core_kind: CoreStreamKind::Main,
			tx,
			audio_pace_tx: None,
			video_pace_tx: None,
			last_frame,
			sdp_params: Arc::new(RwLock::new(SdpParams {
				session_name: "unit".to_string(),
				video: None,
				audio: None,
			})),
			cancel,
			bcmedia_dump: None,
			audio_presence: Arc::new(RwLock::new(crate::audio_presence::AudioPresence::Unknown)),
			translator_state: Arc::new(Mutex::new(StreamTranslatorState::default())),
			gap_threshold,
			gap_state: Arc::new(Mutex::new(GapState::Live)),
			last_live_frame_at: Arc::new(Mutex::new(tokio::time::Instant::now())),
			last_emitted_pts_90khz: Arc::new(Mutex::new(None)),
			last_emit_wallclock_at: Arc::new(Mutex::new(None)),
			idle_grace: Duration::MAX,
			stall: None,
		}
	}

	/// A translator without pacers, and a receiver of its frames.
	fn translator() -> (TranslatorLoopArgs, broadcast::Receiver<Frame>) {
		let (tx, rx) = broadcast::channel::<Frame>(16);
		let last_frame = Arc::new(LastFrameBuffer::new());
		let args = translator_args(tx, last_frame, Duration::MAX, CancellationToken::new());
		(args, rx)
	}

	fn apply(args: &TranslatorLoopArgs, packet: &BcMedia) -> Option<u32> {
		apply_bcmedia_packet(
			packet,
			&args.tx,
			None,
			None,
			&args.last_frame,
			&args.sdp_params,
			&args.audio_presence,
			&mut args.translator_state.lock().unwrap(),
			&args.gap_state,
		)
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
		let budget = Arc::new(StallBudget::default());
		let spawn_loop = |budget: &Arc<StallBudget>| {
			let (tx, _rx) = broadcast::channel::<Frame>(4);
			let mut args = translator_args(
				tx,
				Arc::new(LastFrameBuffer::new()),
				Duration::MAX,
				CancellationToken::new(),
			);
			args.stall = Some(StallGuard {
				timeout: MEDIA_STALL_TIMEOUT,
				budget: Arc::clone(budget),
			});
			tokio::spawn(async move {
				let mut source = ScriptedSource {
					queue: std::collections::VecDeque::new(),
				};
				drive_translator_loop(args, &mut source).await;
			})
		};

		let first = spawn_loop(&budget);
		tokio::time::sleep(MEDIA_STALL_TIMEOUT - Duration::from_secs(1)).await;
		assert!(!first.is_finished(), "no restart before the timeout");
		tokio::time::sleep(Duration::from_secs(2)).await;
		assert!(first.is_finished(), "stall ends the reader");

		// Spend the rest of the cap, then stall a fourth source.
		assert!(budget.try_take(tokio::time::Instant::now()));
		assert!(budget.try_take(tokio::time::Instant::now()));
		let capped = spawn_loop(&budget);
		tokio::time::sleep(MEDIA_STALL_TIMEOUT + Duration::from_secs(5)).await;
		assert!(!capped.is_finished(), "past the cap the reader is held");
		// The first restart, ~30 s in, leaves the window at ~90 s.
		tokio::time::sleep(StallBudget::WINDOW).await;
		assert!(capped.is_finished(), "ends once the cap frees up");
	}

	#[tokio::test(start_paused = true)]
	async fn a_stream_ends_when_nobody_has_watched_for_the_grace() {
		let (mut args, viewer) = translator();
		args.idle_grace = Duration::from_secs(10);
		let tx = args.tx.clone();
		let reader = tokio::spawn(async move {
			let queue = std::collections::VecDeque::new();
			drive_translator_loop(args, &mut ScriptedSource { queue }).await;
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
		let (tx, _rx) = broadcast::channel::<Frame>(4);
		let cancel = CancellationToken::new();
		let args = translator_args(
			tx,
			Arc::new(LastFrameBuffer::new()),
			Duration::from_secs(5),
			cancel.clone(),
		);
		let mut source = ScriptedSource {
			queue: std::collections::VecDeque::new(),
		};
		cancel.cancel();
		tokio::time::timeout(
			Duration::from_millis(500),
			drive_translator_loop(args, &mut source),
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
		queue.push_back(Err(bairelay_neolink_core::Error::StreamFinished));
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
		let (args, mut rx) = translator();
		let gap_state = Arc::clone(&args.gap_state);
		let last_emitted_pts = Arc::clone(&args.last_emitted_pts_90khz);
		*gap_state.lock().unwrap() = GapState::Bridging;
		let lost = Ok(Err(bairelay_neolink_core::Error::Other("link lost")));
		let mut source = ScriptedSource {
			queue: [Ok(Ok(h264_iframe(1_000_000))), lost].into(),
		};
		tokio::time::timeout(
			Duration::from_millis(500),
			drive_translator_loop(args, &mut source),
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
		assert_eq!(*gap_state.lock().unwrap(), GapState::Live);
		assert_eq!(*last_emitted_pts.lock().unwrap(), Some(90_000));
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
		let (mut args, _rx) = translator();
		let (queue, mut waiting) = VideoPaceQueue::new(1);
		args.video_pace_tx = Some(queue);
		let (camera, packets) = mpsc::unbounded_channel();
		tokio::spawn(async move {
			drive_translator_loop(args, &mut PacketChannel(packets)).await;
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
		let (audio_full, _audio_rx) = mpsc::channel(1);
		let (video_full, _video_rx) = VideoPaceQueue::new(1);
		let (tx, _) = broadcast::channel(1);
		dispatch_paced_audio(Some(&audio_full), &tx, audio_frame(0));
		dispatch_paced_video(Some(&video_full), &tx, video_frame(0));
		let (audio_closed, _) = mpsc::channel(1);
		let (video_closed, _) = VideoPaceQueue::new(1);
		let (audio_none, video_none) = spawn_pacers(&tx, &CancellationToken::new(), Duration::ZERO);
		for (queue, audio, video, sent) in [
			("full", Some(&audio_full), Some(&video_full), false),
			("closed", Some(&audio_closed), Some(&video_closed), false),
			("none", audio_none.as_ref(), video_none.as_ref(), true),
		] {
			let (tx, mut rx) = broadcast::channel(1);
			dispatch_paced_audio(audio, &tx, audio_frame(0));
			assert_eq!(rx.try_recv().is_ok(), sent, "audio, queue {queue}");
			dispatch_paced_video(video, &tx, video_frame(0));
			assert_eq!(rx.try_recv().is_ok(), sent, "video, queue {queue}");
		}
	}

	#[tokio::test]
	async fn dispatch_paced_video_drops_when_slots_or_bytes_run_out() {
		let (broadcast_tx, _) = broadcast::channel::<Frame>(1);
		for (slots, bytes_per_frame) in [(2, 0), (300, VIDEO_PACER_BYTES / 2)] {
			let (queue, mut rx) = VideoPaceQueue::new(slots);
			let frame = Frame::Video {
				codec: VideoCodec::H264,
				nals: vec![Bytes::from(vec![0; bytes_per_frame])],
				pts_90khz: 0,
				keyframe: false,
			};
			for _ in 0..3 {
				dispatch_paced_video(Some(&queue), &broadcast_tx, frame.clone());
			}
			assert_eq!(rx.len(), 2, "the third frame of {bytes_per_frame} bytes");
			drop(rx.recv().await);
			dispatch_paced_video(Some(&queue), &broadcast_tx, frame);
			assert_eq!(rx.len(), 2, "a frame that left the queue frees its share");
		}
	}
}
