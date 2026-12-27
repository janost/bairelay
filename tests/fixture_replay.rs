#![allow(clippy::disallowed_methods)]
//! Runs the RTSP server on `.bcmedia` streams, recorded with `--dump-bcmedia` or synthetic. They pass
//! production's `apply_bcmedia_packet`, so the SDP fills with the first IDR, as on a real camera.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use bairelay::audio_presence::AudioPresence;
use bairelay::stream_source::{GapState, StreamTranslatorState, apply_bcmedia_packet};
use bairelay_rtsp::buffer::LastFrameBuffer;
use bairelay_rtsp::codec::VideoCodec;
use bairelay_rtsp::codec::nal::{H264NalType, H265NalType};
use bairelay_rtsp::provider::{
	Frame, SessionGuard, StreamError, StreamProvider, SubscriptionHandle,
};
use bairelay_rtsp::rtsp::auth::UserCred;
use bairelay_rtsp::sdp::SdpParams;
use bairelay_rtsp::server::{RtspServer, ServerConfig};
use bairelay_rtsp::url::StreamKind as RtspStreamKind;

use bairelay_neolink_core::Error as NeolinkError;
use bairelay_neolink_core::bcmedia::model::{BcMedia, BcMediaIframe, BcMediaPframe, VideoType};

/// The same as `BROADCAST_CAPACITY` in `src/stream_source.rs`.
const REPLAY_BROADCAST_CAPACITY: usize = 64;

/// Part of a read window. The server sends no RTCP.
const SR_INTERVAL: Duration = Duration::from_secs(5);

const MAX_FIXTURE_BYTES: u64 = 256 * 1024 * 1024; // 256 MiB

pub struct FakeStreamProvider {
	fixtures: HashMap<(String, RtspStreamKind), PathBuf>,
	speed_factor: f64,
}

impl FakeStreamProvider {
	pub fn from_dir(dir: &Path) -> io::Result<Self> {
		let mut fixtures = HashMap::new();
		if dir.exists() {
			for entry in fs::read_dir(dir)? {
				let entry = entry?;
				let path = entry.path();
				if path.extension().and_then(|e| e.to_str()) != Some("bcmedia") {
					continue;
				}
				let filename = path
					.file_name()
					.and_then(|s| s.to_str())
					.unwrap_or("<non-utf8>")
					.to_string();
				let stem = match path.file_stem().and_then(|s| s.to_str()) {
					Some(s) => s,
					None => {
						tracing::warn!(
							file = %filename,
							reason = "non-utf8 file stem",
							"skipping malformed .bcmedia fixture"
						);
						continue;
					}
				};
				// Split at the last dash: a camera name may contain dashes.
				let (cam, kind_str) = match stem.rsplit_once('-') {
					Some(pair) => pair,
					None => {
						tracing::warn!(
							file = %filename,
							reason = "filename lacks '-' separator",
							"skipping malformed .bcmedia fixture"
						);
						continue;
					}
				};
				if cam.is_empty() {
					tracing::warn!(
						file = %filename,
						reason = "empty camera name",
						"skipping malformed .bcmedia fixture"
					);
					continue;
				}
				let kind = match kind_str.to_ascii_lowercase().as_str() {
					"main" => RtspStreamKind::Main,
					"sub" => RtspStreamKind::Sub,
					"extern" => RtspStreamKind::Extern,
					other => {
						tracing::warn!(
							file = %filename,
							reason = format!("unknown stream kind: '{other}'"),
							"skipping malformed .bcmedia fixture"
						);
						continue;
					}
				};
				fixtures.insert((cam.to_string(), kind), path);
			}
		}
		Ok(Self {
			fixtures,
			speed_factor: 1.0,
		})
	}

	pub fn fixture_count(&self) -> usize {
		self.fixtures.len()
	}

	pub fn with_speed_factor(mut self, factor: f64) -> Self {
		assert!(
			factor > 0.0,
			"speed_factor must be strictly positive, got {factor}"
		);
		self.speed_factor = factor;
		self
	}

	pub fn register(&mut self, camera: &str, kind: RtspStreamKind, path: PathBuf) {
		self.fixtures.insert((camera.to_string(), kind), path);
	}
}

#[async_trait]
impl StreamProvider for FakeStreamProvider {
	async fn subscribe(
		&self,
		camera: &str,
		kind: RtspStreamKind,
		_authenticated_user: Option<&str>,
	) -> Result<SubscriptionHandle, StreamError> {
		let path = self
			.fixtures
			.get(&(camera.to_string(), kind))
			.cloned()
			.ok_or(StreamError::UnknownCamera)?;

		let bytes = read_bounded(&path, MAX_FIXTURE_BYTES)
			.map_err(|e| StreamError::Unavailable(format!("fixture read: {e}")))?;

		let last_frame = Arc::new(LastFrameBuffer::new());
		let sdp_params = Arc::new(RwLock::new(SdpParams {
			server_ip: "0.0.0.0".to_string(),
			session_id: session_id(),
			session_name: format!("{camera}/{kind}"),
			video: None,
			audio: None,
		}));
		let audio_presence = Arc::new(RwLock::new(AudioPresence::Unknown));

		prescan_into_sdp(&bytes, &sdp_params, &last_frame, &audio_presence)?;

		{
			let mut p = audio_presence
				.write()
				.expect("audio_presence lock poisoned");
			if matches!(*p, AudioPresence::Unknown) {
				*p = AudioPresence::Absent;
			}
		}

		let (tx, rx) = broadcast::channel::<Frame>(REPLAY_BROADCAST_CAPACITY);
		let speed_factor = self.speed_factor;
		let replay_sdp = Arc::clone(&sdp_params);
		let replay_last_frame = Arc::clone(&last_frame);

		tokio::spawn(replay_task(
			bytes,
			tx,
			replay_sdp,
			replay_last_frame,
			speed_factor,
		));

		let sdp_snapshot = sdp_params.read().expect("sdp lock poisoned").clone();
		Ok(SubscriptionHandle {
			frames: rx,
			sdp_params: sdp_snapshot,
			last_frame,
			guard: no_op_guard(),
		})
	}
}

fn read_bounded(path: &Path, limit_bytes: u64) -> io::Result<Vec<u8>> {
	let meta = fs::metadata(path)?;
	if meta.len() > limit_bytes {
		return Err(io::Error::new(
			io::ErrorKind::InvalidData,
			format!(
				"fixture {} exceeds {} byte cap",
				path.display(),
				limit_bytes
			),
		));
	}
	fs::read(path)
}

/// Reads until the SDP has both tracks or the fixture ends, so a late audio track is found too.
fn prescan_into_sdp(
	bytes: &[u8],
	sdp_params: &Arc<RwLock<SdpParams>>,
	last_frame: &Arc<LastFrameBuffer>,
	audio_presence: &Arc<RwLock<AudioPresence>>,
) -> Result<(), StreamError> {
	let (scan_tx, _scan_rx) = broadcast::channel::<Frame>(4);
	let mut state = StreamTranslatorState::default();
	// `Live`, because audio is dropped while bridging.
	let gap_state = std::sync::Mutex::new(GapState::Live);
	// A viewer waits for a keyframe that is not older than `last_frame`, so that keeps the first one.
	let later_frames = Arc::new(LastFrameBuffer::new());

	let mut buf = BytesMut::from(bytes);
	loop {
		match BcMedia::deserialize(&mut buf) {
			Ok(packet) => {
				apply_bcmedia_packet(
					&packet,
					&scan_tx,
					None,
					None,
					match last_frame.video_snapshot() {
						None => last_frame,
						Some(_) => &later_frames,
					},
					sdp_params,
					audio_presence,
					&mut state,
					&gap_state,
				);
				let (video_ready, audio_ready) = {
					let snapshot = sdp_params.read().expect("sdp lock poisoned");
					(snapshot.video.is_some(), snapshot.audio.is_some())
				};
				if video_ready && audio_ready {
					return Ok(());
				}
			}
			Err(NeolinkError::NomIncomplete(_)) => {
				break;
			}
			Err(e) => {
				return Err(StreamError::Unavailable(format!(
					"fixture parse error: {e}"
				)));
			}
		}
		if buf.is_empty() {
			break;
		}
	}

	if sdp_params
		.read()
		.expect("sdp lock poisoned")
		.video
		.is_none()
	{
		return Err(StreamError::Unavailable(
			"fixture ended before SPS/PPS landed".to_string(),
		));
	}
	Ok(())
}

async fn replay_task(
	bytes: Vec<u8>,
	tx: broadcast::Sender<Frame>,
	sdp_params: Arc<RwLock<SdpParams>>,
	last_frame: Arc<LastFrameBuffer>,
	speed_factor: f64,
) {
	let start = tokio::time::Instant::now();
	let mut first_pts_us: Option<u32> = None;
	// Nobody reads it: `apply_bcmedia_packet` needs one.
	let presence = Arc::new(RwLock::new(AudioPresence::Unknown));
	let mut state = StreamTranslatorState::default();
	let gap_state = std::sync::Mutex::new(GapState::Live);
	let mut buf = BytesMut::from(bytes.as_slice());

	loop {
		let packet = match BcMedia::deserialize(&mut buf) {
			Ok(p) => p,
			Err(NeolinkError::NomIncomplete(_)) => {
				return;
			}
			Err(_) => {
				return;
			}
		};

		// Other packets go out right after the last video packet.
		if let Some(pts_us) = video_pts_us(&packet) {
			match first_pts_us {
				None => {
					first_pts_us = Some(pts_us);
				}
				Some(anchor) if pts_us < anchor => {
					// u32 microseconds wrap after 71.6 minutes, and a camera's clock can jump back.
					tracing::debug!("re-anchoring replay clock on pts wrap or backward jump");
					first_pts_us = Some(pts_us);
				}
				Some(_) => {}
			}
			let elapsed_src_us = (pts_us as u64).saturating_sub(first_pts_us.unwrap_or(0) as u64);
			let wall_us = ((elapsed_src_us as f64) / speed_factor) as u64;
			let deadline = start + Duration::from_micros(wall_us);
			tokio::time::sleep_until(deadline).await;
		}

		apply_bcmedia_packet(
			&packet,
			&tx,
			None,
			None,
			&last_frame,
			&sdp_params,
			&presence,
			&mut state,
			&gap_state,
		);

		if tx.receiver_count() == 0 && first_pts_us.is_some() {
			return;
		}
	}
}

fn video_pts_us(packet: &BcMedia) -> Option<u32> {
	match packet {
		BcMedia::Iframe(BcMediaIframe { microseconds, .. })
		| BcMedia::Pframe(BcMediaPframe { microseconds, .. }) => Some(*microseconds),
		_ => None,
	}
}

fn no_op_guard() -> SessionGuard {
	struct NoOpGuard;
	Box::new(NoOpGuard)
}

fn session_id() -> String {
	static COUNTER: AtomicU64 = AtomicU64::new(1);
	COUNTER.fetch_add(1, Ordering::Relaxed).to_string()
}

struct TempDir {
	path: PathBuf,
}

impl TempDir {
	fn path(&self) -> &Path {
		&self.path
	}
}

impl Drop for TempDir {
	fn drop(&mut self) {
		let _ = fs::remove_dir_all(&self.path);
	}
}

fn tempdir() -> TempDir {
	static COUNTER: AtomicU64 = AtomicU64::new(0);
	let n = COUNTER.fetch_add(1, Ordering::Relaxed);
	let pid = std::process::id();
	let root = std::env::temp_dir().join(format!("bairelay-fixture-replay-{pid}-{n}"));
	fs::create_dir_all(&root).expect("create tempdir");
	TempDir { path: root }
}

fn synthetic_h265_iframe_bytes() -> Vec<u8> {
	let mut out = Vec::new();
	// VPS
	out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
	out.extend_from_slice(&[0x40, 0x01, 0x0c, 0x01, 0xff]);
	// SPS
	out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
	out.extend_from_slice(&[0x42, 0x01, 0x01, 0x60, 0x00]);
	// PPS
	out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
	out.extend_from_slice(&[0x44, 0x01, 0xc1, 0x72]);
	// IDR_W_RADL
	out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
	out.extend_from_slice(&[0x26, 0x01, 0xaf, 0x08, 0x46]);
	out
}

fn synthetic_h265_pframe_bytes() -> Vec<u8> {
	let mut out = Vec::new();
	// TRAIL_R
	out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
	out.extend_from_slice(&[0x02, 0x01, 0xd0, 0x21, 0x3c]);
	out
}

fn write_fixture(packets: &[BcMedia]) -> (TempDir, PathBuf) {
	let td = tempdir();
	let path = td.path().join("synthetic.bcmedia");
	let mut buf: Vec<u8> = Vec::new();
	for p in packets {
		buf = p.serialize(buf).expect("serialize synthetic BcMedia");
	}
	fs::write(&path, &buf).expect("write fixture");
	(td, path)
}

#[test]
fn from_dir_skips_malformed_filenames_with_warning() {
	let td = tempdir();
	fs::write(td.path().join("-main.bcmedia"), b"").expect("write empty-cam file");
	fs::write(td.path().join("cam.bcmedia"), b"").expect("write no-dash file");
	fs::write(td.path().join("cam-bogus.bcmedia"), b"").expect("write bogus-kind file");

	let provider = FakeStreamProvider::from_dir(td.path()).expect("scan tempdir succeeds");
	assert_eq!(
		provider.fixture_count(),
		0,
		"all three malformed fixtures must be skipped"
	);
}

#[tokio::test]
async fn fake_provider_rejects_unknown_camera() {
	let td = tempdir();
	let provider = FakeStreamProvider::from_dir(td.path()).expect("scan empty dir succeeds");
	let res = provider
		.subscribe("missing", RtspStreamKind::Main, None)
		.await;
	assert!(
		matches!(res, Err(StreamError::UnknownCamera)),
		"unknown camera must return UnknownCamera"
	);
}

#[tokio::test]
async fn fake_provider_emits_video_frames_from_synthetic_bcmedia() {
	let iframe = BcMedia::Iframe(BcMediaIframe {
		video_type: VideoType::H265,
		microseconds: 0,
		time: Some(1_700_000_000),
		data: synthetic_h265_iframe_bytes(),
	});
	let pframe = BcMedia::Pframe(BcMediaPframe {
		video_type: VideoType::H265,
		microseconds: 33_333,
		data: synthetic_h265_pframe_bytes(),
	});
	let (_td, path) = write_fixture(&[iframe, pframe]);

	let mut provider = FakeStreamProvider::from_dir(Path::new("/nonexistent")).expect("build");
	provider.register("cam1", RtspStreamKind::Main, path);
	let provider = provider.with_speed_factor(1000.0);

	let mut sub = provider
		.subscribe("cam1", RtspStreamKind::Main, None)
		.await
		.expect("subscribe ok");

	let video = sub
		.sdp_params
		.video
		.as_ref()
		.expect("SdpParams.video must be populated before first recv()");
	assert_eq!(video.codec, VideoCodec::H265);
	assert!(video.vps.is_some(), "VPS must be present for H.265");

	let f1 = tokio::time::timeout(Duration::from_secs(2), sub.frames.recv())
		.await
		.expect("first frame timeout")
		.expect("first frame recv");
	match f1 {
		Frame::Video {
			codec, keyframe, ..
		} => {
			assert_eq!(codec, VideoCodec::H265);
			assert!(keyframe, "first frame must be a keyframe");
		}
		_ => panic!("expected Frame::Video"),
	}

	let f2 = tokio::time::timeout(Duration::from_secs(2), sub.frames.recv())
		.await
		.expect("second frame timeout")
		.expect("second frame recv");
	match f2 {
		Frame::Video {
			codec, keyframe, ..
		} => {
			assert_eq!(codec, VideoCodec::H265);
			assert!(!keyframe, "second frame must be a non-keyframe");
		}
		_ => panic!("expected Frame::Video"),
	}
}

#[tokio::test]
async fn fake_provider_pacing_matches_speed_factor() {
	let pkts: Vec<BcMedia> = [0u32, 100_000, 200_000]
		.iter()
		.map(|pts| {
			BcMedia::Iframe(BcMediaIframe {
				video_type: VideoType::H265,
				microseconds: *pts,
				time: Some(1_700_000_000),
				data: synthetic_h265_iframe_bytes(),
			})
		})
		.collect();
	let (_td, path) = write_fixture(&pkts);

	let mut provider = FakeStreamProvider::from_dir(Path::new("/nonexistent")).expect("build");
	provider.register("cam1", RtspStreamKind::Main, path);
	let provider = provider.with_speed_factor(10.0);

	let mut sub = provider
		.subscribe("cam1", RtspStreamKind::Main, None)
		.await
		.expect("subscribe ok");

	let _f1 = tokio::time::timeout(Duration::from_secs(2), sub.frames.recv())
		.await
		.expect("f1 timeout")
		.expect("f1 recv");

	let mark = std::time::Instant::now();
	let _f2 = tokio::time::timeout(Duration::from_secs(2), sub.frames.recv())
		.await
		.expect("f2 timeout")
		.expect("f2 recv");
	let elapsed = mark.elapsed();

	assert!(
		elapsed >= Duration::from_millis(2),
		"second frame arrived too fast ({elapsed:?}); pacing not applied"
	);
	assert!(
		elapsed < Duration::from_millis(60),
		"second frame arrived too slow ({elapsed:?}); expected ~10 ms"
	);
}

/// Checks nothing without captures in `tests/fixtures/`, which git ignores.
#[tokio::test]
async fn fake_provider_replays_real_fixtures_if_present() {
	let fixtures_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
		.join("tests")
		.join("fixtures");

	let mut paths: Vec<PathBuf> = fs::read_dir(&fixtures_dir)
		.ok()
		.map(|rd| {
			rd.filter_map(|e| e.ok())
				.map(|e| e.path())
				.filter(|p| p.extension().and_then(|s| s.to_str()) == Some("bcmedia"))
				.collect()
		})
		.unwrap_or_default();
	paths.sort();

	if paths.is_empty() {
		eprintln!(
			"no fixture files in {} — capture one via \
			 `bairelay mqtt-rtsp --dump-bcmedia {} -c config.toml` against a live camera; \
			 test passing as a no-op",
			fixtures_dir.display(),
			fixtures_dir.display()
		);
		return;
	}

	for path in &paths {
		let stem = path
			.file_stem()
			.and_then(|s| s.to_str())
			.expect("utf-8 stem");
		let (cam, kind_str) = stem.rsplit_once('-').expect("stem format cam-kind");
		let kind = match kind_str.to_ascii_lowercase().as_str() {
			"main" => RtspStreamKind::Main,
			"sub" => RtspStreamKind::Sub,
			"extern" => RtspStreamKind::Extern,
			other => panic!("unexpected stream kind in fixture filename: {other}"),
		};

		let mut provider = FakeStreamProvider::from_dir(Path::new("/nonexistent")).expect("build");
		provider.register(cam, kind, path.clone());
		let provider = provider.with_speed_factor(1000.0);

		let mut sub = provider
			.subscribe(cam, kind, None)
			.await
			.unwrap_or_else(|e| panic!("subscribe against {}: {e:?}", path.display()));

		let video = sub.sdp_params.video.as_ref().unwrap_or_else(|| {
			panic!(
				"SdpParams.video must be populated before recv() for {}",
				path.display()
			)
		});
		let codec = video.codec;
		match codec {
			VideoCodec::H264 => {
				assert!(
					!video.sps.is_empty(),
					"H.264 fixture {} must carry SPS in SdpParams",
					path.display()
				);
				assert!(
					!video.pps.is_empty(),
					"H.264 fixture {} must carry PPS in SdpParams",
					path.display()
				);
			}
			VideoCodec::H265 => {
				assert!(
					video.vps.is_some(),
					"H.265 fixture {} must carry VPS in SdpParams",
					path.display()
				);
				assert!(
					!video.sps.is_empty(),
					"H.265 fixture {} must carry SPS in SdpParams",
					path.display()
				);
				assert!(
					!video.pps.is_empty(),
					"H.265 fixture {} must carry PPS in SdpParams",
					path.display()
				);
			}
		}

		let mut first_frame_checked = false;
		let mut received = 0usize;
		while received < 50 {
			match tokio::time::timeout(Duration::from_secs(5), sub.frames.recv()).await {
				Ok(Ok(Frame::Video {
					codec: frame_codec,
					nals,
					keyframe,
					..
				})) => {
					assert_eq!(
						frame_codec,
						codec,
						"frame codec drifted mid-stream for {}: SDP says {codec:?} but frame says {frame_codec:?}",
						path.display()
					);
					if !first_frame_checked {
						assert!(
							keyframe,
							"first delivered frame from {} must be a keyframe",
							path.display()
						);
						// The translator strips the parameter sets. The SDP carries them.
						match codec {
							VideoCodec::H264 => {
								let has_idr = nals.iter().any(|n| {
									!n.is_empty()
										&& H264NalType::from_header_byte(n[0])
											== H264NalType::IDR_SLICE
								});
								assert!(
									has_idr,
									"first H.264 access unit from {} must include an IDR slice (type 5)",
									path.display()
								);
							}
							VideoCodec::H265 => {
								let has_idr = nals.iter().any(|n| {
									if n.is_empty() {
										return false;
									}
									matches!(
										H265NalType::from_header_byte(n[0]),
										H265NalType::IDR_W_RADL
											| H265NalType::IDR_N_LP
											| H265NalType::CRA
											| H265NalType::BLA_W_LP
									)
								});
								assert!(
									has_idr,
									"first H.265 access unit from {} must include an IDR / CRA / BLA slice",
									path.display()
								);
							}
						}
						first_frame_checked = true;
					}
					received += 1;
				}
				Ok(Ok(Frame::Audio { .. })) => {}
				Ok(Err(broadcast::error::RecvError::Lagged(n))) => {
					// At 1000x the replay overruns the channel. That does not matter here.
					eprintln!(
						"fixture replay lagged by {n} packets (broadcast capacity too small?)"
					);
					continue;
				}
				Ok(Err(broadcast::error::RecvError::Closed)) => {
					break;
				}
				Err(_) => panic!(
					"frame recv timed out at frame {received} for {}",
					path.display()
				),
			}
		}

		assert!(received > 0, "fixture {} yielded no frames", path.display());

		let codec_name = match codec {
			VideoCodec::H264 => "H264",
			VideoCodec::H265 => "H265",
		};
		println!(
			"{}: codec={codec_name} frames={received} keyframe_ok=true params_ok=true",
			path.file_name()
				.and_then(|s| s.to_str())
				.unwrap_or("<non-utf8>")
		);
	}
}

/// Retries on a new port: another process can take this one before the server binds it.
async fn spawn_server_with_provider(
	provider: Arc<dyn StreamProvider>,
	users: Vec<UserCred>,
) -> (SocketAddr, CancellationToken) {
	const MAX_ATTEMPTS: u32 = 5;
	const READY_POLLS: u32 = 10;
	const READY_POLL_INTERVAL: Duration = Duration::from_millis(50);

	for attempt in 0..MAX_ATTEMPTS {
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		drop(listener);

		let config = ServerConfig {
			bind: addr,
			realm: "bairelay-test".to_string(),
			users: users.clone(),
			tls: None,
			max_connections: None,
		};
		let cancel = CancellationToken::new();
		let cancel_for_server = cancel.clone();
		let provider_for_server = Arc::clone(&provider);
		let server_task = tokio::spawn(async move {
			let _ = RtspServer::serve(config, provider_for_server, cancel_for_server).await;
		});

		let mut ready = false;
		for _ in 0..READY_POLLS {
			tokio::time::sleep(READY_POLL_INTERVAL).await;
			if TcpStream::connect(addr).await.is_ok() {
				ready = true;
				break;
			}
		}
		if ready {
			return (addr, cancel);
		}

		cancel.cancel();
		let _ = server_task.await;
		eprintln!("spawn_server_with_provider: attempt {attempt} could not reach {addr}, retrying");
	}
	panic!("spawn_server_with_provider failed after {MAX_ATTEMPTS} attempts");
}

#[derive(Debug)]
struct RtspResponse {
	status: u16,
	headers: HashMap<String, String>,
	body: Vec<u8>,
}

fn parse_session_id(resp: &RtspResponse, ctx: &str) -> String {
	resp.headers
		.get("session")
		.unwrap_or_else(|| panic!("{ctx}: response missing Session header"))
		.split(';')
		.next()
		.unwrap()
		.trim()
		.to_string()
}

async fn write_all(stream: &mut TcpStream, bytes: &[u8]) {
	stream.write_all(bytes).await.unwrap();
	stream.flush().await.unwrap();
}

#[derive(Debug, Clone)]
struct Interleaved {
	channel: u8,
	payload: Vec<u8>,
}

/// Splits the bytes of an RTSP connection into text responses and interleaved frames.
struct WireReader {
	buf: Vec<u8>,
	scratch: [u8; 4096],
}

impl WireReader {
	fn new() -> Self {
		Self {
			buf: Vec::new(),
			scratch: [0u8; 4096],
		}
	}

	async fn fill(&mut self, stream: &mut TcpStream, timeout: Duration) -> bool {
		match tokio::time::timeout(timeout, stream.read(&mut self.scratch)).await {
			Ok(Ok(0)) => false,
			Ok(Ok(n)) => {
				self.buf.extend_from_slice(&self.scratch[..n]);
				true
			}
			Ok(Err(_)) => false,
			Err(_) => false,
		}
	}

	/// Also returns the interleaved frames that came before the response.
	async fn read_rtsp_response(
		&mut self,
		stream: &mut TcpStream,
	) -> (RtspResponse, Vec<Interleaved>) {
		let mut frames = Vec::new();
		loop {
			while !self.buf.is_empty() && self.buf[0] == 0x24 {
				if self.buf.len() < 4 {
					if !self.fill(stream, Duration::from_secs(5)).await {
						panic!("EOF before complete interleaved header");
					}
					continue;
				}
				let len = u16::from_be_bytes([self.buf[2], self.buf[3]]) as usize;
				let need = 4 + len;
				while self.buf.len() < need {
					if !self.fill(stream, Duration::from_secs(5)).await {
						panic!("EOF before complete interleaved frame");
					}
				}
				let channel = self.buf[1];
				let payload = self.buf[4..need].to_vec();
				self.buf.drain(..need);
				frames.push(Interleaved { channel, payload });
			}

			if let Some(pos) = self.buf.windows(4).position(|w| w == b"\r\n\r\n") {
				let header_end = pos + 4;
				let head =
					std::str::from_utf8(&self.buf[..pos]).expect("RTSP head should be UTF-8");
				let mut lines = head.split("\r\n");
				let status_line = lines.next().unwrap();
				let status: u16 = status_line
					.split_whitespace()
					.nth(1)
					.expect("status code in status line")
					.parse()
					.expect("status code is numeric");
				let mut headers: HashMap<String, String> = HashMap::new();
				let mut content_length = 0usize;
				for line in lines {
					if line.is_empty() {
						continue;
					}
					if let Some((k, v)) = line.split_once(':') {
						let key = k.trim().to_ascii_lowercase();
						let value = v.trim().to_string();
						if key == "content-length" {
							content_length = value.parse().unwrap_or(0);
						}
						headers.entry(key).or_insert(value);
					}
				}
				let mut body = self.buf[header_end..].to_vec();
				while body.len() < content_length {
					if !self.fill(stream, Duration::from_secs(5)).await {
						break;
					}
					body = self.buf[header_end..].to_vec();
				}
				body.truncate(content_length);
				self.buf.drain(..header_end + content_length);
				return (
					RtspResponse {
						status,
						headers,
						body,
					},
					frames,
				);
			}

			if !self.fill(stream, Duration::from_secs(5)).await {
				panic!("EOF or timeout before complete RTSP response");
			}
		}
	}

	/// Stops when every listed channel has its count, or at `deadline`. Keeps frames of other channels.
	async fn collect_interleaved_until(
		&mut self,
		stream: &mut TcpStream,
		min_per_channel: &[(u8, usize)],
		deadline: tokio::time::Instant,
	) -> Vec<Interleaved> {
		let mut out = Vec::new();
		let mut counts: HashMap<u8, usize> = min_per_channel.iter().map(|(c, _)| (*c, 0)).collect();
		let targets: HashMap<u8, usize> = min_per_channel.iter().copied().collect();
		loop {
			let all_met = targets
				.iter()
				.all(|(ch, tgt)| counts.get(ch).copied().unwrap_or(0) >= *tgt);
			if all_met {
				return out;
			}
			let now = tokio::time::Instant::now();
			if now >= deadline {
				return out;
			}
			if !self.buf.is_empty() && self.buf[0] == 0x24 {
				if self.buf.len() < 4 {
					let remaining = deadline - now;
					if !self.fill(stream, remaining).await {
						return out;
					}
					continue;
				}
				let len = u16::from_be_bytes([self.buf[2], self.buf[3]]) as usize;
				let need = 4 + len;
				while self.buf.len() < need {
					let now = tokio::time::Instant::now();
					if now >= deadline {
						return out;
					}
					let remaining = deadline - now;
					if !self.fill(stream, remaining).await {
						return out;
					}
				}
				let ch = self.buf[1];
				let payload = self.buf[4..need].to_vec();
				self.buf.drain(..need);
				*counts.entry(ch).or_insert(0) += 1;
				out.push(Interleaved {
					channel: ch,
					payload,
				});
				continue;
			}
			let now = tokio::time::Instant::now();
			if now >= deadline {
				return out;
			}
			let remaining = deadline - now;
			if !self.fill(stream, remaining).await {
				return out;
			}
		}
	}
}

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)] // `ssrc` is decoded for completeness / future-proofing
// even though the current assertions don't inspect it.
struct RtpHeader {
	version: u8,
	marker: bool,
	payload_type: u8,
	sequence: u16,
	timestamp: u32,
	ssrc: u32,
	payload_offset: usize,
}

fn decode_rtp_header(pkt: &[u8]) -> Option<RtpHeader> {
	if pkt.len() < 12 {
		return None;
	}
	let version = pkt[0] >> 6;
	let padding = (pkt[0] & 0x20) != 0;
	let extension = (pkt[0] & 0x10) != 0;
	let cc = (pkt[0] & 0x0F) as usize;
	let marker = (pkt[1] & 0x80) != 0;
	let payload_type = pkt[1] & 0x7F;
	let sequence = u16::from_be_bytes([pkt[2], pkt[3]]);
	let timestamp = u32::from_be_bytes([pkt[4], pkt[5], pkt[6], pkt[7]]);
	let ssrc = u32::from_be_bytes([pkt[8], pkt[9], pkt[10], pkt[11]]);
	let mut payload_offset = 12 + 4 * cc;
	if extension {
		if pkt.len() < payload_offset + 4 {
			return None;
		}
		let ext_words =
			u16::from_be_bytes([pkt[payload_offset + 2], pkt[payload_offset + 3]]) as usize;
		payload_offset += 4 + 4 * ext_words;
	}
	let _ = padding;
	Some(RtpHeader {
		version,
		marker,
		payload_type,
		sequence,
		timestamp,
		ssrc,
		payload_offset,
	})
}

/// An H.265 RTP payload: one NAL, or a part of it (FU, type 49). The server sends no AP (type 48).
#[derive(Debug)]
#[allow(dead_code)] // Body bytes are parsed for completeness; the assertions
// in this file only inspect NAL types, not bodies.
enum H265Fragment {
	Single(Vec<u8>),
	FuStart { nal_header: [u8; 2], body: Vec<u8> },
	FuMiddle(Vec<u8>),
	FuEnd(Vec<u8>),
}

fn unpack_h265_rtp(payload: &[u8]) -> H265Fragment {
	assert!(
		payload.len() >= 2,
		"H.265 payload must carry a 2-byte NAL header"
	);
	let nal_type = (payload[0] >> 1) & 0x3F;
	if nal_type == 49 {
		// FU. Layout: 2-byte replacement NAL header + 1-byte FU header + body.
		assert!(payload.len() >= 3);
		let fu = payload[2];
		let is_start = (fu & 0x80) != 0;
		let is_end = (fu & 0x40) != 0;
		let orig_type = fu & 0x3F;
		if is_start {
			let b0 = (payload[0] & 0x81) | (orig_type << 1);
			let b1 = payload[1];
			H265Fragment::FuStart {
				nal_header: [b0, b1],
				body: payload[3..].to_vec(),
			}
		} else if is_end {
			H265Fragment::FuEnd(payload[3..].to_vec())
		} else {
			H265Fragment::FuMiddle(payload[3..].to_vec())
		}
	} else {
		H265Fragment::Single(payload.to_vec())
	}
}

fn h265_nal_types_from_rtp(pkts: &[&[u8]]) -> Vec<u8> {
	let mut out = Vec::new();
	let mut fu_pending: Option<u8> = None;
	for pkt in pkts {
		let hdr = decode_rtp_header(pkt).expect("h265_nal_types_from_rtp: short RTP packet");
		let payload = &pkt[hdr.payload_offset..];
		if payload.is_empty() {
			continue;
		}
		match unpack_h265_rtp(payload) {
			H265Fragment::Single(bytes) => {
				let t = (bytes[0] >> 1) & 0x3F;
				out.push(t);
			}
			H265Fragment::FuStart { nal_header, .. } => {
				let t = (nal_header[0] >> 1) & 0x3F;
				fu_pending = Some(t);
				out.push(t);
			}
			H265Fragment::FuMiddle(_) | H265Fragment::FuEnd(_) => {
				// The NAL type was already recorded on the FuStart.
				let _ = fu_pending;
			}
		}
	}
	out
}

/// The replay must outlast the test: when it ends, the server ends the session.
fn provider_with_synthetic_h265(
	wall_seconds: u64,
	frames_per_second: u32,
) -> (TempDir, Arc<dyn StreamProvider>) {
	let total_frames = (wall_seconds as u32) * frames_per_second + 1; // +1 for the leading IFRAME
	let pts_step_us = 1_000_000 / frames_per_second;
	let mut pkts: Vec<BcMedia> = Vec::with_capacity(total_frames as usize);
	for i in 0..total_frames {
		let microseconds = i * pts_step_us;
		// One per second: a viewer that sends PLAY after the first one waits for the next.
		pkts.push(if i % frames_per_second == 0 {
			BcMedia::Iframe(BcMediaIframe {
				video_type: VideoType::H265,
				microseconds,
				time: Some(1_700_000_000),
				data: synthetic_h265_iframe_bytes(),
			})
		} else {
			BcMedia::Pframe(BcMediaPframe {
				video_type: VideoType::H265,
				microseconds,
				data: synthetic_h265_pframe_bytes(),
			})
		});
	}
	let (td, path) = write_fixture(&pkts);
	let mut provider = FakeStreamProvider::from_dir(Path::new("/nonexistent")).expect("build");
	provider.register("cam1", RtspStreamKind::Main, path);
	(td, Arc::new(provider))
}

#[tokio::test]
async fn fixture_replay_tcp_interleaved_e2e_synthetic_h265() {
	let (_td, provider) = provider_with_synthetic_h265(8, 30);
	let (addr, cancel) = spawn_server_with_provider(provider, vec![]).await;

	let mut stream = TcpStream::connect(addr).await.unwrap();
	let mut reader = WireReader::new();

	let req = format!("OPTIONS rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n");
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "OPTIONS should return 200");

	let req = format!(
		"DESCRIBE rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 2\r\nAccept: application/sdp\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "DESCRIBE should return 200");

	let content_base = resp
		.headers
		.get("content-base")
		.expect("DESCRIBE response missing Content-Base")
		.clone();
	assert!(
		content_base.ends_with('/'),
		"Content-Base must end with '/' so track-control URIs resolve; got {content_base}"
	);
	assert!(
		content_base.contains("/cam1"),
		"Content-Base must include the camera segment; got {content_base}"
	);
	let expected_prefix = format!("rtsp://{addr}/cam1");
	assert!(
		content_base.starts_with(&expected_prefix),
		"Content-Base must be rooted at the presentation URI (expected prefix {expected_prefix}); got {content_base}"
	);

	let sdp = std::str::from_utf8(&resp.body).expect("SDP body must be UTF-8");
	assert!(sdp.contains("m=video"), "SDP missing m=video: {sdp}");
	assert!(
		sdp.contains("a=rtpmap:96 H265/90000"),
		"SDP missing H265 rtpmap at PT 96: {sdp}"
	);
	assert!(
		sdp.contains("a=fmtp:96"),
		"SDP missing fmtp for PT 96: {sdp}"
	);
	assert!(
		sdp.contains("sprop-vps="),
		"SDP fmtp missing sprop-vps: {sdp}"
	);
	assert!(
		sdp.contains("sprop-sps="),
		"SDP fmtp missing sprop-sps: {sdp}"
	);
	assert!(
		sdp.contains("sprop-pps="),
		"SDP fmtp missing sprop-pps: {sdp}"
	);
	assert!(
		sdp.contains("a=control:trackID=0"),
		"SDP missing per-track a=control:trackID=0 attribute (clients resolve this against Content-Base): {sdp}"
	);

	let req = format!(
		"SETUP rtsp://{addr}/cam1/trackID=0 RTSP/1.0\r\n\
		 CSeq: 3\r\n\
		 Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "SETUP should return 200");
	let transport = resp
		.headers
		.get("transport")
		.expect("SETUP response missing Transport header")
		.clone();
	assert!(
		transport.contains("RTP/AVP/TCP"),
		"SETUP Transport must advertise TCP transport; got {transport}"
	);
	assert!(
		transport.contains("interleaved=0-1"),
		"SETUP Transport must echo the interleaved channel range we requested; got {transport}"
	);

	let session = parse_session_id(&resp, "SETUP");
	assert!(
		session.len() >= 16,
		"Session ID must be ≥16 hex chars; got '{session}' ({} chars)",
		session.len()
	);
	assert!(
		session.chars().all(|c| c.is_ascii_hexdigit()),
		"Session ID must be ASCII hex; got '{session}'"
	);

	let req = format!("PLAY rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 4\r\nSession: {session}\r\n\r\n",);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, early_frames) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "PLAY should return 200");
	let play_session = parse_session_id(&resp, "PLAY");
	assert_eq!(
		play_session, session,
		"PLAY Session must match SETUP Session"
	);
	let rtp_info = resp
		.headers
		.get("rtp-info")
		.expect("PLAY response missing RTP-Info header")
		.clone();
	assert!(
		rtp_info.contains("url="),
		"RTP-Info missing url=: {rtp_info}"
	);
	let seq_val = rtp_info
		.split(';')
		.find_map(|p| p.trim().strip_prefix("seq="))
		.expect("RTP-Info missing seq=");
	let rtptime_val = rtp_info
		.split(';')
		.find_map(|p| p.trim().strip_prefix("rtptime="))
		.expect("RTP-Info missing rtptime=");
	seq_val
		.parse::<u32>()
		.unwrap_or_else(|_| panic!("RTP-Info seq= not numeric: {seq_val}"));
	rtptime_val
		.parse::<u32>()
		.unwrap_or_else(|_| panic!("RTP-Info rtptime= not numeric: {rtptime_val}"));

	let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
	let mut frames = early_frames;
	let trailing = reader
		.collect_interleaved_until(&mut stream, &[(0, 6), (1, 1)], deadline)
		.await;
	frames.extend(trailing);

	let rtp_frames: Vec<&Interleaved> = frames.iter().filter(|f| f.channel == 0).collect();
	assert!(
		rtp_frames.len() >= 2,
		"expected ≥2 RTP packets on channel 0; got {} (all frames: {:?})",
		rtp_frames.len(),
		frames
			.iter()
			.map(|f| (f.channel, f.payload.len()))
			.collect::<Vec<_>>()
	);

	let headers: Vec<RtpHeader> = rtp_frames
		.iter()
		.enumerate()
		.map(|(i, f)| {
			decode_rtp_header(&f.payload)
				.unwrap_or_else(|| panic!("H.265 RTP packet #{i} too short to decode header"))
		})
		.collect();

	for (i, h) in headers.iter().enumerate() {
		assert_eq!(h.version, 2, "RTP packet #{i} version must be 2");
		assert_eq!(
			h.payload_type, 96,
			"RTP packet #{i} payload type must be 96 (H.265 dynamic)"
		);
	}

	for w in headers.windows(2) {
		let prev = w[0].sequence;
		let next = w[1].sequence;
		let expected = prev.wrapping_add(1);
		assert_eq!(
			next, expected,
			"RTP seq non-monotonic: {prev} → {next} (expected {expected})"
		);
	}

	for w in headers.windows(2) {
		assert!(
			w[1].timestamp >= w[0].timestamp
				|| w[1].timestamp.wrapping_sub(w[0].timestamp) < u32::MAX / 2,
			"RTP timestamp went backwards: {} → {}",
			w[0].timestamp,
			w[1].timestamp
		);
	}

	// The cached burst and the first live IDR share a timestamp, so a marker ends a group as well.
	let mut observed_access_unit = false;
	let mut sub_start = 0usize;
	let mut last_ts = headers.first().map(|h| h.timestamp).unwrap_or(0);
	for (i, h) in headers.iter().enumerate() {
		if h.timestamp != last_ts {
			sub_start = i;
			last_ts = h.timestamp;
		}
		if h.marker {
			observed_access_unit = true;
			let sub = &headers[sub_start..=i];
			for hh in &sub[..sub.len().saturating_sub(1)] {
				assert!(
					!hh.marker,
					"marker bit set on non-terminal packet within access unit ts={}",
					hh.timestamp,
				);
			}
			sub_start = i + 1;
		}
	}
	assert!(
		observed_access_unit,
		"expected at least one complete access unit (group ending with marker=1) in {} RTP packets",
		headers.len()
	);

	// Only the SDP has the parameter sets: ffmpeg would pack them into an AP, which go2rtc cannot read.
	let pkt_slices: Vec<&[u8]> = rtp_frames.iter().map(|f| f.payload.as_slice()).collect();
	let nal_types = h265_nal_types_from_rtp(&pkt_slices);
	assert!(
		nal_types.contains(&19),
		"RTP stream must include at least one IDR (NAL type 19); observed: {nal_types:?}"
	);
	for t in [32u8, 33, 34] {
		assert!(
			!nal_types.contains(&t),
			": RTP stream must NOT carry in-band parameter set NAL type {t}; observed: {nal_types:?}",
		);
	}
	let first_ts = headers[0].timestamp;
	let first_group_types: Vec<u8> = headers
		.iter()
		.zip(pkt_slices.iter())
		.take_while(|(h, _)| h.timestamp == first_ts)
		.map(|(_, pkt)| {
			let hdr = decode_rtp_header(pkt).expect("first-access-unit RTP packet too short");
			let payload = &pkt[hdr.payload_offset..];
			let frag = unpack_h265_rtp(payload);
			match frag {
				H265Fragment::Single(bytes) => (bytes[0] >> 1) & 0x3F,
				H265Fragment::FuStart { nal_header, .. } => (nal_header[0] >> 1) & 0x3F,
				H265Fragment::FuMiddle(_) | H265Fragment::FuEnd(_) => 63,
			}
		})
		.collect();
	assert!(
		!first_group_types.is_empty(),
		"first access unit must carry at least the IDR slice; got empty",
	);
	assert_eq!(
		first_group_types[0], 19,
		"first access unit must begin with an IDR slice (NAL type 19); got {first_group_types:?}",
	);

	let rtcp_frames: Vec<&Interleaved> = frames.iter().filter(|f| f.channel == 1).collect();
	assert!(
		rtcp_frames.is_empty(),
		"expected 0 RTCP frames on channel 1 (SR sending is disabled); got {} frames",
		rtcp_frames.len()
	);

	let req =
		format!("TEARDOWN rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 5\r\nSession: {session}\r\n\r\n",);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "TEARDOWN should return 200");

	drop(stream);
	cancel.cancel();
	tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn fixture_replay_tcp_interleaved_unknown_camera() {
	let (_td, provider) = provider_with_synthetic_h265(1, 30);
	let (addr, cancel) = spawn_server_with_provider(provider, vec![]).await;

	let mut stream = TcpStream::connect(addr).await.unwrap();
	let mut reader = WireReader::new();

	let req = format!(
		"DESCRIBE rtsp://{addr}/not-a-cam RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(
		resp.status, 404,
		"DESCRIBE for an unknown camera must return 404"
	);

	drop(stream);
	cancel.cancel();
	tokio::time::sleep(Duration::from_millis(50)).await;
}

/// H.264 and 16 kHz AAC from a real Argus. Checks nothing without that capture, which git ignores.
#[tokio::test]
async fn multi_track_replay_aac_on_hallway_sub_fixture() {
	let fixture_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
		.join("tests")
		.join("fixtures");
	let target_file = fixture_dir.join("Cam2-sub.bcmedia");
	if !target_file.exists() {
		eprintln!(
			"skipping multi_track_replay_aac_on_hallway_sub_fixture: \
			 fixture missing at {}",
			target_file.display(),
		);
		return;
	}

	let mut provider = FakeStreamProvider::from_dir(Path::new("/nonexistent")).expect("build");
	provider.register("Cam2", RtspStreamKind::Sub, target_file.clone());
	let provider: Arc<dyn StreamProvider> = Arc::new(provider);
	let (addr, cancel) = spawn_server_with_provider(provider, vec![]).await;

	let mut stream = TcpStream::connect(addr).await.unwrap();
	let mut reader = WireReader::new();

	let req = format!(
		"DESCRIBE rtsp://{addr}/Cam2/sub RTSP/1.0\r\n\
		 CSeq: 1\r\n\
		 Accept: application/sdp\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "DESCRIBE should return 200");

	let sdp = std::str::from_utf8(&resp.body).expect("SDP body must be UTF-8");
	assert!(sdp.contains("m=video"), "SDP missing m=video:\n{sdp}");
	assert!(sdp.contains("m=audio"), "SDP missing m=audio:\n{sdp}");
	assert!(
		sdp.contains("a=rtpmap:96 H264/90000"),
		"SDP missing H264 rtpmap for video PT 96:\n{sdp}"
	);
	assert!(
		sdp.contains("a=rtpmap:97 mpeg4-generic/16000/1"),
		"SDP missing AAC rtpmap for audio PT 97 (expected mpeg4-generic/16000/1):\n{sdp}"
	);
	assert!(
		sdp.contains("a=control:trackID=0"),
		"SDP missing per-track control for trackID=0:\n{sdp}"
	);
	assert!(
		sdp.contains("a=control:trackID=1"),
		"SDP missing per-track control for trackID=1 (audio):\n{sdp}"
	);

	let req = format!(
		"SETUP rtsp://{addr}/Cam2/sub/trackID=0 RTSP/1.0\r\n\
		 CSeq: 2\r\n\
		 Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "SETUP video should return 200");
	let session = parse_session_id(&resp, "SETUP video");
	assert!(!session.is_empty(), "video SETUP must return a Session ID");

	let req = format!(
		"SETUP rtsp://{addr}/Cam2/sub/trackID=1 RTSP/1.0\r\n\
		 CSeq: 3\r\n\
		 Session: {session}\r\n\
		 Transport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(
		resp.status, 200,
		"SETUP audio MUST return 200 (not 455 MethodNotValidInThisState)",
	);
	let transport = resp
		.headers
		.get("transport")
		.expect("audio SETUP response missing Transport header")
		.clone();
	assert!(
		transport.contains("interleaved=2-3"),
		"audio SETUP Transport must echo interleaved=2-3; got {transport}"
	);
	let audio_session = parse_session_id(&resp, "SETUP audio");
	assert_eq!(
		audio_session, session,
		"audio SETUP must echo the same Session ID as video SETUP"
	);

	let req = format!(
		"PLAY rtsp://{addr}/Cam2/sub RTSP/1.0\r\n\
		 CSeq: 4\r\n\
		 Session: {session}\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, early_frames) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "PLAY should return 200");

	const VIDEO_RTP_CH: u8 = 0;
	const VIDEO_RTCP_CH: u8 = 1;
	const AUDIO_RTP_CH: u8 = 2;
	const AUDIO_RTCP_CH: u8 = 3;
	const MIN_VIDEO_RTP: usize = 6;
	const MIN_AUDIO_RTP: usize = 3;
	const MIN_VIDEO_SR: usize = 1;
	const MIN_AUDIO_SR: usize = 1;
	let read_window = SR_INTERVAL + Duration::from_secs(5);
	let deadline = tokio::time::Instant::now() + read_window;
	let mut frames = early_frames;
	let trailing = reader
		.collect_interleaved_until(
			&mut stream,
			&[
				(VIDEO_RTP_CH, MIN_VIDEO_RTP),
				(AUDIO_RTP_CH, MIN_AUDIO_RTP),
				(VIDEO_RTCP_CH, MIN_VIDEO_SR),
				(AUDIO_RTCP_CH, MIN_AUDIO_SR),
			],
			deadline,
		)
		.await;
	frames.extend(trailing);

	let video_rtp: Vec<&Interleaved> = frames
		.iter()
		.filter(|f| f.channel == VIDEO_RTP_CH)
		.collect();
	let audio_rtp: Vec<&Interleaved> = frames
		.iter()
		.filter(|f| f.channel == AUDIO_RTP_CH)
		.collect();
	let video_rtcp: Vec<&Interleaved> = frames
		.iter()
		.filter(|f| f.channel == VIDEO_RTCP_CH)
		.collect();
	let audio_rtcp: Vec<&Interleaved> = frames
		.iter()
		.filter(|f| f.channel == AUDIO_RTCP_CH)
		.collect();

	assert!(
		!video_rtp.is_empty(),
		"expected ≥1 RTP packet on video channel 0; frames observed: {:?}",
		frames
			.iter()
			.map(|f| (f.channel, f.payload.len()))
			.collect::<Vec<_>>()
	);
	assert!(
		!audio_rtp.is_empty(),
		"expected ≥1 RTP packet on audio channel 2 (Task 12 routing); frames observed: {:?}",
		frames
			.iter()
			.map(|f| (f.channel, f.payload.len()))
			.collect::<Vec<_>>()
	);

	let video_headers: Vec<RtpHeader> = video_rtp
		.iter()
		.enumerate()
		.map(|(i, f)| {
			decode_rtp_header(&f.payload)
				.unwrap_or_else(|| panic!("video RTP #{i} too short to decode header"))
		})
		.collect();
	for (i, h) in video_headers.iter().enumerate() {
		assert_eq!(h.version, 2, "video RTP #{i} version must be 2");
		assert_eq!(
			h.payload_type, 96,
			"video RTP #{i} PT must be 96 (H.264 dynamic); got {}",
			h.payload_type
		);
	}
	for w in video_headers.windows(2) {
		let expected = w[0].sequence.wrapping_add(1);
		assert_eq!(
			w[1].sequence, expected,
			"video RTP seq non-monotonic: {} → {} (expected {expected})",
			w[0].sequence, w[1].sequence,
		);
	}

	let audio_headers: Vec<RtpHeader> = audio_rtp
		.iter()
		.enumerate()
		.map(|(i, f)| {
			decode_rtp_header(&f.payload)
				.unwrap_or_else(|| panic!("audio RTP #{i} too short to decode header"))
		})
		.collect();
	for (i, h) in audio_headers.iter().enumerate() {
		assert_eq!(h.version, 2, "audio RTP #{i} version must be 2");
		assert_eq!(
			h.payload_type, 97,
			"audio RTP #{i} PT must be 97 (AAC); got {}",
			h.payload_type
		);
	}
	for w in audio_headers.windows(2) {
		let expected = w[0].sequence.wrapping_add(1);
		assert_eq!(
			w[1].sequence, expected,
			"audio RTP seq non-monotonic: {} → {} (expected {expected})",
			w[0].sequence, w[1].sequence,
		);
	}

	// ffmpeg, mpv and GStreamer refuse audio whose timestamp does not advance.
	for (i, w) in audio_headers.windows(2).enumerate() {
		let (prev, next) = (w[0].timestamp, w[1].timestamp);
		let delta = next.wrapping_sub(prev);
		assert!(
			delta > 0 && delta < u32::MAX / 2,
			"audio RTP ts non-monotonic between frame {i} and {}: {prev} → {next} (delta {delta})",
			i + 1,
		);
	}
	// Fragments of one frame share a timestamp.
	for (i, w) in video_headers.windows(2).enumerate() {
		let (prev, next) = (w[0].timestamp, w[1].timestamp);
		let delta = next.wrapping_sub(prev);
		assert!(
			delta < u32::MAX / 2,
			"video RTP ts backward between frame {i} and {}: {prev} → {next} (delta {delta})",
			i + 1,
		);
	}

	let video_ssrc = video_headers[0].ssrc;
	let audio_ssrc = audio_headers[0].ssrc;
	assert_ne!(
		video_ssrc, audio_ssrc,
		"video ({video_ssrc:#x}) and audio ({audio_ssrc:#x}) SSRCs must differ"
	);
	for h in &video_headers {
		assert_eq!(h.ssrc, video_ssrc, "video SSRC drifted mid-stream");
	}
	for h in &audio_headers {
		assert_eq!(h.ssrc, audio_ssrc, "audio SSRC drifted mid-stream");
	}

	assert!(
		video_rtcp.is_empty(),
		"video RTCP channel 1 must carry no SR (sending disabled); got {} frames",
		video_rtcp.len()
	);
	assert!(
		audio_rtcp.is_empty(),
		"audio RTCP channel 3 must carry no SR (sending disabled); got {} frames",
		audio_rtcp.len()
	);

	let req = format!(
		"TEARDOWN rtsp://{addr}/Cam2/sub RTSP/1.0\r\n\
		 CSeq: 5\r\n\
		 Session: {session}\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "TEARDOWN should return 200");

	drop(stream);
	cancel.cancel();
	tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn subscribe_returns_audio_none_when_fixture_has_no_audio() {
	let iframe = BcMedia::Iframe(BcMediaIframe {
		video_type: VideoType::H265,
		microseconds: 0,
		time: Some(1_700_000_000),
		data: synthetic_h265_iframe_bytes(),
	});
	let pframe = BcMedia::Pframe(BcMediaPframe {
		video_type: VideoType::H265,
		microseconds: 33_333,
		data: synthetic_h265_pframe_bytes(),
	});
	let (_td, path) = write_fixture(&[iframe, pframe]);

	let mut provider = FakeStreamProvider::from_dir(Path::new("/nonexistent")).expect("build");
	provider.register("cam1", RtspStreamKind::Main, path);
	let provider = provider.with_speed_factor(1000.0);

	let sub = provider
		.subscribe("cam1", RtspStreamKind::Main, None)
		.await
		.expect("subscribe must succeed on a well-formed video-only fixture");

	assert!(
		sub.sdp_params.video.is_some(),
		"video SDP must be populated by the synthetic IDR"
	);
	assert!(
		sub.sdp_params.audio.is_none(),
		"audio SDP must stay None when the fixture contains no audio packets"
	);
}

/// Owns the read half, so that it can run while the test feeds frames.
async fn collect_rtp_arrivals_from_read_half(
	mut read_half: tokio::net::tcp::OwnedReadHalf,
	mut reader: WireReader,
	rtp_channel: u8,
	deadline: tokio::time::Instant,
) -> Vec<tokio::time::Instant> {
	let mut out: Vec<tokio::time::Instant> = Vec::new();
	let mut scratch = [0u8; 4096];
	loop {
		let now = tokio::time::Instant::now();
		if now >= deadline {
			return out;
		}
		while reader.buf.len() < 4 {
			let now = tokio::time::Instant::now();
			if now >= deadline {
				return out;
			}
			let remaining = deadline - now;
			match tokio::time::timeout(remaining, read_half.read(&mut scratch)).await {
				Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return out,
				Ok(Ok(n)) => reader.buf.extend_from_slice(&scratch[..n]),
			}
		}
		if reader.buf[0] != 0x24 {
			return out;
		}
		let len = u16::from_be_bytes([reader.buf[2], reader.buf[3]]) as usize;
		let need = 4 + len;
		while reader.buf.len() < need {
			let now = tokio::time::Instant::now();
			if now >= deadline {
				return out;
			}
			let remaining = deadline - now;
			match tokio::time::timeout(remaining, read_half.read(&mut scratch)).await {
				Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return out,
				Ok(Ok(n)) => reader.buf.extend_from_slice(&scratch[..n]),
			}
		}
		let ch = reader.buf[1];
		reader.buf.drain(..need);
		if ch == rtp_channel {
			out.push(tokio::time::Instant::now());
		}
	}
}

#[allow(dead_code)]
async fn collect_rtp_arrival_instants(
	reader: &mut WireReader,
	stream: &mut TcpStream,
	rtp_channel: u8,
	deadline: tokio::time::Instant,
) -> Vec<tokio::time::Instant> {
	let mut out: Vec<tokio::time::Instant> = Vec::new();
	loop {
		let now = tokio::time::Instant::now();
		if now >= deadline {
			return out;
		}
		while reader.buf.len() < 4 {
			let now = tokio::time::Instant::now();
			if now >= deadline {
				return out;
			}
			let remaining = deadline - now;
			if !reader.fill(stream, remaining).await {
				return out;
			}
		}
		if reader.buf[0] != 0x24 {
			return out;
		}
		let len = u16::from_be_bytes([reader.buf[2], reader.buf[3]]) as usize;
		let need = 4 + len;
		while reader.buf.len() < need {
			let now = tokio::time::Instant::now();
			if now >= deadline {
				return out;
			}
			let remaining = deadline - now;
			if !reader.fill(stream, remaining).await {
				return out;
			}
		}
		let ch = reader.buf[1];
		reader.buf.drain(..need);
		if ch == rtp_channel {
			out.push(tokio::time::Instant::now());
		}
	}
}

/// Serves a real `StreamSource`, so the bridging frames come from production code.
struct RealStreamSourceProvider {
	source: Arc<bairelay::stream_source::StreamSource>,
}

#[async_trait]
impl StreamProvider for RealStreamSourceProvider {
	async fn subscribe(
		&self,
		camera: &str,
		_kind: RtspStreamKind,
		_authenticated_user: Option<&str>,
	) -> Result<SubscriptionHandle, StreamError> {
		if camera != "cam1" {
			return Err(StreamError::UnknownCamera);
		}
		let sdp_snapshot = self.source.sdp_params();
		Ok(SubscriptionHandle {
			frames: self.source.subscribe(),
			sdp_params: sdp_snapshot,
			last_frame: self.source.last_frame(),
			guard: no_op_guard(),
		})
	}
}

#[tokio::test]
async fn fixture_replay_bridges_injected_gap() {
	use bairelay::stream_source::StreamSource;

	let gap_threshold = Duration::from_millis(300);
	let (source, injector) =
		StreamSource::start_inert_for_test_with_gap_and_injector(gap_threshold);
	let last_frame = source.last_frame();

	// One IDR through the production translator fills the SDP and the burst that bridging repeats.
	let sdp_seed: Arc<RwLock<SdpParams>> = Arc::new(RwLock::new(SdpParams {
		server_ip: "127.0.0.1".to_string(),
		session_id: session_id(),
		session_name: "cam1/main".to_string(),
		video: None,
		audio: None,
	}));
	let (seed_tx, _seed_rx) = broadcast::channel::<Frame>(4);
	let presence = Arc::new(RwLock::new(AudioPresence::Unknown));
	let mut seed_state = StreamTranslatorState::default();
	let seed_gap = std::sync::Mutex::new(GapState::Live);
	apply_bcmedia_packet(
		&BcMedia::Iframe(BcMediaIframe {
			video_type: VideoType::H265,
			microseconds: 0,
			time: Some(1_700_000_000),
			data: synthetic_h265_iframe_bytes(),
		}),
		&seed_tx,
		None,
		None,
		&last_frame,
		&sdp_seed,
		&presence,
		&mut seed_state,
		&seed_gap,
	);
	let seeded_params = sdp_seed.read().expect("sdp lock poisoned").clone();
	assert!(
		seeded_params.video.is_some(),
		"seed IDR must populate SdpParams.video — otherwise DESCRIBE has no m=video section"
	);
	assert!(
		last_frame.has_video(),
		"seed IDR must populate the VideoBurst — otherwise emit_replay_frame_if_bridging has nothing to replay"
	);
	source.set_sdp_params_for_test(seeded_params);

	let provider: Arc<dyn StreamProvider> = Arc::new(RealStreamSourceProvider {
		source: Arc::clone(&source),
	});
	let (addr, cancel) = spawn_server_with_provider(provider, vec![]).await;

	let mut stream = TcpStream::connect(addr).await.unwrap();
	let mut reader = WireReader::new();

	let req = format!("OPTIONS rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n");
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "OPTIONS");

	let req = format!(
		"DESCRIBE rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 2\r\nAccept: application/sdp\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "DESCRIBE");

	let req = format!(
		"SETUP rtsp://{addr}/cam1/trackID=0 RTSP/1.0\r\n\
		 CSeq: 3\r\n\
		 Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n",
	);
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, _) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "SETUP");
	let session = parse_session_id(&resp, "SETUP");

	let req = format!("PLAY rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 4\r\nSession: {session}\r\n\r\n");
	write_all(&mut stream, req.as_bytes()).await;
	let (resp, early_frames) = reader.read_rtsp_response(&mut stream).await;
	assert_eq!(resp.status, 200, "PLAY");
	let play_returned_at = tokio::time::Instant::now();

	// Read in parallel: frames that wait in the TCP buffer would hide a gap on the wire.
	let (read_half, mut write_half) = stream.into_split();
	let collector_deadline = play_returned_at + Duration::from_millis(5_200);
	let collector = tokio::spawn(collect_rtp_arrivals_from_read_half(
		read_half,
		reader,
		0, // video RTP channel
		collector_deadline,
	));

	let burst = last_frame
		.video_snapshot()
		.expect("seed IDR populated the burst in step 2");
	let mut pts_90khz: u32 = burst.captured_pts_90khz.max(1);
	for _ in 0..30u32 {
		pts_90khz = pts_90khz.wrapping_add(3000); // ~33 ms @ 90 kHz
		injector.broadcast_live_video_frame(Frame::Video {
			codec: burst.codec,
			nals: burst.iframe_nals.clone(),
			pts_90khz,
			keyframe: true,
			access_unit_end: true,
		});
		tokio::time::sleep(Duration::from_millis(33)).await;
	}

	// Nothing is fed: what arrives now comes from the gap ticker.
	tokio::time::sleep(Duration::from_secs(3)).await;

	for _ in 0..15u32 {
		pts_90khz = pts_90khz.wrapping_add(3000);
		injector.broadcast_live_video_frame(Frame::Video {
			codec: burst.codec,
			nals: burst.iframe_nals.clone(),
			pts_90khz,
			keyframe: true,
			access_unit_end: true,
		});
		tokio::time::sleep(Duration::from_millis(33)).await;
	}

	let mut arrival_times: Vec<tokio::time::Instant> = early_frames
		.iter()
		.filter(|f| f.channel == 0)
		.map(|_| play_returned_at)
		.collect();
	let trailing = collector.await.expect("collector task panicked");
	arrival_times.extend(trailing);

	assert!(
		arrival_times.len() >= 20,
		"expected ≥20 video RTP arrivals across ~4 s window; got {} (production gap-bridging may have stalled)",
		arrival_times.len()
	);

	let (max_gap, max_gap_idx) = arrival_times
		.windows(2)
		.enumerate()
		.map(|(i, w)| (w[1].saturating_duration_since(w[0]), i))
		.max_by_key(|(d, _)| *d)
		.expect("≥2 arrivals implies ≥1 window");

	assert!(
		max_gap < Duration::from_millis(750),
		"max RTP inter-arrival gap {max_gap:?} at window {max_gap_idx} of {} exceeds 750 ms — production's emit_replay_frame_if_bridging should keep the wire warm through the 3 s upstream silence (gap_threshold was 300 ms, ticker runs every 200 ms). 750 ms ceiling is still vastly better than the 3 s unbridged gap and gives headroom for tokio scheduling + TCP jitter on loaded CI runners.",
		arrival_times.len() - 1,
	);

	let req =
		format!("TEARDOWN rtsp://{addr}/cam1 RTSP/1.0\r\nCSeq: 5\r\nSession: {session}\r\n\r\n");
	// The collector owns the read half, so nobody reads the response.
	let _ = write_half.write_all(req.as_bytes()).await;
	let _ = write_half.flush().await;

	drop(write_half);
	cancel.cancel();
	source.stop();
	tokio::time::sleep(Duration::from_millis(100)).await;
}
