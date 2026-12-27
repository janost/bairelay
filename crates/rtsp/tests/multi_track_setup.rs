#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use bairelay_rtsp::buffer::LastFrameBuffer;
use bairelay_rtsp::codec::{AudioCodec, VideoCodec};
use bairelay_rtsp::provider::{
	AudioPayload, Frame, StreamError, StreamProvider, SubscriptionHandle,
};
use bairelay_rtsp::sdp::{AudioParams, SdpParams, VideoParams};
use bairelay_rtsp::server::{RtspServer, ServerConfig};
use bairelay_rtsp::url::StreamKind;

struct TwoTrackMockProvider;

#[async_trait]
impl StreamProvider for TwoTrackMockProvider {
	async fn subscribe(
		&self,
		_camera: &str,
		_kind: StreamKind,
		_user: Option<&str>,
	) -> Result<SubscriptionHandle, StreamError> {
		let (_tx, rx) = tokio::sync::broadcast::channel::<Frame>(8);
		Ok(SubscriptionHandle {
			frames: rx,
			sdp_params: SdpParams {
				server_ip: "127.0.0.1".into(),
				session_id: "1".into(),
				session_name: "cam".into(),
				video: Some(VideoParams {
					codec: VideoCodec::H264,
					payload_type: 96,
					sps: vec![0x67, 0x42, 0, 0x1f],
					pps: vec![0x68, 0xce, 0x38, 0x80],
					vps: None,
					profile_level_id: [0x42, 0, 0x1f],
				}),
				audio: Some(AudioParams {
					codec: AudioCodec::Aac,
					payload_type: 97,
					sample_rate: 16000,
					channels: 1,
					asc_hex: Some("1408".into()),
				}),
			},
			last_frame: Arc::new(LastFrameBuffer::new()),
			guard: Box::new(()),
		})
	}
}

/// `serve` binds the port again after we let go of it, and another process can be faster: retry.
async fn spawn_server() -> (SocketAddr, CancellationToken) {
	const MAX_ATTEMPTS: u32 = 5;
	const READY_POLLS: u32 = 10;
	const READY_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

	for attempt in 0..MAX_ATTEMPTS {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		drop(listener);

		let config = ServerConfig {
			bind: addr,
			realm: "bairelay-test".to_string(),
			users: vec![],
			tls: None,
			max_connections: None,
		};
		let cancel = CancellationToken::new();
		let cancel_for_server = cancel.clone();
		let provider: Arc<dyn StreamProvider> = Arc::new(TwoTrackMockProvider);
		let server_task = tokio::spawn(async move {
			let _ = RtspServer::serve(config, provider, cancel_for_server).await;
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
		eprintln!("spawn_server: attempt {attempt} could not reach {addr}, retrying");
	}
	panic!("spawn_server failed after {MAX_ATTEMPTS} attempts");
}

/// Skips interleaved frames that arrive before the response.
async fn read_response_head(stream: &mut TcpStream) -> String {
	let mut buf: Vec<u8> = Vec::new();
	let mut tmp = [0u8; 4096];
	loop {
		while !buf.is_empty() && buf[0] == 0x24 {
			if buf.len() < 4 {
				let n = stream.read(&mut tmp).await.unwrap();
				assert!(n > 0, "EOF before complete interleaved header");
				buf.extend_from_slice(&tmp[..n]);
				continue;
			}
			let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
			let need = 4 + len;
			while buf.len() < need {
				let n = stream.read(&mut tmp).await.unwrap();
				assert!(n > 0, "EOF before complete interleaved frame");
				buf.extend_from_slice(&tmp[..n]);
			}
			buf.drain(..need);
		}
		if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
			return std::str::from_utf8(&buf[..pos]).unwrap().to_string();
		}
		let n = tokio::time::timeout(std::time::Duration::from_secs(3), stream.read(&mut tmp))
			.await
			.expect("timeout waiting for RTSP response")
			.unwrap();
		assert!(n > 0, "connection closed before RTSP response");
		buf.extend_from_slice(&tmp[..n]);
	}
}

#[tokio::test]
async fn second_setup_on_existing_session_appends_track() {
	let (addr, cancel) = spawn_server().await;

	let mut client = TcpStream::connect(addr).await.unwrap();

	let req = format!(
		"DESCRIBE rtsp://{addr}/cam RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let mut buf = [0u8; 4096];
	let n = client.read(&mut buf).await.unwrap();
	let resp = std::str::from_utf8(&buf[..n]).unwrap();
	assert!(resp.starts_with("RTSP/1.0 200"), "DESCRIBE failed: {resp}");
	assert!(resp.contains("m=video"), "missing video SDP: {resp}");
	assert!(resp.contains("m=audio"), "missing audio SDP: {resp}");

	let req = format!(
		"SETUP rtsp://{addr}/cam/trackID=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(resp.starts_with("RTSP/1.0 200"), "first SETUP: {resp}");

	let session_id = resp
		.lines()
		.find_map(|l| l.strip_prefix("Session: "))
		.and_then(|s| s.split(';').next())
		.expect("Session header in first SETUP")
		.to_string();

	let req = format!(
		"SETUP rtsp://{addr}/cam/trackID=1 RTSP/1.0\r\nCSeq: 3\r\nSession: {session_id}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(
		resp.starts_with("RTSP/1.0 200"),
		"second SETUP must be 200 OK, not 455. Got: {resp}"
	);
	assert!(
		resp.contains(&format!("Session: {session_id}")),
		"second SETUP response must echo the same Session ID: {resp}"
	);
	assert!(
		resp.contains("interleaved=2-3"),
		"second SETUP Transport header must echo interleaved=2-3: {resp}"
	);

	cancel.cancel();
}

/// Keeps its sender, so that the test can emit frames after PLAY.
struct EmittingMockProvider {
	tx: broadcast::Sender<Frame>,
}

impl EmittingMockProvider {
	fn new() -> Self {
		let (tx, _rx) = broadcast::channel::<Frame>(32);
		Self { tx }
	}
}

#[async_trait]
impl StreamProvider for EmittingMockProvider {
	async fn subscribe(
		&self,
		_camera: &str,
		_kind: StreamKind,
		_user: Option<&str>,
	) -> Result<SubscriptionHandle, StreamError> {
		Ok(SubscriptionHandle {
			frames: self.tx.subscribe(),
			sdp_params: SdpParams {
				server_ip: "127.0.0.1".into(),
				session_id: "1".into(),
				session_name: "cam".into(),
				video: Some(VideoParams {
					codec: VideoCodec::H264,
					payload_type: 96,
					sps: vec![0x67, 0x42, 0, 0x1f],
					pps: vec![0x68, 0xce, 0x38, 0x80],
					vps: None,
					profile_level_id: [0x42, 0, 0x1f],
				}),
				audio: Some(AudioParams {
					codec: AudioCodec::Aac,
					payload_type: 97,
					sample_rate: 16000,
					channels: 1,
					asc_hex: Some("1408".into()),
				}),
			},
			last_frame: Arc::new(LastFrameBuffer::new()),
			guard: Box::new(()),
		})
	}
}

async fn spawn_server_with_emitting_provider()
-> (SocketAddr, CancellationToken, Arc<EmittingMockProvider>) {
	const MAX_ATTEMPTS: u32 = 5;
	const READY_POLLS: u32 = 10;
	const READY_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

	for attempt in 0..MAX_ATTEMPTS {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		drop(listener);

		let config = ServerConfig {
			bind: addr,
			realm: "bairelay-test".to_string(),
			users: vec![],
			tls: None,
			max_connections: None,
		};
		let cancel = CancellationToken::new();
		let cancel_for_server = cancel.clone();
		let provider = Arc::new(EmittingMockProvider::new());
		let provider_for_server: Arc<dyn StreamProvider> = provider.clone();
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
			return (addr, cancel, provider);
		}

		cancel.cancel();
		let _ = server_task.await;
		eprintln!("spawn_server: attempt {attempt} could not reach {addr}, retrying");
	}
	panic!("spawn_server failed after {MAX_ATTEMPTS} attempts");
}

/// The first RTP packet on each channel, `None` where none came before the deadline.
async fn read_channels_until_both(
	stream: &mut TcpStream,
	video_ch: u8,
	audio_ch: u8,
	deadline: std::time::Duration,
) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
	let mut buf: Vec<u8> = Vec::new();
	let mut tmp = [0u8; 4096];
	let mut video_pkt: Option<Vec<u8>> = None;
	let mut audio_pkt: Option<Vec<u8>> = None;
	let start = std::time::Instant::now();
	while (video_pkt.is_none() || audio_pkt.is_none()) && start.elapsed() < deadline {
		let remaining = deadline.saturating_sub(start.elapsed());
		if remaining.is_zero() {
			break;
		}
		let read = tokio::time::timeout(remaining, stream.read(&mut tmp)).await;
		match read {
			Ok(Ok(0)) => break,
			Ok(Ok(n)) => buf.extend_from_slice(&tmp[..n]),
			Ok(Err(_)) | Err(_) => break,
		}
		loop {
			if buf.is_empty() {
				break;
			}
			if buf[0] != 0x24 {
				// Not a `$` frame: skip one byte.
				buf.drain(..1);
				continue;
			}
			if buf.len() < 4 {
				break;
			}
			let channel = buf[1];
			let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
			if buf.len() < 4 + len {
				break;
			}
			let payload = buf[4..4 + len].to_vec();
			if channel == video_ch && video_pkt.is_none() {
				video_pkt = Some(payload);
			} else if channel == audio_ch && audio_pkt.is_none() {
				audio_pkt = Some(payload);
			}
			buf.drain(..4 + len);
		}
	}
	(video_pkt, audio_pkt)
}

#[tokio::test]
async fn play_dispatches_video_and_audio_to_separate_channels() {
	let (addr, cancel, provider) = spawn_server_with_emitting_provider().await;

	let mut client = TcpStream::connect(addr).await.unwrap();

	let req = format!(
		"DESCRIBE rtsp://{addr}/cam RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let mut buf = [0u8; 4096];
	let n = client.read(&mut buf).await.unwrap();
	let resp = std::str::from_utf8(&buf[..n]).unwrap();
	assert!(resp.starts_with("RTSP/1.0 200"), "DESCRIBE failed: {resp}");

	let req = format!(
		"SETUP rtsp://{addr}/cam/trackID=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(resp.starts_with("RTSP/1.0 200"), "video SETUP: {resp}");
	let session_id = resp
		.lines()
		.find_map(|l| l.strip_prefix("Session: "))
		.and_then(|s| s.split(';').next())
		.expect("Session header")
		.to_string();

	let req = format!(
		"SETUP rtsp://{addr}/cam/trackID=1 RTSP/1.0\r\nCSeq: 3\r\nSession: {session_id}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(resp.starts_with("RTSP/1.0 200"), "audio SETUP: {resp}");

	let req =
		format!("PLAY rtsp://{addr}/cam RTSP/1.0\r\nCSeq: 4\r\nSession: {session_id}\r\n\r\n");
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(resp.starts_with("RTSP/1.0 200"), "PLAY: {resp}");

	// The audio loop subscribes only after PLAY; audio sent before that is lost.
	tokio::time::sleep(std::time::Duration::from_millis(50)).await;

	let video = Frame::Video {
		codec: VideoCodec::H264,
		nals: vec![Bytes::from_static(&[0x41, 0xAA, 0xBB, 0xCC])],
		pts_90khz: 9000,
		keyframe: false,
		access_unit_end: true,
	};
	provider.tx.send(video).expect("broadcast video");

	tokio::time::sleep(std::time::Duration::from_millis(20)).await;

	let audio = Frame::Audio {
		payload: AudioPayload::Aac {
			au_data: Bytes::from_static(&[0xAA; 20]),
			sample_rate: 16000,
			channels: 1,
		},
		pts: 16000,
	};
	provider.tx.send(audio).expect("broadcast audio");

	let (video_pkt, audio_pkt) =
		read_channels_until_both(&mut client, 0, 2, std::time::Duration::from_secs(2)).await;
	let video_pkt = video_pkt.expect("expected at least one RTP frame on video channel 0");
	let audio_pkt = audio_pkt.expect("expected at least one RTP frame on audio channel 2");

	assert!(video_pkt.len() >= 12, "video RTP header too short");
	assert!(audio_pkt.len() >= 12, "audio RTP header too short");

	let video_pt = video_pkt[1] & 0x7F;
	let audio_pt = audio_pkt[1] & 0x7F;
	assert_eq!(video_pt, 96, "video PT must be 96 (H.264), got {video_pt}");
	assert_eq!(audio_pt, 97, "audio PT must be 97 (AAC), got {audio_pt}");

	let video_ssrc = u32::from_be_bytes([video_pkt[8], video_pkt[9], video_pkt[10], video_pkt[11]]);
	let audio_ssrc = u32::from_be_bytes([audio_pkt[8], audio_pkt[9], audio_pkt[10], audio_pkt[11]]);
	assert_ne!(
		video_ssrc, audio_ssrc,
		"video and audio SSRCs must differ (got {video_ssrc:#x} for both)",
	);

	let video_seq = u16::from_be_bytes([video_pkt[2], video_pkt[3]]);
	let audio_seq = u16::from_be_bytes([audio_pkt[2], audio_pkt[3]]);
	assert!(
		!(video_seq == 0 && audio_seq == 0),
		"both seq numbers zero suggests counters never initialised",
	);

	cancel.cancel();
}

/// The first RTP packet on `channel`, or `None` at the deadline.
async fn read_channel_first_packet(
	stream: &mut TcpStream,
	channel: u8,
	deadline: std::time::Duration,
) -> Option<Vec<u8>> {
	let mut buf: Vec<u8> = Vec::new();
	let mut tmp = [0u8; 4096];
	let start = std::time::Instant::now();
	while start.elapsed() < deadline {
		let remaining = deadline.saturating_sub(start.elapsed());
		if remaining.is_zero() {
			break;
		}
		let read = tokio::time::timeout(remaining, stream.read(&mut tmp)).await;
		match read {
			Ok(Ok(0)) => break,
			Ok(Ok(n)) => buf.extend_from_slice(&tmp[..n]),
			Ok(Err(_)) | Err(_) => break,
		}
		loop {
			if buf.is_empty() {
				break;
			}
			if buf[0] != 0x24 {
				buf.drain(..1);
				continue;
			}
			if buf.len() < 4 {
				break;
			}
			let ch = buf[1];
			let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
			if buf.len() < 4 + len {
				break;
			}
			let payload = buf[4..4 + len].to_vec();
			buf.drain(..4 + len);
			if ch == channel {
				return Some(payload);
			}
		}
	}
	None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_audio_setup_is_picked_up_by_running_session() {
	let (addr, cancel, provider) = spawn_server_with_emitting_provider().await;

	let mut client = TcpStream::connect(addr).await.unwrap();

	let req = format!(
		"DESCRIBE rtsp://{addr}/cam RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let mut buf = [0u8; 4096];
	let n = client.read(&mut buf).await.unwrap();
	let resp = std::str::from_utf8(&buf[..n]).unwrap();
	assert!(resp.starts_with("RTSP/1.0 200"), "DESCRIBE failed: {resp}");

	let req = format!(
		"SETUP rtsp://{addr}/cam/trackID=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(resp.starts_with("RTSP/1.0 200"), "video SETUP: {resp}");
	let session_id = resp
		.lines()
		.find_map(|l| l.strip_prefix("Session: "))
		.and_then(|s| s.split(';').next())
		.expect("Session header")
		.to_string();

	let req =
		format!("PLAY rtsp://{addr}/cam RTSP/1.0\r\nCSeq: 3\r\nSession: {session_id}\r\n\r\n");
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(resp.starts_with("RTSP/1.0 200"), "PLAY: {resp}");

	// A packet on channel 0 proves that the send loop is running.
	let video = Frame::Video {
		codec: VideoCodec::H264,
		nals: vec![Bytes::from_static(&[0x41, 0xAA, 0xBB, 0xCC])],
		pts_90khz: 9000,
		keyframe: false,
		access_unit_end: true,
	};
	provider.tx.send(video).expect("broadcast video");
	let video_pkt = read_channel_first_packet(&mut client, 0, std::time::Duration::from_secs(2))
		.await
		.expect("session task must dispatch initial video frame on channel 0");
	assert!(video_pkt.len() >= 12, "video RTP header too short");

	let req = format!(
		"SETUP rtsp://{addr}/cam/trackID=1 RTSP/1.0\r\nCSeq: 4\r\nSession: {session_id}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n"
	);
	client.write_all(req.as_bytes()).await.unwrap();
	let resp = read_response_head(&mut client).await;
	assert!(
		resp.starts_with("RTSP/1.0 200"),
		"second SETUP (audio) must be 200 OK: {resp}"
	);

	let audio = Frame::Audio {
		payload: AudioPayload::Aac {
			au_data: Bytes::from_static(&[0xAA; 20]),
			sample_rate: 16000,
			channels: 1,
		},
		pts: 16000,
	};
	provider.tx.send(audio).expect("broadcast audio");

	let audio_pkt = tokio::time::timeout(
		std::time::Duration::from_millis(50),
		read_channel_first_packet(&mut client, 2, std::time::Duration::from_millis(50)),
	)
	.await
	.expect("outer timeout must not elapse before inner returns")
	.expect("notify path must dispatch first audio frame within 50ms of append_track");

	assert!(audio_pkt.len() >= 12, "audio RTP header too short");
	let audio_pt = audio_pkt[1] & 0x7F;
	assert_eq!(audio_pt, 97, "audio PT must be 97 (AAC), got {audio_pt}");

	cancel.cancel();
}
