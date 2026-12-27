//! Captured packets through the real reader, [`CameraProvider`] and RTSP server, read back from the
//! socket of a client.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
use bairelay_neolink_core::bcmedia::model::{BcMedia, BcMediaIframe, BcMediaPframe};
use bairelay_rtsp::codec::AudioCodec;
use bairelay_rtsp::codec::nal::{H264NalType, H265NalType};
use bairelay_rtsp::sdp::AudioParams;
use bairelay_rtsp::server::{RtspServer, ServerConfig};
use bairelay_rtsp::url::StreamKind;
use bytes::BytesMut;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::camera::CameraHandle;
use crate::camera_provider::CameraProvider;
use crate::config::test_helpers::minimal_camera_config;
use crate::stream_source::StreamSource;

/// H.265 and AAC: a keyframe, a P-frame and a sound packet.
fn argus_capture() -> Vec<BcMedia> {
	let keyframe = (0..5).map(|i| format!("argus2_iframe_{i}"));
	let mut packets = capture(keyframe.chain((0..18).map(|i| format!("argus2_pframe_{i}"))));
	let [
		BcMedia::Iframe(first),
		BcMedia::Pframe(second),
		BcMedia::Aac(_),
	] = &mut packets[..]
	else {
		panic!("{packets:?}");
	};
	// The camera sent them at different times.
	second.microseconds = first.microseconds + 50_000;
	packets
}

/// Joins the samples, which are pieces of one capture, and decodes the packets in it.
fn capture(samples: impl Iterator<Item = String>) -> Vec<BcMedia> {
	let dir = concat!(
		env!("CARGO_MANIFEST_DIR"),
		"/crates/core/src/bcmedia/samples"
	);
	let mut bytes = BytesMut::new();
	for sample in samples {
		bytes.extend(std::fs::read(format!("{dir}/{sample}.raw")).unwrap());
	}
	let mut packets = vec![];
	while !bytes.is_empty() {
		packets.push(BcMedia::deserialize(&mut bytes).unwrap());
	}
	packets
}

/// An RTSP client over TCP. The server ends with it.
struct Client {
	stream: BufReader<TcpStream>,
	url: String,
	session: String,
	_server: DropGuard,
}

#[derive(Default)]
struct Received {
	video: Vec<AccessUnit>,
	audio: Vec<Packet>,
}

struct AccessUnit {
	timestamp: u32,
	nal_types: Vec<u8>,
	at: Instant,
}

struct Packet {
	track: u8,
	marker: bool,
	payload_type: u8,
	timestamp: u32,
	payload: Vec<u8>,
}

impl Client {
	async fn connect(source: &Arc<StreamSource>) -> Self {
		let cancel = CancellationToken::new();
		let handle = CameraHandle::new(minimal_camera_config("cam"), cancel.clone(), None);
		handle.insert_stream_source_for_test(StreamKind::Main, Arc::clone(source));
		handle.set_driver_for_test(FakeCameraBuilder::new().build());
		let cameras = HashMap::from([("cam".to_string(), Arc::new(handle))]);
		let provider = Arc::new(CameraProvider::new(Arc::new(cameras)));

		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let config = ServerConfig {
			realm: "test".to_string(),
			users: vec![],
			tls: None,
			max_connections: 1,
		};
		let server = RtspServer::serve_with_listener(listener, config, provider, cancel.clone());
		tokio::spawn(server);
		Self {
			stream: BufReader::new(TcpStream::connect(addr).await.unwrap()),
			url: format!("rtsp://{addr}/cam"),
			session: String::new(),
			_server: cancel.drop_guard(),
		}
	}

	/// Returns the head of the response.
	async fn request(&mut self, method: &str, track: &str, headers: &str) -> String {
		let (url, session) = (&self.url, &self.session);
		let request =
			format!("{method} {url}{track} RTSP/1.0\r\nCSeq: 1\r\n{session}{headers}\r\n");
		self.stream.write_all(request.as_bytes()).await.unwrap();
		let mut head = String::new();
		while !head.ends_with("\r\n\r\n") {
			let read = self.stream.read_line(&mut head).await.unwrap();
			assert_ne!(read, 0, "{method}: {head}");
		}
		assert!(head.starts_with("RTSP/1.0 200"), "{method}: {head}");
		head
	}

	/// Returns the SDP. From then on the client gets every packet that the camera sends.
	async fn play(&mut self, source: &StreamSource) -> String {
		let head = self.request("DESCRIBE", "", "").await;
		let length = head
			.lines()
			.find_map(|l| l.strip_prefix("Content-Length: "));
		let mut sdp = vec![0; length.unwrap().parse().unwrap()];
		self.stream.read_exact(&mut sdp).await.unwrap();
		for (track, channels) in [("/trackID=0", "0-1"), ("/trackID=1", "2-3")] {
			let transport = format!("Transport: RTP/AVP/TCP;unicast;interleaved={channels}\r\n");
			let head = self.request("SETUP", track, &transport).await;
			let session = head.lines().find(|l| l.starts_with("Session: "));
			self.session = format!("{}\r\n", session.unwrap().split(';').next().unwrap());
		}
		self.request("PLAY", "", "").await;
		while source.subscribers() != 2 {
			sleep(Duration::from_millis(1)).await;
		}
		String::from_utf8(sdp).unwrap()
	}

	async fn read_packet(&mut self) -> Packet {
		let mut frame = [0; 4];
		self.stream.read_exact(&mut frame).await.unwrap();
		let [b'$', channel, length @ ..] = frame else {
			panic!("not an interleaved frame: {frame:?}");
		};
		let mut packet = vec![0; u16::from_be_bytes(length).into()];
		self.stream.read_exact(&mut packet).await.unwrap();
		Packet {
			track: channel / 2,
			marker: packet[1] & 0x80 != 0,
			payload_type: packet[1] & 0x7f,
			timestamp: u32::from_be_bytes(packet[4..8].try_into().unwrap()),
			payload: packet.split_off(12),
		}
	}

	async fn receive(&mut self, nal_type: NalType, done: impl Fn(&Received) -> bool) -> Received {
		let mut received = Received::default();
		let mut nal_types = vec![];
		let read = async {
			while !done(&received) {
				let packet = self.read_packet().await;
				if packet.track == 1 {
					received.audio.push(packet);
					continue;
				}
				nal_types.extend(nal_type(&packet.payload));
				if packet.marker {
					received.video.push(AccessUnit {
						timestamp: packet.timestamp,
						nal_types: std::mem::take(&mut nal_types),
						at: Instant::now(),
					});
				}
			}
		};
		let in_time = timeout(Duration::from_secs(20), read).await.is_ok();
		let (video, audio) = (received.video.len(), received.audio.len());
		assert!(
			in_time,
			"got only {video} access units and {audio} sound packets"
		);
		received
	}
}

/// The type of the NAL unit that starts in an RTP payload.
type NalType = fn(&[u8]) -> Option<u8>;

fn h264_nal_type(payload: &[u8]) -> Option<u8> {
	const FU_A: u8 = 28;
	match H264NalType::from_header_byte(payload[0]) {
		FU_A => (payload[1] & 0x80 != 0).then_some(payload[1] & 0x1f),
		nal_type => Some(nal_type),
	}
}

fn h265_nal_type(payload: &[u8]) -> Option<u8> {
	const FU: u8 = 49;
	match H265NalType::from_header_byte(payload[0]) {
		FU => (payload[2] & 0x80 != 0).then_some(payload[2] & 0x3f),
		nal_type => Some(nal_type),
	}
}

#[tokio::test]
async fn a_client_gets_picture_and_sound_as_the_camera_sent_them() {
	let swann = capture((0..10).map(|i| format!("video_stream_swan_{i:02}")));
	for (packets, sdp_lines, nal_type, video, payload_type) in [
		(
			swann,
			&[
				"H264/90000",
				"sprop-parameter-sets=",
				"a=rtpmap:0 PCMU/8000",
			][..],
			h264_nal_type as NalType,
			vec![(0, 5), (11_250, 5), (16_830, 1), (22_500, 1)],
			0,
		),
		(
			argus_capture(),
			&[
				"H265/90000",
				"sprop-vps=",
				"sprop-sps=",
				"sprop-pps=",
				"mpeg4-generic/16000/1",
			],
			h265_nal_type,
			vec![(0, 19), (4_500, 19), (9_000, 1)],
			97,
		),
	] {
		let (source, camera) = StreamSource::start_fed_for_test(Duration::MAX);
		let send = || packets.iter().for_each(|p| camera.send(p.clone()).unwrap());
		send();
		source.await_sdp_ready(Duration::MAX).await.unwrap();
		// As in a pacer that still holds the keyframe: else the time until PLAY would count.
		let (last_frame, due) = (
			source.last_frame(),
			Instant::now() + Duration::from_secs(60),
		);
		let keyframe = last_frame.video_snapshot().unwrap().captured_pts_90khz;
		last_frame.set_live_pts(due, keyframe);
		let mut client = Client::connect(&source).await;
		let sdp = client.play(&source).await;
		for line in sdp_lines {
			assert!(sdp.contains(line), "{line}: {sdp}");
		}

		// Again, live. The camera's clock steps back, which counts as no time.
		send();
		let sounds = packets
			.iter()
			.filter(|p| matches!(p, BcMedia::Aac(_) | BcMedia::Adpcm(_)));
		let sounds = sounds.count();
		let received = client
			.receive(nal_type, |r| {
				r.video.len() == video.len() && r.audio.len() == sounds
			})
			.await;

		// The first one is the stored keyframe. The parameter sets go out in the SDP only: ffmpeg
		// would pack them into an AP, which go2rtc cannot read.
		let first = received.video[0].timestamp;
		let got = received.video.iter().map(|unit| {
			assert!(
				unit.nal_types.iter().all(|t| *t == unit.nal_types[0]),
				"{:?}",
				unit.nal_types
			);
			(unit.timestamp - first, unit.nal_types[0])
		});
		assert_eq!(got.collect::<Vec<_>>(), video);
		for (i, sound) in received.audio.iter().enumerate() {
			assert_eq!(sound.payload_type, payload_type);
			let samples = if payload_type == 0 {
				sound.payload.len()
			} else {
				1024
			};
			assert_eq!(sound.timestamp as usize, (sounds + i) * samples);
		}
	}
}

#[tokio::test]
async fn a_gap_is_filled_and_the_stream_goes_on_with_a_keyframe() {
	const IDR: u8 = H265NalType::IDR_W_RADL;
	const TRAIL_R: u8 = 1;

	let packets = argus_capture();
	let (source, camera) = StreamSource::start_fed_for_test(Duration::from_millis(300));
	for packet in &packets {
		camera.send(packet.clone()).unwrap();
	}
	let mut client = Client::connect(&source).await;
	client.play(&source).await;

	let mut clock = 0;
	let mut send = |index: usize| {
		let mut packet = packets[index].clone();
		if let BcMedia::Iframe(BcMediaIframe { microseconds, .. })
		| BcMedia::Pframe(BcMediaPframe { microseconds, .. }) = &mut packet
		{
			*microseconds += clock;
		}
		clock += 100_000;
		camera.send(packet).unwrap();
	};
	let camera = async {
		send(0);
		send(1);
		sleep(Duration::from_millis(2_500)).await;
		// The backlog: the end of the old GOP and a new one, behind the replays.
		for index in [1, 1, 0, 1, 1, 1] {
			send(index);
		}
	};
	let is_pframe = |unit: &&AccessUnit| unit.nal_types[0] == TRAIL_R;
	// Read in parallel: frames that wait in the TCP buffer would hide a gap on the wire.
	let ((), received) = tokio::join!(
		camera,
		client.receive(h265_nal_type, |r| r.video.iter().filter(is_pframe).count()
			== 4)
	);

	let video = received.video;
	let longest = video.windows(2).map(|w| w[1].at - w[0].at).max().unwrap();
	assert!(longest < Duration::from_secs(2), "{longest:?}");
	let timestamps = video.iter().map(|unit| unit.timestamp).collect::<Vec<_>>();
	assert!(timestamps.is_sorted_by(|a, b| a < b), "{timestamps:?}");
	let mut types = video
		.iter()
		.map(|unit| unit.nal_types[0])
		.collect::<Vec<_>>();
	types.dedup_by(|a, b| (*a, *b) == (IDR, IDR));
	assert_eq!(types, [IDR, TRAIL_R, IDR, TRAIL_R, TRAIL_R, TRAIL_R]);
}

#[tokio::test]
async fn a_player_that_waits_for_a_sound_that_is_gone_is_disconnected() {
	let [keyframe, BcMedia::Pframe(pframe), _] = &argus_capture()[..] else {
		panic!("not a keyframe, a P-frame and a sound packet");
	};
	let (source, camera) = StreamSource::start_fed_for_test(Duration::from_secs(60));
	camera.send(keyframe.clone()).unwrap();
	source
		.await_sdp_ready(Duration::from_secs(1))
		.await
		.unwrap();
	let mut remembered = source.sdp_params();
	remembered.audio = Some(AudioParams {
		codec: AudioCodec::Aac,
		sample_rate: 16_000,
		channels: 1,
		asc_hex: Some("1408".to_string()),
	});
	source.set_sdp_params_for_test(remembered);
	let mut client = Client::connect(&source).await;
	assert!(client.play(&source).await.contains("m=audio"));

	for step in 0..=40 {
		let mut pframe = pframe.clone();
		pframe.microseconds += step * 100_000;
		camera.send(BcMedia::Pframe(pframe)).unwrap();
	}
	let mut rest = vec![];
	let end = client.stream.read_to_end(&mut rest);
	timeout(Duration::from_secs(5), end).await.unwrap().unwrap();
	assert!(source.is_alive(), "the camera's stream goes on for others");
	assert!(source.sdp_params().audio.is_none());
}
