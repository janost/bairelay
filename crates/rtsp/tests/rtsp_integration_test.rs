mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rtsp_types::StatusCode::{Ok as OK, Unauthorized, UnsupportedTransport};
use rtsp_types::headers::{SESSION, TRANSPORT, WWW_AUTHENTICATE};
use rtsp_types::{Data, HeaderName, Message, ParseError, Response, StatusCode};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::broadcast;
use tokio::time::timeout;

use bairelay_rtsp::codec::VideoCodec;
use bairelay_rtsp::provider::{AudioPayload, Frame};
use bairelay_rtsp::rtsp::auth::{UserCred, digest_response, digest_response_no_qop};
use bairelay_rtsp::server::{ClientAuthMode, TlsConfig};
use common::{MockCamera, TestCa, connect_tls, spawn_server};

const WAIT: Duration = Duration::from_secs(5);

trait Stream: AsyncRead + AsyncWrite + Unpin {}
impl<S: AsyncRead + AsyncWrite + Unpin> Stream for S {}

struct Client {
	stream: Box<dyn Stream>,
	buf: Vec<u8>,
	/// Interleaved packets that came before a reply.
	packets: Vec<Data<Vec<u8>>>,
	cseq: u32,
}

impl Client {
	fn new(stream: impl Stream + 'static) -> Self {
		Self {
			stream: Box::new(stream),
			buf: Vec::new(),
			packets: Vec::new(),
			cseq: 0,
		}
	}

	/// Skips empty `headers`.
	async fn request(&mut self, method: &str, uri: &str, headers: &[&str]) -> Response<Vec<u8>> {
		self.cseq += 1;
		let mut request = format!("{method} {uri} RTSP/1.0\r\nCSeq: {}\r\n", self.cseq);
		for header in headers.iter().filter(|h| !h.is_empty()) {
			request.push_str(&format!("{header}\r\n"));
		}
		request.push_str("\r\n");
		self.stream.write_all(request.as_bytes()).await.unwrap();
		loop {
			match self.read_message().await {
				Message::Response(response) => return response,
				Message::Data(packet) => self.packets.push(packet),
				Message::Request(request) => panic!("the server sent {request:?}"),
			}
		}
	}

	/// The next packet on an interleaved channel.
	async fn packet(&mut self, channel: u8) -> Vec<u8> {
		loop {
			let found = self.packets.iter().position(|p| p.channel_id() == channel);
			if let Some(i) = found {
				return self.packets.remove(i).into_body();
			}
			match self.read_message().await {
				Message::Data(packet) => self.packets.push(packet),
				other => panic!("no request waits for {other:?}"),
			}
		}
	}

	async fn read_message(&mut self) -> Message<Vec<u8>> {
		loop {
			match Message::parse(&self.buf) {
				Ok((message, len)) => {
					self.buf.drain(..len);
					return message;
				}
				Err(ParseError::Incomplete(_)) => {}
				Err(e) => panic!("{e:?}: {:?}", String::from_utf8_lossy(&self.buf)),
			}
			let read = timeout(WAIT, self.stream.read_buf(&mut self.buf)).await;
			let n = read.expect("the server sends nothing").unwrap();
			assert!(n > 0, "the server closed the connection");
		}
	}
}

fn header(response: &Response<Vec<u8>>, name: &HeaderName) -> String {
	let value = response.header(name);
	let value = value.unwrap_or_else(|| panic!("no {name} in {response:?}"));
	value.as_str().to_string()
}

fn session_of(setup: &Response<Vec<u8>>) -> String {
	let value = header(setup, &SESSION);
	format!("Session: {}", value.split(';').next().unwrap())
}

/// The value of `key=` or `key="` in a header.
fn param(header: &str, key: &str) -> String {
	let (_, rest) = header.split_once(&format!("{key}=")).unwrap();
	let value = rest.trim_start_matches('"');
	let end = value.find(['"', ';', ',']).unwrap_or(value.len());
	value[..end].to_string()
}

fn video_frame() -> Frame {
	Frame::Video {
		codec: VideoCodec::H264,
		nals: vec![Bytes::from_static(&[0x65, 0xAA, 0xBB, 0xCC])],
		pts_90khz: 9000,
		keyframe: true,
	}
}

fn audio_frame() -> Frame {
	Frame::Audio {
		payload: AudioPayload::Aac {
			au_data: Bytes::from_static(&[0xAA; 20]),
			sample_rate: 16_000,
		},
		pts: 16_000,
	}
}

/// Waits until PLAY has started both send loops of every session. A frame sent before that is lost.
async fn send_loops_running(frames: &broadcast::Sender<Frame>, sessions: usize) {
	timeout(WAIT, async {
		while frames.receiver_count() != 2 * sessions {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("each playing session has one receiver per send loop");
}

const TCP_VIDEO: &str = "Transport: RTP/AVP/TCP;unicast;interleaved=0-1";
const TCP_AUDIO: &str = "Transport: RTP/AVP/TCP;unicast;interleaved=2-3";
const UDP: &str = "Transport: RTP/AVP;unicast;client_port={port}-{port}";
const UDP_NAMED: &str = "Transport: RTP/AVP/UDP;unicast;client_port={port}-{port}";
const MULTICAST: &str = "Transport: RTP/AVP;multicast";
const BACKCHANNEL: &str = "Require: www.onvif.org/ver20/backchannel";

struct Player {
	name: &'static str,
	is_tls: bool,
	qop: bool,
	/// The camera sends them between the last SETUP and PLAY.
	frames_before_play: usize,
	requests: &'static [PlayerRequest],
}

/// Method, path behind `/cam1`, the path that the login signs, header, status of the reply.
type PlayerRequest = (
	&'static str,
	&'static str,
	&'static str,
	&'static str,
	StatusCode,
);

/// Recorded between this server and ffmpeg 9.1, GStreamer 1.28, openRTSP 2026.06.24 (live555, the
/// library of VLC) and go2rtc 1.11.
const PLAYERS: [Player; 6] = [
	Player {
		name: "ffmpeg -rtsp_transport tcp",
		is_tls: false,
		qop: true,
		frames_before_play: 0,
		requests: &[
			("OPTIONS", "", "", "", OK),
			("DESCRIBE", "", "", "", Unauthorized),
			("DESCRIBE", "", "", "", OK),
			("SETUP", "/trackID=0", "/trackID=0", TCP_VIDEO, OK),
			("SETUP", "/trackID=1", "/trackID=1", TCP_AUDIO, OK),
			("PLAY", "/", "/", "Range: npt=0.000-", OK),
			("TEARDOWN", "/", "/", "", OK),
		],
	},
	Player {
		name: "ffmpeg",
		is_tls: false,
		qop: true,
		frames_before_play: 0,
		requests: &[
			("OPTIONS", "", "", "", OK),
			("DESCRIBE", "", "", "", Unauthorized),
			("DESCRIBE", "", "", "", OK),
			("SETUP", "/trackID=0", "/trackID=0", UDP_NAMED, OK),
			("SETUP", "/trackID=1", "/trackID=1", UDP_NAMED, OK),
			("PLAY", "/", "/", "Range: npt=0.000-", OK),
			("TEARDOWN", "/", "/", "", OK),
		],
	},
	Player {
		name: "GStreamer, 3 s in PAUSED at 25 frames per second",
		is_tls: false,
		qop: false,
		frames_before_play: 75,
		requests: &[
			("OPTIONS", "", "", "", OK),
			("DESCRIBE", "", "", "", Unauthorized),
			("DESCRIBE", "", "", "", OK),
			("SETUP", "/trackID=0", "/trackID=0", UDP, OK),
			("SETUP", "/trackID=1", "/trackID=1", UDP, OK),
			("PLAY", "/", "/", "Range: npt=now-", OK),
			("PAUSE", "/", "/", "", OK),
			("TEARDOWN", "/", "/", "", OK),
		],
	},
	Player {
		name: "GStreamer over TLS",
		is_tls: true,
		qop: false,
		frames_before_play: 0,
		requests: &[
			("OPTIONS", "", "", "", OK),
			("DESCRIBE", "", "", "", Unauthorized),
			("DESCRIBE", "", "", "", OK),
			(
				"SETUP",
				"/trackID=0",
				"/trackID=0",
				UDP,
				UnsupportedTransport,
			),
			(
				"SETUP",
				"/trackID=0",
				"/trackID=0",
				MULTICAST,
				UnsupportedTransport,
			),
			("SETUP", "/trackID=0", "/trackID=0", TCP_VIDEO, OK),
			("SETUP", "/trackID=1", "/trackID=1", TCP_AUDIO, OK),
			("PLAY", "/", "/", "Range: npt=now-", OK),
			("PAUSE", "/", "/", "", OK),
			("TEARDOWN", "/", "/", "", OK),
		],
	},
	Player {
		name: "openRTSP -v",
		is_tls: false,
		qop: false,
		frames_before_play: 0,
		requests: &[
			("OPTIONS", "", "", "", OK),
			("DESCRIBE", "", "", "", Unauthorized),
			("DESCRIBE", "", "", "", OK),
			("SETUP", "/trackID=0", "/", UDP, OK),
			("PLAY", "/", "/", "Range: npt=0.000-2.000", OK),
			("TEARDOWN", "/", "/", "", OK),
		],
	},
	Player {
		name: "go2rtc",
		is_tls: false,
		qop: false,
		frames_before_play: 0,
		requests: &[
			("DESCRIBE", "", "", BACKCHANNEL, Unauthorized),
			("DESCRIBE", "", "", BACKCHANNEL, OK),
			("SETUP", "/trackID=1", "/trackID=1", TCP_AUDIO, OK),
			("SETUP", "/trackID=0", "/trackID=0", TCP_VIDEO, OK),
			("PLAY", "/", "/", BACKCHANNEL, OK),
			("TEARDOWN", "/", "/", BACKCHANNEL, OK),
		],
	},
];

/// `challenge` is the `WWW-Authenticate` header, Digest first.
fn login(challenge: &str, qop: bool, method: &str, uri: &str) -> String {
	let (realm, nonce) = (param(challenge, "realm"), param(challenge, "nonce"));
	let common = format!(
		r#"Authorization: Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{uri}""#
	);
	if qop {
		let (nc, cnonce) = ("00000001", "32cd9adaa1162422");
		let response = digest_response(
			"alice", &realm, "pw", method, uri, &nonce, nc, cnonce, "auth",
		);
		format!(
			r#"{common}, response="{response}", algorithm="MD5", qop="auth", cnonce="{cnonce}", nc={nc}"#
		)
	} else {
		let response = digest_response_no_qop("alice", &realm, "pw", method, uri, &nonce);
		format!(r#"{common}, response="{response}""#)
	}
}

#[tokio::test]
async fn clients_from_options_to_play() {
	let ca = TestCa::new();
	for player in PLAYERS {
		let camera = MockCamera::new();
		let alice = UserCred {
			name: "alice".into(),
			password: "pw".into(),
		};
		let tls = player.is_tls.then(|| {
			let server = ca.identity("localhost");
			TlsConfig::build(server.chain, server.key, ClientAuthMode::None).unwrap()
		});
		let addr = spawn_server(camera.clone(), vec![alice], tls).await;
		let (scheme, mut client) = if player.is_tls {
			let stream = connect_tls(addr, &ca, None).await.unwrap();
			("rtsps", Client::new(stream))
		} else {
			("rtsp", Client::new(TcpStream::connect(addr).await.unwrap()))
		};

		let stream = format!("{scheme}://{addr}/cam1");
		let mut challenge: Option<String> = None;
		let mut session = String::new();
		let mut tracks = Vec::new();
		for &(method, path, signed, extra, status) in player.requests {
			let case = format!("{}, {method} {path} {extra}", player.name);
			if method == "PLAY" {
				for _ in 0..player.frames_before_play {
					camera.frames.send(video_frame()).unwrap();
				}
			}
			let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
			let extra = extra.replace("{port}", &udp.local_addr().unwrap().port().to_string());
			let login = challenge.as_ref().map_or(String::new(), |challenge| {
				login(challenge, player.qop, method, &format!("{stream}{signed}"))
			});
			let uri = format!("{stream}{path}");
			let reply = client
				.request(method, &uri, &[&extra, &session, &login])
				.await;
			assert_eq!(reply.status(), status, "{case}");
			match (method, status) {
				(_, Unauthorized) => challenge = Some(header(&reply, &WWW_AUTHENTICATE)),
				("SETUP", OK) => {
					session = session_of(&reply);
					tracks.push((path, header(&reply, &TRANSPORT), udp));
				}
				("PLAY", _) => {
					send_loops_running(&camera.frames, 1).await;
					camera.frames.send(video_frame()).unwrap();
					camera.frames.send(audio_frame()).unwrap();
					for (track, transport, udp) in &tracks {
						let packet = if transport.contains("interleaved=") {
							let channels = param(transport, "interleaved");
							let (rtp, _rtcp) = channels.split_once('-').unwrap();
							client.packet(rtp.parse().unwrap()).await
						} else {
							let mut packet = [0; 2048];
							let received = timeout(WAIT, udp.recv(&mut packet)).await;
							let len = received.expect("no UDP packet").unwrap();
							packet[..len].to_vec()
						};
						let payload_type = if *track == "/trackID=0" { 96 } else { 97 };
						assert_eq!(packet[1] & 0x7F, payload_type, "{case}, {track}");
						let ssrc = u32::from_be_bytes(packet[8..12].try_into().unwrap());
						let promised = param(transport, "ssrc");
						assert_eq!(format!("{ssrc:08X}"), promised, "{case}, {track}");
					}
				}
				_ => {}
			}
		}
	}
}

#[tokio::test]
async fn multi_client_fanout() {
	let camera = MockCamera::new();
	let addr = spawn_server(camera.clone(), vec![], None).await;
	let uri = format!("rtsp://{addr}/cam1");
	let rtp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
	let udp = UDP.replace("{port}", &rtp.local_addr().unwrap().port().to_string());
	let mut clients = Vec::new();
	for transport in [&udp, TCP_VIDEO] {
		let mut client = Client::new(TcpStream::connect(addr).await.unwrap());
		let setup = client.request("SETUP", &uri, &[transport]).await;
		let play = client.request("PLAY", &uri, &[&session_of(&setup)]).await;
		assert_eq!(play.status(), OK);
		clients.push(client);
	}
	let subscriptions = async |count| {
		timeout(WAIT, async {
			while Arc::strong_count(&camera.guard) - 1 != count {
				tokio::time::sleep(Duration::from_millis(1)).await;
			}
		})
		.await
		.unwrap_or_else(|_| panic!("there are never {count} subscriptions"));
	};
	subscriptions(2).await;
	send_loops_running(&camera.frames, 2).await;
	camera.frames.send(video_frame()).unwrap();
	let received = timeout(WAIT, rtp.recv(&mut [0; 2048])).await;
	received.expect("no UDP packet").unwrap();
	clients[1].packet(0).await;

	// The subscription ends with the RTSP connection, also when the media goes over UDP.
	drop(clients.remove(0));
	subscriptions(1).await;
	camera.frames.send(video_frame()).unwrap();
	clients[0].packet(0).await;
	drop(clients);
	subscriptions(0).await;
}

#[tokio::test]
async fn late_audio_setup_is_picked_up_by_running_session() {
	let camera = MockCamera::new();
	let addr = spawn_server(camera.clone(), vec![], None).await;
	let uri = format!("rtsp://{addr}/cam1");
	let mut client = Client::new(TcpStream::connect(addr).await.unwrap());

	let setup = client.request("SETUP", &uri, &[TCP_VIDEO]).await;
	let session = session_of(&setup);
	let play = client.request("PLAY", &uri, &[&session]).await;
	assert_eq!(play.status(), OK);
	// The packet proves that the send loops read the channel.
	send_loops_running(&camera.frames, 1).await;
	camera.frames.send(video_frame()).unwrap();
	client.packet(0).await;

	let audio = format!("{uri}/trackID=1");
	let setup = client
		.request("SETUP", &audio, &[TCP_AUDIO, &session])
		.await;
	assert_eq!(setup.status(), OK);
	camera.frames.send(audio_frame()).unwrap();
	assert_eq!(client.packet(2).await[1] & 0x7F, 97);
}
