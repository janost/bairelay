use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use rtsp_types::StatusCode;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::{Mutex, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::log_limit::LogLimit;
use crate::log_limited;
use crate::provider::{StreamProvider, SubscriptionHandle};
use crate::rtsp::auth::{Nonce, UserCred};
use crate::server::registry::SessionRegistry;
use crate::server::udp_pool::UdpPortPool;

/// What all connections of a listener share.
pub(crate) struct ServerState {
	pub provider: Arc<dyn StreamProvider>,
	pub users: Vec<UserCred>,
	pub realm: String,
	pub udp_pool: Arc<UdpPortPool>,
	pub bind_ip: IpAddr,
	pub is_tls: bool,
	pub log_limit: LogLimit,
}

pub(crate) struct ConnectionState {
	pub server: Arc<ServerState>,
	pub current_nonce: Mutex<Nonce>,
	pub sessions: Arc<SessionRegistry>,
	/// UDP media goes to this host.
	pub peer: SocketAddr,
	/// Source address of UDP media when the listener is bound to a wildcard: firewalls drop RTP
	/// that does not come from the address of the RTSP connection.
	pub local: SocketAddr,
	pub writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>>,
	/// Closes the connection. A send loop that ends by itself cancels it, so that the player
	/// reconnects.
	pub closing: CancellationToken,
}

impl ConnectionState {
	/// See [`LogLimit::due`].
	fn due(&self, kind: &str) -> Option<u64> {
		self.server.log_limit.due(self.peer.ip(), kind)
	}
}

const MAX_REQUEST_BYTES: usize = 64 * 1024;

/// Limits how long a captured `Authorization` can be replayed.
const NONCE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

/// Limits each connection to one password guess per second.
const LOGIN_REFUSED_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

/// ffmpeg opens the second one when no UDP packet arrives and it goes on over TCP.
const MAX_SESSIONS: usize = 2;

/// Time that a connection without a session has for each next request, so that a silent client does
/// not hold an accept slot.
const INITIAL_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// `peer` and `local` come from the bare TCP socket: a TLS stream does not expose them.
#[tracing::instrument(skip_all, fields(peer = %peer.ip().to_canonical(), tls = server.is_tls))]
pub(crate) async fn handle_connection<S>(
	stream: S,
	server: Arc<ServerState>,
	peer: SocketAddr,
	local: SocketAddr,
	cancel: CancellationToken,
) where
	S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let (mut read_half, write_half) = tokio::io::split(stream);
	let state = ConnectionState {
		server,
		current_nonce: Mutex::new(Nonce::random()),
		sessions: Arc::new(SessionRegistry::new()),
		peer: canonical(peer),
		local: canonical(local),
		writer: Arc::new(Mutex::new(Box::new(write_half))),
		closing: cancel.child_token(),
	};

	let mut buf = Vec::with_capacity(4096);
	let mut keepalive_ticker = tokio::time::interval(std::time::Duration::from_secs(5));
	keepalive_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	let mut last_activity = tokio::time::Instant::now();
	let mut last_tick = last_activity;
	loop {
		let pre_session = state.sessions.is_empty();
		let deadline = last_activity + INITIAL_REQUEST_TIMEOUT;
		tokio::select! {
			_ = tokio::time::sleep_until(deadline), if pre_session => {
				tracing::debug!(
					"closing a connection with no session after {} s without a request",
					INITIAL_REQUEST_TIMEOUT.as_secs()
				);
				break;
			}
			tick = keepalive_ticker.tick() => {
				state.sessions.touch_alive(last_tick);
				last_tick = tick;
				let lost = state.sessions.sweep_expired(std::time::Duration::from_secs(30));
				for camera in &lost {
					tracing::info!(camera, "no keepalive from the player for 30 s; its session ends");
				}
				// Not left to the deadline above, which blames a slow-loris.
				if !lost.is_empty() && state.sessions.is_empty() {
					break;
				}
			}
			_ = state.closing.cancelled() => {
				tracing::debug!("closing connection: a stream ended or the server shuts down");
				break;
			}
			result = read_once_or_more(&mut read_half, &mut buf) => {
				match result {
					Ok(0) => {
						tracing::debug!("connection closed by peer");
						break;
					}
					Ok(_) => {
						if !process_buffered(&state, &mut buf, &mut last_activity).await {
							break;
						}
					}
					Err(e) => {
						tracing::debug!(error = %e, "read error");
						break;
					}
				}
			}
		}
	}

	// The send loops hold the registry too, so clear it to release the wake locks.
	state.sessions.clear();
}

/// A dual-stack `[::]` listener reports IPv4 clients as `::ffff:a.b.c.d`. SDP and the UDP sockets
/// need the plain IPv4 form.
fn canonical(mut addr: SocketAddr) -> SocketAddr {
	addr.set_ip(addr.ip().to_canonical());
	addr
}

async fn read_once_or_more<R>(read_half: &mut R, buf: &mut Vec<u8>) -> io::Result<usize>
where
	R: AsyncRead + Unpin,
{
	let mut tmp = [0u8; 4096];
	let n = read_half.read(&mut tmp).await?;
	if n == 0 {
		return Ok(0);
	}
	buf.extend_from_slice(&tmp[..n]);
	Ok(n)
}

/// One `read()` can carry several pipelined requests. `false` means close the connection.
async fn process_buffered(
	state: &ConnectionState,
	buf: &mut Vec<u8>,
	last_activity: &mut tokio::time::Instant,
) -> bool {
	loop {
		match try_consume(buf) {
			Ok(Some(Inbound::Interleaved)) => {
				// RTCP receiver reports are the only keepalive of GStreamer and live555 over TCP.
				// Frames without a session do not extend the request deadline.
				state.sessions.touch_all();
			}
			Ok(Some(Inbound::Request(req_bytes))) => {
				if let Err(e) = dispatch_request(state, &req_bytes).await {
					log_limited!(
						state.due(&e.kind().to_string()),
						warn,
						error = %e,
						"request handler error"
					);
					return false;
				}
				*last_activity = tokio::time::Instant::now();
			}
			Ok(None) => {
				// A partial `$` frame is bounded by its u16 length; only a
				// partial request can grow without limit.
				if buf.first() != Some(&b'$') && buf.len() > MAX_REQUEST_BYTES {
					log_limited!(
						state.due("request buffer"),
						warn,
						"request buffer exceeded limit, closing"
					);
					return false;
				}
				return true;
			}
			Err(e) => {
				log_limited!(
					state.due("malformed"),
					warn,
					error = %e,
					"malformed RTSP request, closing"
				);
				let _ = respond(state, 0, StatusCode::BadRequest, &[], None).await;
				return false;
			}
		}
	}
}

#[derive(Debug, PartialEq, Eq)]
enum Inbound {
	/// A `$`-framed client packet (RFC 2326 §10.12), drained and not parsed.
	Interleaved,
	/// The bytes of one RTSP request, body included.
	Request(Vec<u8>),
}

/// `Ok(None)` means more bytes are needed.
fn try_consume(buf: &mut Vec<u8>) -> Result<Option<Inbound>, String> {
	// Some clients send stray CRLFs between messages as a keepalive.
	let blank = buf
		.iter()
		.take_while(|&&b| b == b'\r' || b == b'\n')
		.count();
	buf.drain(..blank);
	if buf.first() == Some(&b'$') {
		let Some(len) = buf.get(2..4) else {
			return Ok(None);
		};
		let total = 4 + usize::from(u16::from_be_bytes([len[0], len[1]]));
		if buf.len() < total {
			return Ok(None);
		}
		buf.drain(..total);
		return Ok(Some(Inbound::Interleaved));
	}
	// The first byte of a TLS handshake.
	if buf.first() == Some(&0x16) {
		return Err("not RTSP; a TLS client on the plain port?".into());
	}
	try_consume_request(buf).map(|r| r.map(Inbound::Request))
}

fn try_consume_request(buf: &mut Vec<u8>) -> Result<Option<Vec<u8>>, String> {
	if let Some(pos) = find_double_crlf(buf) {
		let end = pos + 4;
		let headers = &buf[..end];
		let body_len = parse_content_length(headers).unwrap_or(0);
		let total = end
			.checked_add(body_len)
			.ok_or_else(|| "request size overflows usize".to_string())?;
		if total > MAX_REQUEST_BYTES {
			return Err(format!(
				"request size {total} exceeds maximum {MAX_REQUEST_BYTES}"
			));
		}
		if buf.len() < total {
			return Ok(None);
		}
		let req_bytes: Vec<u8> = buf.drain(..total).collect();
		return Ok(Some(req_bytes));
	}
	Ok(None)
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
	buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(headers: &[u8]) -> Option<usize> {
	let s = std::str::from_utf8(headers).ok()?;
	for line in s.split("\r\n") {
		if let Some((name, value)) = line.split_once(':')
			&& name.eq_ignore_ascii_case("Content-Length")
		{
			return value.trim().parse().ok();
		}
	}
	None
}

/// An error tells the connection loop to close the socket.
#[tracing::instrument(skip_all)]
pub(crate) async fn dispatch_request(state: &ConnectionState, req_bytes: &[u8]) -> io::Result<()> {
	use crate::rtsp::message::{MessageError, RtspMethod, parse_request};

	let parsed = match parse_request(req_bytes) {
		Ok(p) => p,
		Err(MessageError::UnsupportedMethod { method, cseq }) => {
			tracing::debug!(method, "unsupported RTSP method");
			return respond(
				state,
				cseq,
				StatusCode::NotImplemented,
				&[("Public", PUBLIC_METHODS.to_string())],
				None,
			)
			.await;
		}
		Err(e) => {
			respond(state, 0, StatusCode::BadRequest, &[], None).await?;
			return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string()));
		}
	};

	if let Some(sid) = parsed.session.as_deref() {
		state.sessions.touch(sid);
	}

	let cseq = parsed.cseq;
	match parsed.method {
		RtspMethod::Options => handle_options(state, cseq).await,
		RtspMethod::GetParameter => handle_getparameter(state, cseq, &parsed).await,
		RtspMethod::SetParameter => handle_setparameter(state, cseq, &parsed).await,
		RtspMethod::Pause => handle_pause(state, cseq, &parsed).await,
		RtspMethod::Describe => handle_describe(state, cseq, &parsed).await,
		RtspMethod::Setup => handle_setup(state, cseq, &parsed).await,
		RtspMethod::Play => handle_play(state, cseq, &parsed).await,
		RtspMethod::Teardown => handle_teardown(state, cseq, &parsed).await,
	}
}

async fn respond(
	state: &ConnectionState,
	cseq: u32,
	status: StatusCode,
	headers: &[(&str, String)],
	body: Option<&[u8]>,
) -> io::Result<()> {
	let resp = crate::rtsp::message::build_response(status, cseq, headers, body);
	crate::server::transport::write_all_bounded(&state.writer, &resp).await
}

const PUBLIC_METHODS: &str =
	"OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN, GET_PARAMETER, SET_PARAMETER, PAUSE";

async fn handle_options(state: &ConnectionState, cseq: u32) -> io::Result<()> {
	respond(
		state,
		cseq,
		StatusCode::Ok,
		&[("Public", PUBLIC_METHODS.to_string())],
		None,
	)
	.await
}

/// An empty body is a keepalive. We have no settable parameters, so any other body gets 451.
async fn handle_setparameter(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	if parsed.has_body {
		return respond(state, cseq, StatusCode::ParameterNotUnderstood, &[], None).await;
	}
	handle_getparameter(state, cseq, parsed).await
}

async fn handle_getparameter(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	// Used as session keepalive; no body required.
	let mut extra = vec![];
	if let Some(sid) = &parsed.session {
		extra.push(("Session", format!("{sid};timeout=30")));
	}
	respond(state, cseq, StatusCode::Ok, &extra, None).await
}

async fn handle_pause(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let Some(sid) = &parsed.session else {
		return respond(state, cseq, StatusCode::BadRequest, &[], None).await;
	};
	let (status, extra) = match state
		.sessions
		.with_entry(sid, |e| e.shared.paused.store(true, Ordering::Relaxed))
	{
		Some(()) => (StatusCode::Ok, vec![("Session", sid.clone())]),
		None => (StatusCode::SessionNotFound, vec![]),
	};
	respond(state, cseq, status, &extra, None).await
}

async fn handle_describe(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let user = match require_user(state, parsed).await {
		Ok(user) => user,
		Err(headers) => {
			return respond(state, cseq, StatusCode::Unauthorized, &headers, None).await;
		}
	};

	let path = crate::url::uri_path(&parsed.uri);
	let Some(resolved) = crate::url::resolve(path) else {
		log_limited!(
			state.due("path"),
			info,
			path = ?clip(path),
			"no stream at this path (use main, sub or extern)"
		);
		return respond(state, cseq, StatusCode::NotFound, &[], None).await;
	};

	// Only for the SDP parameters; the real subscription happens in SETUP.
	let sub = match subscribe_with_extern_fallback(
		state,
		&resolved.camera,
		resolved.stream,
		user.as_deref(),
	)
	.await
	{
		Ok(s) => s,
		Err(e) => {
			let status = stream_error_status(state, &e, &resolved.camera, user.as_deref());
			return respond(state, cseq, status, &[], None).await;
		}
	};

	let sdp = crate::sdp::build(
		&sub.sdp_params,
		server_addr(state).ip(),
		generate_session_id_for_sdp(),
	);
	// Release the wake lock before the write.
	drop(sub);

	respond(
		state,
		cseq,
		StatusCode::Ok,
		&[
			("Content-Type", "application/sdp".to_string()),
			(
				"Content-Base",
				// Clients resolve `trackID=N` against this, so it must keep the camera path.
				if parsed.uri.ends_with('/') {
					parsed.uri.clone()
				} else {
					format!("{}/", parsed.uri)
				},
			),
		],
		Some(sdp.as_bytes()),
	)
	.await
}

fn server_addr(state: &ConnectionState) -> SocketAddr {
	let mut addr = state.local;
	if !state.server.bind_ip.is_unspecified() {
		addr.set_ip(state.server.bind_ip);
	}
	addr
}

/// RFC 4566 only asks for uniqueness, so Unix seconds will do.
fn generate_session_id_for_sdp() -> u64 {
	use std::time::{SystemTime, UNIX_EPOCH};
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.map(|d| d.as_secs())
		.unwrap_or(1)
}

/// Shortens text from the client for the log.
fn clip(text: &str) -> String {
	text.chars().take(64).collect()
}

/// Logs the reason, which the player does not show.
fn stream_error_status(
	state: &ConnectionState,
	error: &crate::provider::StreamError,
	camera: &str,
	user: Option<&str>,
) -> StatusCode {
	use crate::provider::StreamError;
	match error {
		StreamError::UnknownCamera => {
			log_limited!(
				state.due("camera name"),
				info,
				camera = ?clip(camera),
				"no camera with this name (names are case-sensitive)"
			);
			StatusCode::NotFound
		}
		StreamError::AccessDenied => {
			log_limited!(
				state.due(&format!("permission {camera}")),
				info,
				user,
				camera,
				"user may not view this camera"
			);
			StatusCode::Forbidden
		}
		StreamError::Unavailable(_) => {
			log_limited!(
				state.due(&format!("unavailable {camera}")),
				warn,
				camera, error = %error,
				"provider error"
			);
			StatusCode::ServiceUnavailable
		}
	}
}

/// `None` when no users are configured. The error is the headers of the 401. Comes before the checks
/// of path and track, so that a client without a login learns nothing from them.
async fn require_user(
	state: &ConnectionState,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> Result<Option<String>, Vec<(&'static str, String)>> {
	use crate::rtsp::auth::{
		AuthError, build_basic_challenge, build_digest_challenge, verify_basic, verify_digest,
	};
	if state.server.users.is_empty() {
		return Ok(None);
	}
	let nonce = state.current_nonce.lock().await.clone();
	// Offer Basic only under TLS. Basic that a client sends unasked over plain TCP is still
	// checked: the password is already on the wire.
	let challenge = |nonce: &Nonce, stale: bool| {
		let mut headers = vec![(
			"WWW-Authenticate",
			build_digest_challenge(&state.server.realm, nonce, stale),
		)];
		if state.server.is_tls {
			headers.push((
				"WWW-Authenticate",
				build_basic_challenge(&state.server.realm),
			));
		}
		headers
	};
	let Some(authz) = parsed.authorization.as_deref() else {
		return Err(challenge(&nonce, false));
	};
	let verified = if authz.to_ascii_lowercase().starts_with("basic ") {
		verify_basic(authz, &state.server.users)
	} else {
		verify_digest(
			authz,
			parsed.method.as_str(),
			&parsed.uri,
			&state.server.users,
			&state.server.realm,
			|n| n == nonce.value && !nonce.is_stale(NONCE_TTL),
		)
	};
	match verified {
		Ok(user) => Ok(Some(user.to_string())),
		Err(AuthError::StaleNonce) => {
			let fresh = Nonce::random();
			*state.current_nonce.lock().await = fresh.clone();
			Err(challenge(&fresh, true))
		}
		Err(AuthError::BadCredentials(user)) => {
			log_limited!(state.due("login"), warn, user = ?clip(&user), "RTSP login refused");
			tokio::time::sleep(LOGIN_REFUSED_PAUSE).await;
			Err(challenge(&nonce, false))
		}
		Err(_) => Err(challenge(&nonce, false)),
	}
}

async fn handle_setup(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	use crate::rtsp::session::random_hex_id;
	use crate::server::registry::{
		SessionClock, SessionEntry, SessionShared, TrackEntry, TrackKind,
	};

	let user = match require_user(state, parsed).await {
		Ok(user) => user,
		Err(headers) => {
			return respond(state, cseq, StatusCode::Unauthorized, &headers, None).await;
		}
	};

	let (path, track_id_num) = crate::url::split_track(crate::url::uri_path(&parsed.uri));
	let Some(resolved) = crate::url::resolve(path) else {
		log_limited!(
			state.due("path"),
			info,
			path = ?clip(path),
			"no stream at this path (use main, sub or extern)"
		);
		return respond(state, cseq, StatusCode::NotFound, &[], None).await;
	};
	// `sdp::build` numbers video 0 and audio 1. A URI without a track suffix means video.
	let kind = match track_id_num.unwrap_or(0) {
		0 => TrackKind::Video,
		1 => TrackKind::Audio,
		track => {
			log_limited!(
				state.due("track"),
				info,
				track,
				"no such track (video is 0, audio is 1)"
			);
			return respond(state, cseq, StatusCode::NotFound, &[], None).await;
		}
	};

	let Some(transport_header) = parsed.transport.as_deref() else {
		return respond(state, cseq, StatusCode::BadRequest, &[], None).await;
	};
	let transport_spec = match crate::rtsp::transport::parse(transport_header, state.server.is_tls)
	{
		Ok(t) => t,
		Err(e) => {
			log_limited!(
				state.due("transport"),
				info,
				reason = ?clip(&e.to_string()),
				"transport not supported"
			);
			return respond(state, cseq, StatusCode::UnsupportedTransport, &[], None).await;
		}
	};

	// Every refusal comes before `build_transport`, so that it binds no UDP port.
	let no_sound = || {
		log_limited!(
			state.due(&format!("no sound {}", resolved.camera)),
			info,
			camera = ?clip(&resolved.camera),
			"the camera sends no sound"
		);
		StatusCode::NotFound
	};
	let subscription = if let Some(sid) = &parsed.session {
		let refusal = state.sessions.with_entry(sid, |e| {
			if e.path != resolved {
				Some(StatusCode::AggregateOperationNotAllowed)
			} else if kind == TrackKind::Audio && !e.has_audio {
				Some(no_sound())
			} else if e.play.is_none() && e.has_track(kind) {
				// The send loop has taken the transport of this track.
				Some(StatusCode::MethodNotValidInThisState)
			} else {
				None
			}
		});
		// Never mint a session under an ID that the client chose.
		if let Some(status) = refusal.unwrap_or(Some(StatusCode::SessionNotFound)) {
			return respond(state, cseq, status, &[], None).await;
		}
		// The session already holds the wake lock.
		None
	} else {
		if state.sessions.len() >= MAX_SESSIONS {
			log_limited!(
				state.due("sessions"),
				info,
				"the connection already has {MAX_SESSIONS} sessions"
			);
			return respond(state, cseq, StatusCode::ServiceUnavailable, &[], None).await;
		}
		let subscription = match subscribe_with_extern_fallback(
			state,
			&resolved.camera,
			resolved.stream,
			user.as_deref(),
		)
		.await
		{
			Ok(s) => s,
			Err(e) => {
				let status = stream_error_status(state, &e, &resolved.camera, user.as_deref());
				return respond(state, cseq, status, &[], None).await;
			}
		};
		if kind == TrackKind::Audio && subscription.sdp_params.audio.is_none() {
			return respond(state, cseq, no_sound(), &[], None).await;
		}
		Some(subscription)
	};

	// The SETUP response promises this SSRC (RFC 2326 §12.39), so the RTP packets must carry it.
	let ssrc: u32 = rand::random();
	let (transport, transport_response) = match build_transport(state, transport_spec, ssrc).await {
		Ok(v) => v,
		Err(status) => {
			return respond(state, cseq, status, &[], None).await;
		}
	};
	let track = TrackEntry {
		kind,
		transport,
		ssrc,
		initial_seq: rand::random(),
		control_uri: parsed.uri.clone(),
	};

	let session_id = parsed.session.clone().unwrap_or_else(random_hex_id);
	// The entry must not keep `frames`: a receiver that nobody reads holds the last 64 frames.
	if let Some(SubscriptionHandle {
		frames,
		outdated,
		sdp_params,
		last_frame,
		guard,
	}) = subscription
	{
		let audio_rate = sdp_params.audio.as_ref().map_or(0, |a| a.sample_rate);
		let shared = Arc::new(SessionShared {
			outdated,
			tracks: std::sync::Mutex::new(vec![track]),
			clock: std::sync::Mutex::new(SessionClock::new(audio_rate)),
			..Default::default()
		});
		let (play, started) = oneshot::channel();
		let has_audio = sdp_params.audio.is_some();
		let span = tracing::error_span!("stream", camera = %resolved.camera);
		let entry = SessionEntry::new(
			Arc::clone(&shared),
			play,
			last_frame,
			guard,
			resolved,
			has_audio,
		);
		state.sessions.insert(session_id.clone(), entry);
		let session_task = crate::server::session_task::run(
			frames,
			shared,
			Arc::clone(&state.sessions),
			session_id.clone(),
			started,
			state.closing.clone(),
		);
		tokio::spawn(session_task.instrument(span));
	} else {
		state.sessions.set_track(&session_id, track);
	}

	respond(
		state,
		cseq,
		StatusCode::Ok,
		&[
			("Transport", transport_response),
			("Session", format!("{session_id};timeout=30")),
		],
		None,
	)
	.await
}

async fn build_transport(
	state: &ConnectionState,
	transport_spec: crate::rtsp::transport::TransportSpec,
	track_ssrc: u32,
) -> Result<(Arc<dyn crate::server::transport::Transport>, String), StatusCode> {
	use crate::rtsp::transport as transport_mod;
	match transport_spec {
		transport_mod::TransportSpec::TcpInterleaved {
			channel_rtp,
			channel_rtcp,
		} => {
			let t = crate::server::transport::TcpInterleavedTransport::new(
				Arc::clone(&state.writer),
				channel_rtp,
			);
			let response = transport_mod::build_tcp_response(channel_rtp, channel_rtcp, track_ssrc);
			Ok((Arc::new(t), response))
		}
		transport_mod::TransportSpec::UdpUnicast {
			client_rtp_port,
			client_rtcp_port,
		} => {
			use crate::server::transport::{UdpUnicastTransport, with_port};
			let t = UdpUnicastTransport::bind(
				server_addr(state),
				Arc::clone(&state.server.udp_pool),
				with_port(state.peer, client_rtp_port),
			)
			.await
			.map_err(|e| {
				log_limited!(
					state.due("UDP ports"),
					info,
					error = %e,
					"no UDP port pair could be bound"
				);
				// Players try TCP after a 461.
				StatusCode::UnsupportedTransport
			})?;
			let response = transport_mod::build_udp_response(
				client_rtp_port,
				client_rtcp_port,
				t.server_rtp_port(),
				t.server_rtcp_port(),
				track_ssrc,
			);
			Ok((Arc::new(t), response))
		}
	}
}

async fn handle_play(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let Some(sid) = &parsed.session else {
		return respond(state, cseq, StatusCode::BadRequest, &[], None).await;
	};
	let Some((play, last_frame, shared)) = state.sessions.with_entry(sid, |e| {
		(
			e.play.take(),
			Arc::clone(&e.last_frame),
			Arc::clone(&e.shared),
		)
	}) else {
		return respond(state, cseq, StatusCode::SessionNotFound, &[], None).await;
	};

	let mut headers: Vec<(&'static str, String)> =
		vec![("Session", sid.clone()), ("Range", "npt=now-".to_string())];
	let first = play.is_some();
	// `RTP-Info` must describe the same burst that the send loop replays. After a PAUSE nothing is
	// replayed, but ffmpeg starts its clocks again.
	let burst = if first || shared.paused.load(Ordering::Relaxed) {
		last_frame
			.video_snapshot()
			.filter(|b| !b.iframe_nals.is_empty())
	} else {
		None
	};
	let times = burst.as_ref().map(|burst| {
		let live = last_frame.live_pts().unwrap_or(burst.captured_pts_90khz);
		let mut clock = shared.clock.lock().expect("clock lock poisoned");
		clock.play(burst, live)
	});
	if first || times.is_some() {
		headers.push(("RTP-Info", rtp_info(&shared.tracks, times, first)));
	}
	respond(state, cseq, StatusCode::Ok, &headers, None).await?;
	// Only after the reply (RFC 2326 §10.5): ffmpeg drops `$` packets while it waits for it, and
	// the replayed IDR would be lost.
	shared.paused.store(false, Ordering::Relaxed);
	if let Some(play) = play {
		let _ = play.send(burst.zip(times.map(|(video, _)| video)));
	}
	Ok(())
}

/// RFC 2326 §12.33. Sound and picture start at different moments, so players need the `rtptime` of
/// both tracks for the same one. After a pause only the send loop knows the next `seq`.
fn rtp_info(
	tracks: &std::sync::Mutex<Vec<crate::server::registry::TrackEntry>>,
	times: Option<(u32, u32)>,
	first: bool,
) -> String {
	use crate::server::registry::TrackKind;
	let tracks = tracks.lock().expect("session tracks lock poisoned");
	tracks
		.iter()
		.map(|t| {
			let mut s = format!("url={}", t.control_uri);
			if first {
				s.push_str(&format!(";seq={}", t.initial_seq));
			}
			if let Some((video, audio)) = times {
				let rtptime = match t.kind {
					TrackKind::Video => video,
					TrackKind::Audio => audio,
				};
				s.push_str(&format!(";rtptime={rtptime}"));
			}
			s
		})
		.collect::<Vec<_>>()
		.join(",")
}

/// Some firmwares advertise an `Extern` stream that they do not serve, so fall back to `Sub`.
async fn subscribe_with_extern_fallback(
	state: &ConnectionState,
	camera: &str,
	kind: crate::url::StreamKind,
	user: Option<&str>,
) -> Result<crate::provider::SubscriptionHandle, crate::provider::StreamError> {
	let (provider, peer) = (&state.server.provider, state.peer.ip());
	match provider.subscribe(camera, kind, user, peer).await {
		Err(crate::provider::StreamError::Unavailable(_))
			if kind == crate::url::StreamKind::Extern =>
		{
			tracing::debug!(camera, "Extern stream unavailable, falling back to Sub");
			provider
				.subscribe(camera, crate::url::StreamKind::Sub, user, peer)
				.await
		}
		other => other,
	}
}

async fn handle_teardown(
	state: &ConnectionState,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let Some(sid) = &parsed.session else {
		return respond(state, cseq, StatusCode::BadRequest, &[], None).await;
	};
	let (status, extra) = if state.sessions.remove(sid) {
		(StatusCode::Ok, vec![("Session", sid.clone())])
	} else {
		(StatusCode::SessionNotFound, vec![])
	};
	respond(state, cseq, status, &extra, None).await
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn try_consume_request_returns_none_on_partial() {
		let mut buf = b"OPTIONS / RTSP/1.0\r\nCSeq: 1\r\n".to_vec();
		assert_eq!(try_consume_request(&mut buf).unwrap(), None);
	}

	#[test]
	fn try_consume_request_slices_complete_request() {
		let req = b"OPTIONS / RTSP/1.0\r\nCSeq: 1\r\n\r\n";
		let mut buf = req.to_vec();
		buf.extend_from_slice(b"LEFTOVER");
		let consumed = try_consume_request(&mut buf).unwrap().unwrap();
		assert_eq!(&consumed, req);
		assert_eq!(buf, b"LEFTOVER");
	}

	#[test]
	fn try_consume_request_rejects_oversize_content_length() {
		for length in [MAX_REQUEST_BYTES, usize::MAX] {
			let req = format!("POST / RTSP/1.0\r\nCSeq: 1\r\nContent-Length: {length}\r\n\r\n");
			let result = try_consume_request(&mut req.into_bytes());
			assert!(result.is_err(), "{length}: {result:?}");
		}
	}

	#[test]
	fn try_consume_request_takes_the_body_along() {
		for (header, body) in [
			("Content-Length: 3", "abc"),
			("content-length: 3", "abc"),
			("Content-Length: 0", ""),
		] {
			let req = format!("ANNOUNCE / RTSP/1.0\r\nCSeq: 1\r\n{header}\r\n\r\n{body}");
			let mut buf = req.clone().into_bytes();
			let consumed = try_consume_request(&mut buf).unwrap();
			assert_eq!(consumed, Some(req.into_bytes()), "{header}");
		}
	}

	use crate::buffer::LastFrameBuffer;
	use crate::provider::{Frame, StreamError};
	use crate::rtsp::auth::Nonce;
	use crate::sdp::{AudioParams, SdpParams, VideoParams};
	use crate::server::registry::TrackKind;
	use rtsp_types::headers::{
		CONTENT_BASE, CONTENT_TYPE, CSEQ, PUBLIC, RTP_INFO, SESSION, TRANSPORT, WWW_AUTHENTICATE,
	};
	use rtsp_types::{Data, HeaderName, Message, ParseError, Response};
	use std::net::Ipv4Addr;

	#[derive(Default)]
	struct MockProv {
		extern_unavailable: bool,
		/// The answer to the next `subscribe`.
		error: std::sync::Mutex<Option<StreamError>>,
		known: Vec<String>,
		last_frame: Arc<LastFrameBuffer>,
		/// Each `subscribe` with its user.
		requested: std::sync::Mutex<Vec<(crate::url::StreamKind, Option<String>)>>,
		/// The streams end when a test clears this.
		streams: std::sync::Mutex<Vec<tokio::sync::broadcast::Sender<Frame>>>,
	}

	impl MockProv {
		fn with_cameras(names: &[&str]) -> Arc<Self> {
			Arc::new(Self {
				known: names.iter().map(|s| s.to_string()).collect(),
				..Default::default()
			})
		}
	}

	#[async_trait::async_trait]
	impl crate::provider::StreamProvider for MockProv {
		async fn subscribe(
			&self,
			camera: &str,
			kind: crate::url::StreamKind,
			user: Option<&str>,
			_peer: IpAddr,
		) -> Result<SubscriptionHandle, StreamError> {
			let mut requested = self.requested.lock().unwrap();
			requested.push((kind, user.map(str::to_string)));
			if let Some(error) = self.error.lock().unwrap().take() {
				return Err(error);
			}
			if !self.known.iter().any(|n| n == camera) {
				return Err(StreamError::UnknownCamera);
			}
			if kind == crate::url::StreamKind::Extern && self.extern_unavailable {
				return Err(StreamError::Unavailable("extern-na".into()));
			}
			let (tx, rx) = tokio::sync::broadcast::channel::<Frame>(16);
			self.streams.lock().unwrap().push(tx);
			Ok(SubscriptionHandle {
				frames: rx,
				outdated: CancellationToken::new(),
				sdp_params: SdpParams {
					session_name: camera.to_string(),
					video: Some(VideoParams {
						codec: crate::codec::VideoCodec::H264,
						sps: vec![0x67, 0x42, 0x00, 0x1f],
						pps: vec![0x68, 0xce],
						vps: None,
					}),
					audio: (camera != "silent").then_some(AudioParams {
						codec: crate::codec::AudioCodec::G711Ulaw,
						sample_rate: 8_000,
						channels: 1,
						asc_hex: None,
					}),
				},
				last_frame: Arc::clone(&self.last_frame),
				guard: Box::new(()),
			})
		}
	}

	/// `alice:pw`
	const ALICE: &str = "Basic YWxpY2U6cHc=";

	fn alice() -> Vec<UserCred> {
		vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}]
	}

	fn make_state(provider: Arc<dyn crate::provider::StreamProvider>) -> (ConnectionState, Client) {
		make_state_with_users(provider, vec![])
	}

	fn make_state_with_users(
		provider: Arc<dyn crate::provider::StreamProvider>,
		users: Vec<UserCred>,
	) -> (ConnectionState, Client) {
		make_state_full(provider, users, false)
	}

	fn make_state_full(
		provider: Arc<dyn crate::provider::StreamProvider>,
		users: Vec<UserCred>,
		is_tls: bool,
	) -> (ConnectionState, Client) {
		let (client, stream) = tokio::io::duplex(64 * 1024);
		let server = ServerState {
			users,
			is_tls,
			..server_state(provider, Ipv4Addr::LOCALHOST.into())
		};
		let state = ConnectionState {
			server: Arc::new(server),
			current_nonce: Mutex::new(Nonce::random()),
			sessions: Arc::new(SessionRegistry::new()),
			peer: (Ipv4Addr::LOCALHOST, 0).into(),
			local: (Ipv4Addr::LOCALHOST, 0).into(),
			writer: Arc::new(Mutex::new(Box::new(stream))),
			closing: CancellationToken::new(),
		};
		(state, Client::new(client))
	}

	fn server_state(
		provider: Arc<dyn crate::provider::StreamProvider>,
		bind_ip: IpAddr,
	) -> ServerState {
		ServerState {
			provider,
			users: vec![],
			realm: "test-realm".into(),
			udp_pool: Arc::new(UdpPortPool::new()),
			bind_ip,
			is_tls: false,
			log_limit: LogLimit::default(),
		}
	}

	/// Keeps leftover bytes between calls and sets `$` packets aside.
	struct Client {
		stream: tokio::io::DuplexStream,
		buf: Vec<u8>,
		packets: Vec<Data<Vec<u8>>>,
	}

	impl Client {
		fn new(stream: tokio::io::DuplexStream) -> Self {
			Self {
				stream,
				buf: Vec::new(),
				packets: Vec::new(),
			}
		}

		async fn reply(&mut self) -> Response<Vec<u8>> {
			loop {
				match self.read_message().await {
					Message::Response(reply) => return reply,
					Message::Data(packet) => self.packets.push(packet),
					Message::Request(request) => panic!("the server sent {request:?}"),
				}
			}
		}

		/// Fails if a reply arrives first.
		async fn packet(&mut self) -> Data<Vec<u8>> {
			if !self.packets.is_empty() {
				return self.packets.remove(0);
			}
			match self.read_message().await {
				Message::Data(packet) => packet,
				other => panic!("expected a $ packet, got {other:?}"),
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
				let read = self.stream.read_buf(&mut self.buf);
				let read = tokio::time::timeout(std::time::Duration::from_secs(2), read).await;
				let n = read.expect("the server sends nothing").unwrap();
				assert!(n > 0, "the server closed the connection");
			}
		}
	}

	fn stored_keyframe() -> crate::buffer::VideoBurst {
		crate::buffer::VideoBurst {
			codec: crate::codec::VideoCodec::H264,
			iframe_nals: vec![bytes::Bytes::from_static(&[0x65, 0xaa, 0xbb])],
			captured_pts_90khz: 12_345,
			audio_pts: 6_789,
		}
	}

	fn free_port_pairs(state: &ConnectionState) -> usize {
		let leases = std::iter::from_fn(|| state.server.udp_pool.acquire().ok());
		leases.collect::<Vec<_>>().len()
	}

	fn status_of(reply: &Response<Vec<u8>>) -> u16 {
		reply.status().into()
	}

	/// Empty when the reply does not have it.
	fn header<'a>(reply: &'a Response<Vec<u8>>, name: &HeaderName) -> &'a str {
		reply.header(name).map_or("", |value| value.as_str())
	}

	#[tokio::test(start_paused = true)]
	async fn silence_without_a_session_closes_the_connection() {
		use tokio::io::AsyncWriteExt;
		let options = "OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n";
		let client_hello = "\x16\x03\x01\x02\x00\x01";
		for (after_15_s, closes_after) in [("", 15), (options, 30), (client_hello, 0)] {
			let (mut client, _cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
			tokio::time::sleep(std::time::Duration::from_secs(15)).await;
			client
				.stream
				.write_all(after_15_s.as_bytes())
				.await
				.unwrap();
			let silent_since = tokio::time::Instant::now();
			tokio::time::timeout(std::time::Duration::from_secs(60), task)
				.await
				.unwrap_or_else(|_| panic!("the connection stays open: {after_15_s:?}"))
				.unwrap();
			assert_eq!(
				silent_since.elapsed().as_secs(),
				closes_after,
				"{after_15_s:?}"
			);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn silence_ends_a_session_and_keepalives_hold_it() {
		use tokio::io::AsyncWriteExt;
		let get_parameter =
			"GET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\n\r\n";
		for (times, secs, message, alive) in [
			(1, 29, "", true),
			(1, 36, "", false),
			(3, 20, get_parameter, true),
			(3, 20, "$\x01\x00\x04RTCP", true),
			(
				2,
				18,
				"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\n\r\n",
				false,
			),
		] {
			let (mut client, _cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
			client
				.stream
				.write_all(b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
				.await
				.unwrap();
			let sid = session_of(&client.reply().await);
			let message = message.replace("{sid}", &sid);
			for _ in 0..times {
				tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
				let _ = client.stream.write_all(message.as_bytes()).await;
			}
			assert_eq!(task.is_finished(), !alive, "{secs} s, {message:?}");
			if alive {
				client
					.stream
					.write_all(
						format!(
							"TEARDOWN rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nSession: {sid}\r\n\r\n"
						)
						.as_bytes(),
					)
					.await
					.unwrap();
				let mut reply = client.reply().await;
				while header(&reply, &CSEQ) != "3" {
					reply = client.reply().await;
				}
				assert_eq!(status_of(&reply), 200, "{secs} s, {message:?}");
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn rtcp_over_udp_holds_a_session_and_35_s_without_it_end_it() {
		use tokio::io::AsyncWriteExt;
		use tokio::time::{Duration, Instant, sleep, timeout};
		let (mut client, _cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		let mut session = String::new();
		let mut rtcp_ports = Vec::new();
		for track in 0..2 {
			let setup = format!(
				"SETUP rtsp://x/cam1/main/trackID={track} RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP;unicast;client_port=5000-5001\r\n{session}\r\n"
			);
			client.stream.write_all(setup.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			session = format!("Session: {}\r\n", session_of(&reply));
			let (_, ports) = header(&reply, &TRANSPORT)
				.split_once("server_port=")
				.unwrap();
			let (_, port) = ports.split(';').next().unwrap().split_once('-').unwrap();
			rtcp_ports.push(port.parse::<u16>().unwrap());
		}
		let player = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
		// The reports come between two ticks of the sweep.
		sleep(Duration::from_secs(1)).await;
		for n in 0..=6 {
			for port in &rtcp_ports {
				player.send_to(b"RTCP", ("127.0.0.1", *port)).unwrap();
			}
			if n < 6 {
				sleep(Duration::from_secs(10)).await;
			}
			assert!(!task.is_finished(), "{} s with RTCP", n * 10);
		}
		let last = Instant::now();
		let ended = timeout(Duration::from_secs(120), task).await;
		ended.expect("the session never ends").unwrap();
		let secs = last.elapsed().as_secs();
		assert!((25..=35).contains(&secs), "ended after {secs} s");
	}

	fn spawn_connection(
		provider: Arc<dyn crate::provider::StreamProvider>,
	) -> (Client, CancellationToken, tokio::task::JoinHandle<()>) {
		let lo = Ipv4Addr::LOCALHOST;
		spawn_connection_with_addrs(provider, lo.into(), (lo, 0).into())
	}

	fn spawn_connection_with_addrs(
		provider: Arc<dyn crate::provider::StreamProvider>,
		bind_ip: IpAddr,
		local: SocketAddr,
	) -> (Client, CancellationToken, tokio::task::JoinHandle<()>) {
		let (client, stream) = tokio::io::duplex(256 * 1024);
		let cancel = CancellationToken::new();
		let task = tokio::spawn(handle_connection(
			stream,
			Arc::new(server_state(provider, bind_ip)),
			local,
			local,
			cancel.clone(),
		));
		(Client::new(client), cancel, task)
	}

	#[tokio::test]
	async fn sdp_names_the_bind_address_or_the_local_one_as_plain_ipv4() {
		use tokio::io::AsyncWriteExt;
		for (bind, advertised) in [("::", "127.0.0.1"), ("10.0.0.5", "10.0.0.5")] {
			let (mut client, cancel, task) = spawn_connection_with_addrs(
				MockProv::with_cameras(&["cam1"]),
				bind.parse().unwrap(),
				"[::ffff:127.0.0.1]:554".parse().unwrap(),
			);
			client
				.stream
				.write_all(b"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 1\r\n\r\n")
				.await
				.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200, "bound to {bind}");
			let sdp = std::str::from_utf8(reply.body()).unwrap();
			assert!(
				sdp.contains(&format!("c=IN IP4 {advertised}\r\n")),
				"bound to {bind}: {sdp}"
			);
			cancel.cancel();
			task.await.unwrap();
		}
	}

	fn session_of(reply: &Response<Vec<u8>>) -> String {
		let session = reply.header(&SESSION).expect("Session header").as_str();
		session.split(';').next().unwrap().to_string()
	}

	#[tokio::test]
	async fn pipelined_requests_in_one_read_all_get_answered() {
		use tokio::io::AsyncWriteExt;
		let (mut client, cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		client
			.stream
			.write_all(
				b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n\
				  OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\n\r\n",
			)
			.await
			.unwrap();
		assert_eq!(header(&client.reply().await, &CSEQ), "1");
		assert_eq!(header(&client.reply().await, &CSEQ), "2");
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn client_interleaved_frames_are_demuxed_not_parsed_as_requests() {
		// GStreamer and live555 send receiver reports on the RTCP channel. This one is split across two
		// writes and glued to the next request.
		use tokio::io::AsyncWriteExt;
		let (mut client, cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		client
			.stream
			.write_all(b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
			.await
			.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 200);
		let sid = session_of(&reply);

		let rtcp_rr = [0x81u8, 201, 0x00, 0x07, 1, 2, 3, 4];
		let mut frame = vec![b'$', 1, 0, rtcp_rr.len() as u8];
		frame.extend_from_slice(&rtcp_rr);
		client.stream.write_all(&frame[..3]).await.unwrap();
		tokio::task::yield_now().await;
		let mut rest = frame[3..].to_vec();
		rest.extend_from_slice(
			format!("GET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\n\r\n")
				.as_bytes(),
		);
		client.stream.write_all(&rest).await.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 200, "{reply:?}");
		assert_eq!(header(&reply, &CSEQ), "2");
		assert!(!task.is_finished());
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn connection_closes_when_the_stream_ends() {
		use tokio::io::AsyncWriteExt;
		let provider = MockProv::with_cameras(&["cam1"]);
		let (mut client, _cancel, _task) = spawn_connection(provider.clone());
		client
			.stream
			.write_all(b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
			.await
			.unwrap();
		let sid = session_of(&client.reply().await);
		client
			.stream
			.write_all(
				format!("PLAY rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\n\r\n")
					.as_bytes(),
			)
			.await
			.unwrap();
		assert_eq!(status_of(&client.reply().await), 200);
		provider.streams.lock().unwrap().clear();
		let eof = client.stream.read_to_end(&mut client.buf);
		tokio::time::timeout(std::time::Duration::from_secs(2), eof)
			.await
			.expect("the connection stays open")
			.unwrap();
	}

	#[test]
	fn try_consume_waits_for_whole_interleaved_frame() {
		let mut buf = vec![b'$', 1, 0, 4, 0xaa];
		assert_eq!(try_consume(&mut buf).unwrap(), None);
		buf.extend_from_slice(&[0xbb, 0xcc, 0xdd]);
		buf.extend_from_slice(b"\r\nOPTIONS / RTSP/1.0\r\nCSeq: 1\r\n\r\n");
		assert_eq!(try_consume(&mut buf).unwrap(), Some(Inbound::Interleaved));
		assert!(matches!(
			try_consume(&mut buf).unwrap(),
			Some(Inbound::Request(r)) if r.starts_with(b"OPTIONS")
		));
		assert!(buf.is_empty());
	}

	#[tokio::test]
	async fn endless_request_header_closes_the_connection() {
		use tokio::io::AsyncWriteExt;
		let (mut client, _cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		client
			.stream
			.write_all(&vec![b'a'; MAX_REQUEST_BYTES + 1])
			.await
			.unwrap();
		// Well below INITIAL_REQUEST_TIMEOUT, which would close the connection too.
		tokio::time::timeout(std::time::Duration::from_secs(5), task)
			.await
			.expect("the connection stays open")
			.unwrap();
	}

	#[tokio::test]
	async fn unsupported_method_gets_501_and_connection_stays_open() {
		use tokio::io::AsyncWriteExt;
		let (mut client, cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		client
			.stream
			.write_all(
				b"ANNOUNCE rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nContent-Length: 3\r\n\r\nv=0",
			)
			.await
			.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 501);
		assert_eq!(header(&reply, &CSEQ), "3");
		client
			.stream
			.write_all(b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 4\r\n\r\n")
			.await
			.unwrap();
		assert_eq!(status_of(&client.reply().await), 200);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn parameter_requests_are_a_keepalive_and_a_body_gets_451() {
		let (state, mut client) = make_state(MockProv::with_cameras(&["cam1"]));
		for method in ["GET_PARAMETER", "SET_PARAMETER"] {
			let req = format!("{method} rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\nSession: abc\r\n\r\n");
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200, "{method}");
			assert_eq!(session_of(&reply), "abc", "{method}");
		}
		let req =
			b"SET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nContent-Length: 6\r\n\r\nfoo: 1";
		dispatch_request(&state, req).await.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 451);
	}

	#[tokio::test]
	async fn dispatch_options_returns_200_with_public_header() {
		for uri in ["rtsp://x/cam1", "*"] {
			let (state, mut client) = make_state(MockProv::with_cameras(&["cam1"]));
			let req = format!("OPTIONS {uri} RTSP/1.0\r\nCSeq: 1\r\n\r\n");
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200, "{uri}");
			assert!(header(&reply, &PUBLIC).starts_with("OPTIONS"), "{reply:?}");
		}
	}

	#[tokio::test]
	async fn dispatch_malformed_returns_400_and_err() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"not a valid rtsp request\r\n\r\n";
		let res = dispatch_request(&state, req).await;
		assert!(res.is_err());
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 400);
	}

	#[tokio::test]
	async fn pause_lasts_until_play() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let sid = session_of(&client.reply().await);
		let shared = state.sessions.with_entry(&sid, |e| Arc::clone(&e.shared));
		let shared = shared.unwrap();
		for (method, paused) in [("PAUSE", true), ("PLAY", false)] {
			let req =
				format!("{method} rtsp://x/cam1 RTSP/1.0\r\nCSeq: 6\r\nSession: {sid}\r\n\r\n");
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200, "{method}");
			assert_eq!(shared.paused.load(Ordering::Relaxed), paused, "{method}");
		}
	}

	#[tokio::test]
	async fn each_refusal_has_its_status() {
		let denied = || Some(StreamError::AccessDenied);
		let unavailable = || Some(StreamError::Unavailable("boom".into()));
		let tcp = "Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n";
		let tcp_and_session =
			"Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\nSession: nosuch\r\n";
		let bogus = "Transport: bogus/transport\r\n";
		let unknown_session = "Session: nosuch\r\n";
		for (method, path, header, error, status) in [
			("DESCRIBE", "", "", None, 404),
			("DESCRIBE", "nocam/main", "", None, 404),
			("DESCRIBE", "cam1/main", "", denied(), 403),
			("DESCRIBE", "cam1/main", "", unavailable(), 503),
			("SETUP", "", tcp, None, 404),
			("SETUP", "nocam/main/trackID=0", tcp, None, 404),
			("SETUP", "cam1/main/trackID=0", tcp, denied(), 403),
			("SETUP", "cam1/main/trackID=0", tcp, unavailable(), 503),
			("SETUP", "cam1/main/trackID=0", "", None, 400),
			("SETUP", "cam1/main/trackID=0", tcp_and_session, None, 454),
			("SETUP", "cam1/main/trackID=0", bogus, None, 461),
			("PLAY", "cam1", "", None, 400),
			("PLAY", "cam1", unknown_session, None, 454),
			("PAUSE", "cam1", "", None, 400),
			("PAUSE", "cam1", unknown_session, None, 454),
			("TEARDOWN", "cam1", "", None, 400),
			("TEARDOWN", "cam1", unknown_session, None, 454),
		] {
			let case = format!("{method} /{path} {header:?} {error:?}");
			let provider = MockProv::with_cameras(&["cam1"]);
			*provider.error.lock().unwrap() = error;
			let (state, mut client) = make_state(provider);
			let req = format!("{method} rtsp://x/{path} RTSP/1.0\r\nCSeq: 4\r\n{header}\r\n");
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), status, "{case}");
			assert!(state.sessions.is_empty(), "{case}");
		}
	}

	#[tokio::test]
	async fn describe_answers_with_sdp_also_behind_a_tls_proxy() {
		for uri in ["rtsp://x/cam1/main", "rtsps://x/cam1/main"] {
			let (state, mut client) = make_state(MockProv::with_cameras(&["cam1"]));
			let req = format!("DESCRIBE {uri} RTSP/1.0\r\nCSeq: 4\r\n\r\n");
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200, "{uri}");
			assert_eq!(header(&reply, &CONTENT_TYPE), "application/sdp");
			assert_eq!(header(&reply, &CONTENT_BASE), format!("{uri}/"));
			assert!(!reply.body().is_empty(), "{uri}");
		}
	}

	#[tokio::test]
	async fn extern_falls_back_to_sub() {
		use crate::url::StreamKind::{Extern, Sub};
		let provider = Arc::new(MockProv {
			extern_unavailable: true,
			known: vec!["cam1".into()],
			..Default::default()
		});
		let (state, mut client) = make_state_with_users(provider.clone(), alice());
		let user = Some("alice".to_string());
		for (method, path) in [("DESCRIBE", "extern"), ("SETUP", "extern/trackID=0")] {
			let req = format!(
				"{method} rtsp://x/cam1/{path} RTSP/1.0\r\nCSeq: 4\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\nAuthorization: {ALICE}\r\n\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200, "{method}");
			let requested = std::mem::take(&mut *provider.requested.lock().unwrap());
			assert_eq!(
				requested,
				[(Extern, user.clone()), (Sub, user.clone())],
				"{method}"
			);
		}
	}

	#[tokio::test]
	async fn describe_challenge_offers_basic_only_over_tls() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state_full(provider, alice(), true);
		let req = b"DESCRIBE rtsps://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 401);
		let challenge = header(&reply, &WWW_AUTHENTICATE);
		assert!(challenge.starts_with("Digest"), "{challenge}");
		assert!(
			challenge.ends_with("Basic realm=\"test-realm\""),
			"{challenge}"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn describe_and_setup_check_the_login_and_pause_after_a_wrong_one() {
		use crate::url::StreamKind::Main;
		// `alice:wrong`
		let wrong = "Basic YWxpY2U6d3Jvbmc=";
		for (method, path, logged_in) in [
			("DESCRIBE", "main", 200),
			("SETUP", "main/trackID=0", 200),
			("DESCRIBE", "nosuch", 404),
			("SETUP", "nosuch/trackID=0", 404),
			("SETUP", "main/trackID=9", 404),
		] {
			for (login, status, pause_secs) in [
				("", 401, 0),
				("Bearer x", 401, 0),
				(wrong, 401, 1),
				(ALICE, logged_in, 0),
			] {
				let provider = MockProv::with_cameras(&["cam1"]);
				let (state, mut client) = make_state_with_users(provider.clone(), alice());
				let authorization = if login.is_empty() {
					String::new()
				} else {
					format!("Authorization: {login}\r\n")
				};
				let req = format!(
					"{method} rtsp://x/cam1/{path} RTSP/1.0\r\nCSeq: 4\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n{authorization}\r\n"
				);
				let started = tokio::time::Instant::now();
				dispatch_request(&state, req.as_bytes()).await.unwrap();
				assert_eq!(
					started.elapsed().as_secs(),
					pause_secs,
					"{method} {path} {login:?}"
				);
				let reply = client.reply().await;
				assert_eq!(status_of(&reply), status, "{method} {path} {login:?}");
				let served = if status == 200 {
					vec![(Main, Some("alice".to_string()))]
				} else {
					vec![]
				};
				let requested = provider.requested.lock().unwrap().clone();
				assert_eq!(requested, served, "{method} {path} {login:?}");
				let challenge = header(&reply, &WWW_AUTHENTICATE);
				let offers_digest = challenge.starts_with("Digest");
				assert_eq!(
					offers_digest,
					status == 401,
					"{method} {path} {login:?}: {challenge}"
				);
				assert!(
					!challenge.contains("Basic realm"),
					"{method} {path} {login:?}: Basic must not be offered over plain TCP: {challenge}"
				);
			}
		}
	}

	#[tokio::test(start_paused = true)]
	async fn digest_login_needs_the_password_and_the_current_fresh_nonce() {
		let uri = "rtsp://x/cam1/main";
		for (case, password, status, stale) in [
			("current", "pw", 200, false),
			("wrong password", "wrong", 401, false),
			("other", "pw", 401, true),
			("expired", "pw", 401, true),
		] {
			let (state, mut client) =
				make_state_with_users(MockProv::with_cameras(&["cam1"]), alice());
			let current = state.current_nonce.lock().await.value.clone();
			let nonce = match case {
				"other" => Nonce::random().value,
				_ => current.clone(),
			};
			if case == "expired" {
				state.current_nonce.lock().await.created -= NONCE_TTL;
			}
			let response = crate::rtsp::auth::digest_response(
				"alice",
				"test-realm",
				password,
				"DESCRIBE",
				uri,
				&nonce,
				"00000001",
				"c",
				"auth",
			);
			let req = format!(
				"DESCRIBE {uri} RTSP/1.0\r\nCSeq: 4\r\nAuthorization: Digest username=\"alice\", realm=\"test-realm\", nonce=\"{nonce}\", uri=\"{uri}\", response=\"{response}\", qop=auth, nc=00000001, cnonce=\"c\"\r\n\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), status, "{case}");
			let challenge = header(&reply, &WWW_AUTHENTICATE);
			assert_eq!(
				challenge.contains("stale=true"),
				stale,
				"{case}: {challenge}"
			);
			if stale {
				let fresh = state.current_nonce.lock().await.value.clone();
				assert_ne!(fresh, current, "{case}");
				assert!(challenge.contains(&fresh), "{case}: {challenge}");
			}
		}
	}

	#[tokio::test]
	async fn setup_tcp_interleaved_then_teardown_happy_path() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 200);
		let sid = session_of(&reply);

		let req = format!("TEARDOWN rtsp://x/cam1 RTSP/1.0\r\nCSeq: 7\r\nSession: {sid}\r\n\r\n");
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 200);
		assert!(state.sessions.is_empty());
	}

	#[tokio::test]
	async fn a_setup_names_its_track() {
		for (path, kind) in [
			("cam1/main", TrackKind::Video),
			("cam1/main/trackID=0", TrackKind::Video),
			("cam1/main/trackID=1", TrackKind::Audio),
		] {
			let (state, mut client) = make_state(MockProv::with_cameras(&["cam1"]));
			let req = format!(
				"SETUP rtsp://x/{path} RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let sid = session_of(&client.reply().await);
			let has_track = state.sessions.with_entry(&sid, |e| e.has_track(kind));
			assert_eq!(has_track, Some(true), "{path}");
		}
	}

	#[tokio::test]
	async fn setup_append_for_other_presentation_returns_459() {
		let provider = MockProv::with_cameras(&["cam1", "cam2"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let reply = client.reply().await;
		let sid = session_of(&reply);
		for (cseq, uri) in [(6, "cam2/main"), (7, "cam1/sub")] {
			let req = format!(
				"SETUP rtsp://x/{uri}/trackID=1 RTSP/1.0\r\nCSeq: {cseq}\r\nSession: {sid}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 459, "{uri}");
		}
		let added = state
			.sessions
			.with_entry(&sid, |e| e.has_track(TrackKind::Audio));
		assert_eq!(added, Some(false));
	}

	#[tokio::test]
	async fn play_response_precedes_replay_and_rtp_info_describes_it() {
		use tokio::io::AsyncWriteExt;
		let provider = MockProv::with_cameras(&["cam1"]);
		provider.last_frame.replace_video(stored_keyframe());
		let (mut client, cancel, task) = spawn_connection(provider.clone());
		let video_uri = "rtsp://x/cam1/main/trackID=0";
		let audio_uri = "rtsp://x/cam1/main/trackID=1";
		client
			.stream
			.write_all(format!("SETUP {video_uri} RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n").as_bytes())
			.await
			.unwrap();
		let sid = session_of(&client.reply().await);
		client
			.stream
			.write_all(format!("SETUP {audio_uri} RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n").as_bytes())
			.await
			.unwrap();
		assert_eq!(status_of(&client.reply().await), 200);

		// The second PLAY comes before the send loop has taken the replay.
		let play =
			format!("PLAY rtsp://x/cam1/main/ RTSP/1.0\r\nCSeq: 3\r\nSession: {sid}\r\n\r\n");
		client
			.stream
			.write_all(play.repeat(2).as_bytes())
			.await
			.unwrap();
		let reply = client.reply().await;
		assert_eq!(status_of(&reply), 200);
		assert!(
			client.packets.is_empty(),
			"media arrived before the PLAY reply"
		);
		let again = client.reply().await;
		assert_eq!(status_of(&again), 200);
		assert_eq!(header(&again, &RTP_INFO), "");
		let rtp_info = header(&reply, &RTP_INFO);
		let (video_info, audio_info) = rtp_info.split_once(',').unwrap();
		assert!(video_info.starts_with(&format!("url={video_uri};seq=")));
		assert!(video_info.ends_with(";rtptime=12345"), "{video_info}");
		assert!(audio_info.starts_with(&format!("url={audio_uri};seq=")));
		assert!(audio_info.ends_with(";rtptime=6789"), "{audio_info}");
		let seq: u16 = video_info
			.split(';')
			.find_map(|p| p.strip_prefix("seq="))
			.unwrap()
			.parse()
			.unwrap();

		let packet = client.packet().await;
		assert_eq!(packet.channel_id(), 0);
		let rtp = packet.into_body();
		assert_eq!(u16::from_be_bytes([rtp[2], rtp[3]]), seq);
		assert_eq!(u32::from_be_bytes([rtp[4], rtp[5], rtp[6], rtp[7]]), 12_345);

		let live = Frame::Video {
			codec: crate::codec::VideoCodec::H264,
			nals: vec![bytes::Bytes::from_static(&[0x65, 0xcc])],
			pts_90khz: 15_945,
			keyframe: true,
		};
		provider.streams.lock().unwrap()[0].send(live).unwrap();
		let packet = client.packet().await;
		let rtp = packet.into_body();
		assert_eq!(rtp[2..4], seq.wrapping_add(1).to_be_bytes());
		assert_eq!(rtp[4..8], 15_945u32.to_be_bytes(), "one replay, then live");

		let resume = format!(
			"PAUSE rtsp://x/cam1/main/ RTSP/1.0\r\nCSeq: 4\r\nSession: {sid}\r\n\r\n{play}"
		);
		client.stream.write_all(resume.as_bytes()).await.unwrap();
		assert_eq!(status_of(&client.reply().await), 200);
		let reply = client.reply().await;
		let same_moment = format!("url={video_uri};rtptime=12345,url={audio_uri};rtptime=6789");
		assert_eq!(header(&reply, &RTP_INFO), same_moment);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test(start_paused = true)]
	async fn a_viewer_starts_at_the_time_that_the_stream_has() {
		use crate::provider::AudioPayload;
		use tokio::io::AsyncWriteExt;
		use tokio::time::{Duration, Instant, advance, sleep};
		let video = |keyframe, pts_90khz| Frame::Video {
			codec: crate::codec::VideoCodec::H264,
			nals: vec![bytes::Bytes::from_static(&[0x65, 0xcc])],
			pts_90khz,
			keyframe,
		};
		let sound = |pts| Frame::Audio {
			payload: AudioPayload::G711Ulaw {
				samples: bytes::Bytes::from_static(&[0xff; 160]),
			},
			pts,
		};
		// The stored keyframe has the time 10 s and is due after 1 s. PLAY comes after `passed`.
		for (case, passed, rtptimes, live, sent) in [
			(
				"the camera goes on after 21 s of silence",
				21,
				[2_700_000, 240_001],
				[
					sound(240_100),
					video(false, 2_786_400),
					video(true, 2_790_000),
					sound(248_000),
				],
				vec![2_700_000, 240_100, 2_790_000, 248_000],
			),
			(
				"the camera sends what it held back for 21 s",
				21,
				[2_700_000, 240_001],
				[
					sound(80_160),
					video(false, 903_600),
					video(true, 990_000),
					sound(88_000),
				],
				vec![2_700_000, 2_786_490, 247_688],
			),
			(
				"the keyframe still waits in the pacer",
				0,
				[900_000, 80_001],
				[
					sound(72_160),
					video(false, 896_400),
					video(true, 900_000),
					video(false, 903_600),
				],
				vec![900_000, 72_160, 903_600],
			),
		] {
			let provider = MockProv::with_cameras(&["cam1"]);
			provider
				.last_frame
				.replace_video(crate::buffer::VideoBurst {
					captured_pts_90khz: 900_000,
					audio_pts: 80_001,
					..stored_keyframe()
				});
			let due = Instant::now() + Duration::from_secs(1);
			provider.last_frame.set_live_pts(due, 900_000);
			advance(Duration::from_secs(passed)).await;

			let (mut client, cancel, task) = spawn_connection(provider.clone());
			let mut session = String::new();
			let mut request = async |method: &str, track: &str, channels: &str| {
				let request = format!(
					"{method} rtsp://x/cam1/main{track} RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved={channels}\r\n{session}\r\n"
				);
				client.stream.write_all(request.as_bytes()).await.unwrap();
				let reply = client.reply().await;
				assert_eq!(status_of(&reply), 200, "{case}");
				session = format!("Session: {}\r\n", session_of(&reply));
				(reply, std::mem::take(&mut client.packets))
			};
			request("SETUP", "/trackID=0", "0-1").await;
			request("SETUP", "/trackID=1", "2-3").await;
			let (reply, _) = request("PLAY", "", "").await;
			let info = header(&reply, &RTP_INFO);
			let times = info.split(',').filter_map(|t| t.split("rtptime=").nth(1));
			let times = times.map(|t| t.parse().unwrap()).collect::<Vec<u32>>();
			assert_eq!(times, rtptimes, "{case}");

			for frame in live {
				// The loops for picture and sound take each frame before the next one comes.
				sleep(Duration::from_millis(1)).await;
				provider.streams.lock().unwrap()[0].send(frame).unwrap();
			}
			sleep(Duration::from_millis(1)).await;
			let (_, packets) = request("GET_PARAMETER", "", "").await;
			let timestamp =
				|p: &Data<Vec<u8>>| u32::from_be_bytes(p.as_ref()[4..8].try_into().unwrap());
			assert_eq!(
				packets.iter().map(timestamp).collect::<Vec<_>>(),
				sent,
				"{case}"
			);
			cancel.cancel();
			task.await.unwrap();
		}
	}

	#[tokio::test]
	async fn a_repeated_setup_moves_the_stream_to_the_new_port() {
		let provider = MockProv::with_cameras(&["cam1"]);
		provider.last_frame.replace_video(stored_keyframe());
		let (state, mut client) = make_state(provider);
		let free = free_port_pairs(&state);
		let old = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let new = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let mut session = String::new();
		for socket in [&old, &new] {
			let port = socket.local_addr().unwrap().port();
			let req = format!(
				"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP;unicast;client_port={port}-{port}\r\n{session}\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 200);
			assert!(header(&reply, &TRANSPORT).contains("server_port="));
			session = format!("Session: {}\r\n", session_of(&reply));
		}
		assert_eq!(free_port_pairs(&state), free - 1);

		let req = format!("PLAY rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 6\r\n{session}\r\n");
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let mut rtp = [0u8; 64];
		tokio::time::timeout(std::time::Duration::from_secs(2), new.recv(&mut rtp))
			.await
			.expect("no video on the new port")
			.unwrap();
		assert!(old.try_recv(&mut rtp).is_err(), "video on the old port");
	}

	#[tokio::test]
	async fn a_refused_setup_takes_no_port_and_no_subscription() {
		let provider = MockProv::with_cameras(&["cam1", "silent"]);
		let (state, mut client) = make_state(provider.clone());
		let (mut free, mut subscribed) = (free_port_pairs(&state), 0);
		let mut sessions: Vec<String> = Vec::new();
		for (method, path, session, status, subscribes) in [
			("SETUP", "cam1/main/trackID=0", None, 200, true),
			("SETUP", "cam1/main/trackID=2", Some(0), 404, false),
			("SETUP", "cam1/main/trackID=1", Some(0), 200, false),
			("PLAY", "cam1/main", Some(0), 200, false),
			("SETUP", "cam1/main/trackID=0", Some(0), 455, false),
			("SETUP", "cam1/main/trackID=1", Some(0), 455, false),
			// Only the subscription tells that the camera sends no sound.
			("SETUP", "silent/main/trackID=1", None, 404, true),
			("SETUP", "silent/main/trackID=0", None, 200, true),
			("SETUP", "silent/main/trackID=1", Some(1), 404, false),
			("SETUP", "cam1/main/trackID=0", None, 503, false),
		] {
			let case = format!("{method} {path}, session {session:?}");
			let session = session.map_or(String::new(), |i: usize| {
				format!("Session: {}\r\n", sessions[i])
			});
			let req = format!(
				"{method} rtsp://x/{path} RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP;unicast;client_port=50000-50001\r\n{session}\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), status, "{case}");
			if status == 200 && method == "SETUP" {
				free -= 1;
				if session.is_empty() {
					sessions.push(session_of(&reply));
				}
			}
			subscribed += usize::from(subscribes);
			assert_eq!(free_port_pairs(&state), free, "{case}");
			assert_eq!(
				provider.requested.lock().unwrap().len(),
				subscribed,
				"{case}"
			);
		}
	}

	#[tokio::test]
	async fn udp_gets_461_over_tls_and_without_a_free_port() {
		for is_tls in [true, false] {
			let provider = MockProv::with_cameras(&["cam1"]);
			let (state, mut client) = make_state_full(provider.clone(), vec![], is_tls);
			let _ports: Vec<_> =
				std::iter::from_fn(|| state.server.udp_pool.acquire().ok()).collect();
			let req = b"SETUP rtsps://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP;unicast;client_port=50000-50001\r\n\r\n";
			dispatch_request(&state, req).await.unwrap();
			let reply = client.reply().await;
			assert_eq!(status_of(&reply), 461, "TLS: {is_tls}");
			assert!(state.sessions.is_empty(), "TLS: {is_tls}");
			let subscribed = provider.requested.lock().unwrap().len();
			assert_eq!(subscribed, usize::from(!is_tls), "TLS: {is_tls}");
		}
	}

	#[test]
	fn udp_media_goes_to_the_plain_and_the_link_local_address_of_a_player() {
		for (peer, client) in [
			("[::ffff:10.0.0.9]:554", "10.0.0.9:5000"),
			("[fe80::9%3]:554", "[fe80::9%3]:5000"),
		] {
			let peer = canonical(peer.parse().unwrap());
			let addr = crate::server::transport::with_port(peer, 5000);
			assert_eq!(addr, client.parse().unwrap());
		}
	}

	use proptest::collection::vec;
	use proptest::prelude::*;
	use proptest::sample::{Index, select};

	fn joined(parts: Vec<&'static str>, by: &'static str) -> impl Strategy<Value = String> {
		vec(select(parts), 0..7).prop_map(move |p| p.join(by))
	}

	/// A request, RTCP over TCP or line ends. In one of four, one byte is replaced.
	fn client_message() -> impl Strategy<Value = Vec<u8>> {
		let method = select(vec!["OPTIONS", "DESCRIBE", "SETUP", "PLAY", "ANNOUNCE"]);
		let uri = select(vec![
			"rtsp://host/",
			"rtsp://[::1]:8554/cam1/SUB",
			"rtsps://host/cam1/main/trackID=0/",
			"rtsp://host//trackID=4294967296",
			"rtsp://host/cam1?a=/b/",
			"*",
		]);
		let digest = joined(
			vec![
				r#"username="alice""#,
				r#"realm="r1, r2""#,
				r#"nonce="n""#,
				r#"uri="rtsp://host/cam1""#,
				"qop=auth",
				r#"""#,
				"=",
			],
			", ",
		);
		let authorization = prop_oneof![
			digest.prop_map(|d| format!("Authorization: Digest {d}\r\n")),
			"Authorization: Basic [A-Za-z0-9+/=]{0,12}\r\n",
			Just(String::new()),
		];
		let profile = select(vec!["RTP/AVP", "RTP/AVP/UDP", "RTP/AVP/TCP", "RAW"]);
		let transport = joined(
			vec![
				"unicast",
				"interleaved=0-1",
				"interleaved=-",
				"client_port=5000-5001",
				"client_port=70000-1",
				",RTP/AVP/TCP",
				"",
			],
			";",
		);
		let transport = (profile, transport).prop_map(|(p, rest)| format!("{p};{rest}"));
		let length = prop_oneof![
			6 => Just(None),
			1 => select(vec!["", "0", "-1", "65536", "18446744073709551615"]).prop_map(Some),
		];
		let body = prop_oneof![2 => Just(vec![]), 1 => vec(any::<u8>(), 0..40)];
		let request = (method, uri, authorization, transport, length, body).prop_map(
			|(method, uri, authorization, transport, length, body)| {
				let length = length.map_or(body.len().to_string(), str::to_string);
				let head = format!(
					"{method} {uri} RTSP/1.0\r\nCSeq: 1\r\n{authorization}Transport: {transport}\r\nSession: a;timeout=60\r\nContent-Length: {length}\r\n\r\n"
				);
				[head.as_bytes(), &body].concat()
			},
		);
		let rtcp =
			(any::<u8>(), 0..3u16, vec(any::<u8>(), 0..40)).prop_map(|(channel, skew, data)| {
				let length = (data.len() as u16 + skew).to_be_bytes();
				[&[b'$', channel], &length[..], &data].concat()
			});
		let message = prop_oneof![6 => request, 2 => rtcp, 1 => Just(b"\r\n".to_vec())];
		let damage = prop::option::weighted(0.25, (any::<Index>(), any::<u8>()));
		(message, damage).prop_map(|(mut message, damage)| {
			if let Some((at, byte)) = damage {
				let at = at.index(message.len());
				message[at] = byte;
			}
			message
		})
	}

	/// Up to the first error, which closes the connection.
	fn consume(pieces: &[&[u8]]) -> Vec<Result<Inbound, String>> {
		let mut buf = Vec::new();
		let mut out = Vec::new();
		for piece in pieces {
			buf.extend_from_slice(piece);
			while let Some(next) = try_consume(&mut buf).transpose() {
				let closed = next.is_err();
				out.push(next);
				if closed {
					return out;
				}
			}
		}
		out
	}

	proptest! {
		#[test]
		fn any_client_data_is_parsed_the_same_in_any_pieces(
			messages in vec(client_message(), 1..6),
			cuts in vec(any::<Index>(), 0..8),
		) {
			let bytes = messages.concat();
			let mut cuts: Vec<_> = cuts.iter().map(|c| c.index(bytes.len())).collect();
			cuts.extend([0, bytes.len()]);
			cuts.sort_unstable();
			let pieces: Vec<_> = cuts.windows(2).map(|c| &bytes[c[0]..c[1]]).collect();
			let inbound = consume(&pieces);
			prop_assert_eq!(&inbound, &consume(&[&bytes]));

			for message in inbound {
				let Ok(Inbound::Request(request)) = message else { continue };
				let Ok(parsed) = crate::rtsp::message::parse_request(&request) else { continue };
				let path = crate::url::uri_path(&parsed.uri);
				let _ = crate::url::resolve(crate::url::split_track(path).0);
				if let Some(login) = parsed.authorization {
					let _ = crate::rtsp::auth::parse_digest_params(&login);
					let _ = crate::rtsp::auth::verify_basic(&login, &alice());
				}
				if let Some(transport) = parsed.transport {
					let _ = crate::rtsp::transport::parse(&transport, false);
				}
			}
		}
	}
}
