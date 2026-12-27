use std::io;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::provider::StreamProvider;
use crate::rtsp::auth::{Nonce, UserCred};
use crate::server::registry::SessionRegistry;
use crate::server::udp_pool::UdpPortPool;

pub(crate) struct ConnectionState {
	pub provider: Arc<dyn StreamProvider>,
	pub users: Vec<UserCred>,
	pub realm: String,
	pub current_nonce: Mutex<Nonce>,
	pub sessions: Arc<SessionRegistry>,
	pub udp_pool: Arc<UdpPortPool>,
	pub server_bind_ip: std::net::IpAddr,
	/// Destination of UDP media.
	pub peer_ip: std::net::IpAddr,
	/// Source address of UDP media when the listener is bound to a wildcard: firewalls drop RTP
	/// that does not come from the address of the RTSP connection.
	pub local_ip: std::net::IpAddr,
	pub is_tls: bool,
	pub writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>>,
	/// Closes the connection. A send loop that ends by itself cancels it, so that the player
	/// reconnects.
	pub closing: CancellationToken,
}

const MAX_REQUEST_BYTES: usize = 64 * 1024;

/// Limits how long a captured `Authorization` can be replayed.
const NONCE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

/// Time that a connection without a session has for each next request, so that a silent client does
/// not hold an accept slot.
const INITIAL_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// `peer_ip` and `local_ip` come from the bare TCP socket: a TLS stream does not expose them.
#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, fields(peer = %peer_ip, tls = is_tls))]
pub async fn handle_connection<S>(
	stream: S,
	provider: Arc<dyn StreamProvider>,
	users: Vec<UserCred>,
	realm: String,
	udp_pool: Arc<UdpPortPool>,
	server_bind_ip: std::net::IpAddr,
	peer_ip: std::net::IpAddr,
	local_ip: std::net::IpAddr,
	is_tls: bool,
	cancel: CancellationToken,
) where
	S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
	let (mut read_half, write_half) = tokio::io::split(stream);
	let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
		Arc::new(Mutex::new(Box::new(write_half)));

	// A dual-stack `[::]` listener reports IPv4 clients as `::ffff:a.b.c.d`. SDP and the UDP
	// sockets need the plain IPv4 form.
	let state = Arc::new(ConnectionState {
		provider,
		users,
		realm,
		current_nonce: Mutex::new(Nonce::random()),
		sessions: Arc::new(SessionRegistry::new()),
		udp_pool,
		server_bind_ip: server_bind_ip.to_canonical(),
		peer_ip: peer_ip.to_canonical(),
		local_ip: local_ip.to_canonical(),
		is_tls,
		writer: Arc::clone(&writer),
		closing: cancel.child_token(),
	});

	let mut buf = Vec::with_capacity(4096);
	let mut keepalive_ticker = tokio::time::interval(std::time::Duration::from_secs(5));
	keepalive_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	let mut last_activity = tokio::time::Instant::now();
	loop {
		let pre_session = state.sessions.is_empty();
		let deadline = last_activity + INITIAL_REQUEST_TIMEOUT;
		tokio::select! {
			_ = tokio::time::sleep_until(deadline), if pre_session => {
				tracing::warn!(
					timeout_secs = INITIAL_REQUEST_TIMEOUT.as_secs(),
					"slow-loris: closing connection idle past pre-session deadline"
				);
				break;
			}
			_ = keepalive_ticker.tick() => {
				let removed = state.sessions.sweep_expired(std::time::Duration::from_secs(30));
				for id in removed {
					tracing::debug!(session = %id, "session timed out");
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
	state: &Arc<ConnectionState>,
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
					tracing::warn!(error = %e, "request handler error");
					return false;
				}
				*last_activity = tokio::time::Instant::now();
			}
			Ok(None) => {
				// A partial `$` frame is bounded by its u16 length; only a
				// partial request can grow without limit.
				if buf.first() != Some(&b'$') && buf.len() > MAX_REQUEST_BYTES {
					tracing::warn!("request buffer exceeded limit, closing");
					return false;
				}
				return true;
			}
			Err(e) => {
				tracing::warn!(error = %e, "malformed RTSP request, closing");
				let resp = crate::rtsp::message::build_response(
					rtsp_types::StatusCode::BadRequest,
					0,
					&[],
					None,
				);
				let _ = write_response(state, &resp).await;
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
	try_consume_request(buf).map(|r| r.map(Inbound::Request))
}

fn try_consume_request(buf: &mut Vec<u8>) -> Result<Option<Vec<u8>>, String> {
	if let Some(pos) = find_double_crlf(buf) {
		let end = pos + 4;
		let headers = &buf[..end];
		let body_len = parse_content_length(headers).unwrap_or(0);
		if body_len > MAX_REQUEST_BYTES {
			return Err(format!(
				"Content-Length {body_len} exceeds maximum {MAX_REQUEST_BYTES}"
			));
		}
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
pub(crate) async fn dispatch_request(
	state: &Arc<ConnectionState>,
	req_bytes: &[u8],
) -> io::Result<()> {
	use crate::rtsp::message::{MessageError, RtspMethod, build_response, parse_request};

	let parsed = match parse_request(req_bytes) {
		Ok(p) => p,
		Err(MessageError::UnsupportedMethod { method, cseq }) => {
			tracing::debug!(method, "unsupported RTSP method");
			let resp = build_response(
				rtsp_types::StatusCode::NotImplemented,
				cseq,
				&[("Public", PUBLIC_METHODS.to_string())],
				None,
			);
			return write_response(state, &resp).await;
		}
		Err(e) => {
			let resp = build_response(rtsp_types::StatusCode::BadRequest, 0, &[], None);
			write_response(state, &resp).await?;
			return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string()));
		}
	};

	// The plain and the TLS listener run side by side. A URI with the other scheme comes from a
	// confused or hostile client.
	if !scheme_matches_transport(&parsed.uri, state.is_tls) {
		tracing::warn!(uri = %parsed.uri, is_tls = state.is_tls, "scheme/transport mismatch");
		let resp = build_response(rtsp_types::StatusCode::BadRequest, parsed.cseq, &[], None);
		return write_response(state, &resp).await;
	}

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

async fn write_response(state: &Arc<ConnectionState>, resp: &[u8]) -> io::Result<()> {
	crate::server::transport::write_all_bounded(&state.writer, resp).await
}

const PUBLIC_METHODS: &str =
	"OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN, GET_PARAMETER, SET_PARAMETER, PAUSE";

async fn handle_options(state: &Arc<ConnectionState>, cseq: u32) -> io::Result<()> {
	let resp = crate::rtsp::message::build_response(
		rtsp_types::StatusCode::Ok,
		cseq,
		&[("Public", PUBLIC_METHODS.to_string())],
		None,
	);
	write_response(state, &resp).await
}

/// An empty body is a keepalive. We have no settable parameters, so any other body gets 451.
async fn handle_setparameter(
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	if parsed.has_body {
		let resp = crate::rtsp::message::build_response(
			rtsp_types::StatusCode::ParameterNotUnderstood,
			cseq,
			&[],
			None,
		);
		return write_response(state, &resp).await;
	}
	handle_getparameter(state, cseq, parsed).await
}

async fn handle_getparameter(
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	// Used as session keepalive; no body required.
	let mut extra = vec![];
	if let Some(sid) = &parsed.session {
		extra.push(("Session", format!("{sid};timeout=30")));
	}
	let resp = crate::rtsp::message::build_response(rtsp_types::StatusCode::Ok, cseq, &extra, None);
	write_response(state, &resp).await
}

async fn handle_pause(
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	// A live stream cannot pause.
	let mut extra = vec![];
	if let Some(sid) = &parsed.session {
		extra.push(("Session", sid.clone()));
	}
	let resp = crate::rtsp::message::build_response(rtsp_types::StatusCode::Ok, cseq, &extra, None);
	write_response(state, &resp).await
}

async fn handle_describe(
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let Some(resolved) = crate::url::resolve(crate::url::uri_path(&parsed.uri)) else {
		let resp =
			crate::rtsp::message::build_response(rtsp_types::StatusCode::NotFound, cseq, &[], None);
		return write_response(state, &resp).await;
	};

	let authenticated_user: Option<String> = if state.users.is_empty() {
		None
	} else {
		match authenticate(state, parsed, "DESCRIBE").await {
			AuthOutcome::Ok(user) => Some(user),
			AuthOutcome::Challenge(headers) => {
				let resp = crate::rtsp::message::build_response(
					rtsp_types::StatusCode::Unauthorized,
					cseq,
					&headers,
					None,
				);
				return write_response(state, &resp).await;
			}
			AuthOutcome::Forbidden => {
				let resp = crate::rtsp::message::build_response(
					rtsp_types::StatusCode::Forbidden,
					cseq,
					&[],
					None,
				);
				return write_response(state, &resp).await;
			}
		}
	};

	// Only for the SDP parameters; the real subscription happens in SETUP.
	let sub = match subscribe_with_extern_fallback(
		state,
		&resolved.camera,
		resolved.stream,
		authenticated_user.as_deref(),
	)
	.await
	{
		Ok(s) => s,
		Err(crate::provider::StreamError::UnknownCamera) => {
			let resp = crate::rtsp::message::build_response(
				rtsp_types::StatusCode::NotFound,
				cseq,
				&[],
				None,
			);
			return write_response(state, &resp).await;
		}
		Err(e) => {
			tracing::warn!(error = %e, "provider error during DESCRIBE");
			let resp = crate::rtsp::message::build_response(
				rtsp_types::StatusCode::ServiceUnavailable,
				cseq,
				&[],
				None,
			);
			return write_response(state, &resp).await;
		}
	};

	// The stream source knows neither this connection's address nor its session.
	let mut sdp_params = sub.sdp_params.clone();
	sdp_params.server_ip = advertised_server_ip(state).to_string();
	sdp_params.session_id = generate_session_id_for_sdp();
	let sdp = crate::sdp::build(&sdp_params);
	// Release the wake lock before the write.
	drop(sub);

	let resp = crate::rtsp::message::build_response(
		rtsp_types::StatusCode::Ok,
		cseq,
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
	);
	write_response(state, &resp).await
}

fn advertised_server_ip(state: &Arc<ConnectionState>) -> std::net::IpAddr {
	if state.server_bind_ip.is_unspecified() {
		state.local_ip
	} else {
		state.server_bind_ip
	}
}

/// RFC 4566 only asks for uniqueness, so Unix seconds will do.
fn generate_session_id_for_sdp() -> String {
	use std::time::{SystemTime, UNIX_EPOCH};
	let secs = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.map(|d| d.as_secs())
		.unwrap_or(1);
	format!("{secs}")
}

pub(crate) fn scheme_matches_transport(uri: &str, is_tls: bool) -> bool {
	if uri.starts_with("rtsp://") {
		!is_tls
	} else if uri.starts_with("rtsps://") {
		is_tls
	} else {
		true
	}
}

enum AuthOutcome {
	/// The user name, for the per-camera `permitted_users` check.
	Ok(String),
	Challenge(Vec<(&'static str, String)>), // 401 with WWW-Authenticate
	Forbidden,                              // 403
}

async fn authenticate(
	state: &Arc<ConnectionState>,
	parsed: &crate::rtsp::message::ParsedRequest,
	method: &str,
) -> AuthOutcome {
	use crate::rtsp::auth::{
		AuthError, build_basic_challenge, build_digest_challenge, verify_basic, verify_digest,
	};
	let nonce = state.current_nonce.lock().await.clone();
	// Offer Basic only under TLS. Basic that a client sends unasked over plain TCP is still
	// checked: the password is already on the wire.
	let challenge = |nonce: &crate::rtsp::auth::Nonce, stale: bool| {
		let mut headers = vec![(
			"WWW-Authenticate",
			build_digest_challenge(&state.realm, nonce, stale),
		)];
		if state.is_tls {
			headers.push(("WWW-Authenticate", build_basic_challenge(&state.realm)));
		}
		AuthOutcome::Challenge(headers)
	};
	let Some(authz) = parsed.authorization.as_deref() else {
		return challenge(&nonce, false);
	};
	if authz.to_ascii_lowercase().starts_with("basic ") {
		return match verify_basic(authz, &state.users) {
			Ok(user) => AuthOutcome::Ok(user.to_string()),
			Err(AuthError::BadCredentials) => AuthOutcome::Forbidden,
			Err(_) => challenge(&nonce, false),
		};
	}
	match verify_digest(
		authz,
		method,
		&parsed.uri,
		&state.users,
		&state.realm,
		|n| n == nonce.value && !nonce.is_stale(NONCE_TTL),
	) {
		Ok(user) => AuthOutcome::Ok(user.to_string()),
		Err(AuthError::StaleNonce) => {
			let fresh = crate::rtsp::auth::Nonce::random();
			*state.current_nonce.lock().await = fresh.clone();
			challenge(&fresh, true)
		}
		Err(AuthError::BadCredentials) => AuthOutcome::Forbidden,
		Err(_) => challenge(&nonce, false),
	}
}

async fn handle_setup(
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	use crate::rtsp::session::random_hex_id;
	use crate::rtsp::transport as transport_mod;
	use crate::server::registry::{TrackEntry, TrackKind};

	let (path, track_id_num) = crate::url::split_track(crate::url::uri_path(&parsed.uri));
	let Some(resolved) = crate::url::resolve(path) else {
		let resp =
			crate::rtsp::message::build_response(rtsp_types::StatusCode::NotFound, cseq, &[], None);
		return write_response(state, &resp).await;
	};

	let authenticated_user: Option<String> = if state.users.is_empty() {
		None
	} else {
		match authenticate(state, parsed, "SETUP").await {
			AuthOutcome::Ok(user) => Some(user),
			AuthOutcome::Challenge(headers) => {
				let resp = crate::rtsp::message::build_response(
					rtsp_types::StatusCode::Unauthorized,
					cseq,
					&headers,
					None,
				);
				return write_response(state, &resp).await;
			}
			AuthOutcome::Forbidden => {
				let resp = crate::rtsp::message::build_response(
					rtsp_types::StatusCode::Forbidden,
					cseq,
					&[],
					None,
				);
				return write_response(state, &resp).await;
			}
		}
	};

	let Some(transport_header) = parsed.transport.as_deref() else {
		let resp = crate::rtsp::message::build_response(
			rtsp_types::StatusCode::BadRequest,
			cseq,
			&[],
			None,
		);
		return write_response(state, &resp).await;
	};
	let transport_spec = match transport_mod::parse(transport_header) {
		Ok(t) => t,
		Err(_) => {
			let resp = crate::rtsp::message::build_response(
				rtsp_types::StatusCode::UnsupportedTransport,
				cseq,
				&[],
				None,
			);
			return write_response(state, &resp).await;
		}
	};

	// 454 for an unknown session: never mint one under an ID the client chose. 459 for another
	// stream. Checked before `build_transport`, so that a refused SETUP binds no UDP port.
	let existing_session = match parsed.session.as_deref() {
		None => None,
		Some(sid) => {
			let status = match state.sessions.path(sid) {
				None => Some(rtsp_types::StatusCode::SessionNotFound),
				Some(path) if path != resolved => {
					Some(rtsp_types::StatusCode::AggregateOperationNotAllowed)
				}
				Some(_) => None,
			};
			if let Some(status) = status {
				let resp = crate::rtsp::message::build_response(status, cseq, &[], None);
				return write_response(state, &resp).await;
			}
			Some(sid.to_string())
		}
	};

	// The SETUP response promises this SSRC (RFC 2326 §12.39), so the RTP packets must carry it.
	let track_ssrc: u32 = rand::random();

	let (transport_impl, transport_response) =
		match build_transport(state, transport_spec, track_ssrc).await {
			Ok(v) => v,
			Err(status) => {
				let resp = crate::rtsp::message::build_response(status, cseq, &[], None);
				return write_response(state, &resp).await;
			}
		};

	// `sdp::build` numbers video 0 and audio 1. A URI without a track suffix means video.
	let track_kind = if track_id_num.unwrap_or(0) == 0 {
		TrackKind::Video
	} else {
		TrackKind::Audio
	};

	if let Some(session_id) = existing_session {
		// The session already holds the wake lock, so do not subscribe again.
		let track = TrackEntry {
			kind: track_kind,
			transport: Arc::clone(&transport_impl),
			ssrc: track_ssrc,
			initial_seq: rand::random(),
			control_uri: parsed.uri.clone(),
		};
		state.sessions.append_track(&session_id, track);
		let resp = crate::rtsp::message::build_response(
			rtsp_types::StatusCode::Ok,
			cseq,
			&[
				("Transport", transport_response),
				("Session", format!("{session_id};timeout=30")),
			],
			None,
		);
		return write_response(state, &resp).await;
	}

	let session_id = random_hex_id();
	let subscription = match subscribe_with_extern_fallback(
		state,
		&resolved.camera,
		resolved.stream,
		authenticated_user.as_deref(),
	)
	.await
	{
		Ok(s) => s,
		Err(crate::provider::StreamError::UnknownCamera) => {
			let resp = crate::rtsp::message::build_response(
				rtsp_types::StatusCode::NotFound,
				cseq,
				&[],
				None,
			);
			return write_response(state, &resp).await;
		}
		Err(crate::provider::StreamError::AccessDenied) => {
			let resp = crate::rtsp::message::build_response(
				rtsp_types::StatusCode::Forbidden,
				cseq,
				&[],
				None,
			);
			return write_response(state, &resp).await;
		}
		Err(e) => {
			tracing::warn!(error = %e, "provider error during SETUP");
			let resp = crate::rtsp::message::build_response(
				rtsp_types::StatusCode::ServiceUnavailable,
				cseq,
				&[],
				None,
			);
			return write_response(state, &resp).await;
		}
	};

	// The loop sends nothing until PLAY and sees the tracks that a later SETUP appends.
	let first_track = TrackEntry {
		kind: track_kind,
		transport: Arc::clone(&transport_impl),
		ssrc: track_ssrc,
		initial_seq: rand::random(),
		control_uri: parsed.uri.clone(),
	};
	let cancel = CancellationToken::new();
	let frames_rx = subscription.frames.resubscribe();
	let entry = crate::server::registry::SessionEntry::new(
		cancel.clone(),
		subscription,
		resolved,
		vec![first_track],
	);
	let tracks = Arc::clone(&entry.tracks);
	let play = Arc::clone(&entry.play);
	state.sessions.insert(session_id.clone(), entry);
	tokio::spawn(crate::server::session_task::run(
		frames_rx,
		tracks,
		Arc::clone(&state.sessions),
		session_id.clone(),
		play,
		cancel,
		state.closing.clone(),
	));

	let resp = crate::rtsp::message::build_response(
		rtsp_types::StatusCode::Ok,
		cseq,
		&[
			("Transport", transport_response),
			("Session", format!("{session_id};timeout=30")),
		],
		None,
	);
	write_response(state, &resp).await
}

async fn build_transport(
	state: &Arc<ConnectionState>,
	transport_spec: crate::rtsp::transport::TransportSpec,
	track_ssrc: u32,
) -> Result<(Arc<dyn crate::server::transport::Transport>, String), rtsp_types::StatusCode> {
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
		// The packets would leave the TLS connection in clear text. Players try TCP after a 461.
		transport_mod::TransportSpec::UdpUnicast { .. } if state.is_tls => {
			Err(rtsp_types::StatusCode::UnsupportedTransport)
		}
		transport_mod::TransportSpec::UdpUnicast {
			client_rtp_port,
			client_rtcp_port,
		} => {
			use std::net::SocketAddr;
			let client_rtp_addr = SocketAddr::new(state.peer_ip, client_rtp_port);
			let udp_bind_ip = if state.server_bind_ip.is_unspecified() {
				state.local_ip
			} else {
				state.server_bind_ip
			};
			let t = crate::server::transport::UdpUnicastTransport::bind(
				udp_bind_ip,
				Arc::clone(&state.udp_pool),
				client_rtp_addr,
			)
			.await
			.map_err(|_| rtsp_types::StatusCode::InternalServerError)?;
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
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let Some(sid) = &parsed.session else {
		let resp = crate::rtsp::message::build_response(
			rtsp_types::StatusCode::BadRequest,
			cseq,
			&[],
			None,
		);
		return write_response(state, &resp).await;
	};
	let Some((play, last_frame, tracks)) = state.sessions.with_entry(sid, |e| {
		(
			Arc::clone(&e.play),
			Arc::clone(&e.subscription.last_frame),
			Arc::clone(&e.tracks),
		)
	}) else {
		let resp = crate::rtsp::message::build_response(
			rtsp_types::StatusCode::SessionNotFound,
			cseq,
			&[],
			None,
		);
		return write_response(state, &resp).await;
	};

	let mut headers: Vec<(&'static str, String)> =
		vec![("Session", sid.clone()), ("Range", "npt=now-".to_string())];
	// A repeated PLAY: media already flows, so there is no first packet to describe.
	let replay = if play.is_open() {
		None
	} else {
		// `RTP-Info` must describe the same burst that the send loop replays.
		let replay = last_frame
			.video_snapshot()
			.filter(|b| !b.iframe_nals.is_empty());
		headers.push(("RTP-Info", rtp_info(&tracks, replay.as_ref())));
		replay
	};
	let resp =
		crate::rtsp::message::build_response(rtsp_types::StatusCode::Ok, cseq, &headers, None);
	write_response(state, &resp).await?;
	// Only after the reply (RFC 2326 §10.5): ffmpeg drops `$` packets while it waits for it, and
	// the replayed IDR would be lost.
	play.open(replay);
	Ok(())
}

/// RFC 2326 §12.33. Only a replayed keyframe gets an `rtptime`: the first live timestamp is not
/// known yet.
fn rtp_info(
	tracks: &std::sync::Mutex<Vec<crate::server::registry::TrackEntry>>,
	replay: Option<&crate::buffer::VideoBurst>,
) -> String {
	use crate::server::registry::TrackKind;
	let tracks = tracks.lock().expect("session tracks lock poisoned");
	tracks
		.iter()
		.map(|t| {
			let mut s = format!("url={};seq={}", t.control_uri, t.initial_seq);
			if let (TrackKind::Video, Some(b)) = (t.kind, replay) {
				s.push_str(&format!(";rtptime={}", b.captured_pts_90khz));
			}
			s
		})
		.collect::<Vec<_>>()
		.join(",")
}

/// Some firmwares advertise an `Extern` stream that they do not serve, so fall back to `Sub`.
async fn subscribe_with_extern_fallback(
	state: &Arc<ConnectionState>,
	camera: &str,
	kind: crate::url::StreamKind,
	user: Option<&str>,
) -> Result<crate::provider::SubscriptionHandle, crate::provider::StreamError> {
	match state.provider.subscribe(camera, kind, user).await {
		Err(crate::provider::StreamError::Unavailable(_))
			if kind == crate::url::StreamKind::Extern =>
		{
			tracing::debug!(camera, "Extern stream unavailable, falling back to Sub");
			state
				.provider
				.subscribe(camera, crate::url::StreamKind::Sub, user)
				.await
		}
		other => other,
	}
}

async fn handle_teardown(
	state: &Arc<ConnectionState>,
	cseq: u32,
	parsed: &crate::rtsp::message::ParsedRequest,
) -> io::Result<()> {
	let Some(sid) = &parsed.session else {
		let resp = crate::rtsp::message::build_response(
			rtsp_types::StatusCode::BadRequest,
			cseq,
			&[],
			None,
		);
		return write_response(state, &resp).await;
	};
	let removed = state.sessions.remove(sid);
	let (status, extra) = if removed.is_some() {
		(rtsp_types::StatusCode::Ok, vec![("Session", sid.clone())])
	} else {
		(rtsp_types::StatusCode::SessionNotFound, vec![])
	};
	let resp = crate::rtsp::message::build_response(status, cseq, &extra, None);
	write_response(state, &resp).await
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn find_double_crlf_locates_header_end() {
		let s = b"OPTIONS / RTSP/1.0\r\nCSeq: 1\r\n\r\n";
		assert_eq!(find_double_crlf(s), Some(s.len() - 4));
	}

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
	fn parse_content_length_returns_value() {
		let headers = b"POST / RTSP/1.0\r\nContent-Length: 42\r\n\r\n";
		assert_eq!(parse_content_length(headers), Some(42));
	}

	#[test]
	fn parse_content_length_case_insensitive() {
		let headers = b"POST / RTSP/1.0\r\ncontent-length: 7\r\n\r\n";
		assert_eq!(parse_content_length(headers), Some(7));
	}

	#[test]
	fn try_consume_request_rejects_oversize_content_length() {
		let cl = MAX_REQUEST_BYTES + 1;
		let headers = format!("POST / RTSP/1.0\r\nCSeq: 1\r\nContent-Length: {cl}\r\n\r\n");
		let mut buf = headers.into_bytes();
		let err = try_consume_request(&mut buf).expect_err("oversize must reject");
		assert!(
			err.contains("Content-Length") || err.contains("size"),
			"error: {err}"
		);
	}

	#[test]
	fn try_consume_request_rejects_overflow_content_length() {
		let cl = usize::MAX;
		let headers = format!("POST / RTSP/1.0\r\nCSeq: 1\r\nContent-Length: {cl}\r\n\r\n");
		let mut buf = headers.into_bytes();
		let err = try_consume_request(&mut buf).expect_err("overflow must reject");
		assert!(
			err.contains("Content-Length") || err.contains("size") || err.contains("overflow"),
			"error: {err}"
		);
	}

	#[test]
	fn try_consume_request_accepts_zero_content_length() {
		let req = b"OPTIONS / RTSP/1.0\r\nCSeq: 1\r\nContent-Length: 0\r\n\r\n";
		let mut buf = req.to_vec();
		let consumed = try_consume_request(&mut buf).unwrap().unwrap();
		assert_eq!(&consumed, req);
	}

	#[test]
	fn try_consume_request_accepts_small_body() {
		let body = b"abc";
		let req = format!(
			"ANNOUNCE / RTSP/1.0\r\nCSeq: 1\r\nContent-Length: {}\r\n\r\n",
			body.len()
		);
		let mut buf = req.as_bytes().to_vec();
		buf.extend_from_slice(body);
		let consumed = try_consume_request(&mut buf).unwrap().unwrap();
		assert_eq!(consumed.len(), req.len() + body.len());
	}

	use crate::buffer::LastFrameBuffer;
	use crate::provider::{Frame, StreamError, SubscriptionHandle};
	use crate::rtsp::auth::Nonce;
	use crate::sdp::{SdpParams, VideoParams};
	use std::net::Ipv4Addr;

	#[derive(Default)]
	struct MockProv {
		unavailable_extern: std::sync::atomic::AtomicBool,
		deny_access: std::sync::atomic::AtomicBool,
		internal_error: std::sync::atomic::AtomicBool,
		known: std::sync::Mutex<Vec<String>>,
		burst: std::sync::Mutex<Option<crate::buffer::VideoBurst>>,
	}

	impl MockProv {
		fn with_cameras(names: &[&str]) -> Arc<Self> {
			Arc::new(Self {
				known: std::sync::Mutex::new(names.iter().map(|s| s.to_string()).collect()),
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
			_user: Option<&str>,
		) -> Result<SubscriptionHandle, StreamError> {
			if self
				.internal_error
				.load(std::sync::atomic::Ordering::SeqCst)
			{
				return Err(StreamError::Internal("boom".into()));
			}
			if self.deny_access.load(std::sync::atomic::Ordering::SeqCst) {
				return Err(StreamError::AccessDenied);
			}
			let known = self.known.lock().unwrap();
			if !known.iter().any(|n| n == camera) {
				return Err(StreamError::UnknownCamera);
			}
			if kind == crate::url::StreamKind::Extern
				&& self
					.unavailable_extern
					.load(std::sync::atomic::Ordering::SeqCst)
			{
				return Err(StreamError::Unavailable("extern-na".into()));
			}
			let (_tx, rx) = tokio::sync::broadcast::channel::<Frame>(16);
			let last_frame = Arc::new(LastFrameBuffer::new());
			if let Some(burst) = self.burst.lock().unwrap().clone() {
				last_frame.replace_video(burst);
			}
			Ok(SubscriptionHandle {
				frames: rx,
				sdp_params: SdpParams {
					server_ip: "0.0.0.0".to_string(),
					session_id: "0".to_string(),
					session_name: camera.to_string(),
					video: Some(VideoParams {
						codec: crate::codec::VideoCodec::H264,
						payload_type: 96,
						sps: vec![0x67, 0x42, 0x00, 0x1f],
						pps: vec![0x68, 0xce],
						vps: None,
						profile_level_id: [0x42, 0x00, 0x1f],
					}),
					audio: None,
				},
				last_frame,
				guard: Box::new(()),
			})
		}
	}

	fn make_state(
		provider: Arc<dyn crate::provider::StreamProvider>,
	) -> (Arc<ConnectionState>, tokio::io::DuplexStream) {
		make_state_with_users(provider, vec![])
	}

	fn make_state_with_users(
		provider: Arc<dyn crate::provider::StreamProvider>,
		users: Vec<UserCred>,
	) -> (Arc<ConnectionState>, tokio::io::DuplexStream) {
		make_state_full(provider, users, false)
	}

	fn make_state_full(
		provider: Arc<dyn crate::provider::StreamProvider>,
		users: Vec<UserCred>,
		is_tls: bool,
	) -> (Arc<ConnectionState>, tokio::io::DuplexStream) {
		let (client, server) = tokio::io::duplex(64 * 1024);
		let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
			Arc::new(Mutex::new(Box::new(server)));
		let state = Arc::new(ConnectionState {
			provider,
			users,
			realm: "test-realm".into(),
			current_nonce: Mutex::new(Nonce::random()),
			sessions: Arc::new(SessionRegistry::new()),
			udp_pool: Arc::new(UdpPortPool::new()),
			server_bind_ip: std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
			peer_ip: std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
			local_ip: std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
			is_tls,
			writer,
			closing: CancellationToken::new(),
		});
		(state, client)
	}

	async fn read_response(client: &mut tokio::io::DuplexStream) -> (String, Vec<u8>) {
		use tokio::io::AsyncReadExt;
		let mut buf = Vec::new();
		let mut tmp = [0u8; 4096];
		loop {
			let n = client.read(&mut tmp).await.unwrap();
			if n == 0 {
				break;
			}
			buf.extend_from_slice(&tmp[..n]);
			if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
				let head = std::str::from_utf8(&buf[..pos + 4]).unwrap().to_string();
				let mut cl = 0usize;
				for line in head.split("\r\n") {
					if let Some((k, v)) = line.split_once(':')
						&& k.eq_ignore_ascii_case("Content-Length")
					{
						cl = v.trim().parse().unwrap_or(0);
					}
				}
				let body_start = pos + 4;
				while buf.len() < body_start + cl {
					let n = client.read(&mut tmp).await.unwrap();
					if n == 0 {
						break;
					}
					buf.extend_from_slice(&tmp[..n]);
				}
				return (head, buf[body_start..body_start + cl].to_vec());
			}
		}
		panic!("no response");
	}

	fn status_of(head: &str) -> u16 {
		head.split_whitespace().nth(1).unwrap().parse().unwrap()
	}

	#[tokio::test(start_paused = true)]
	async fn handle_connection_closes_on_initial_request_timeout() {
		use std::net::Ipv4Addr;
		let provider = MockProv::with_cameras(&["cam1"]);
		let (client, server) = tokio::io::duplex(64 * 1024);
		let cancel = CancellationToken::new();
		let task = tokio::spawn(async move {
			handle_connection(
				server,
				provider,
				vec![],
				"test".into(),
				Arc::new(crate::server::udp_pool::UdpPortPool::new()),
				std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
				std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
				std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
				false,
				cancel.clone(),
			)
			.await;
		});

		tokio::task::yield_now().await;
		tokio::time::advance(INITIAL_REQUEST_TIMEOUT + std::time::Duration::from_secs(1)).await;

		let res = tokio::time::timeout(std::time::Duration::from_secs(2), task).await;
		assert!(
			res.is_ok(),
			"handle_connection must close on initial-request timeout"
		);
		drop(client);
	}

	#[tokio::test(start_paused = true)]
	async fn handle_connection_reaps_post_request_idleness_when_no_session() {
		use std::net::Ipv4Addr;
		let provider = MockProv::with_cameras(&["cam1"]);
		let (mut client, server) = tokio::io::duplex(64 * 1024);
		let cancel = CancellationToken::new();
		let cancel_for_task = cancel.clone();
		let task = tokio::spawn(async move {
			handle_connection(
				server,
				provider,
				vec![],
				"test".into(),
				Arc::new(crate::server::udp_pool::UdpPortPool::new()),
				std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
				std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
				std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
				false,
				cancel_for_task,
			)
			.await;
		});

		use tokio::io::AsyncWriteExt;
		client
			.write_all(b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n")
			.await
			.unwrap();
		let mut sink = vec![0u8; 4096];
		use tokio::io::AsyncReadExt;
		let _ = tokio::time::timeout(
			std::time::Duration::from_millis(100),
			client.read(&mut sink),
		)
		.await;

		tokio::time::advance(INITIAL_REQUEST_TIMEOUT + std::time::Duration::from_secs(1)).await;
		let res = tokio::time::timeout(std::time::Duration::from_secs(2), task).await;
		assert!(
			res.is_ok(),
			"handler must reap idle pre-session connection past the rolling deadline"
		);
		let _ = cancel;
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
		] {
			let (mut client, _cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
			let mut rr = ResponseReader::default();
			client
				.write_all(b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
				.await
				.unwrap();
			let sid = session_of(&rr.next(&mut client).await);
			let message = message.replace("{sid}", &sid);
			for _ in 0..times {
				tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
				client.write_all(message.as_bytes()).await.unwrap();
			}
			// The sweep leaves the connection past its request deadline, so it closes too.
			assert_eq!(task.is_finished(), !alive, "{secs} s, {message:?}");
			if alive {
				client
					.write_all(
						format!(
							"TEARDOWN rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nSession: {sid}\r\n\r\n"
						)
						.as_bytes(),
					)
					.await
					.unwrap();
				let mut head = rr.next(&mut client).await;
				while !head.contains("CSeq: 3") {
					head = rr.next(&mut client).await;
				}
				assert_eq!(status_of(&head), 200, "{secs} s, {message:?}");
			}
		}
	}

	fn spawn_connection(
		provider: Arc<dyn crate::provider::StreamProvider>,
	) -> (
		tokio::io::DuplexStream,
		CancellationToken,
		tokio::task::JoinHandle<()>,
	) {
		let lo = std::net::IpAddr::V4(Ipv4Addr::LOCALHOST);
		spawn_connection_with_ips(provider, lo, lo)
	}

	fn spawn_connection_with_ips(
		provider: Arc<dyn crate::provider::StreamProvider>,
		server_bind_ip: std::net::IpAddr,
		local_ip: std::net::IpAddr,
	) -> (
		tokio::io::DuplexStream,
		CancellationToken,
		tokio::task::JoinHandle<()>,
	) {
		let (client, server) = tokio::io::duplex(256 * 1024);
		let cancel = CancellationToken::new();
		let task = tokio::spawn(handle_connection(
			server,
			provider,
			vec![],
			"test".into(),
			Arc::new(crate::server::udp_pool::UdpPortPool::new()),
			server_bind_ip,
			local_ip,
			local_ip,
			false,
			cancel.clone(),
		));
		(client, cancel, task)
	}

	#[tokio::test]
	async fn v4_mapped_local_ip_is_advertised_as_plain_ipv4() {
		use tokio::io::AsyncWriteExt;
		let mapped: std::net::IpAddr = "::ffff:127.0.0.1".parse().unwrap();
		let (mut client, cancel, task) = spawn_connection_with_ips(
			MockProv::with_cameras(&["cam1"]),
			std::net::IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
			mapped,
		);
		client
			.write_all(b"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 1\r\n\r\n")
			.await
			.unwrap();
		let mut rr = ResponseReader::default();
		let head = rr.next(&mut client).await;
		assert_eq!(status_of(&head), 200);
		let sdp = String::from_utf8(rr.body.clone()).unwrap();
		assert!(sdp.contains("c=IN IP4 127.0.0.1\r\n"), "{sdp}");
		cancel.cancel();
		task.await.unwrap();
	}

	/// Keeps leftover bytes between calls and sets `$` frames aside.
	#[derive(Default)]
	struct ResponseReader {
		buf: Vec<u8>,
		/// (channel, payload)
		frames: Vec<(u8, Vec<u8>)>,
		/// Body of the last response returned by `next`.
		body: Vec<u8>,
	}

	impl ResponseReader {
		async fn next(&mut self, client: &mut tokio::io::DuplexStream) -> String {
			self.read_until(client, false).await.unwrap()
		}

		/// Fails if an RTSP response arrives first.
		async fn frame(&mut self, client: &mut tokio::io::DuplexStream) -> (u8, Vec<u8>) {
			if self.frames.is_empty() {
				assert!(self.read_until(client, true).await.is_none());
			}
			self.frames.remove(0)
		}

		async fn read_until(
			&mut self,
			client: &mut tokio::io::DuplexStream,
			want_frame: bool,
		) -> Option<String> {
			use tokio::io::AsyncReadExt;
			loop {
				if self.buf.first() == Some(&b'$') && self.buf.len() >= 4 {
					let len = usize::from(u16::from_be_bytes([self.buf[2], self.buf[3]]));
					if self.buf.len() >= 4 + len {
						let frame: Vec<u8> = self.buf.drain(..4 + len).collect();
						self.frames.push((frame[1], frame[4..].to_vec()));
						if want_frame {
							return None;
						}
						continue;
					}
				} else if let Some(pos) = find_double_crlf(&self.buf) {
					let head = String::from_utf8(self.buf[..pos + 4].to_vec()).unwrap();
					let cl = parse_content_length(head.as_bytes()).unwrap_or(0);
					if self.buf.len() >= pos + 4 + cl {
						let msg: Vec<u8> = self.buf.drain(..pos + 4 + cl).collect();
						self.body = msg[pos + 4..].to_vec();
						assert!(!want_frame, "expected a $ frame, got {head}");
						return Some(head);
					}
				}
				let mut tmp = [0u8; 4096];
				let n =
					tokio::time::timeout(std::time::Duration::from_secs(2), client.read(&mut tmp))
						.await
						.expect("timed out waiting for response")
						.unwrap();
				assert!(n > 0, "connection closed while waiting for a response");
				self.buf.extend_from_slice(&tmp[..n]);
			}
		}
	}

	fn session_of(head: &str) -> String {
		head.split("\r\n")
			.find_map(|l| l.strip_prefix("Session: "))
			.expect("Session header")
			.split(';')
			.next()
			.unwrap()
			.to_string()
	}

	#[tokio::test]
	async fn pipelined_requests_in_one_read_all_get_answered() {
		use tokio::io::AsyncWriteExt;
		let (mut client, cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		client
			.write_all(
				b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n\
				  OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\n\r\n",
			)
			.await
			.unwrap();
		let mut rr = ResponseReader::default();
		assert!(rr.next(&mut client).await.contains("CSeq: 1"));
		assert!(rr.next(&mut client).await.contains("CSeq: 2"));
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn client_interleaved_frames_are_demuxed_not_parsed_as_requests() {
		// GStreamer and live555 send receiver reports on the RTCP channel. This one is split across two
		// writes and glued to the next request.
		use tokio::io::AsyncWriteExt;
		let (mut client, cancel, task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		let mut rr = ResponseReader::default();
		client
			.write_all(b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
			.await
			.unwrap();
		let head = rr.next(&mut client).await;
		assert_eq!(status_of(&head), 200);
		let sid = session_of(&head);

		let rtcp_rr = [0x81u8, 201, 0x00, 0x07, 1, 2, 3, 4];
		let mut frame = vec![b'$', 1, 0, rtcp_rr.len() as u8];
		frame.extend_from_slice(&rtcp_rr);
		client.write_all(&frame[..3]).await.unwrap();
		tokio::task::yield_now().await;
		let mut rest = frame[3..].to_vec();
		rest.extend_from_slice(
			format!("GET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\n\r\n")
				.as_bytes(),
		);
		client.write_all(&rest).await.unwrap();
		let head = rr.next(&mut client).await;
		assert_eq!(status_of(&head), 200, "{head}");
		assert!(head.contains("CSeq: 2"));
		assert!(!task.is_finished());
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn connection_closes_when_the_stream_ends() {
		// MockProv drops its sender in `subscribe`, so the stream ends as soon as PLAY starts it.
		use tokio::io::AsyncWriteExt;
		let (mut client, _cancel, _task) = spawn_connection(MockProv::with_cameras(&["cam1"]));
		let mut rr = ResponseReader::default();
		client
			.write_all(b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
			.await
			.unwrap();
		let sid = session_of(&rr.next(&mut client).await);
		client
			.write_all(
				format!("PLAY rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\n\r\n")
					.as_bytes(),
			)
			.await
			.unwrap();
		assert_eq!(status_of(&rr.next(&mut client).await), 200);
		let eof = client.read_to_end(&mut rr.buf);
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
			.write_all(
				b"ANNOUNCE rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nContent-Length: 3\r\n\r\nv=0",
			)
			.await
			.unwrap();
		let mut rr = ResponseReader::default();
		let head = rr.next(&mut client).await;
		assert_eq!(status_of(&head), 501);
		assert!(head.contains("CSeq: 3"));
		client
			.write_all(b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 4\r\n\r\n")
			.await
			.unwrap();
		assert_eq!(status_of(&rr.next(&mut client).await), 200);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn set_parameter_empty_body_is_keepalive_and_body_gets_451() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\nSession: abc\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(head.contains("Session: abc"));
		let req =
			b"SET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nContent-Length: 6\r\n\r\nfoo: 1";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 451);
	}

	#[tokio::test]
	async fn dispatch_options_returns_200_with_public_header() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(head.contains("Public:"));
		assert!(head.contains("OPTIONS"));
	}

	#[tokio::test]
	async fn dispatch_malformed_returns_400_and_err() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"not a valid rtsp request\r\n\r\n";
		let res = dispatch_request(&state, req).await;
		assert!(res.is_err());
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 400);
	}

	#[tokio::test]
	async fn getparameter_echoes_session_header() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"GET_PARAMETER rtsp://x/cam1 RTSP/1.0\r\nCSeq: 2\r\nSession: abc123\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(head.contains("Session:"));
	}

	#[tokio::test]
	async fn pause_returns_200_ok() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"PAUSE rtsp://x/cam1 RTSP/1.0\r\nCSeq: 3\r\nSession: sid\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
	}

	#[tokio::test]
	async fn describe_unknown_camera_returns_404() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"DESCRIBE rtsp://x/nocam/main RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 404);
	}

	#[tokio::test]
	async fn describe_bad_path_returns_404() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"DESCRIBE rtsp://x/ RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 404);
	}

	#[tokio::test]
	async fn describe_provider_internal_error_returns_503() {
		let provider = MockProv::with_cameras(&["cam1"]);
		provider
			.internal_error
			.store(true, std::sync::atomic::Ordering::SeqCst);
		let (state, mut client) = make_state(provider);
		let req = b"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 503);
	}

	#[tokio::test]
	async fn describe_happy_path_returns_200_with_sdp() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, body) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(head.contains("application/sdp"));
		assert!(head.contains("Content-Base:"));
		assert!(!body.is_empty());
	}

	#[tokio::test]
	async fn describe_extern_fallback_to_sub_on_unavailable() {
		let provider = MockProv::with_cameras(&["cam1"]);
		provider
			.unavailable_extern
			.store(true, std::sync::atomic::Ordering::SeqCst);
		let (state, mut client) = make_state(provider);
		let req = b"DESCRIBE rtsp://x/cam1/extern RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
	}

	#[tokio::test]
	async fn describe_without_auth_when_users_set_returns_401() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let users = vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}];
		let (state, mut client) = make_state_with_users(provider, users);
		let req = b"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 401);
		assert!(head.contains("WWW-Authenticate: Digest"));
		assert!(
			!head.contains("Basic realm"),
			"Basic must not be offered over plain TCP: {head}"
		);
	}

	#[tokio::test]
	async fn describe_challenge_offers_basic_only_over_tls() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let users = vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}];
		let (state, mut client) = make_state_full(provider, users, true);
		let req = b"DESCRIBE rtsps://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 401);
		assert!(head.contains("WWW-Authenticate: Digest"));
		assert!(head.contains("Basic realm"), "{head}");
	}

	#[tokio::test]
	async fn describe_bad_basic_creds_returns_403() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let users = vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}];
		let (state, mut client) = make_state_with_users(provider, users);
		use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
		let bad = B64.encode("alice:wrong");
		let req = format!(
			"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\nAuthorization: Basic {bad}\r\n\r\n"
		);
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 403);
	}

	#[tokio::test]
	async fn describe_good_basic_creds_returns_200() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let users = vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}];
		let (state, mut client) = make_state_with_users(provider, users);
		use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
		let tok = B64.encode("alice:pw");
		let req = format!(
			"DESCRIBE rtsp://x/cam1/main RTSP/1.0\r\nCSeq: 4\r\nAuthorization: Basic {tok}\r\n\r\n"
		);
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
	}

	#[tokio::test]
	async fn digest_login_needs_the_current_fresh_nonce() {
		let uri = "rtsp://x/cam1/main";
		for (case, status) in [("current", 200), ("other", 401), ("expired", 401)] {
			let users = vec![UserCred {
				name: "alice".into(),
				password: "pw".into(),
			}];
			let (state, mut client) =
				make_state_with_users(MockProv::with_cameras(&["cam1"]), users);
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
				"pw",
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
			let (head, _) = read_response(&mut client).await;
			assert_eq!(status_of(&head), status, "{case}");
			if status == 401 {
				assert!(head.contains("stale=true"), "{case}: {head}");
				let fresh = state.current_nonce.lock().await.value.clone();
				assert_ne!(fresh, current, "{case}");
				assert!(head.contains(&fresh), "{case}: {head}");
			}
		}
	}

	#[tokio::test]
	async fn setup_unknown_path_returns_404() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/ RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 404);
	}

	#[tokio::test]
	async fn setup_missing_transport_returns_400() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 400);
	}

	#[tokio::test]
	async fn setup_bad_transport_returns_461() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: bogus/transport\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 461);
	}

	#[tokio::test]
	async fn setup_unknown_camera_returns_404() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/nocam/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 404);
	}

	#[tokio::test]
	async fn setup_provider_access_denied_returns_403() {
		let provider = MockProv::with_cameras(&["cam1"]);
		provider
			.deny_access
			.store(true, std::sync::atomic::Ordering::SeqCst);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 403);
	}

	#[tokio::test]
	async fn setup_provider_internal_error_returns_503() {
		let provider = MockProv::with_cameras(&["cam1"]);
		provider
			.internal_error
			.store(true, std::sync::atomic::Ordering::SeqCst);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 503);
	}

	#[tokio::test]
	async fn setup_auth_required_without_creds_returns_401() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let users = vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}];
		let (state, mut client) = make_state_with_users(provider, users);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 401);
	}

	#[tokio::test]
	async fn setup_forbidden_auth_returns_403() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let users = vec![UserCred {
			name: "alice".into(),
			password: "pw".into(),
		}];
		let (state, mut client) = make_state_with_users(provider, users);
		use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
		let bad = B64.encode("alice:bad");
		let req = format!(
			"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\nAuthorization: Basic {bad}\r\n\r\n"
		);
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 403);
	}

	#[tokio::test]
	async fn play_without_session_header_returns_400() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"PLAY rtsp://x/cam1 RTSP/1.0\r\nCSeq: 6\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 400);
	}

	#[tokio::test]
	async fn play_unknown_session_returns_454() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"PLAY rtsp://x/cam1 RTSP/1.0\r\nCSeq: 6\r\nSession: nosuch\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 454);
	}

	#[tokio::test]
	async fn teardown_without_session_returns_400() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"TEARDOWN rtsp://x/cam1 RTSP/1.0\r\nCSeq: 7\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 400);
	}

	#[tokio::test]
	async fn teardown_unknown_session_returns_454() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"TEARDOWN rtsp://x/cam1 RTSP/1.0\r\nCSeq: 7\r\nSession: nosuch\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 454);
	}

	#[test]
	fn scheme_matches_transport_table() {
		use super::scheme_matches_transport;
		assert!(scheme_matches_transport("rtsp://h/c", false));
		assert!(scheme_matches_transport("rtsps://h/c", true));
		assert!(!scheme_matches_transport("rtsp://h/c", true));
		assert!(!scheme_matches_transport("rtsps://h/c", false));
		assert!(scheme_matches_transport("file:///etc/passwd", false));
	}

	#[tokio::test]
	async fn rtsps_uri_on_plain_connection_returns_400() {
		use tokio::io::AsyncWriteExt;
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"DESCRIBE rtsps://x/cam1/main RTSP/1.0\r\nCSeq: 1\r\n\r\n";
		client.write_all(req).await.unwrap();
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 400, "got: {head}");
	}

	#[tokio::test]
	async fn rtsp_uri_on_plain_connection_dispatches_normally() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 7\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
	}

	#[test]
	fn advertised_server_ip_prefers_explicit_bind() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (client, _server) = tokio::io::duplex(4096);
		let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
			Arc::new(Mutex::new(Box::new(client)));
		let explicit = std::net::IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
		let state = Arc::new(ConnectionState {
			provider,
			users: vec![],
			realm: "t".into(),
			current_nonce: Mutex::new(Nonce::random()),
			sessions: Arc::new(SessionRegistry::new()),
			udp_pool: Arc::new(UdpPortPool::new()),
			server_bind_ip: explicit,
			peer_ip: std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
			local_ip: std::net::IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
			is_tls: false,
			writer,
			closing: CancellationToken::new(),
		});
		assert_eq!(advertised_server_ip(&state), explicit);
	}

	#[test]
	fn advertised_server_ip_uses_local_when_bind_unspecified() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (client, _server) = tokio::io::duplex(4096);
		let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
			Arc::new(Mutex::new(Box::new(client)));
		let local = std::net::IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50));
		let state = Arc::new(ConnectionState {
			provider,
			users: vec![],
			realm: "t".into(),
			current_nonce: Mutex::new(Nonce::random()),
			sessions: Arc::new(SessionRegistry::new()),
			udp_pool: Arc::new(UdpPortPool::new()),
			server_bind_ip: std::net::IpAddr::V4(Ipv4Addr::UNSPECIFIED),
			peer_ip: std::net::IpAddr::V4(Ipv4Addr::LOCALHOST),
			local_ip: local,
			is_tls: false,
			writer,
			closing: CancellationToken::new(),
		});
		assert_eq!(advertised_server_ip(&state), local);
	}

	#[test]
	fn generate_session_id_returns_numeric_string() {
		let id = generate_session_id_for_sdp();
		assert!(id.chars().all(|c| c.is_ascii_digit()));
	}

	#[tokio::test]
	async fn setup_tcp_interleaved_then_teardown_happy_path() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(head.contains("Session:"));
		let sid = head
			.split("\r\n")
			.find_map(|l| l.strip_prefix("Session: "))
			.unwrap()
			.split(';')
			.next()
			.unwrap()
			.to_string();

		let req = format!("TEARDOWN rtsp://x/cam1 RTSP/1.0\r\nCSeq: 7\r\nSession: {sid}\r\n\r\n");
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(state.sessions.is_empty());
	}

	#[tokio::test]
	async fn setup_append_track_on_existing_session() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		let sid = head
			.split("\r\n")
			.find_map(|l| l.strip_prefix("Session: "))
			.unwrap()
			.split(';')
			.next()
			.unwrap()
			.to_string();

		let req = format!(
			"SETUP rtsp://x/cam1/main/trackID=1 RTSP/1.0\r\nCSeq: 6\r\nSession: {sid}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n"
		);
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
	}

	#[tokio::test]
	async fn setup_with_unknown_session_returns_454() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nSession: made-up\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 454);
		assert!(
			state.sessions.is_empty(),
			"no session minted under a client ID"
		);
	}

	#[tokio::test]
	async fn setup_append_for_other_presentation_returns_459() {
		let provider = MockProv::with_cameras(&["cam1", "cam2"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		let sid = session_of(&head);
		for (cseq, uri) in [(6, "cam2/main"), (7, "cam1/sub")] {
			let req = format!(
				"SETUP rtsp://x/{uri}/trackID=1 RTSP/1.0\r\nCSeq: {cseq}\r\nSession: {sid}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n"
			);
			dispatch_request(&state, req.as_bytes()).await.unwrap();
			let (head, _) = read_response(&mut client).await;
			assert_eq!(status_of(&head), 459, "{uri}");
		}
		let tracks = state.sessions.tracks_arc(&sid).unwrap();
		assert_eq!(tracks.lock().unwrap().len(), 1);
	}

	#[tokio::test]
	async fn play_response_precedes_replay_and_rtp_info_describes_it() {
		use tokio::io::AsyncWriteExt;
		let provider = MockProv::with_cameras(&["cam1"]);
		*provider.burst.lock().unwrap() = Some(crate::buffer::VideoBurst {
			codec: crate::codec::VideoCodec::H264,
			iframe_nals: vec![vec![0x65, 0xaa, 0xbb]],
			captured_pts_90khz: 12_345,
		});
		let (mut client, cancel, task) = spawn_connection(provider);
		let mut rr = ResponseReader::default();
		let video_uri = "rtsp://x/cam1/main/trackID=0";
		let audio_uri = "rtsp://x/cam1/main/trackID=1";
		client
			.write_all(format!("SETUP {video_uri} RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n").as_bytes())
			.await
			.unwrap();
		let sid = session_of(&rr.next(&mut client).await);
		client
			.write_all(format!("SETUP {audio_uri} RTSP/1.0\r\nCSeq: 2\r\nSession: {sid}\r\nTransport: RTP/AVP/TCP;unicast;interleaved=2-3\r\n\r\n").as_bytes())
			.await
			.unwrap();
		assert_eq!(status_of(&rr.next(&mut client).await), 200);

		client
			.write_all(
				format!("PLAY rtsp://x/cam1/main/ RTSP/1.0\r\nCSeq: 3\r\nSession: {sid}\r\n\r\n")
					.as_bytes(),
			)
			.await
			.unwrap();
		let head = rr.next(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(rr.frames.is_empty(), "media arrived before the PLAY reply");
		let rtp_info = head
			.split("\r\n")
			.find_map(|l| l.strip_prefix("RTP-Info: "))
			.expect("RTP-Info");
		let (video_info, audio_info) = rtp_info.split_once(',').unwrap();
		assert!(video_info.starts_with(&format!("url={video_uri};seq=")));
		assert!(video_info.ends_with(";rtptime=12345"), "{video_info}");
		assert!(audio_info.starts_with(&format!("url={audio_uri};seq=")));
		let seq: u16 = video_info
			.split(';')
			.find_map(|p| p.strip_prefix("seq="))
			.unwrap()
			.parse()
			.unwrap();

		let (channel, rtp) = rr.frame(&mut client).await;
		assert_eq!(channel, 0);
		assert_eq!(u16::from_be_bytes([rtp[2], rtp[3]]), seq);
		assert_eq!(u32::from_be_bytes([rtp[4], rtp[5], rtp[6], rtp[7]]), 12_345);
		cancel.cancel();
		task.await.unwrap();
	}

	#[tokio::test]
	async fn play_on_existing_session_returns_200() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		let sid = head
			.split("\r\n")
			.find_map(|l| l.strip_prefix("Session: "))
			.unwrap()
			.split(';')
			.next()
			.unwrap()
			.to_string();

		let req = format!("PLAY rtsp://x/cam1 RTSP/1.0\r\nCSeq: 6\r\nSession: {sid}\r\n\r\n");
		dispatch_request(&state, req.as_bytes()).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
	}

	#[tokio::test]
	async fn setup_udp_transport_happy_path() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state(provider);
		let req = b"SETUP rtsp://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP;unicast;client_port=50000-50001\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 200);
		assert!(head.contains("server_port="));
	}

	#[tokio::test]
	async fn setup_udp_over_tls_returns_461() {
		let provider = MockProv::with_cameras(&["cam1"]);
		let (state, mut client) = make_state_full(provider, vec![], true);
		let req = b"SETUP rtsps://x/cam1/main/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP;unicast;client_port=50000-50001\r\n\r\n";
		dispatch_request(&state, req).await.unwrap();
		let (head, _) = read_response(&mut client).await;
		assert_eq!(status_of(&head), 461);
	}
}
