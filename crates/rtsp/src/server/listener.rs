use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

use crate::provider::StreamProvider;
use crate::rtsp::auth::UserCred;
use crate::server::connection::{ServerState, handle_connection};
use crate::server::tls::TlsConfig;
use crate::server::udp_pool::UdpPortPool;

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// A lasting error, e.g. no free file descriptors, must not spin the loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Keeps one client from taking every slot. go2rtc and Frigate open one or two for each stream.
const MAX_CONNECTIONS_PER_PEER: usize = 64;

/// A client can reach a limit many times per second.
const LIMIT_WARNING_INTERVAL: Duration = Duration::from_secs(60);

fn warning_due(last: &mut Option<Instant>) -> bool {
	let due = last.is_none_or(|t| t.elapsed() >= LIMIT_WARNING_INTERVAL);
	if due {
		*last = Some(Instant::now());
	}
	due
}

#[derive(Clone)]
pub struct ServerConfig {
	pub realm: String,
	/// User credentials. Empty list means no authentication.
	pub users: Vec<UserCred>,
	pub tls: Option<TlsConfig>,
	/// Connections beyond the cap wait in the OS listen backlog.
	pub max_connections: usize,
}

pub struct RtspServer;

impl RtspServer {
	/// Takes a bound listener, so that a port in use stops the daemon at startup.
	#[expect(
		clippy::disallowed_methods,
		reason = "waits ACCEPT_ERROR_BACKOFF after an error"
	)]
	pub async fn serve_with_listener(
		listener: TcpListener,
		config: ServerConfig,
		provider: Arc<dyn StreamProvider>,
		cancel: CancellationToken,
	) {
		let ServerConfig {
			realm,
			users,
			tls,
			max_connections,
		} = config;
		let bind = listener
			.local_addr()
			.expect("a bound listener has an address");
		let acceptor = tls.map(|t| TlsAcceptor::from(t.server_config));
		let scheme = if acceptor.is_some() { "rtsps" } else { "rtsp" };
		tracing::info!(%bind, scheme, max_connections, "RTSP server listening");

		let server = Arc::new(ServerState {
			provider,
			users,
			realm,
			udp_pool: Arc::new(UdpPortPool::new()),
			bind_ip: bind.ip().to_canonical(),
			is_tls: acceptor.is_some(),
		});
		let conn_sem = Arc::new(tokio::sync::Semaphore::new(max_connections));
		// Each connection of an address holds a clone, so its strong count is their number.
		let mut peers: HashMap<IpAddr, Weak<()>> = HashMap::new();
		let (mut full_warned_at, mut peer_warned_at) = (None, None);

		loop {
			if conn_sem.available_permits() == 0 && warning_due(&mut full_warned_at) {
				tracing::warn!(
					scheme,
					"all {max_connections} connections are taken; new players wait until one closes"
				);
			}
			// Take the slot before `accept`, so that excess clients stay in the OS backlog.
			let permit = tokio::select! {
				_ = cancel.cancelled() => {
					tracing::info!(scheme, "RTSP server shutting down");
					return;
				}
				p = Arc::clone(&conn_sem).acquire_owned() => match p {
					Ok(p) => p,
					Err(_) => return, // semaphore closed
				}
			};
			tokio::select! {
				_ = cancel.cancelled() => {
					tracing::info!(scheme, "RTSP server shutting down");
					return;
				}
				result = listener.accept() => {
					let (stream, peer) = match result {
						Ok(pair) => pair,
						Err(e) => {
							tracing::warn!(error = %e, "accept failed");
							tokio::select! {
								_ = cancel.cancelled() => return,
								_ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => continue,
							}
						}
					};
					// Read these before the TLS wrap, which hides them.
					let peer_ip = peer.ip().to_canonical();
					peers.retain(|_, held| held.strong_count() > 0);
					let held = peers.get(&peer_ip).and_then(Weak::upgrade).unwrap_or_default();
					if Arc::strong_count(&held) > MAX_CONNECTIONS_PER_PEER {
						if warning_due(&mut peer_warned_at) {
							tracing::warn!(
								peer = %peer_ip,
								scheme,
								"refused: this address already holds {MAX_CONNECTIONS_PER_PEER} connections"
							);
						}
						continue;
					}
					peers.insert(peer_ip, Arc::downgrade(&held));
					let _ = stream.set_nodelay(true);
					let local = stream
						.local_addr()
						.unwrap_or_else(|e| {
							tracing::warn!(error = %e, "local_addr() failed; falling back to loopback");
							(std::net::Ipv4Addr::LOCALHOST, 0).into()
						});
					let (server, cancel) = (Arc::clone(&server), cancel.clone());
					match acceptor.clone() {
						None => {
							tracing::debug!(peer = %peer, "new RTSP connection");
							tokio::spawn(async move {
								handle_connection(stream, server, peer, local, cancel).await;
								drop((permit, held));
							});
						}
						Some(acceptor) => {
							tracing::debug!(peer = %peer, "new RTSPS connection (TLS handshake pending)");
							tokio::spawn(async move {
								let handshake = acceptor.accept(stream);
								match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, handshake).await {
									Ok(Ok(tls)) => {
										handle_connection(tls, server, peer, local, cancel).await;
									}
									Ok(Err(e)) => {
										tracing::warn!(peer = %peer, error = %e, "TLS handshake failed");
									}
									Err(_) => {
										tracing::warn!(peer = %peer, "TLS handshake timed out");
									}
								}
								drop((permit, held));
							});
						}
					}
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::net::SocketAddr;

	use crate::provider::{Frame, StreamError, StreamProvider, SubscriptionHandle};
	use crate::sdp::{SdpParams, VideoParams};
	use crate::url::StreamKind;
	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	use tokio::net::TcpStream;

	struct NoopProvider;

	#[async_trait::async_trait]
	impl StreamProvider for NoopProvider {
		async fn subscribe(
			&self,
			camera: &str,
			_kind: StreamKind,
			_user: Option<&str>,
		) -> Result<SubscriptionHandle, StreamError> {
			let (_tx, rx) = tokio::sync::broadcast::channel::<Frame>(1);
			Ok(SubscriptionHandle {
				frames: rx,
				sdp_params: SdpParams {
					session_name: camera.to_string(),
					video: Some(VideoParams {
						codec: crate::codec::VideoCodec::H264,
						sps: vec![],
						pps: vec![],
						vps: None,
					}),
					audio: None,
				},
				last_frame: Arc::new(crate::buffer::LastFrameBuffer::new()),
				guard: Box::new(()),
			})
		}
	}

	type Served = tokio::task::JoinHandle<()>;

	async fn serve(max_connections: usize) -> (SocketAddr, CancellationToken, Served) {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let cancel = CancellationToken::new();
		let server = tokio::spawn(RtspServer::serve_with_listener(
			listener,
			config(max_connections),
			Arc::new(NoopProvider),
			cancel.clone(),
		));
		(addr, cancel, server)
	}

	fn config(max_connections: usize) -> ServerConfig {
		ServerConfig {
			realm: "test".into(),
			users: vec![],
			tls: None,
			max_connections,
		}
	}

	/// `false` when the server has closed the connection.
	async fn is_served(client: &mut TcpStream) -> bool {
		let _ = client
			.write_all(b"OPTIONS rtsp://x/cam1 RTSP/1.0\r\nCSeq: 1\r\n\r\n")
			.await;
		let mut reply = [0u8; 1024];
		let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut reply));
		let n = read.await.expect("neither a reply nor a closed connection");
		n.is_ok_and(|n| reply[..n].starts_with(b"RTSP/1.0 200"))
	}

	#[tokio::test(start_paused = true)]
	async fn a_limit_is_logged_once_a_minute() {
		let mut last = None;
		for (secs_later, due) in [(0, true), (59, false), (1, true), (1, false)] {
			tokio::time::advance(Duration::from_secs(secs_later)).await;
			assert_eq!(warning_due(&mut last), due, "{secs_later} s later");
		}
	}

	#[tokio::test]
	async fn a_cancel_ends_the_server() {
		let (addr, cancel, server) = serve(256).await;
		assert!(is_served(&mut TcpStream::connect(addr).await.unwrap()).await);
		cancel.cancel();
		let res = tokio::time::timeout(Duration::from_secs(2), server).await;
		assert!(matches!(res, Ok(Ok(()))), "{res:?}");
	}

	#[tokio::test]
	async fn max_connections_caps_concurrent_handlers() {
		let (addr, cancel, _server) = serve(1).await;
		let mut first = TcpStream::connect(addr).await.unwrap();
		assert!(is_served(&mut first).await);

		let mut second = TcpStream::connect(addr).await.unwrap();
		let mut reply = [0u8; 1];
		let read = tokio::time::timeout(Duration::from_millis(200), second.read(&mut reply)).await;
		assert!(read.is_err(), "the second one must wait in the backlog");

		drop(first);
		assert!(is_served(&mut second).await);
		cancel.cancel();
	}

	#[tokio::test]
	async fn one_address_holds_at_most_64_connections() {
		let (addr, cancel, _server) = serve(256).await;
		let mut held = Vec::new();
		for n in 1..=64 {
			let mut client = TcpStream::connect(addr).await.unwrap();
			assert!(is_served(&mut client).await, "connection {n}");
			held.push(client);
		}
		let mut over = TcpStream::connect(addr).await.unwrap();
		assert!(!is_served(&mut over).await, "connection 65");
		assert!(is_served(&mut held[0]).await, "the others stay");

		drop(held.pop());
		tokio::time::timeout(Duration::from_secs(5), async {
			while !is_served(&mut TcpStream::connect(addr).await.unwrap()).await {
				tokio::time::sleep(Duration::from_millis(1)).await;
			}
		})
		.await
		.expect("a closed connection makes room for a new one");
		cancel.cancel();
	}

	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn a_failing_accept_does_not_spin() {
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		// After this each accept fails at once, as without free file descriptors.
		let listener = listener.into_std().unwrap();
		let socket = std::os::fd::OwnedFd::from(listener.try_clone().unwrap());
		let socket = std::net::TcpStream::from(socket);
		socket.shutdown(std::net::Shutdown::Both).unwrap();
		let listener = TcpListener::from_std(listener).unwrap();

		let mut server = std::pin::pin!(RtspServer::serve_with_listener(
			listener,
			config(256),
			Arc::new(NoopProvider),
			CancellationToken::new(),
		));
		let mut polls = 0;
		let counted = std::future::poll_fn(|cx| {
			polls += 1;
			server.as_mut().poll(cx)
		});
		let ended = tokio::time::timeout(Duration::from_millis(250), counted).await;
		assert!(ended.is_err(), "{ended:?}");
		assert!((2..10).contains(&polls), "polled {polls} times in 250 ms");
	}
}
