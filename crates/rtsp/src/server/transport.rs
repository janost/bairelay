use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::io::AsyncWriteExt;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

use crate::server::udp_pool::{UdpPortLease, UdpPortPool};

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
	async fn send_rtp(&self, packet: &[u8]) -> io::Result<()>;

	/// Whether the player has sent RTCP outside the RTSP connection since the last call.
	fn client_alive(&self) -> bool {
		false
	}
}

pub struct TcpInterleavedTransport {
	writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>>,
	channel_rtp: u8,
}

impl TcpInterleavedTransport {
	pub fn new(
		writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>>,
		channel_rtp: u8,
	) -> Self {
		Self {
			writer,
			channel_rtp,
		}
	}

	async fn write_framed(&self, channel: u8, packet: &[u8]) -> io::Result<()> {
		if packet.len() > u16::MAX as usize {
			return Err(io::Error::new(
				io::ErrorKind::InvalidInput,
				"packet too large",
			));
		}
		// Header and payload go out in one locked write: video and audio senders run in parallel,
		// and `$` framing cannot recover from mixed bytes.
		let mut frame = Vec::with_capacity(4 + packet.len());
		frame.extend_from_slice(&[b'$', channel]);
		frame.extend_from_slice(&(packet.len() as u16).to_be_bytes());
		frame.extend_from_slice(packet);
		write_all_bounded(&self.writer, &frame).await
	}
}

/// A client that stops reading would otherwise hold the session task and its wake lock forever.
pub const WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The timeout starts once the lock is held, so a queued writer does not pay for a slow one.
pub(crate) async fn write_all_bounded(
	writer: &Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>,
	bytes: &[u8],
) -> io::Result<()> {
	let mut w = writer.lock().await;
	tokio::time::timeout(WRITE_TIMEOUT, async {
		w.write_all(bytes).await?;
		w.flush().await
	})
	.await
	.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "RTSP client write timed out"))?
}

#[async_trait::async_trait]
impl Transport for TcpInterleavedTransport {
	async fn send_rtp(&self, packet: &[u8]) -> io::Result<()> {
		self.write_framed(self.channel_rtp, packet).await
	}
}

/// Keeps the scope id, which `SocketAddr::new` loses: a link-local address does not work without.
pub(crate) fn with_port(mut addr: SocketAddr, port: u16) -> SocketAddr {
	addr.set_port(port);
	addr
}

pub struct UdpUnicastTransport {
	rtp_sock: UdpSocket,
	rtcp_sock: UdpSocket,
	client_rtp_addr: SocketAddr,
	send_failed: AtomicBool,
	/// Returns the port pair to the pool on drop.
	lease: UdpPortLease,
}

#[async_trait::async_trait]
impl Transport for UdpUnicastTransport {
	/// A packet that cannot be sent is lost like any other: the RTSP connection survives a short
	/// gap in the network, and the keepalive sweep ends the session of a player that is gone.
	async fn send_rtp(&self, packet: &[u8]) -> io::Result<()> {
		if let Err(e) = self.rtp_sock.send_to(packet, self.client_rtp_addr).await
			&& !self.send_failed.swap(true, Ordering::Relaxed)
		{
			tracing::warn!(client = %self.client_rtp_addr, error = %e, "cannot send video or sound over UDP");
		}
		Ok(())
	}

	/// Empties the socket: a report left in it would count at the next call.
	fn client_alive(&self) -> bool {
		let mut alive = false;
		// Windows gives an error for a datagram that is larger than the buffer.
		let mut report = [0; 2048];
		while let Ok((_, from)) = self.rtcp_sock.try_recv_from(&mut report) {
			alive |= from.ip() == self.client_rtp_addr.ip();
		}
		alive
	}
}

impl UdpUnicastTransport {
	pub async fn bind(
		local: SocketAddr,
		pool: Arc<UdpPortPool>,
		client_rtp_addr: SocketAddr,
	) -> io::Result<Self> {
		// Another process, or our other listener, can hold a leased port. Parked leases stay out
		// of the pool until this returns, so `acquire` moves on to the next pair.
		let mut _parked = Vec::new();
		loop {
			let lease = pool.acquire().map_err(io::Error::other)?;

			match Self::try_bind_pair(local, &lease).await {
				Ok((rtp_sock, rtcp_sock)) => {
					return Ok(Self {
						rtp_sock,
						rtcp_sock,
						client_rtp_addr,
						send_failed: AtomicBool::new(false),
						lease,
					});
				}
				Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
					_parked.push(lease);
				}
				// A non-conflict error (bad bind IP, host out of sockets)
				// won't be fixed by trying another port.
				Err(e) => return Err(e),
			}
		}
	}

	async fn try_bind_pair(
		local: SocketAddr,
		lease: &UdpPortLease,
	) -> io::Result<(UdpSocket, UdpSocket)> {
		let rtp_sock = UdpSocket::bind(with_port(local, lease.rtp_port)).await?;
		let rtcp_sock = UdpSocket::bind(with_port(local, lease.rtcp_port)).await?;
		Ok((rtp_sock, rtcp_sock))
	}

	pub fn server_rtp_port(&self) -> u16 {
		self.lease.rtp_port
	}

	pub fn server_rtcp_port(&self) -> u16 {
		self.lease.rtcp_port
	}
}

#[cfg(test)]
pub(crate) fn noop_transport_for_tests() -> std::sync::Arc<dyn Transport> {
	struct Noop;
	#[async_trait::async_trait]
	impl Transport for Noop {
		async fn send_rtp(&self, _packet: &[u8]) -> io::Result<()> {
			Ok(())
		}
	}
	std::sync::Arc::new(Noop)
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::net::{IpAddr, Ipv4Addr};
	use tokio::io::AsyncReadExt;

	const LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

	#[tokio::test]
	async fn tcp_interleaved_frames_packet_correctly() {
		let (client, server) = tokio::io::duplex(4096);
		let (mut client_read, _client_write) = tokio::io::split(client);
		let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
			Arc::new(Mutex::new(Box::new(server)));

		let transport = TcpInterleavedTransport::new(Arc::clone(&writer), 0);
		let payload = b"\x80\x60\x00\x01rtp-payload";
		transport.send_rtp(payload).await.unwrap();

		let mut header = [0u8; 4];
		client_read.read_exact(&mut header).await.unwrap();
		assert_eq!(header[0], 0x24);
		assert_eq!(header[1], 0); // channel_rtp
		let len = u16::from_be_bytes([header[2], header[3]]) as usize;
		assert_eq!(len, payload.len());
		let mut body = vec![0u8; len];
		client_read.read_exact(&mut body).await.unwrap();
		assert_eq!(&body, payload);
	}

	#[tokio::test(start_paused = true)]
	async fn tcp_interleaved_write_times_out_when_client_stops_reading() {
		// 16-byte pipe the client never drains: a zero-window TCP peer.
		let (_client, server) = tokio::io::duplex(16);
		let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
			Arc::new(Mutex::new(Box::new(server)));
		let transport = TcpInterleavedTransport::new(Arc::clone(&writer), 0);
		let started = tokio::time::Instant::now();
		let err = transport.send_rtp(&[0u8; 100]).await.unwrap_err();
		assert_eq!(err.kind(), io::ErrorKind::TimedOut);
		assert!(started.elapsed() >= WRITE_TIMEOUT);
	}

	#[tokio::test]
	async fn tcp_interleaved_rejects_oversize_packet() {
		let (_client, server) = tokio::io::duplex(4096);
		let writer: Arc<Mutex<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>> =
			Arc::new(Mutex::new(Box::new(server)));
		let transport = TcpInterleavedTransport::new(Arc::clone(&writer), 0);
		// One byte over u16::MAX - framing header has 2-byte length field.
		let too_big = vec![0u8; u16::MAX as usize + 1];
		let err = transport.send_rtp(&too_big).await.unwrap_err();
		assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
	}

	#[tokio::test]
	async fn udp_transport_sends_to_client_addr() {
		let client_rtp_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let client_rtp_addr = client_rtp_sock.local_addr().unwrap();

		let pool = Arc::new(UdpPortPool::new());
		let transport = UdpUnicastTransport::bind(LOCAL, Arc::clone(&pool), client_rtp_addr)
			.await
			.unwrap();

		transport.send_rtp(b"rtp-data").await.unwrap();

		let mut buf = [0u8; 64];
		let (n, _) = client_rtp_sock.recv_from(&mut buf).await.unwrap();
		assert_eq!(&buf[..n], b"rtp-data");
	}

	#[tokio::test]
	async fn a_udp_packet_that_cannot_be_sent_is_lost_and_ends_nothing() {
		let pool = Arc::new(UdpPortPool::new());
		let no_port = SocketAddr::new(LOCAL.ip(), 0);
		let transport = UdpUnicastTransport::bind(LOCAL, pool, no_port).await;
		let transport = transport.unwrap();
		let sent = transport.rtp_sock.send_to(b"rtp-data", no_port).await;
		assert!(
			sent.is_err(),
			"the test needs an address that cannot be sent to"
		);
		transport.send_rtp(b"rtp-data").await.unwrap();
	}

	#[tokio::test]
	async fn only_rtcp_from_the_player_counts_and_only_once() {
		let sender = UdpSocket::bind(LOCAL).await.unwrap();
		for (player, counts) in [("127.0.0.1:9", true), ("192.0.2.1:9", false)] {
			let pool = Arc::new(UdpPortPool::new());
			let transport = UdpUnicastTransport::bind(LOCAL, pool, player.parse().unwrap()).await;
			let transport = transport.unwrap();
			let port = transport.rtcp_sock.local_addr().unwrap();
			for _ in 0..2 {
				sender.send_to(b"RTCP", port).await.unwrap();
			}
			transport.rtcp_sock.readable().await.unwrap();
			assert_eq!(transport.client_alive(), counts, "{player}");
			assert!(!transport.client_alive(), "{player}");
		}
	}

	#[tokio::test]
	async fn udp_bind_skips_occupied_pair() {
		let pool = Arc::new(UdpPortPool::new());
		// The pool gives the lowest free pair, so only the pair in question may go back to it.
		let mut taken = Vec::new();
		let (_occupied, port) = loop {
			let lease = pool.acquire().unwrap();
			match UdpSocket::bind(with_port(LOCAL, lease.rtp_port)).await {
				Ok(socket) => break (socket, lease.rtp_port),
				Err(_) => taken.push(lease),
			}
		};

		let transport = UdpUnicastTransport::bind(LOCAL, Arc::clone(&pool), LOCAL)
			.await
			.expect("bind must retry past the occupied pair");
		assert!(transport.server_rtp_port() > port);
	}
}
