use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use tokio::io::AsyncWriteExt;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

use crate::server::udp_pool::{UdpPortLease, UdpPortPool};

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
	async fn send_rtp(&self, packet: &[u8]) -> io::Result<()>;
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

pub struct UdpUnicastTransport {
	rtp_sock: UdpSocket,
	/// Bound but never read or written: holding the advertised RTCP port
	/// keeps client receiver reports from drawing ICMP port-unreachable.
	_rtcp_sock: UdpSocket,
	client_rtp_addr: SocketAddr,
	/// Returns the port pair to the pool on drop.
	lease: UdpPortLease,
}

#[async_trait::async_trait]
impl Transport for UdpUnicastTransport {
	async fn send_rtp(&self, packet: &[u8]) -> io::Result<()> {
		self.rtp_sock.send_to(packet, self.client_rtp_addr).await?;
		Ok(())
	}
}

impl UdpUnicastTransport {
	pub async fn bind(
		server_bind_ip: IpAddr,
		pool: Arc<UdpPortPool>,
		client_rtp_addr: SocketAddr,
	) -> io::Result<Self> {
		// Another process, or our other listener, can hold a leased port. Parked leases stay out
		// of the pool until this returns, so `acquire` moves on to the next pair.
		let mut _parked = Vec::new();
		loop {
			let lease = pool.acquire().map_err(io::Error::other)?;

			match Self::try_bind_pair(server_bind_ip, &lease).await {
				Ok((rtp_sock, rtcp_sock)) => {
					return Ok(Self {
						rtp_sock,
						_rtcp_sock: rtcp_sock,
						client_rtp_addr,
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
		server_bind_ip: IpAddr,
		lease: &UdpPortLease,
	) -> io::Result<(UdpSocket, UdpSocket)> {
		let rtp_sock = UdpSocket::bind(SocketAddr::new(server_bind_ip, lease.rtp_port)).await?;
		let rtcp_sock = UdpSocket::bind(SocketAddr::new(server_bind_ip, lease.rtcp_port)).await?;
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
	use tokio::io::AsyncReadExt;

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
	async fn noop_transport_returns_ok() {
		let t = noop_transport_for_tests();
		t.send_rtp(b"ignored").await.unwrap();
	}

	#[tokio::test]
	async fn udp_transport_sends_to_client_addr() {
		use std::net::Ipv4Addr;
		let client_rtp_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let client_rtp_addr = client_rtp_sock.local_addr().unwrap();

		let pool = Arc::new(UdpPortPool::new());
		let transport = UdpUnicastTransport::bind(
			IpAddr::V4(Ipv4Addr::LOCALHOST),
			Arc::clone(&pool),
			client_rtp_addr,
		)
		.await
		.unwrap();

		transport.send_rtp(b"rtp-data").await.unwrap();

		let mut buf = [0u8; 64];
		let (n, _) = client_rtp_sock.recv_from(&mut buf).await.unwrap();
		assert_eq!(&buf[..n], b"rtp-data");
	}

	#[tokio::test]
	async fn udp_bind_skips_occupied_pair() {
		use crate::server::udp_pool::POOL_START;
		use std::net::Ipv4Addr;

		let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
		let squatter = UdpSocket::bind(SocketAddr::new(ip, POOL_START)).await;
		// Skipped when another process holds the port.
		let Ok(_squatter) = squatter else {
			eprintln!("POOL_START busy; skipping");
			return;
		};

		let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let caddr = client.local_addr().unwrap();

		let pool = Arc::new(UdpPortPool::new());
		let transport = UdpUnicastTransport::bind(ip, Arc::clone(&pool), caddr)
			.await
			.expect("bind must retry past the occupied first pair");

		assert_ne!(
			transport.server_rtp_port(),
			POOL_START,
			"transport must not claim the occupied port"
		);
		assert!(transport.server_rtp_port() > POOL_START);
	}
}
