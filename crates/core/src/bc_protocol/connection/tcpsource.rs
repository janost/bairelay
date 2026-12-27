use crate::{Credentials, Result, bc::codex::BcCodex};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::{TcpSocket, TcpStream};
use tokio_util::codec::Framed;

/// The OS default is over a minute for an address that does not answer, such as a stale one.
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_secs(8);

pub(crate) async fn tcp_source(
	addr: SocketAddr,
	credentials: Credentials,
	debug: bool,
) -> Result<Framed<TcpStream, BcCodex>> {
	let stream = connect_to(addr).await?;
	Ok(Framed::new(stream, BcCodex::new(credentials, debug)))
}

async fn connect_to(addr: SocketAddr) -> Result<TcpStream> {
	let socket = match addr {
		SocketAddr::V4(_) => TcpSocket::new_v4()?,
		SocketAddr::V6(_) => TcpSocket::new_v6()?,
	};

	match tokio::time::timeout(TCP_CONNECT_TIMEOUT, socket.connect(addr)).await {
		Ok(Ok(stream)) => Ok(stream),
		Ok(Err(e)) => Err(e.into()),
		Err(_) => Err(std::io::Error::new(
			std::io::ErrorKind::TimedOut,
			format!("TCP connect to {addr} timed out after {TCP_CONNECT_TIMEOUT:?}"),
		)
		.into()),
	}
}
