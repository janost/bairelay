mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use bairelay_rtsp::server::{ClientAuthMode, TlsConfig};
use common::{Identity, MockCamera, TestCa, connect_tls, spawn_server};

/// The status line of the reply to OPTIONS, empty when the server closes the connection. Under
/// TLS 1.3 the handshake of the client succeeds before the server judges the certificate.
async fn options(addr: SocketAddr, ca: &TestCa, client: Option<&Identity>) -> String {
	let Ok(mut stream) = connect_tls(addr, ca, client).await else {
		return String::new();
	};
	let _ = stream
		.write_all(b"OPTIONS rtsps://localhost/ RTSP/1.0\r\nCSeq: 1\r\n\r\n")
		.await;
	let mut buf = [0u8; 1024];
	let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
		.await
		.expect("neither a reply nor a closed connection")
		.unwrap_or(0);
	let reply = String::from_utf8_lossy(&buf[..n]);
	reply.lines().next().unwrap_or_default().to_string()
}

#[tokio::test]
async fn client_auth_modes() {
	let ca = TestCa::new();
	let (server, client) = (ca.identity("localhost"), ca.identity("test-client"));
	let foreign = TestCa::new().identity("test-client");
	let request = || ClientAuthMode::Request {
		roots: ca.roots.clone(),
	};
	let require = || ClientAuthMode::Require {
		roots: ca.roots.clone(),
	};
	for (case, client_auth, client, served) in [
		("none, no certificate", ClientAuthMode::None, None, true),
		("request, no certificate", request(), None, true),
		("request, our CA", request(), Some(&client), true),
		("request, other CA", request(), Some(&foreign), false),
		("require, no certificate", require(), None, false),
		("require, our CA", require(), Some(&client), true),
		("require, other CA", require(), Some(&foreign), false),
	] {
		let tls =
			TlsConfig::build(server.chain.clone(), server.key.clone_key(), client_auth).unwrap();
		let addr = spawn_server(MockCamera::new(), vec![], Some(tls)).await;
		let status = options(addr, &ca, client).await;
		let expected = if served { "RTSP/1.0 200 OK" } else { "" };
		assert_eq!(status, expected, "{case}");
	}
}

#[tokio::test(start_paused = true)]
async fn a_client_that_never_starts_the_handshake_is_dropped_after_10_s() {
	let Identity { chain, key } = TestCa::new().identity("localhost");
	let tls = TlsConfig::build(chain, key, ClientAuthMode::None).unwrap();
	let addr = spawn_server(MockCamera::new(), vec![], Some(tls)).await;
	let mut client = TcpStream::connect(addr).await.unwrap();
	let connected = tokio::time::Instant::now();
	let read = tokio::time::timeout(Duration::from_secs(60), client.read(&mut [0u8; 1])).await;
	assert_eq!(read.expect("the connection stays open").unwrap(), 0);
	assert_eq!(connected.elapsed().as_secs(), 10);
}
