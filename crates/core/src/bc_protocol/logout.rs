use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::timeout;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, inspect_xml, reply_200_empty, reply_err_code,
};

impl BcCamera {
	/// Tell the camera that we leave. Ends within a second. It waits for the answer because closing
	/// the connection drops what is not sent yet.
	pub async fn logout(&self) -> Result<()> {
		if self.logged_in.swap(false, Ordering::Relaxed) {
			let credentials = self.get_credentials();
			let xml = BcXml {
				login_user: Some(LoginUser {
					version: xml_ver(),
					user_name: credentials.username.clone(),
					// `BcCodex` removes it unless the session key comes from it.
					password: credentials.password.clone().unwrap_or_default(),
					user_ver: 1,
					..Default::default()
				}),
				login_net: Some(LoginNet::default()),
				..Default::default()
			};
			self.connection.expect_hang_up();
			let told = self.request(MSG_ID_LOGOUT, None, Some(xml));
			timeout(Duration::from_secs(1), told).await??;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::Error;
	use crate::bc_protocol::connection::{BcConnection, DiscoveryResult, udp_source};
	use crate::bc_protocol::{Credentials, SessionPath};
	use futures::{Sink, SinkExt, Stream, StreamExt};
	use std::sync::Arc;
	use tokio::net::UdpSocket;
	use tokio::time::Instant;

	#[tokio::test]
	async fn logout_is_sent_once_with_the_user_name() {
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGOUT)
			.reply_ok()
			.expect_msg(MSG_ID_REBOOT)
			.reply_ok()
			.build()
			.await;
		let script = mock.script();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.logout().await.expect("logout should succeed");
		cam.logout().await.expect("nothing left to do");
		cam.reboot().await.expect("the request after the logout");
		let sent = script.finished().await;
		let user = inspect_xml(&sent[0]).login_user.as_ref();
		assert_eq!(user.expect("LoginUser").user_name, "admin");
	}

	/// The scripted camera expects nothing, so it hangs up at the logout.
	#[test]
	fn a_camera_that_hangs_up_at_the_logout_is_not_lost() {
		let runtime = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap();
		let session = async {
			let cam = MockConnection::new().camera(&[]).await;
			let answer = cam.logout().await;
			assert!(matches!(answer, Err(Error::DroppedConnection)));
		};
		let ((), logs) = crate::test_logs::capture(|| runtime.block_on(session));
		assert!(!logs.contains("lost"), "{logs}");
	}

	/// A camera at the far end of a UDP session, and that end
	async fn camera_over_udp() -> (
		BcCamera,
		impl Sink<Bc, Error = Error> + Stream<Item = Result<Bc>>,
	) {
		let [ours, theirs] = [
			UdpSocket::bind("127.0.0.1:0"),
			UdpSocket::bind("127.0.0.1:0"),
		];
		let (ours, theirs) = (ours.await.unwrap(), theirs.await.unwrap());
		let (our_addr, their_addr) = (ours.local_addr().unwrap(), theirs.local_addr().unwrap());
		let session = |socket, addr, client_id, camera_id| {
			let found = DiscoveryResult {
				socket: Arc::new(socket),
				addr,
				client_id,
				camera_id,
				tid: 0,
				nc: None,
				pl: None,
			};
			let credentials = Credentials::new("admin", None::<String>);
			udp_source(found, SessionPath::Local, credentials, false).unwrap()
		};
		let camera = session(theirs, our_addr, 2, 1);

		let (sink, source) = session(ours, their_addr, 1, 2).split();
		let mut client = MockConnection::new().camera(&[]).await;
		let connection = BcConnection::new(Box::new(sink), Box::new(source)).await;
		client.connection = Arc::new(connection.unwrap());
		(client, camera)
	}

	/// The connection hands a message through several tasks, and closing it drops what is on the way.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn a_logout_reaches_the_camera_before_the_connection_closes() {
		for round in 0..50 {
			let (client, mut camera) = camera_over_udp().await;
			let camera = tokio::spawn(async move {
				let request = camera.next().await.unwrap().unwrap();
				camera.send(reply_200_empty(&request)).await.unwrap();
				(request.meta.msg_id, camera)
			});

			client.logout().await.expect("logout should succeed");
			client.shutdown().await.expect("clean shutdown");
			let got = timeout(Duration::from_secs(10), camera).await;
			let (msg_id, _camera) = got.expect("no logout").unwrap();
			assert_eq!(msg_id, MSG_ID_LOGOUT, "round {round}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_udp_session_outlives_a_request_without_an_answer() {
		// The codes of the answers to the question for the abilities, then silence. Then whether the
		// camera is still there for the logout, and the seconds until the question is given up.
		let rows: [(&str, &[u16], bool, u64); 5] = [
			("battery asleep", &[], false, 10),
			("battery waking, then silent", &[400], true, 12),
			("mains connected", &[421], true, 0),
			("mains with a dropped link", &[400], false, 12),
			("power unknown, silent", &[], true, 10),
		];
		for (name, codes, there, secs) in rows {
			let (client, mut camera) = camera_over_udp().await;
			tokio::spawn(async move {
				let mut codes = codes.iter();
				while let Some(Ok(request)) = camera.next().await {
					let reply = match request.meta.msg_id {
						MSG_ID_LOGOUT => there.then(|| reply_200_empty(&request)),
						_ => codes.next().map(|code| reply_err_code(&request, *code)),
					};
					if let Some(reply) = reply {
						camera.send(reply).await.unwrap();
					}
				}
			});
			let start = Instant::now();
			let asked = client.ask_abilities().await;
			assert!(asked.is_ok(), "{name}: {asked:?}");
			assert_eq!(start.elapsed().as_secs(), secs, "{name}");
			let told = client.logout().await;
			assert_eq!(told.is_ok(), there, "{name}: {told:?}");
		}
	}
}
