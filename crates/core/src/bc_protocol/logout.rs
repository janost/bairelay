use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::timeout;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, inspect_xml, reply_200_empty};

impl BcCamera {
	/// Tell the camera that we leave. Ends within a second. It waits for the answer because closing
	/// the connection drops what is not sent yet.
	pub async fn logout(&self) -> Result<()> {
		if self.logged_in.swap(false, Ordering::Relaxed) {
			let credentials = self.get_credentials();
			let connection = self.get_connection();
			let msg_num = self.new_message_num();

			let username = credentials.username.clone();
			// `BcCodex` removes it unless the session key comes from it.
			let password = credentials.password.as_ref().cloned().unwrap_or_default();

			let modern_logout = Bc::new_from_xml(
				BcMeta {
					msg_id: MSG_ID_LOGOUT,
					channel_id: self.channel_id,
					msg_num,
					stream_type: 0,
					response_code: 0,
					class: 0x6414,
				},
				BcXml {
					login_user: Some(LoginUser {
						version: xml_ver(),
						user_name: username,
						password,
						user_ver: 1,
						..Default::default()
					}),
					login_net: Some(LoginNet::default()),
					..Default::default()
				},
			);

			connection.expect_hang_up();
			let told = async {
				let mut sub_logout = connection.subscribe(MSG_ID_LOGOUT, msg_num).await?;
				sub_logout.send(modern_logout).await?;
				sub_logout.recv().await
			};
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
	use futures::{SinkExt, StreamExt};
	use std::sync::Arc;
	use tokio::net::UdpSocket;

	#[tokio::test]
	async fn logout_is_sent_once_with_the_user_name() {
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGOUT)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_REBOOT)
			.reply_with(reply_200_empty)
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
			let mock = MockConnection::new().build().await;
			let cam = BcCamera::from_mock_connection(mock).await;
			let answer = cam.logout().await;
			assert!(matches!(answer, Err(Error::DroppedConnection)));
		};
		let ((), logs) = crate::test_logs::capture(|| runtime.block_on(session));
		assert!(!logs.contains("lost"), "{logs}");
	}

	/// The connection hands a message through several tasks, and closing it drops what is on the way.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn a_logout_reaches_the_camera_before_the_connection_closes() {
		for round in 0..50 {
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
			let mut camera = session(theirs, our_addr, 2, 1);
			let camera = tokio::spawn(async move {
				let request = camera.next().await.unwrap().unwrap();
				camera.send(reply_200_empty(&request)).await.unwrap();
				(request.meta.msg_id, camera)
			});

			let (sink, source) = session(ours, their_addr, 1, 2).split();
			let mut client =
				BcCamera::from_mock_connection(MockConnection::new().build().await).await;
			let connection = BcConnection::new(Box::new(sink), Box::new(source)).await;
			client.connection = Arc::new(connection.unwrap());
			client.logout().await.expect("logout should succeed");
			client.shutdown().await.expect("clean shutdown");
			let got = timeout(Duration::from_secs(10), camera).await;
			let (msg_id, _camera) = got.expect("no logout").unwrap();
			assert_eq!(msg_id, MSG_ID_LOGOUT, "round {round}");
		}
	}
}
