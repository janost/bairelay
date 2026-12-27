use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};
use std::sync::atomic::Ordering;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, inspect_xml, reply_200_empty};

impl BcCamera {
	/// Tell the camera that we leave; does not wait for an answer
	pub async fn logout(&self) -> Result<()> {
		if self.logged_in.load(Ordering::Relaxed) {
			let credentials = self.get_credentials();
			let connection = self.get_connection();
			let msg_num = self.new_message_num();
			let sub_logout = connection.subscribe(MSG_ID_LOGOUT, msg_num).await?;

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

			sub_logout.send(modern_logout).await?;
		}
		self.logged_in.store(false, Ordering::Relaxed);
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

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
}
