use super::{BcCamera, Error, Result};
use crate::bc::model::*;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_empty};

impl BcCamera {
	/// Reboot the camera
	pub async fn reboot(&self) -> Result<()> {
		self.has_ability_rw("reboot").await?;
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub = connection.subscribe(MSG_ID_REBOOT, msg_num).await?;

		let msg = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_REBOOT,
				channel_id: self.channel_id,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				..Default::default()
			}),
		};

		sub.send(msg).await?;
		let msg = sub.recv().await?;

		if let BcMeta {
			response_code: 200, ..
		} = msg.meta
		{
			Ok(())
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "The camera did not accept the reboot command",
			})
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn reboot_happy_path() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_REBOOT)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("reboot", true).await;
		cam.reboot().await.expect("reboot should succeed");
	}
}
