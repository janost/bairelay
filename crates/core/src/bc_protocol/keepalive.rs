use super::{BcCamera, Result};
use crate::bc::model::*;

#[cfg(test)]
use crate::bc_protocol::connection::mock::MockConnection;

impl BcCamera {
	/// Answer the keepalive messages that the camera sends
	pub async fn keepalive(&self) -> Result<()> {
		self.get_connection()
			.handle_msg(MSG_ID_UDP_KEEP_ALIVE, |bc| {
				Some(Bc {
					meta: BcMeta {
						msg_id: MSG_ID_UDP_KEEP_ALIVE,
						channel_id: bc.meta.channel_id,
						msg_num: bc.meta.msg_num,
						stream_type: bc.meta.stream_type,
						response_code: 200,
						class: 0x6414,
					},
					body: BcBody::ModernMsg(ModernMsg::default()),
				})
			})
			.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_keepalive_is_answered_with_its_number() {
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_UDP_KEEP_ALIVE)
			.reply_none()
			.build()
			.await;
		let script = mock.script();
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.keepalive().await.expect("keepalive registers");

		let ask = BcMeta {
			msg_id: MSG_ID_UDP_KEEP_ALIVE,
			channel_id: 0,
			stream_type: 0,
			response_code: 0,
			msg_num: 42,
			class: 0x6414,
		};
		injector.push(Bc::new(ask, None, None)).await;
		let answer = &script.finished().await[0].meta;
		assert_eq!((answer.msg_num, answer.response_code), (42, 200));
	}
}
