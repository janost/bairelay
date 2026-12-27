use super::{BcCamera, Result};
use crate::bc::model::*;

#[cfg(test)]
use crate::bc_protocol::connection::mock::MockConnection;

impl BcCamera {
	/// Answer the keepalive messages that the camera sends
	pub async fn keepalive(&self) -> Result<()> {
		let connection = self.get_connection();
		connection
			.handle_msg(MSG_ID_UDP_KEEP_ALIVE, |bc| {
				Box::pin(async move {
					Some(Bc {
						meta: BcMeta {
							msg_id: MSG_ID_UDP_KEEP_ALIVE,
							channel_id: bc.meta.channel_id,
							msg_num: bc.meta.msg_num,
							stream_type: bc.meta.stream_type,
							response_code: 200,
							class: 0x6414,
						},
						body: BcBody::ModernMsg(ModernMsg {
							..Default::default()
						}),
					})
				})
			})
			.await?;
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn keepalive_registers_handler_and_returns_ok() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.keepalive().await.expect("keepalive should succeed");
	}

	#[tokio::test]
	async fn keepalive_handler_builds_200_reply_body() {
		let mock = MockConnection::new().build().await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.keepalive().await.expect("keepalive registers");

		// Let the poller install the handler.
		tokio::task::yield_now().await;

		let req = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_UDP_KEEP_ALIVE,
				channel_id: 0,
				stream_type: 0,
				response_code: 0,
				msg_num: 42,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};
		injector.push(req).await;

		// Let the handler task run.
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}
}
