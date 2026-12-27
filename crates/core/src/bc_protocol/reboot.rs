use super::{BcCamera, Result};
use crate::bc::model::*;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_empty};

impl BcCamera {
	/// Reboot the camera
	pub async fn reboot(&self) -> Result<()> {
		self.has_ability_rw("reboot").await?;
		self.request(MSG_ID_REBOOT, None, None).await?;
		Ok(())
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
