use super::{BcCamera, Result};
use crate::bc::model::*;

#[cfg(test)]
use crate::bc_protocol::connection::mock::MockConnection;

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
		let cam = MockConnection::new()
			.expect_msg(MSG_ID_REBOOT)
			.reply_ok()
			.camera(&["reboot"])
			.await;
		cam.reboot().await.expect("reboot should succeed");
	}
}
