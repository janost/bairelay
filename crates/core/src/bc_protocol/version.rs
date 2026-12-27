use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::MockConnection;

impl BcCamera {
	/// Request the [VersionInfo] xml
	pub async fn version(&self) -> Result<VersionInfo> {
		self.has_ability_ro("version").await?;
		let why = "Expected a VersionInfo message";
		self.request_xml(MSG_ID_VERSION, None, |xml| xml.version_info.take(), why)
			.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn version_happy_path_parses_reply() {
		let cam = MockConnection::new()
			.expect_msg(MSG_ID_VERSION)
			.reply_xml(BcXml {
				version_info: Some(VersionInfo {
					firmwareVersion: "v3.0.0.5649_25111355".to_string(),
					..Default::default()
				}),
				..Default::default()
			})
			.camera(&[])
			.await;
		cam.test_set_ability("version", false).await;
		let info = cam.version().await.expect("ok");
		assert_eq!(info.firmwareVersion, "v3.0.0.5649_25111355");
	}
}
