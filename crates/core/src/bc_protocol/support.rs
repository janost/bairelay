use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::MockConnection;

impl BcCamera {
	/// Get the [Support] xml: what the camera can do, such as PTZ and talk
	pub async fn get_support(&self) -> Result<Support> {
		let why = "Expected Support xml but it was not received";
		self.request_xml(MSG_ID_GET_SUPPORT, None, |xml| xml.support.take(), why)
			.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn get_support_happy_path_parses_reply() {
		let cam = MockConnection::new()
			.expect_msg(MSG_ID_GET_SUPPORT)
			.reply_xml(BcXml {
				support: Some(Support {
					ptz_mode: Some("pt".to_string()),
					..Default::default()
				}),
				..Default::default()
			})
			.camera(&[])
			.await;
		let s = cam.get_support().await.expect("ok");
		assert_eq!(s.ptz_mode.as_deref(), Some("pt"));
	}
}
