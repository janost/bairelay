use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_xml};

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
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_SUPPORT)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						support: Some(Support {
							ptz_mode: Some("pt".to_string()),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let s = cam.get_support().await.expect("ok");
		assert_eq!(s.ptz_mode.as_deref(), Some("pt"));
	}
}
