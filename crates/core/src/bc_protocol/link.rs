use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::{
	camera_driver::CameraDriver,
	connection::mock::{MockConnection, reply_200_xml, reply_err_code},
};

impl BcCamera {
	/// Get the [LinkType] xml, which says how the camera is connected
	pub async fn get_linktype(&self) -> Result<LinkType> {
		let why = "Expected LinkType xml but it was not received";
		self.request_xml(MSG_ID_PING, None, |xml| xml.link_type.take(), why)
			.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::Error;

	#[tokio::test]
	async fn get_linktype_happy_path_parses_reply() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_PING)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						link_type: Some(LinkType {
							link_type: "LAN".to_string(),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let lt = cam.get_linktype().await.expect("ok");
		assert_eq!(lt.link_type, "LAN");
	}

	/// Some firmwares answer without `link_type`; that still proves that the camera is alive.
	#[tokio::test]
	async fn keepalive_probe_takes_every_200_as_a_sign_of_life() {
		for link_type in [Some("LAN"), None] {
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_PING)
				.reply_with(move |req| {
					let link_type = link_type.map(|link_type| LinkType {
						link_type: link_type.to_string(),
					});
					let xml = BcXml {
						link_type,
						..Default::default()
					};
					reply_200_xml(req, xml)
				})
				.build()
				.await;
			let cam = BcCamera::from_mock_connection(mock).await;
			let probed = cam.keepalive_probe().await;
			assert!(probed.is_ok(), "{link_type:?}: {probed:?}");
		}
	}

	#[tokio::test]
	async fn keepalive_probe_forwards_other_errors() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_PING)
			.reply_with(|req| reply_err_code(req, 400))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam.keepalive_probe().await.expect_err("400 → err");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 400, .. }
		));
	}
}
