//! The camera sends a BatteryInfoList by itself after the login, a BatteryInfo on request.

use super::{BcCamera, Result};
use crate::bc::{model::*, xml::BatteryInfo};

#[cfg(test)]
use crate::bc::xml::BcXml;
#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_xml};

impl BcCamera {
	/// Requests the current battery status of the camera
	pub async fn battery_info(&self) -> Result<BatteryInfo> {
		let channel = Some(self.channel_extension());
		let why = "Expected BatteryInfo xml but it was not received";
		self.request_xml(
			MSG_ID_BATTERY_INFO,
			channel,
			|xml| xml.battery_info.take(),
			why,
		)
		.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn battery_info_happy_path_parses_reply() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_BATTERY_INFO)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						battery_info: Some(BatteryInfo {
							battery_percent: 73,
							temperature: Some(21),
							charge_status: "chargeComplete".to_string(),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;

		let cam = BcCamera::from_mock_connection(mock).await;
		let info = cam
			.battery_info()
			.await
			.expect("battery_info should succeed");
		assert_eq!(info.battery_percent, 73);
		assert_eq!(info.temperature, Some(21));
		assert_eq!(info.charge_status, "chargeComplete");
	}
}
