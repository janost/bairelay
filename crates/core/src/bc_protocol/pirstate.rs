use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};
use tokio::time::{Duration, interval};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, reply_200_block, reply_err_code, settings_camera,
};

impl BcCamera {
	/// Get the [RfAlarmCfg] xml which contains the PIR status of the camera
	pub async fn get_pirstate(&self) -> Result<RfAlarmCfg> {
		self.pir_settings().await?.read()
	}

	async fn pir_settings(&self) -> Result<Settings> {
		self.has_ability_ro("rfAlarm").await?;
		let mut reties: usize = 0;
		let mut retry_interval = interval(Duration::from_millis(500));
		loop {
			retry_interval.tick().await;
			let why = "Expected PirState xml but it was not received";
			let reply = self
				.request_xml(
					MSG_ID_GET_PIR_ALARM,
					Some(self.pir_extension()),
					|xml| xml.rf_alarm_cfg.take(),
					why,
				)
				.await;
			match reply {
				Err(Error::CameraServiceUnavailable { code: 400, .. }) if reties < 5 => reties += 1,
				reply => return reply,
			}
		}
	}

	async fn set_pir_settings(&self, rf_alarm_cfg: Settings) -> Result<()> {
		self.has_ability_rw("rfAlarm").await?;
		let xml = BcXml {
			rf_alarm_cfg: Some(rf_alarm_cfg),
			..Default::default()
		};
		self.request_set(MSG_ID_START_PIR_ALARM, Some(self.pir_extension()), xml)
			.await
	}

	fn pir_extension(&self) -> Extension {
		Extension {
			rf_id: Some(self.channel_id),
			..Default::default()
		}
	}

	/// Turns the PIR sensor on or off.
	pub async fn pir_set(&self, state: bool) -> Result<()> {
		let mut pir_state = self.pir_settings().await?;
		pir_state.set("enable", u8::from(state));
		self.set_pir_settings(pir_state).await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// From a battery camera
	const PIR_ON: &str = "<rfAlarmCfg version=\"1.1\"><enable>1</enable><sensiValue>11</sensiValue>\
		<reduceFalseAlarm>0</reduceFalseAlarm><interval>0</interval>\
		<maxAlarmTime>6320216</maxAlarmTime><intervalUseRange>1</intervalUseRange>\
		<intervalSecMin>5</intervalSecMin><intervalSecMax>120</intervalSecMax></rfAlarmCfg>";

	#[tokio::test]
	async fn pir_set_changes_only_enable() {
		for (on, enable) in [(true, "<enable>1<"), (false, "<enable>0<")] {
			let want = PIR_ON.replace("<enable>1<", enable);
			let read = (MSG_ID_GET_PIR_ALARM, PIR_ON);
			let cam = settings_camera(read, (MSG_ID_START_PIR_ALARM, want)).await;
			let done = cam.pir_set(on).await;
			done.unwrap_or_else(|e| panic!("{on}: {e}"));
		}
	}

	#[tokio::test]
	async fn get_pirstate_retries_on_400_then_succeeds() {
		tokio::time::pause();
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_PIR_ALARM)
			.reply_with(|req| reply_err_code(req, 400))
			.expect_msg(MSG_ID_GET_PIR_ALARM)
			.reply_with(|req| reply_200_block(req, PIR_ON))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("rfAlarm", false).await;
		let task = tokio::spawn(async move { cam.get_pirstate().await });
		for _ in 0..3 {
			tokio::time::advance(Duration::from_millis(600)).await;
			tokio::task::yield_now().await;
		}
		let pir = task.await.expect("join").expect("returns Ok");
		assert_eq!((pir.enable, pir.sensiValue), (1, Some(11)));
	}

	#[tokio::test]
	async fn get_pirstate_400_exhausts_retries() {
		// One reply more than the retry budget of 5.
		tokio::time::pause();
		let mut mock = MockConnection::new();
		for _ in 0..6 {
			mock = mock
				.expect_msg(MSG_ID_GET_PIR_ALARM)
				.reply_with(|req| reply_err_code(req, 400));
		}
		let mock = mock.build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("rfAlarm", false).await;
		let task = tokio::spawn(async move { cam.get_pirstate().await });
		for _ in 0..6 {
			tokio::time::advance(Duration::from_millis(600)).await;
			tokio::task::yield_now().await;
		}
		let err = task
			.await
			.expect("join")
			.expect_err("retries exhausted → err");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 400, .. }
		));
	}
}
