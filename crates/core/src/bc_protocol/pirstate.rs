use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};
use tokio::time::{Duration, interval};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, reply_200_block, reply_200_empty, reply_err_code, sent_block,
};

impl BcCamera {
	/// Get the [RfAlarmCfg] xml which contains the PIR status of the camera
	pub async fn get_pirstate(&self) -> Result<RfAlarmCfg> {
		self.pir_settings().await?.read()
	}

	async fn pir_settings(&self) -> Result<Settings> {
		self.has_ability_ro("rfAlarm").await?;
		let connection = self.get_connection();
		let mut reties: usize = 0;
		let mut retry_interval = interval(Duration::from_millis(500));
		loop {
			retry_interval.tick().await;
			let msg_num = self.new_message_num();
			let mut sub_get = connection.subscribe(MSG_ID_GET_PIR_ALARM, msg_num).await?;
			let get = Bc {
				meta: BcMeta {
					msg_id: MSG_ID_GET_PIR_ALARM,
					channel_id: self.channel_id,
					msg_num,
					response_code: 0,
					stream_type: 0,
					class: 0x6414,
				},
				body: BcBody::ModernMsg(ModernMsg {
					extension: Some(Extension {
						rf_id: Some(self.channel_id),
						..Default::default()
					}),
					payload: None,
				}),
			};

			sub_get.send(get).await?;
			let msg = sub_get.recv().await?;
			if msg.meta.response_code == 400 {
				if reties < 5 {
					reties += 1;
					continue;
				} else {
					return Err(Error::CameraServiceUnavailable {
						id: msg.meta.msg_id,
						code: msg.meta.response_code,
					});
				}
			} else if msg.meta.response_code != 200 {
				return Err(Error::CameraServiceUnavailable {
					id: msg.meta.msg_id,
					code: msg.meta.response_code,
				});
			} else {
				if let BcBody::ModernMsg(ModernMsg {
					payload:
						Some(BcPayloads::BcXml(BcXml {
							rf_alarm_cfg: Some(pirstate),
							..
						})),
					..
				}) = msg.body
				{
					return Ok(pirstate);
				} else {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(msg),
						why: "Expected PirSate xml but it was not received",
					});
				}
			}
		}
	}

	async fn set_pir_settings(&self, rf_alarm_cfg: Settings) -> Result<()> {
		self.has_ability_rw("rfAlarm").await?;
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_set = connection
			.subscribe(MSG_ID_START_PIR_ALARM, msg_num)
			.await?;

		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_START_PIR_ALARM,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					rf_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: Some(BcPayloads::BcXml(BcXml {
					rf_alarm_cfg: Some(rf_alarm_cfg),
					..Default::default()
				})),
			}),
		};

		sub_set.send(get).await?;
		super::set_helpers::await_set_reply_with_quirk(
			&mut sub_set,
			super::set_helpers::SET_QUIRK_TIMEOUT,
		)
		.await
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

	fn rf_id(req: &Bc) -> Option<u8> {
		let BcBody::ModernMsg(ModernMsg { extension, .. }) = &req.body else {
			panic!("legacy message");
		};
		extension.as_ref()?.rf_id
	}

	#[tokio::test]
	async fn pir_set_changes_only_enable() {
		for (on, enable) in [(true, "<enable>1<"), (false, "<enable>0<")] {
			let want = PIR_ON.replace("<enable>1<", enable);
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_GET_PIR_ALARM)
				.reply_with(|req| {
					assert_eq!(rf_id(req), Some(0));
					reply_200_block(req, PIR_ON)
				})
				.expect_msg(MSG_ID_START_PIR_ALARM)
				.reply_with(move |req| {
					assert_eq!(rf_id(req), Some(0));
					assert_eq!(sent_block(req), want);
					reply_200_empty(req)
				})
				.build()
				.await;
			let cam = BcCamera::from_mock_connection(mock).await;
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
