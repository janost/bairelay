use tokio::sync::mpsc::{Receiver, channel};

use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, reply_200_block, reply_200_empty, settings_camera,
};

impl BcCamera {
	/// Receive the floodlight states that the camera pushes
	pub async fn listen_on_floodlight(&self) -> Result<Receiver<FloodlightStatusList>> {
		let (tx, rx) = channel(3);
		let connection = self.get_connection();
		connection
			.handle_msg(MSG_ID_FLOODLIGHT_STATUS_LIST, move |bc| {
				let tx = tx.clone();
				Box::pin(async move {
					if let Bc {
						meta:
							BcMeta {
								msg_id: MSG_ID_FLOODLIGHT_STATUS_LIST,
								..
							},
						body:
							BcBody::ModernMsg(ModernMsg {
								payload:
									Some(BcPayloads::BcXml(BcXml {
										floodlight_status_list: Some(list),
										..
									})),
								..
							}),
					} = bc
					{
						let send_this: FloodlightStatusList = list.clone();
						let _ = tx.send(send_this).await;
					}
					None
				})
			})
			.await?;

		Ok(rx)
	}

	/// Switch the floodlight on or off for `duration` seconds
	pub async fn set_floodlight_manual(&self, state: bool, duration: u16) -> Result<()> {
		let connection = self.get_connection();

		let msg_num = self.new_message_num();
		let mut sub_set = connection
			.subscribe(MSG_ID_FLOODLIGHT_MANUAL, msg_num)
			.await?;

		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_FLOODLIGHT_MANUAL,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: Some(BcPayloads::BcXml(BcXml {
					floodlight_manual: Some(FloodlightManual {
						version: "1".to_string(),
						channel_id: self.channel_id,
						status: match state {
							true => 1,
							false => 0,
						},
						duration,
					}),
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

	async fn get_floodlight_tasks(&self) -> Result<Settings> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection
			.subscribe(MSG_ID_FLOODLIGHT_TASKS_READ, msg_num)
			.await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_FLOODLIGHT_TASKS_READ,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: None,
			}),
		};

		sub_get.send(get).await?;
		let msg = sub_get.recv().await?;
		if msg.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: msg.meta.msg_id,
				code: msg.meta.response_code,
			});
		}

		if let BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(BcXml {
				floodlight_task: Some(xml),
				..
			})),
			..
		}) = msg.body
		{
			Ok(xml)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "Expected FloodlightTask xml but it was not received",
			})
		}
	}

	async fn set_floodlight_tasks(&self, new_xml: Settings) -> Result<()> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection
			.subscribe(MSG_ID_FLOODLIGHT_TASKS_WRITE, msg_num)
			.await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_FLOODLIGHT_TASKS_WRITE,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: Some(BcPayloads::BcXml(BcXml {
					floodlight_task: Some(new_xml),
					..Default::default()
				})),
			}),
		};

		sub_get.send(get).await?;
		let msg = sub_get.recv().await?;
		if msg.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: msg.meta.msg_id,
				code: msg.meta.response_code,
			});
		}

		Ok(())
	}

	/// Switch the night mode of the floodlight on or off
	pub async fn floodlight_tasks_enable(&self, state: bool) -> Result<()> {
		let mut tasks = self.get_floodlight_tasks().await?;
		let want = if state { "1" } else { "0" };
		if tasks.text("enable") != Some(want) {
			tasks.set("enable", want);
			self.set_floodlight_tasks(tasks).await?;
		}
		Ok(())
	}

	/// Whether the night mode of the floodlight is on
	pub async fn is_floodlight_tasks_enabled(&self) -> Result<bool> {
		let tasks = self.get_floodlight_tasks().await?;
		Ok(tasks.text("enable") == Some("1"))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn set_floodlight_manual_happy_path() {
		for (state, status) in [(true, 1), (false, 0)] {
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_FLOODLIGHT_MANUAL)
				.reply_with_xml(move |req, xml| {
					let m = xml
						.floodlight_manual
						.as_ref()
						.expect("floodlight_manual on SET request");
					assert_eq!(m.status, status);
					assert_eq!(m.duration, 30);
					assert_eq!(m.channel_id, 0);
					assert_eq!(m.version, "1");
					reply_200_empty(req)
				})
				.build()
				.await;
			let cam = BcCamera::from_mock_connection(mock).await;
			cam.set_floodlight_manual(state, 30)
				.await
				.unwrap_or_else(|e| panic!("{state}: {e}"));
		}
	}

	#[tokio::test(start_paused = true)]
	async fn set_floodlight_manual_no_reply_returns_ok() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_FLOODLIGHT_MANUAL)
			.reply_none()
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.set_floodlight_manual(true, 30)
			.await
			.expect("no-reply path returns Ok");
	}

	/// Without `lastAlarmMode`, `schedule` and `detectType`. The last two elements are only known from
	/// other clients.
	const TASKS_OFF: &str = "<FloodlightTask version=\"1.1\"><channel>0</channel>\
		<alarmMode>1</alarmMode><enable>0</enable><duration>300</duration>\
		<brightness_cur>50</brightness_cur><lightSensThreshold><lightCur>1000</lightCur>\
		</lightSensThreshold><newColorTemperature>40</newColorTemperature><flickerDurationListSL>\
		<duration>5</duration><duration>10</duration></flickerDurationListSL></FloodlightTask>";

	fn tasks_on() -> String {
		TASKS_OFF.replace("<enable>0<", "<enable>1<")
	}

	/// A camera that answers each read with `tasks` and takes no write
	async fn camera_with(tasks: impl Into<String>) -> BcCamera {
		let tasks = tasks.into();
		let reply = move |req: &Bc| reply_200_block(req, &tasks);
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_FLOODLIGHT_TASKS_READ)
			.reply_with(reply.clone())
			.expect_msg(MSG_ID_FLOODLIGHT_TASKS_READ)
			.reply_with(reply);
		BcCamera::from_mock_connection(mock.build().await).await
	}

	#[tokio::test]
	async fn floodlight_tasks_that_are_right_are_only_read() {
		for (tasks, on) in [(tasks_on(), true), (TASKS_OFF.to_string(), false)] {
			let cam = camera_with(tasks).await;
			assert_eq!(cam.is_floodlight_tasks_enabled().await.unwrap(), on);
			cam.floodlight_tasks_enable(on).await.expect("no write");
		}
	}

	#[tokio::test]
	async fn floodlight_tasks_enable_changes_only_enable() {
		let read = (MSG_ID_FLOODLIGHT_TASKS_READ, TASKS_OFF);
		let cam = settings_camera(read, (MSG_ID_FLOODLIGHT_TASKS_WRITE, tasks_on())).await;
		cam.floodlight_tasks_enable(true).await.expect("ok");
	}

	#[tokio::test]
	async fn listen_on_floodlight_forwards_the_pushes() {
		let mock = MockConnection::new().build().await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		let mut rx = cam.listen_on_floodlight().await.expect("register");

		let list = || FloodlightStatusList {
			version: "1".into(),
			floodlight_status_list: vec![FloodlightStatus {
				channel_id: 0,
				status: 1,
			}],
		};
		let push = Bc::new_from_xml(
			BcMeta {
				msg_id: MSG_ID_FLOODLIGHT_STATUS_LIST,
				channel_id: 0,
				msg_num: 0,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			BcXml {
				floodlight_status_list: Some(list()),
				..Default::default()
			},
		);
		injector.push(push).await;

		let got = tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv())
			.await
			.expect("receives within timeout");
		assert_eq!(got, Some(list()));
	}
}
