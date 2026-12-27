use super::{AlarmUpdate, BcCamera, Error, Result, classify_alarm_events};
use crate::bc::{model::*, xml::*};
use tokio::sync::mpsc::{Receiver, channel};
use tokio::task::JoinSet;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_empty, reply_err_code};

/// What a push says about motion. Of several events in one push the greatest counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum MotionStatus {
	/// Sent when an Alarm about something other than motion was received
	NoChange,
	/// Sent when motion stops
	Stop,
	/// Sent when motion is first detected
	Start,
}

/// The camera's motion and alarm feed. Dropping it ends the subscription.
pub struct MotionData {
	rx: Receiver<Result<AlarmUpdate>>,
	/// Aborts the listener task on drop.
	_task: JoinSet<Result<()>>,
}

impl MotionData {
	/// Waits for the next full update. Nothing is coalesced, so no doorbell press is lost.
	pub async fn next_alarm_update(&mut self) -> Result<AlarmUpdate> {
		self.rx
			.recv()
			.await
			.unwrap_or(Err(Error::Other("Motion dropped")))
	}
}

impl BcCamera {
	async fn start_motion_query(&self) -> Result<u16> {
		self.has_ability_rw("motion").await?;
		let connection = self.get_connection();

		let msg_num = self.new_message_num();
		let mut sub = connection.subscribe(MSG_ID_MOTION_REQUEST, msg_num).await?;
		let msg = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_MOTION_REQUEST,
				channel_id: self.channel_id,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				..Default::default()
			}),
		};

		sub.send(msg).await?;

		let msg = sub.recv().await?;

		if let BcMeta {
			response_code: 200, ..
		} = msg.meta
		{
			Ok(msg_num)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "The camera did not accept the request to start motion",
			})
		}
	}

	/// Subscribes to the camera's alarm pushes. `doorbell_press` stays `false`: the caller derives
	/// presses from `visitor` with a [`VisitorEdge`](super::VisitorEdge).
	pub async fn listen_on_motion(&self) -> Result<MotionData> {
		self.start_motion_query().await?;

		let connection = self.get_connection();

		let (tx, rx) = channel(20);

		let mut set = JoinSet::new();
		let channel_id = self.channel_id;
		set.spawn(async move {
			let mut sub = connection.subscribe_to_id(MSG_ID_MOTION).await?;

			loop {
				tokio::task::yield_now().await;
				let msg = sub.recv().await;
				let update = msg.map(|motion_msg| match motion_msg.body {
					BcBody::ModernMsg(ModernMsg {
						payload:
							Some(BcPayloads::BcXml(BcXml {
								alarm_event_list: Some(alarm_event_list),
								..
							})),
						..
					}) => classify_alarm_events(&alarm_event_list.alarm_events, channel_id),
					_ => AlarmUpdate::no_change(),
				});

				if tx.send(update).await.is_err() {
					break;
				}
			}
			Ok(())
		});

		Ok(MotionData { rx, _task: set })
	}
}

impl MotionData {
	/// A `MotionData` fed by `rx`, without a camera.
	#[cfg(any(test, feature = "test-util"))]
	pub fn test_new(rx: Receiver<Result<AlarmUpdate>>) -> Self {
		Self {
			rx,
			_task: JoinSet::new(),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::AiObjects;
	use std::time::Duration;

	#[tokio::test]
	async fn listen_on_motion_happy_path_returns_handle() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_MOTION_REQUEST)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("motion", true).await;
		let md = cam.listen_on_motion().await.ok();
		assert!(md.is_some(), "listen_on_motion should succeed");
		drop(md);
	}

	#[tokio::test]
	async fn listen_on_motion_non_200_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_MOTION_REQUEST)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("motion", true).await;
		let err = cam.listen_on_motion().await.err().expect("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn listen_on_motion_missing_ability_returns_err() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let err = cam.listen_on_motion().await.err().expect("should fail");
		assert!(matches!(err, Error::MissingAbility { .. }));
	}

	fn push_alarm(
		injector: &crate::bc_protocol::connection::mock::MockInjector,
		channel_id: u8,
		status: &str,
		ai_type: Option<&str>,
	) -> tokio::task::JoinHandle<()> {
		push_alarm_xml(
			injector,
			BcXml {
				alarm_event_list: Some(AlarmEventList {
					version: "1".into(),
					alarm_events: vec![AlarmEvent {
						version: "1".into(),
						channel_id,
						status: status.into(),
						recording: 0,
						timeStamp: 0,
						ai_type: ai_type.map(Into::into),
					}],
				}),
				..Default::default()
			},
		)
	}

	fn push_alarm_xml(
		injector: &crate::bc_protocol::connection::mock::MockInjector,
		xml: BcXml,
	) -> tokio::task::JoinHandle<()> {
		let injector = injector.clone();
		tokio::spawn(async move {
			let push = Bc::new_from_xml(
				BcMeta {
					msg_id: MSG_ID_MOTION,
					channel_id: 0,
					msg_num: 0,
					stream_type: 0,
					response_code: 0,
					class: 0x6414,
				},
				xml,
			);
			injector.push(push).await;
		})
	}

	/// Sleeps so that the cmd 33 subscription exists before the caller pushes.
	async fn listening_camera() -> (
		MotionData,
		crate::bc_protocol::connection::mock::MockInjector,
		BcCamera,
	) {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_MOTION_REQUEST)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("motion", true).await;
		let md = cam.listen_on_motion().await.expect("ok");
		tokio::time::sleep(Duration::from_millis(30)).await;
		(md, injector, cam)
	}

	async fn next_alarm_update_within(md: &mut MotionData) -> AlarmUpdate {
		tokio::time::timeout(Duration::from_millis(500), md.next_alarm_update())
			.await
			.expect("did not hang")
			.expect("ok")
	}

	#[tokio::test]
	async fn listen_on_motion_inner_task_emits_start_on_motion_frame() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 0, "MD", None).await.unwrap();
		assert_eq!(
			next_alarm_update_within(&mut md).await.motion,
			MotionStatus::Start
		);
	}

	#[tokio::test]
	async fn listen_on_motion_inner_task_emits_stop_on_none_status_frame() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 0, "none", Some("none"))
			.await
			.unwrap();
		assert_eq!(
			next_alarm_update_within(&mut md).await.motion,
			MotionStatus::Stop
		);
	}

	#[tokio::test]
	async fn listen_on_motion_inner_task_emits_start_on_ai_type_not_none() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 0, "none", Some("person"))
			.await
			.unwrap();
		assert_eq!(
			next_alarm_update_within(&mut md).await.motion,
			MotionStatus::Start
		);
	}

	#[tokio::test]
	async fn listen_on_motion_inner_task_returns_nochange_on_empty_xml() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm_xml(&injector, BcXml::default()).await.unwrap();
		assert_eq!(
			next_alarm_update_within(&mut md).await.motion,
			MotionStatus::NoChange
		);
	}

	#[tokio::test]
	async fn listen_on_motion_inner_task_skips_other_channel_ids() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 7, "MD", None).await.unwrap();
		assert_eq!(
			next_alarm_update_within(&mut md).await.motion,
			MotionStatus::NoChange
		);
	}

	#[tokio::test]
	async fn listen_on_motion_delivers_ai_objects() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 0, "MD", Some("people,vehicle"))
			.await
			.unwrap();
		let update = next_alarm_update_within(&mut md).await;
		assert_eq!(update.motion, MotionStatus::Start);
		assert_eq!(
			update.objects,
			Some(AiObjects {
				person: true,
				vehicle: true,
				..Default::default()
			})
		);
		assert!(!update.doorbell_press);
	}

	#[tokio::test]
	async fn listen_on_motion_visitor_push_reports_visitor_without_motion_change() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 0, "visitor", None).await.unwrap();
		let update = next_alarm_update_within(&mut md).await;
		assert_eq!(update.visitor, Some(true));
		assert!(!update.doorbell_press, "the caller owns the press edge");
		assert_eq!(update.motion, MotionStatus::NoChange);
		assert_eq!(update.objects, None);
	}

	/// The doorbell repeats `visitor` in every push for seconds after one press.
	#[tokio::test]
	async fn listen_on_motion_reports_the_raw_visitor_state_per_push() {
		let (mut md, injector, _cam) = listening_camera().await;
		let pushes: [(&str, &str); 12] = [
			("MD", "none"),
			("MD", "people"),
			("MD,visitor", "people"),
			("visitor", "people"),
			("none", "people"),
			("none", "none"),
			("MD", "people"),
			("MD,visitor", "people"),
			("MD,visitor", "none"),
			("MD,visitor", "people"),
			("visitor", "people"),
			("none", "none"),
		];
		for (status, ai_type) in pushes {
			push_alarm(&injector, 0, status, Some(ai_type))
				.await
				.unwrap();
		}
		let mut visitor = vec![];
		for _ in 0..pushes.len() {
			let update = next_alarm_update_within(&mut md).await;
			assert!(!update.doorbell_press);
			visitor.push(update.visitor == Some(true));
		}
		let held: Vec<bool> = pushes.iter().map(|(s, _)| s.contains("visitor")).collect();
		assert_eq!(visitor, held);
	}

	#[tokio::test]
	async fn listen_on_motion_daynight_push_yields_nothing() {
		let (mut md, injector, _cam) = listening_camera().await;
		push_alarm(&injector, 0, "dn", None).await.unwrap();
		let update = next_alarm_update_within(&mut md).await;
		let expected = AlarmUpdate {
			visitor: Some(false),
			..AlarmUpdate::no_change()
		};
		assert_eq!(update, expected);
	}

	#[tokio::test]
	async fn next_alarm_update_delivers_each_update_in_order() {
		let (tx, rx) = channel::<Result<AlarmUpdate>>(4);
		let mut md = MotionData::test_new(rx);
		let press = AlarmUpdate {
			visitor: Some(true),
			doorbell_press: true,
			..AlarmUpdate::no_change()
		};
		let start = AlarmUpdate {
			motion: MotionStatus::Start,
			objects: Some(AiObjects {
				face: true,
				..Default::default()
			}),
			visitor: Some(false),
			doorbell_press: false,
		};
		tx.send(Ok(press)).await.unwrap();
		tx.send(Ok(start)).await.unwrap();
		assert_eq!(next_alarm_update_within(&mut md).await, press);
		assert_eq!(next_alarm_update_within(&mut md).await, start);
	}

	#[tokio::test]
	async fn next_alarm_update_propagates_err_and_close() {
		let (tx, rx) = channel::<Result<AlarmUpdate>>(4);
		let mut md = MotionData::test_new(rx);
		tx.send(Err(Error::Other("boom"))).await.unwrap();
		drop(tx);
		for expected in ["boom", "Motion dropped"] {
			let got = tokio::time::timeout(Duration::from_millis(200), md.next_alarm_update())
				.await
				.expect("did not hang");
			assert!(
				matches!(got, Err(Error::Other(msg)) if msg == expected),
				"expected Other({expected:?})"
			);
		}
	}
}
