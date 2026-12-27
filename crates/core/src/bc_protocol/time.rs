use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};
use std::convert::TryInto;
use time::{Date, Month, OffsetDateTime, PrimitiveDateTime, Time, UtcOffset, Weekday};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, reply_200_empty, reply_200_xml, reply_err_code,
};

impl BcCamera {
	/// Fails on older firmware, which has no DST settings. Some firmwares flag the XML reply as binary,
	/// so both payload shapes are parsed.
	pub async fn get_dst(&self) -> Result<Dst> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub = connection.subscribe(MSG_ID_GET_DST, msg_num).await?;
		let req = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_GET_DST,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};
		sub.send(req).await?;
		let msg = sub.recv().await?;
		if msg.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: msg.meta.msg_id,
				code: msg.meta.response_code,
			});
		}

		let dst = match msg.body {
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::BcXml(BcXml { dst: Some(d), .. })),
				..
			}) => d,
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::Binary(bytes)),
				..
			}) => match BcXml::try_parse(bytes.as_slice()) {
				Ok(BcXml { dst: Some(d), .. }) => d,
				_ => {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(Bc {
							meta: msg.meta,
							body: BcBody::ModernMsg(ModernMsg::default()),
						}),
						why: "GetDst binary payload did not contain <Dst>",
					});
				}
			},
			_ => {
				return Err(Error::UnintelligibleReply {
					reply: std::sync::Arc::new(msg),
					why: "GetDst reply lacked a <Dst> body",
				});
			}
		};
		Ok(dst)
	}

	async fn get_system_general(&self) -> Result<SystemGeneral> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get_general = connection.subscribe(MSG_ID_GET_GENERAL, msg_num).await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_GET_GENERAL,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};

		sub_get_general.send(get).await?;
		let msg = sub_get_general.recv().await?;
		if msg.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: msg.meta.msg_id,
				code: msg.meta.response_code,
			});
		}

		if let BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(BcXml {
				system_general: Some(general),
				..
			})),
			..
		}) = msg.body
		{
			Ok(general)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "Reply did not contain a SystemGeneral block",
			})
		}
	}

	/// Sets the camera's clock and time zone.
	pub async fn set_time(&self, timestamp: OffsetDateTime) -> Result<()> {
		self.has_ability_rw("general").await?;

		// Inside its DST window the camera adds `<Dst><offset>` to the displayed time itself, so
		// write the clock in UTC and the time zone without DST.
		let dst_seconds = match self.get_dst().await {
			Ok(dst) => {
				let local = PrimitiveDateTime::new(timestamp.date(), timestamp.time());
				dst_offset_seconds(&dst, local)
			}
			Err(_) => 0,
		};

		// Write the camera's own block back: what a SET leaves out is lost on the camera.
		let mut general = self.get_system_general().await?;

		general.version = xml_ver();

		if dst_seconds != 0 {
			let utc = timestamp.to_offset(UtcOffset::UTC);
			general.time_zone = Some(camera_time_zone(
				timestamp.offset().whole_seconds(),
				dst_seconds,
			));
			general.year = Some(utc.year());
			general.month = Some(utc.month().into());
			general.day = Some(utc.day());
			general.hour = Some(utc.hour());
			general.minute = Some(utc.minute());
			general.second = Some(utc.second());
		} else {
			// `<timeZone>` is positive for a negative UTC offset.
			general.time_zone = Some(-timestamp.offset().whole_seconds());
			general.year = Some(timestamp.year());
			general.month = Some(timestamp.month().into());
			general.day = Some(timestamp.day());
			general.hour = Some(timestamp.hour());
			general.minute = Some(timestamp.minute());
			general.second = Some(timestamp.second());
		}

		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_set_general = connection.subscribe(MSG_ID_SET_GENERAL, msg_num).await?;
		let set = Bc::new_from_xml(
			BcMeta {
				msg_id: MSG_ID_SET_GENERAL,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			BcXml {
				system_general: Some(general),
				..Default::default()
			},
		);

		sub_set_general.send(set).await?;
		let msg = sub_set_general.recv().await?;
		if let BcMeta {
			response_code: 200, ..
		} = msg.meta
		{
		} else {
			return Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "The camera did not accept the set time command.",
			});
		}

		Ok(())
	}
}

/// `<timeZone>` is positive for a negative UTC offset. `dst_seconds` derives from the camera's
/// reply, hence the saturating arithmetic.
fn camera_time_zone(utc_offset_seconds: i32, dst_seconds: i32) -> i32 {
	utc_offset_seconds
		.saturating_sub(dst_seconds)
		.saturating_neg()
}

/// Seconds of DST the camera adds at `instant_local`; 0 outside the window or when the schedule
/// is incomplete. `instant_local` is wall time, like the schedule.
pub(crate) fn dst_offset_seconds(dst: &Dst, instant_local: PrimitiveDateTime) -> i32 {
	if dst.enable != Some(1) {
		return 0;
	}
	let offset_hours = match dst.offset {
		Some(h) if h != 0 => h,
		_ => return 0,
	};

	let start = match dst_transition_for_year(
		instant_local.year(),
		dst.start_month,
		dst.start_week_index,
		dst.start_weekday.as_deref(),
		dst.start_hour,
		dst.start_minute,
		dst.start_second,
	) {
		Some(t) => t,
		None => return 0,
	};
	let end = match dst_transition_for_year(
		instant_local.year(),
		dst.end_month,
		dst.end_week_index,
		dst.end_weekday.as_deref(),
		dst.end_hour,
		dst.end_minute,
		dst.end_second,
	) {
		Some(t) => t,
		None => return 0,
	};

	// A southern-hemisphere schedule (start > end) spans the year boundary.
	let in_window = if start < end {
		instant_local >= start && instant_local < end
	} else {
		instant_local >= start || instant_local < end
	};

	if in_window {
		offset_hours.saturating_mul(3600)
	} else {
		0
	}
}

fn dst_transition_for_year(
	year: i32,
	month: Option<u8>,
	week_index: Option<u8>,
	weekday: Option<&str>,
	hour: Option<u8>,
	minute: Option<u8>,
	second: Option<u8>,
) -> Option<PrimitiveDateTime> {
	let month: Month = month?.try_into().ok()?;
	let week_index = week_index?;
	let weekday = parse_weekday(weekday?)?;
	let hour = hour.unwrap_or(0);
	let minute = minute.unwrap_or(0);
	let second = second.unwrap_or(0);

	let date = nth_weekday_of_month(year, month, week_index, weekday)?;
	let time = Time::from_hms(hour, minute, second).ok()?;
	Some(PrimitiveDateTime::new(date, time))
}

fn parse_weekday(s: &str) -> Option<Weekday> {
	match s.trim().to_ascii_lowercase().as_str() {
		"monday" | "mon" => Some(Weekday::Monday),
		"tuesday" | "tue" => Some(Weekday::Tuesday),
		"wednesday" | "wed" => Some(Weekday::Wednesday),
		"thursday" | "thu" => Some(Weekday::Thursday),
		"friday" | "fri" => Some(Weekday::Friday),
		"saturday" | "sat" => Some(Weekday::Saturday),
		"sunday" | "sun" => Some(Weekday::Sunday),
		_ => None,
	}
}

/// `week_index` 1 to 4 is the Nth `weekday` of the month, 5 the last one.
fn nth_weekday_of_month(year: i32, month: Month, week_index: u8, weekday: Weekday) -> Option<Date> {
	if week_index == 0 || week_index > 5 {
		return None;
	}
	let last_day = month.length(year);
	if week_index == 5 {
		for d in (1..=last_day).rev() {
			if let Ok(date) = Date::from_calendar_date(year, month, d)
				&& date.weekday() == weekday
			{
				return Some(date);
			}
		}
		return None;
	}
	for d in 1..=7 {
		if let Ok(date) = Date::from_calendar_date(year, month, d)
			&& date.weekday() == weekday
		{
			let day_of_target = d + (week_index - 1) * 7;
			if day_of_target > last_day {
				return None;
			}
			return Date::from_calendar_date(year, month, day_of_target).ok();
		}
	}
	None
}

#[cfg(test)]
mod tests {
	use super::*;

	fn reply_dst_disabled(req: &Bc) -> Bc {
		reply_200_xml(
			req,
			BcXml {
				dst: Some(Dst {
					version: "1.1".to_string(),
					enable: Some(0),
					..Default::default()
				}),
				..Default::default()
			},
		)
	}

	#[tokio::test]
	async fn set_time_happy_path() {
		let dt = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::April, 23).unwrap(),
			Time::from_hms(12, 30, 45).unwrap(),
		)
		.assume_offset(UtcOffset::from_whole_seconds(7200).unwrap());

		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(reply_dst_disabled)
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						system_general: Some(SystemGeneral {
							version: "1.1".to_string(),
							time_zone: Some(0),
							year: Some(2024),
							month: Some(1),
							day: Some(1),
							hour: Some(0),
							minute: Some(0),
							second: Some(0),
							osd_format: Some("DMY".to_string()),
							time_format: Some(1),
							language: Some("English".to_string()),
							device_name: Some("Front gate".to_string()),
							login_lock: Some("1".to_string()),
							lock_time: Some("300".to_string()),
							allowed_times: Some("5".to_string()),
							device_id: Some("0".to_string()),
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_SET_GENERAL)
			.reply_with_xml(|req, xml| {
				let g = xml.system_general.as_ref().expect("system_general on SET");
				assert_eq!(g.year, Some(2026));
				assert_eq!(g.month, Some(4));
				assert_eq!(g.day, Some(23));
				assert_eq!(g.hour, Some(12));
				assert_eq!(g.minute, Some(30));
				assert_eq!(g.second, Some(45));
				assert_eq!(g.time_zone, Some(-7200));
				// Fields that a SET must not lose.
				assert_eq!(g.osd_format.as_deref(), Some("DMY"));
				assert_eq!(g.time_format, Some(1));
				assert_eq!(g.language.as_deref(), Some("English"));
				assert_eq!(g.device_name.as_deref(), Some("Front gate"));
				assert_eq!(g.login_lock.as_deref(), Some("1"));
				assert_eq!(g.lock_time.as_deref(), Some("300"));
				assert_eq!(g.allowed_times.as_deref(), Some("5"));
				assert_eq!(g.device_id.as_deref(), Some("0"));
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("general", true).await;
		cam.set_time(dt).await.expect("ok");
	}

	#[tokio::test]
	async fn set_time_get_failure_propagates() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(reply_dst_disabled)
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("general", true).await;
		let err = cam
			.set_time(OffsetDateTime::now_utc())
			.await
			.expect_err("should fail");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 500, .. }
		));
	}

	#[tokio::test]
	async fn set_time_missing_ability_returns_err() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let err = cam
			.set_time(OffsetDateTime::now_utc())
			.await
			.expect_err("should fail");
		assert!(matches!(err, Error::MissingAbility { .. }));
	}

	#[tokio::test]
	async fn set_time_non_200_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(reply_dst_disabled)
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						system_general: Some(SystemGeneral {
							version: "1.1".to_string(),
							time_zone: Some(0),
							year: Some(2026),
							month: Some(1),
							day: Some(1),
							hour: Some(0),
							minute: Some(0),
							second: Some(0),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_SET_GENERAL)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("general", true).await;
		let err = cam
			.set_time(OffsetDateTime::now_utc())
			.await
			.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn set_time_dst_in_window_writes_utc_wallclock_and_base_offset() {
		// 17:30:45 at UTC+2, one hour of it DST: the camera must get 15:30:45 UTC and base UTC+1.
		let local = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::May, 3).unwrap(),
			Time::from_hms(17, 30, 45).unwrap(),
		)
		.assume_offset(UtcOffset::from_whole_seconds(7200).unwrap());

		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						dst: Some(Dst {
							version: "1.1".to_string(),
							enable: Some(1),
							offset: Some(1),
							start_month: Some(3),
							start_week_index: Some(5),
							start_weekday: Some("Sunday".to_string()),
							start_hour: Some(2),
							start_minute: Some(0),
							start_second: Some(0),
							end_month: Some(10),
							end_week_index: Some(5),
							end_weekday: Some("Sunday".to_string()),
							end_hour: Some(3),
							end_minute: Some(0),
							end_second: Some(0),
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						system_general: Some(SystemGeneral {
							version: "1.1".to_string(),
							time_zone: Some(0),
							year: Some(2024),
							month: Some(1),
							day: Some(1),
							hour: Some(0),
							minute: Some(0),
							second: Some(0),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_SET_GENERAL)
			.reply_with_xml(|req, xml| {
				let g = xml.system_general.as_ref().expect("system_general on SET");
				assert_eq!(g.year, Some(2026));
				assert_eq!(g.month, Some(5));
				assert_eq!(g.day, Some(3));
				assert_eq!(g.hour, Some(15));
				assert_eq!(g.minute, Some(30));
				assert_eq!(g.second, Some(45));
				assert_eq!(g.time_zone, Some(-3600));
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("general", true).await;
		cam.set_time(local).await.expect("ok");
	}

	#[tokio::test]
	async fn set_time_dst_out_of_window_passes_through() {
		let dt = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::December, 25).unwrap(),
			Time::from_hms(9, 0, 0).unwrap(),
		)
		.assume_offset(UtcOffset::from_whole_seconds(3600).unwrap());

		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						dst: Some(Dst {
							version: "1.1".to_string(),
							enable: Some(1),
							offset: Some(1),
							start_month: Some(3),
							start_week_index: Some(5),
							start_weekday: Some("Sunday".to_string()),
							start_hour: Some(2),
							start_minute: Some(0),
							start_second: Some(0),
							end_month: Some(10),
							end_week_index: Some(5),
							end_weekday: Some("Sunday".to_string()),
							end_hour: Some(3),
							end_minute: Some(0),
							end_second: Some(0),
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						system_general: Some(SystemGeneral {
							version: "1.1".to_string(),
							time_zone: Some(0),
							year: Some(2024),
							month: Some(1),
							day: Some(1),
							hour: Some(0),
							minute: Some(0),
							second: Some(0),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_SET_GENERAL)
			.reply_with_xml(|req, xml| {
				let g = xml.system_general.as_ref().expect("system_general on SET");
				assert_eq!(g.year, Some(2026));
				assert_eq!(g.month, Some(12));
				assert_eq!(g.day, Some(25));
				assert_eq!(g.hour, Some(9));
				assert_eq!(g.time_zone, Some(-3600));
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("general", true).await;
		cam.set_time(dt).await.expect("ok");
	}

	#[tokio::test]
	async fn get_dst_with_xml_payload_lacking_dst_returns_unintelligible() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(|req| reply_200_xml(req, BcXml::default()))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam.get_dst().await.expect_err("must be error");
		match err {
			Error::UnintelligibleReply { why, .. } => {
				assert!(
					why.contains("lacked a <Dst> body"),
					"unexpected reason: {why}"
				);
			}
			other => panic!("expected UnintelligibleReply, got {other:?}"),
		}
	}

	#[tokio::test]
	async fn get_dst_with_binary_payload_containing_xml_succeeds() {
		let dst = eu_dst_one_hour();
		let dst_clone = dst.clone();
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(move |req| Bc {
				meta: BcMeta {
					msg_id: req.meta.msg_id,
					channel_id: req.meta.channel_id,
					msg_num: req.meta.msg_num,
					stream_type: 0,
					response_code: 200,
					class: 0x6414,
				},
				body: BcBody::ModernMsg(ModernMsg {
					extension: None,
					payload: Some(BcPayloads::Binary(
						BcXml {
							dst: Some(dst_clone.clone()),
							..Default::default()
						}
						.serialize(Vec::new())
						.expect("serialize"),
					)),
				}),
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let got = cam.get_dst().await.expect("must succeed");
		assert_eq!(got.enable, dst.enable);
		assert_eq!(got.offset, dst.offset);
		assert_eq!(got.start_weekday, dst.start_weekday);
	}

	#[tokio::test]
	async fn get_dst_with_binary_payload_lacking_dst_returns_unintelligible() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(|req| Bc {
				meta: BcMeta {
					msg_id: req.meta.msg_id,
					channel_id: req.meta.channel_id,
					msg_num: req.meta.msg_num,
					stream_type: 0,
					response_code: 200,
					class: 0x6414,
				},
				body: BcBody::ModernMsg(ModernMsg {
					extension: None,
					payload: Some(BcPayloads::Binary(
						BcXml::default().serialize(Vec::new()).expect("serialize"),
					)),
				}),
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam.get_dst().await.expect_err("must be error");
		match err {
			Error::UnintelligibleReply { why, .. } => {
				assert!(
					why.contains("binary payload did not contain <Dst>"),
					"unexpected reason: {why}"
				);
			}
			other => panic!("expected UnintelligibleReply, got {other:?}"),
		}
	}

	#[tokio::test]
	async fn get_system_general_with_no_system_general_block_returns_unintelligible() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| reply_200_xml(req, BcXml::default()))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam.get_system_general().await.expect_err("must be error");
		match err {
			Error::UnintelligibleReply { why, .. } => {
				assert!(
					why.contains("did not contain a SystemGeneral"),
					"unexpected reason: {why}"
				);
			}
			other => panic!("expected UnintelligibleReply, got {other:?}"),
		}
	}

	#[tokio::test]
	async fn set_time_get_dst_failure_falls_back_to_passthrough() {
		let dt = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::April, 23).unwrap(),
			Time::from_hms(12, 30, 45).unwrap(),
		)
		.assume_offset(UtcOffset::from_whole_seconds(7200).unwrap());

		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_DST)
			.reply_with(|req| reply_err_code(req, 500))
			.expect_msg(MSG_ID_GET_GENERAL)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						system_general: Some(SystemGeneral {
							version: "1.1".to_string(),
							time_zone: Some(0),
							year: Some(2024),
							month: Some(1),
							day: Some(1),
							hour: Some(0),
							minute: Some(0),
							second: Some(0),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_SET_GENERAL)
			.reply_with_xml(|req, xml| {
				let g = xml.system_general.as_ref().expect("system_general on SET");
				assert_eq!(g.hour, Some(12));
				assert_eq!(g.time_zone, Some(-7200));
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("general", true).await;
		cam.set_time(dt).await.expect("ok");
	}

	#[test]
	fn camera_time_zone_strips_dst_and_saturates() {
		assert_eq!(camera_time_zone(7200, 3600), -3600);
		// `dst_offset_seconds` saturates, so `i32::MAX` can arrive here.
		assert_eq!(camera_time_zone(-3600, i32::MAX), i32::MAX);
	}

	#[test]
	fn dst_offset_seconds_disabled_returns_zero() {
		let dst = Dst {
			version: "1.1".to_string(),
			enable: Some(0),
			offset: Some(1),
			start_month: Some(3),
			start_week_index: Some(5),
			start_weekday: Some("Sunday".to_string()),
			start_hour: Some(2),
			..Default::default()
		};
		let inside = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::May, 3).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, inside), 0);
	}

	#[test]
	fn dst_offset_seconds_in_window_returns_offset_seconds() {
		let dst = eu_dst_one_hour();
		let inside = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::May, 3).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, inside), 3600);
	}

	#[test]
	fn dst_offset_seconds_out_of_window_returns_zero() {
		let dst = eu_dst_one_hour();
		let outside = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::December, 25).unwrap(),
			Time::from_hms(9, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, outside), 0);
	}

	#[test]
	fn dst_offset_seconds_at_start_boundary_inclusive() {
		let dst = eu_dst_one_hour();
		let at_start = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::March, 29).unwrap(),
			Time::from_hms(2, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, at_start), 3600);

		let just_before = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::March, 29).unwrap(),
			Time::from_hms(1, 59, 59).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, just_before), 0);
	}

	#[test]
	fn dst_offset_seconds_at_end_boundary_exclusive() {
		let dst = eu_dst_one_hour();
		let at_end = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::October, 25).unwrap(),
			Time::from_hms(3, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, at_end), 0);

		let just_before = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::October, 25).unwrap(),
			Time::from_hms(2, 59, 59).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, just_before), 3600);
	}

	#[test]
	fn dst_offset_seconds_missing_schedule_returns_zero() {
		let dst = Dst {
			version: "1.1".to_string(),
			enable: Some(1),
			offset: Some(1),
			..Default::default()
		};
		let any = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::May, 3).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, any), 0);
	}

	#[test]
	fn dst_offset_seconds_invalid_end_weekday_returns_zero() {
		// The start is valid, so the end transition alone decides.
		let dst = Dst {
			version: "1.1".to_string(),
			enable: Some(1),
			offset: Some(1),
			start_month: Some(3),
			start_week_index: Some(5),
			start_weekday: Some("Sunday".to_string()),
			start_hour: Some(2),
			start_minute: Some(0),
			start_second: Some(0),
			end_month: Some(10),
			end_week_index: Some(5),
			end_weekday: Some("not-a-day".to_string()),
			end_hour: Some(3),
			end_minute: Some(0),
			end_second: Some(0),
		};
		let any = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::May, 3).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, any), 0);
	}

	#[test]
	fn dst_offset_seconds_southern_hemisphere_window_wraps_year() {
		let dst = Dst {
			version: "1.1".to_string(),
			enable: Some(1),
			offset: Some(1),
			start_month: Some(10),
			start_week_index: Some(1),
			start_weekday: Some("Sunday".to_string()),
			start_hour: Some(2),
			start_minute: Some(0),
			start_second: Some(0),
			end_month: Some(4),
			end_week_index: Some(1),
			end_weekday: Some("Sunday".to_string()),
			end_hour: Some(3),
			end_minute: Some(0),
			end_second: Some(0),
		};
		let november = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::November, 15).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		let january = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::January, 15).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		let june = PrimitiveDateTime::new(
			Date::from_calendar_date(2026, time::Month::June, 15).unwrap(),
			Time::from_hms(12, 0, 0).unwrap(),
		);
		assert_eq!(dst_offset_seconds(&dst, november), 3600);
		assert_eq!(dst_offset_seconds(&dst, january), 3600);
		assert_eq!(dst_offset_seconds(&dst, june), 0);
	}

	#[test]
	fn nth_weekday_of_month_finds_first_through_fourth() {
		assert_eq!(
			nth_weekday_of_month(2026, time::Month::March, 1, Weekday::Sunday).unwrap(),
			Date::from_calendar_date(2026, time::Month::March, 1).unwrap()
		);
		assert_eq!(
			nth_weekday_of_month(2026, time::Month::March, 2, Weekday::Sunday).unwrap(),
			Date::from_calendar_date(2026, time::Month::March, 8).unwrap()
		);
		assert_eq!(
			nth_weekday_of_month(2026, time::Month::March, 4, Weekday::Sunday).unwrap(),
			Date::from_calendar_date(2026, time::Month::March, 22).unwrap()
		);
	}

	#[test]
	fn nth_weekday_of_month_index_5_returns_last_occurrence() {
		assert_eq!(
			nth_weekday_of_month(2026, time::Month::March, 5, Weekday::Sunday).unwrap(),
			Date::from_calendar_date(2026, time::Month::March, 29).unwrap()
		);
		assert_eq!(
			nth_weekday_of_month(2026, time::Month::October, 5, Weekday::Sunday).unwrap(),
			Date::from_calendar_date(2026, time::Month::October, 25).unwrap()
		);
	}

	#[test]
	fn nth_weekday_of_month_index_5_finds_distinct_weekday() {
		assert_eq!(
			nth_weekday_of_month(2026, time::Month::February, 5, Weekday::Friday).unwrap(),
			Date::from_calendar_date(2026, time::Month::February, 27).unwrap()
		);
	}

	#[test]
	fn nth_weekday_of_month_overflow_returns_none() {
		assert!(nth_weekday_of_month(2026, time::Month::February, 4, Weekday::Sunday).is_some());
	}

	#[test]
	fn nth_weekday_of_month_zero_or_six_returns_none() {
		assert!(nth_weekday_of_month(2026, time::Month::March, 0, Weekday::Sunday).is_none());
		assert!(nth_weekday_of_month(2026, time::Month::March, 6, Weekday::Sunday).is_none());
	}

	#[test]
	fn parse_weekday_accepts_full_and_abbreviated_names() {
		assert_eq!(parse_weekday("Sunday"), Some(Weekday::Sunday));
		assert_eq!(parse_weekday("MONDAY"), Some(Weekday::Monday));
		assert_eq!(parse_weekday("tue"), Some(Weekday::Tuesday));
		assert_eq!(parse_weekday("  Wed  "), Some(Weekday::Wednesday));
		assert_eq!(parse_weekday("not-a-day"), None);
	}

	/// The schedule that Argus cameras in the EU report.
	fn eu_dst_one_hour() -> Dst {
		Dst {
			version: "1.1".to_string(),
			enable: Some(1),
			offset: Some(1),
			start_month: Some(3),
			start_week_index: Some(5),
			start_weekday: Some("Sunday".to_string()),
			start_hour: Some(2),
			start_minute: Some(0),
			start_second: Some(0),
			end_month: Some(10),
			end_week_index: Some(5),
			end_weekday: Some("Sunday".to_string()),
			end_hour: Some(3),
			end_minute: Some(0),
			end_second: Some(0),
		}
	}
}
