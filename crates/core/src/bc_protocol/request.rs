//! One request and its reply, for every command outside the login and the video streams.

use super::{BcCamera, Error, Result, connection::BcSubscription};
use crate::bc::{model::*, xml::*};
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, sleep, timeout};

pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Cameras that answer a SET at all do so within tens of ms; the rest is for slow replies on a
/// busy session.
const SET_TIMEOUT: Duration = Duration::from_millis(500);
/// A camera that refuses later than this after the first attempt is not asked again.
const NOT_READY_WINDOW: Duration = Duration::from_secs(12);
pub(super) const NOT_READY_BACKOFF: Duration = Duration::from_secs(2);
/// The reply code of an Argus that finishes waking up. For some requests it can also mean that the
/// camera lacks the feature.
pub const NOT_READY_CODE: u16 = 400;

#[expect(
	clippy::disallowed_methods,
	reason = "the one place that waits for a reply"
)]
impl BcCamera {
	/// The reply to one request. A code other than 200 is [`Error::CameraServiceUnavailable`], no
	/// reply within 10 s [`Error::Timeout`].
	pub(super) async fn request(
		&self,
		msg_id: u32,
		extension: Option<Extension>,
		xml: Option<BcXml>,
	) -> Result<Bc> {
		let exchange = async {
			let mut sub = self.send_request(msg_id, extension, xml).await?;
			sub.recv().await
		};
		accepted(timeout(REQUEST_TIMEOUT, exchange).await??)
	}

	/// A [`Self::request`] for the block that `take` moves out of the reply.
	pub(super) async fn request_xml<T>(
		&self,
		msg_id: u32,
		extension: Option<Extension>,
		take: impl FnOnce(&mut BcXml) -> Option<T>,
		why: &'static str,
	) -> Result<T> {
		let mut reply = self.request(msg_id, extension, None).await?;
		let block = match &mut reply.body {
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::BcXml(xml)),
				..
			}) => take(xml),
			_ => None,
		};
		let reply = Arc::new(reply);
		block.ok_or(Error::UnintelligibleReply { reply, why })
	}

	/// A [`Self::request`] that changes a setting. Some firmwares stay silent on success, so no
	/// reply within 500 ms counts as accepted.
	pub(super) async fn request_set(
		&self,
		msg_id: u32,
		extension: Option<Extension>,
		xml: BcXml,
	) -> Result<()> {
		let mut sub = self.send_request(msg_id, extension, Some(xml)).await?;
		match timeout(SET_TIMEOUT, sub.recv()).await {
			Ok(reply) => accepted(reply?).map(drop),
			Err(_) => Ok(()),
		}
	}

	pub(super) fn channel_extension(&self) -> Extension {
		Extension {
			channel_id: Some(self.channel_id),
			..Default::default()
		}
	}

	async fn send_request(
		&self,
		msg_id: u32,
		extension: Option<Extension>,
		xml: Option<BcXml>,
	) -> Result<BcSubscription<'_>> {
		let meta = BcMeta {
			msg_id,
			channel_id: self.channel_id,
			msg_num: self.new_message_num(),
			stream_type: 0,
			response_code: 0,
			class: 0x6414,
		};
		let sub = self.connection.subscribe(msg_id, meta.msg_num).await?;
		sub.send(Bc::new(meta, extension, xml.map(BcPayloads::BcXml)))
			.await?;
		Ok(sub)
	}
}

/// Repeats a read that an Argus refuses for 6 to 20 s after it woke. A camera that lacks the feature
/// takes the whole 12 s to say so.
pub async fn retry_while_waking<T, F>(mut attempt: impl FnMut() -> F) -> Result<T>
where
	F: Future<Output = Result<T>>,
{
	let started = Instant::now();
	loop {
		match attempt().await {
			Err(
				e @ Error::CameraServiceUnavailable {
					code: NOT_READY_CODE,
					..
				},
			) if started.elapsed() < NOT_READY_WINDOW => {
				log::debug!("{e}; asking again");
			}
			result => return result,
		}
		sleep(NOT_READY_BACKOFF).await;
	}
}

pub(super) fn accepted(reply: Bc) -> Result<Bc> {
	match reply.meta.response_code {
		200 => Ok(reply),
		code => Err(Error::CameraServiceUnavailable {
			id: reply.meta.msg_id,
			code,
		}),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::cell::Cell;

	#[tokio::test(start_paused = true)]
	async fn only_a_waking_camera_is_asked_again() {
		const REFUSED: Error = Error::CameraServiceUnavailable {
			id: 1,
			code: NOT_READY_CODE,
		};
		const LACKS_IT: Error = Error::CameraServiceUnavailable { id: 1, code: 500 };
		// When the camera is ready and how long it takes to answer, both in milliseconds. Then the
		// number of requests and when the last one was answered.
		type Row = (&'static str, u64, Error, u64, usize, u64);
		let rows: [Row; 8] = [
			("mains connected", 0, REFUSED, 20, 1, 20),
			(
				"battery asleep again",
				60_000,
				Error::BcUdpTimeout,
				20,
				1,
				20,
			),
			(
				"battery waking, ready after 7 s",
				7_000,
				REFUSED,
				20,
				5,
				8_100,
			),
			(
				"battery waking, ready after 11 s",
				11_000,
				REFUSED,
				20,
				7,
				12_140,
			),
			(
				"battery waking, slow answers",
				60_000,
				REFUSED,
				1_900,
				4,
				13_600,
			),
			(
				"mains with a dropped link",
				60_000,
				Error::DroppedConnection,
				20,
				1,
				20,
			),
			(
				"power unknown, refuses it for ever",
				60_000,
				REFUSED,
				20,
				7,
				12_140,
			),
			("power unknown, lacks it", 60_000, LACKS_IT, 20, 1, 20),
		];
		for (name, ready_after, error, answer, asked, end) in rows {
			let start = Instant::now();
			let count = Cell::new(0);
			let result = retry_while_waking(async || {
				count.set(count.get() + 1);
				let ready = start.elapsed().as_millis() >= ready_after.into();
				sleep(Duration::from_millis(answer)).await;
				if ready { Ok(()) } else { Err(error.clone()) }
			})
			.await;
			assert_eq!(result.is_ok(), ready_after < 12_000, "{name}");
			assert_eq!(
				(count.get(), start.elapsed().as_millis()),
				(asked, end.into()),
				"{name}"
			);
		}
	}
}
