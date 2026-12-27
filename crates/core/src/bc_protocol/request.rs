//! One request and its reply, for every command outside the login and the video streams.

use super::{BcCamera, Error, Result, connection::BcSubscription};
use crate::bc::{model::*, xml::*};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Cameras that answer a SET at all do so within tens of ms; the rest is for slow replies on a
/// busy session.
const SET_TIMEOUT: Duration = Duration::from_millis(500);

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

fn accepted(reply: Bc) -> Result<Bc> {
	match reply.meta.response_code {
		200 => Ok(reply),
		code => Err(Error::CameraServiceUnavailable {
			id: reply.meta.msg_id,
			code,
		}),
	}
}
