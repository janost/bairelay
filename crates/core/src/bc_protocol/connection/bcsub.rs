use super::BcConnection;
use crate::bcmedia::codex::BcMediaCodex;
use crate::{Error, Result, bc::model::*, bcmedia::model::*};
use futures::stream::{Stream, TryStreamExt};
use std::io::{Error as IoError, Result as IoResult};
use tokio::sync::mpsc::Receiver;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::codec::FramedRead;
use tokio_util::compat::FuturesAsyncReadCompatExt;

pub struct BcSubscription<'a> {
	rx: ReceiverStream<Result<Bc>>,
	msg_num: Option<u32>,
	conn: &'a BcConnection,
}

impl<'a> BcSubscription<'a> {
	pub fn new(
		rx: Receiver<Result<Bc>>,
		msg_num: Option<u32>,
		conn: &'a BcConnection,
	) -> BcSubscription<'a> {
		BcSubscription {
			rx: ReceiverStream::new(rx),
			msg_num,
			conn,
		}
	}

	pub async fn send(&self, bc: Bc) -> Result<()> {
		if let Some(msg_num) = self.msg_num {
			if bc.meta.msg_num as u32 != msg_num {
				return Err(Error::Other("BcSub::send msg_num mismatch"));
			}
		} else {
			log::debug!("Sending message before msg_num has been aquired");
		}
		self.conn.send(bc).await?;
		Ok(())
	}

	pub async fn recv(&mut self) -> Result<Bc> {
		let bc = self.rx.next().await.ok_or(Error::DroppedSubscriber)?;
		if let Ok(bc) = &bc {
			if let Some(msg_num) = self.msg_num {
				if bc.meta.msg_num as u32 != msg_num {
					log::warn!(
						"BcSub::recv msg_num mismatch (got {}, want {}); dropping",
						bc.meta.msg_num,
						msg_num,
					);
					return Err(Error::Other("BcSub::recv msg_num mismatch"));
				}
			} else {
				self.msg_num = Some(bc.meta.msg_num as u32);
			}
		}
		bc
	}

	pub fn payload_stream(&'_ mut self) -> impl Stream<Item = IoResult<Vec<u8>>> + '_ {
		(&mut self.rx).filter_map(|x| match x {
			Ok(Bc {
				meta: BcMeta { .. },
				body:
					BcBody::ModernMsg(ModernMsg {
						payload: Some(BcPayloads::Binary(data)),
						..
					}),
			}) => Some(Ok(data)),
			Ok(_) => None,
			Err(e) => Some(Err(IoError::other(e))),
		})
	}

	pub fn bcmedia_stream(&'_ mut self, strict: bool) -> impl Stream<Item = Result<BcMedia>> + '_ {
		let async_read = self
			.payload_stream()
			.map(|frame| frame)
			.into_async_read()
			.compat();
		FramedRead::new(async_read, BcMediaCodex::new(strict)).map(|frame| frame)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::BcCamera;
	use crate::bc_protocol::connection::mock::MockConnection;

	#[tokio::test]
	async fn bcsub_send_without_msg_num_logs_and_forwards() {
		let mock = MockConnection::new()
			.expect_msg(123)
			.reply_with(|req| Bc {
				meta: BcMeta {
					msg_id: 123,
					channel_id: 0,
					msg_num: req.meta.msg_num,
					stream_type: 0,
					response_code: 200,
					class: 0x6414,
				},
				body: BcBody::ModernMsg(ModernMsg::default()),
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let mut sub = conn.subscribe_to_id(123).await.expect("ok");

		let req = Bc {
			meta: BcMeta {
				msg_id: 123,
				channel_id: 0,
				msg_num: 77,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};
		sub.send(req).await.expect("ok");
		let reply = sub.recv().await.expect("ok");
		assert_eq!(reply.meta.msg_num, 77);
	}

	#[tokio::test]
	async fn bcsub_payload_stream_forwards_binary_bodies() {
		let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bc>>(4);
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let mut sub = BcSubscription::new(rx, None, &conn);

		let bc = Bc {
			meta: BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num: 0,
				stream_type: 0,
				response_code: 200,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: Some(BcPayloads::Binary(vec![1, 2, 3])),
			}),
		};
		tx.send(Ok(bc)).await.unwrap();
		drop(tx);

		let mut stream = sub.payload_stream();
		let first = futures::StreamExt::next(&mut stream)
			.await
			.expect("got one")
			.expect("ok");
		assert_eq!(first, vec![1, 2, 3]);
	}

	#[tokio::test]
	async fn bcsub_payload_stream_filters_non_binary_and_propagates_err() {
		let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bc>>(4);
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let mut sub = BcSubscription::new(rx, None, &conn);

		tx.send(Ok(Bc {
			meta: BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num: 0,
				stream_type: 0,
				response_code: 200,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: None,
			}),
		}))
		.await
		.unwrap();
		tx.send(Err(Error::DroppedSubscriber)).await.unwrap();
		drop(tx);

		let mut stream = sub.payload_stream();
		let first = futures::StreamExt::next(&mut stream)
			.await
			.expect("got one");
		assert!(first.is_err());
	}
}
