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

	pub fn bcmedia_stream(&'_ mut self) -> impl Stream<Item = Result<BcMedia>> + '_ {
		let async_read = self
			.payload_stream()
			.map(|frame| frame)
			.into_async_read()
			.compat();
		FramedRead::new(async_read, BcMediaCodex).map(|frame| frame)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::BcCamera;
	use crate::bc_protocol::connection::mock::MockConnection;

	#[tokio::test]
	async fn payload_stream_forwards_binary_bodies_and_errors() {
		let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bc>>(4);
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let mut sub = BcSubscription::new(rx, None, &conn);

		let message = |payload| {
			let meta = BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num: 0,
				stream_type: 0,
				response_code: 200,
				class: 0x6414,
			};
			Bc::new(meta, None, payload)
		};
		let header_only = message(None);
		let binary = message(Some(BcPayloads::Binary(vec![1, 2, 3])));
		for bc in [Ok(header_only), Ok(binary), Err(Error::DroppedSubscriber)] {
			tx.send(bc).await.unwrap();
		}
		drop(tx);

		let got: Vec<_> = futures::StreamExt::collect(sub.payload_stream()).await;
		let [Ok(data), Err(e)] = &got[..] else {
			panic!("{got:?}");
		};
		assert_eq!(data, &[1, 2, 3]);
		let inner = e.get_ref().and_then(|e| e.downcast_ref::<Error>());
		assert!(matches!(inner, Some(Error::DroppedSubscriber)), "{e:?}");
	}
}
