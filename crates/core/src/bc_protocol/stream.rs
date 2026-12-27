use super::{BcCamera, Error, Result, request::accepted};
use crate::{
	bc::{model::*, xml::*},
	bcmedia::model::*,
};
use futures::stream::StreamExt;
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, channel};
use tokio::task::{self, JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, inspect_xml, reply_200_empty, reply_err_code,
};

const STOP_TIMEOUT: Duration = Duration::from_secs(2);

/// The streams of a camera
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum StreamKind {
	/// The HD stream
	Main,
	/// The SD stream
	Sub,
	/// Between SD and HD; a camera that lacks it sends the SD stream
	Extern,
}

impl std::fmt::Display for StreamKind {
	fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
		match self {
			StreamKind::Main => write!(f, "mainStream"),
			StreamKind::Sub => write!(f, "subStream"),
			StreamKind::Extern => write!(f, "externStream"),
		}
	}
}

/// A running video stream. Dropping it stops the stream.
pub struct StreamData {
	handle: Option<JoinHandle<Result<()>>>,
	rx: Receiver<Result<BcMedia>>,
	abort_handle: CancellationToken,
	/// For `Drop`, which can run on a thread without a runtime.
	rt_handle: tokio::runtime::Handle,
}

impl StreamData {
	/// The next BcMedia packet. After the last one, the first call returns the error of the task
	/// and later ones [`Error::StreamFinished`].
	pub async fn get_data(&mut self) -> Result<Result<BcMedia>> {
		// None only comes when the task has finished, so awaiting the handle below cannot block.
		if let Some(data) = self.rx.recv().await {
			return Ok(data);
		}
		self.abort_handle.cancel();
		// take(): a JoinHandle must be awaited at most once.
		if let Some(handle) = self.handle.take() {
			handle.await??;
		}
		Err(Error::StreamFinished)
	}

	/// Stop the stream on the camera and end the background task.
	pub async fn shutdown(&mut self) -> Result<()> {
		self.abort_handle.cancel();
		if let Some(handle) = self.handle.take() {
			let _ = handle.await?;
		}
		Ok(())
	}
}

impl Drop for StreamData {
	fn drop(&mut self) {
		log::trace!("Drop StreamData");
		self.abort_handle.cancel();
		if let Some(handle) = self.handle.take() {
			self.rt_handle.spawn(async move {
				let _ = handle.await;
			});
		}
		log::trace!("Dropped StreamData");
	}
}

/// A running video stream, as a trait for scripted frames in tests.
#[async_trait::async_trait]
pub trait VideoStream: Send {
	/// See [`StreamData::get_data`].
	async fn get_data(&mut self) -> Result<Result<BcMedia>>;
	/// See [`StreamData::shutdown`].
	async fn shutdown(&mut self) -> Result<()>;
}

#[async_trait::async_trait]
impl VideoStream for StreamData {
	async fn get_data(&mut self) -> Result<Result<BcMedia>> {
		StreamData::get_data(self).await
	}
	async fn shutdown(&mut self) -> Result<()> {
		StreamData::shutdown(self).await
	}
}

impl BcCamera {
	/// Start a video stream. [`StreamData::get_data`] reports a start that the camera refuses.
	#[expect(
		clippy::disallowed_methods,
		reason = "the media follows the reply on its subscription, and a stop names the stream in its header"
	)]
	pub async fn start_video(&self, stream: StreamKind) -> Result<StreamData> {
		if let Err(e) = self.has_ability_rw("preview").await
			&& self.has_ability_ro("streamTable").await.is_err()
		{
			return Err(e);
		}

		let connection = self.get_connection();
		let channel_id = self.channel_id;
		let start_num = self.new_message_num();
		// The camera is only known to answer a stop that has a number of its own.
		let stop_num = self.new_message_num();

		let abort_handle = CancellationToken::new();
		let abort_handle_thread = abort_handle.clone();
		let (tx, rx) = channel(100);

		// E1 and Swann cameras: main 0, sub 1, no extern. A B800: always 0.
		let stream_type = match stream {
			StreamKind::Main => 0,
			StreamKind::Sub => 1,
			StreamKind::Extern => 0,
		};
		// Numbers of the official client on a B800. E1 and Swann cameras use 0 and 1.
		let handle = match stream {
			StreamKind::Main => 0,
			StreamKind::Sub => 256,
			StreamKind::Extern => 1024,
		};
		let message = move |msg_id, msg_num, stream_name| {
			Bc::new_from_xml(
				BcMeta {
					msg_id,
					channel_id,
					msg_num,
					stream_type,
					response_code: 0,
					class: 0x6414, // IDK why
				},
				BcXml {
					preview: Some(Preview {
						version: xml_ver(),
						channel_id,
						handle,
						stream_type: stream_name,
					}),
					..Default::default()
				},
			)
		};

		let streaming = async move {
			let stream_result = tokio::select! {
				_ = abort_handle_thread.cancelled() => Ok(()),
				v = async {
					let mut sub_video = connection.subscribe(MSG_ID_VIDEO, start_num).await?;
					let start = message(MSG_ID_VIDEO, start_num, Some(stream.to_string()));
					sub_video.send(start).await?;
					accepted(sub_video.recv().await?)?;

					let mut media_sub = sub_video.bcmedia_stream();
					while let Some(bc_media) = media_sub.next().await {
						// The consumer is gone.
						if tx.send(bc_media).await.is_err() {
							break;
						}
					}
					Ok(())
				} => v,
			};

			// In every case, also after a refused start: some battery cameras stream all the same, and
			// go on for minutes.
			let stop = async {
				let mut sub_stop = connection.subscribe(MSG_ID_VIDEO_STOP, stop_num).await?;
				sub_stop
					.send(message(MSG_ID_VIDEO_STOP, stop_num, None))
					.await?;
				accepted(sub_stop.recv().await?)
			};
			let stopped = tokio::time::timeout(STOP_TIMEOUT, stop).await;
			if let Err(e) = stopped.unwrap_or_else(|elapsed| Err(elapsed.into())) {
				log::warn!("The camera did not confirm the stop of its {stream}: {e}");
			}

			stream_result
		};
		let handle = task::spawn(streaming.in_current_span());

		Ok(StreamData {
			handle: Some(handle),
			rx,
			abort_handle,
			rt_handle: tokio::runtime::Handle::current(),
		})
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn start_video_missing_ability_returns_err() {
		let cam = MockConnection::new().camera(&[]).await;
		cam.test_abilities_reported().await;
		let result = cam.start_video(StreamKind::Main).await;
		match result {
			Ok(_) => panic!("should fail"),
			Err(e) => assert!(matches!(e, Error::MissingAbility { .. })),
		}
		cam.test_set_ability("streamTable", false).await;
		assert!(cam.start_video(StreamKind::Main).await.is_ok());
	}

	/// A stream that is not stopped keeps a battery camera awake until its session times out.
	#[tokio::test(start_paused = true)]
	async fn every_stream_is_stopped_with_its_own_codes() {
		// Values of a B800.
		for (kind, stream_type, handle, name) in [
			(StreamKind::Main, 0, 0, "mainStream"),
			(StreamKind::Sub, 1, 256, "subStream"),
			(StreamKind::Extern, 0, 1024, "externStream"),
		] {
			for (reply, dropped) in [
				(Some(200), false),
				(Some(200), true),
				(None, false),
				(None, true),
				(Some(500), false),
			] {
				let row = format!("{kind:?}, reply {reply:?}, dropped: {dropped}");
				let mut mock = MockConnection::new()
					.expect_msg(MSG_ID_VIDEO)
					.reply_with_many(move |req| {
						reply
							.map(|code| reply_err_code(req, code))
							.into_iter()
							.collect()
					})
					.expect_msg(MSG_ID_VIDEO_STOP)
					.reply_with(reply_200_empty)
					.build()
					.await;
				let script = mock.script();
				let cam = BcCamera::from_mock_connection(mock).await;
				let mut stream = cam.start_video(kind).await.expect("ok");
				let waited = tokio::time::timeout(Duration::from_secs(60), stream.get_data()).await;
				match reply {
					Some(500) => assert!(
						matches!(
							waited,
							Ok(Err(Error::CameraServiceUnavailable { id: 3, code: 500 }))
						),
						"{row}: {waited:?}"
					),
					_ => assert!(waited.is_err(), "{row}: {waited:?}"),
				}
				if dropped {
					drop(stream);
				} else {
					stream.shutdown().await.expect("shutdown");
				}
				let sent = script.finished().await;
				for (request, name) in sent.iter().zip([Some(name), None]) {
					let p = inspect_xml(request).preview.as_ref().expect("preview");
					let got = (request.meta.stream_type, p.handle, p.stream_type.as_deref());
					assert_eq!(got, (stream_type, handle, name), "{row}");
				}
				assert_ne!(sent[0].meta.msg_num, sent[1].meta.msg_num, "{row}");
			}
		}
	}

	#[tokio::test]
	async fn a_frame_from_the_camera_reaches_the_reader() {
		let frame = || {
			let data = vec![0xFF, 0xF1, 0x60, 0x40, 0x01, 0x3F, 0xFC, 0x21];
			BcMedia::Aac(BcMediaAac { data })
		};
		let cam = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with_many(move |req| {
				let binary = Extension {
					binary_data: Some(1),
					..Default::default()
				};
				let bytes = BcPayloads::Binary(frame().serialize(vec![]).unwrap());
				let mut media = reply_200_empty(req);
				media.body = BcBody::ModernMsg(ModernMsg {
					extension: Some(binary),
					payload: Some(bytes),
				});
				vec![reply_200_empty(req), media]
			})
			.camera(&[])
			.await;
		let mut stream = cam.start_video(StreamKind::Main).await.expect("ok");
		let got = tokio::time::timeout(tokio::time::Duration::from_secs(5), stream.get_data());
		assert_eq!(got.await.expect("in time").unwrap().unwrap(), frame());
	}

	#[tokio::test]
	async fn stream_data_get_after_shutdown_returns_finished() {
		let cam = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.camera(&["preview"])
			.await;
		let mut sd = cam.start_video(StreamKind::Main).await.expect("ok");
		tokio::time::timeout(tokio::time::Duration::from_millis(500), sd.shutdown())
			.await
			.expect("did not hang")
			.expect("ok");
		let res = tokio::time::timeout(tokio::time::Duration::from_millis(200), sd.get_data())
			.await
			.expect("did not hang");
		assert!(matches!(res, Err(Error::StreamFinished)));
	}

	#[tokio::test]
	async fn get_data_drains_then_reports_task_end_once() {
		let (tx, rx) = channel(4);
		let handle = task::spawn(async move {
			for _ in 0..2 {
				tx.send(Ok(BcMedia::Aac(BcMediaAac { data: vec![0; 8] })))
					.await
					.unwrap();
			}
			Err(Error::Other("stream task failed"))
		});
		while !handle.is_finished() {
			task::yield_now().await;
		}
		let mut data = StreamData {
			handle: Some(handle),
			rx,
			abort_handle: CancellationToken::new(),
			rt_handle: tokio::runtime::Handle::current(),
		};
		for _ in 0..2 {
			assert!(matches!(data.get_data().await, Ok(Ok(BcMedia::Aac(_)))));
		}
		assert!(matches!(data.get_data().await, Err(Error::Other(_))));
		assert!(matches!(data.get_data().await, Err(Error::StreamFinished)));
		data.shutdown().await.unwrap();
	}
}
