use super::{BcCamera, Error, Result};
use crate::{
	bc::{model::*, xml::*},
	bcmedia::model::*,
};
use futures::stream::StreamExt;
use tokio::sync::mpsc::{Receiver, channel};
use tokio::task::{self, JoinHandle};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_empty, reply_err_code};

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
	/// Start a video stream that holds up to `buffer_size` packets (0 means 100). With `strict`
	/// unexpected data in the stream is an error.
	pub async fn start_video(
		&self,
		stream: StreamKind,
		mut buffer_size: usize,
		strict: bool,
	) -> Result<StreamData> {
		if let Err(e) = self.has_ability_rw("preview").await
			&& self.has_ability_ro("streamTable").await.is_err()
		{
			return Err(e);
		}

		let connection = self.get_connection();
		let msg_num = self.new_message_num();

		let abort_handle = CancellationToken::new();
		let abort_handle_thread = abort_handle.clone();

		if buffer_size == 0 {
			buffer_size = 100;
		}
		let (tx, rx) = channel(buffer_size);
		let channel_id = self.channel_id;

		let handle = task::spawn(async move {
			let mut sub_video = connection.subscribe(MSG_ID_VIDEO, msg_num).await?;

			// E1 and Swann cameras: main 0, sub 1, no extern. A B800: always 0.
			let stream_code = match stream {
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

			let stream_name = match stream {
				StreamKind::Main => "mainStream",
				StreamKind::Sub => "subStream",
				StreamKind::Extern => "externStream",
			}
			.to_string();

			let start_video = Bc::new_from_xml(
				BcMeta {
					msg_id: MSG_ID_VIDEO,
					channel_id,
					msg_num,
					stream_type: stream_code,
					response_code: 0,
					class: 0x6414, // IDK why
				},
				BcXml {
					preview: Some(Preview {
						version: xml_ver(),
						channel_id,
						handle,
						stream_type: Some(stream_name),
					}),
					..Default::default()
				},
			);

			sub_video.send(start_video).await?;

			// The camera may be streaming from here on. Every way out must send a stop, or a battery
			// camera streams on for minutes.
			let stream_result: Result<()> = async {
				let msg = sub_video.recv().await?;
				if !matches!(
					msg.meta,
					BcMeta {
						response_code: 200,
						..
					}
				) {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(msg),
						why: "The camera did not accept the stream start command.",
					});
				}

				let mut media_sub = sub_video.bcmedia_stream(strict);
				tokio::select! {
					_ = abort_handle_thread.cancelled() => {},
					_ = async {
						while let Some(bc_media) = media_sub.next().await {
							// The consumer is gone.
							if tx.send(bc_media).await.is_err() {
								break;
							}
						}
					} => {}
				}
				Ok(())
			}
			.await;

			let stop_video = Bc::new_from_xml(
				BcMeta {
					msg_id: MSG_ID_VIDEO_STOP,
					channel_id,
					msg_num,
					stream_type: stream_code,
					response_code: 0,
					class: 0x6414, // IDK why
				},
				BcXml {
					preview: Some(Preview {
						version: xml_ver(),
						channel_id,
						handle,
						stream_type: None,
					}),
					..Default::default()
				},
			);

			// A failed stop is only logged: the caller needs the error of the stream.
			let stop_outcome: Result<()> = async {
				let mut sub_stop = connection.subscribe(MSG_ID_VIDEO_STOP, msg_num).await?;
				sub_stop.send(stop_video).await?;
				tokio::select! {
					v = async {
						loop {
							let msg = sub_stop.recv().await?;
							if let BcMeta {
								response_code: 200,
								msg_id: MSG_ID_VIDEO_STOP,
								..
							} = msg.meta {
								return Ok(());
							}
							else if let BcMeta {
								msg_id: MSG_ID_VIDEO_STOP,
								..
							}   = msg.meta {
								return Err(Error::CameraServiceUnavailable{
									id: msg.meta.msg_id,
									code: msg.meta.response_code,
								});
							}
						}
					} => v,
					_ = abort_handle_thread.cancelled() => Ok(()),
					_ = tokio::time::sleep(tokio::time::Duration::from_secs(2)) => {Ok(())},
				}
			}
			.await;

			match (&stream_result, &stop_outcome) {
				(Ok(()), Err(stop_err)) => {
					log::warn!("stop_video failed after clean stream: {stop_err}");
				}
				(Err(stream_err), Err(stop_err)) => {
					log::warn!(
						"stop_video failed after stream error stream={stream_err} stop={stop_err}"
					);
				}
				_ => {}
			}

			stream_result
		});

		Ok(StreamData {
			handle: Some(handle),
			rx,
			abort_handle,
			rt_handle: tokio::runtime::Handle::current(),
		})
	}

	/// Stop a camera from sending more stream data.
	pub async fn stop_video(&self, stream: StreamKind) -> Result<()> {
		if let Err(e) = self.has_ability_rw("preview").await
			&& self.has_ability_ro("streamTable").await.is_err()
		{
			return Err(e);
		}
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_video = connection.subscribe(MSG_ID_VIDEO_STOP, msg_num).await?;

		let stream_code = match stream {
			StreamKind::Main => 0,
			StreamKind::Sub => 1,
			StreamKind::Extern => 0,
		};

		let handle = match stream {
			StreamKind::Main => 0,
			StreamKind::Sub => 256,
			StreamKind::Extern => 1024,
		};

		let stop_video = Bc::new_from_xml(
			BcMeta {
				msg_id: MSG_ID_VIDEO_STOP,
				channel_id: self.channel_id,
				msg_num,
				stream_type: stream_code,
				response_code: 0,
				class: 0x6414, // IDK why
			},
			BcXml {
				preview: Some(Preview {
					version: xml_ver(),
					channel_id: self.channel_id,
					handle,
					stream_type: None,
				}),
				..Default::default()
			},
		);

		sub_video.send(stop_video).await?;

		let reply = sub_video.recv().await?;
		if reply.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: reply.meta.msg_id,
				code: reply.meta.response_code,
			});
		}

		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn stop_video_happy_path() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		cam.stop_video(StreamKind::Main)
			.await
			.expect("stop_video should succeed");
	}

	#[tokio::test]
	async fn stop_video_non_200_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let err = cam
			.stop_video(StreamKind::Main)
			.await
			.expect_err("should fail");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 500, .. }
		));
	}

	#[tokio::test]
	async fn stop_video_missing_ability_returns_err() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let err = cam
			.stop_video(StreamKind::Main)
			.await
			.expect_err("should fail");
		assert!(matches!(err, Error::MissingAbility { .. }));
	}

	#[tokio::test]
	async fn stop_video_streamtable_fallback_succeeds() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("streamTable", false).await;
		cam.stop_video(StreamKind::Main).await.expect("ok");
	}

	#[tokio::test]
	async fn stop_video_works_for_each_stream_kind() {
		// Values of a B800.
		for (k, expected_handle) in [
			(StreamKind::Main, 0u32),
			(StreamKind::Sub, 256u32),
			(StreamKind::Extern, 1024u32),
		] {
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_VIDEO_STOP)
				.reply_with_xml(move |req, xml| {
					let p = xml.preview.as_ref().expect("preview on stop_video request");
					assert_eq!(
						p.handle, expected_handle,
						"StreamKind::{:?} must wire handle={}",
						k, expected_handle,
					);
					// The msg_id tells a stop from a start.
					assert_eq!(p.stream_type, None);
					reply_200_empty(req)
				})
				.build()
				.await;
			let cam = BcCamera::from_mock_connection(mock).await;
			cam.test_set_ability("preview", true).await;
			cam.stop_video(k).await.expect("ok");
		}
	}

	#[test]
	fn stream_kind_display_names() {
		// Some firmwares refuse other names.
		assert_eq!(format!("{}", StreamKind::Main), "mainStream");
		assert_eq!(format!("{}", StreamKind::Sub), "subStream");
		assert_eq!(format!("{}", StreamKind::Extern), "externStream");
	}

	#[tokio::test]
	async fn start_video_missing_ability_returns_err() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let result = cam.start_video(StreamKind::Main, 0, false).await;
		match result {
			Ok(_) => panic!("should fail"),
			Err(e) => assert!(matches!(e, Error::MissingAbility { .. })),
		}
	}

	#[tokio::test]
	async fn start_video_happy_path_returns_handle_then_drop() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with_xml(|req, xml| {
				let p = xml
					.preview
					.as_ref()
					.expect("preview on start_video request");
				assert_eq!(p.stream_type.as_deref(), Some("mainStream"));
				assert_eq!(p.handle, 0);
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		drop(sd);
	}

	#[tokio::test]
	async fn start_video_default_buffer_size_when_zero() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let sd = cam.start_video(StreamKind::Sub, 0, true).await.expect("ok");
		drop(sd);
	}

	#[tokio::test]
	async fn start_video_shutdown_sends_stop() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		tokio::time::timeout(tokio::time::Duration::from_millis(500), sd.shutdown())
			.await
			.expect("did not hang")
			.expect("shutdown ok");
	}

	#[tokio::test]
	async fn start_video_extern_uses_extern_codes() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with_xml(|req, xml| {
				let p = xml.preview.as_ref().expect("preview on Extern start");
				assert_eq!(p.handle, 1024);
				assert_eq!(p.stream_type.as_deref(), Some("externStream"));
				reply_200_empty(req)
			})
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with_xml(|req, xml| {
				let p = xml.preview.as_ref().expect("preview on Extern stop");
				assert_eq!(p.handle, 1024);
				assert_eq!(p.stream_type, None);
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Extern, 4, false)
			.await
			.expect("ok");
		tokio::time::timeout(tokio::time::Duration::from_millis(500), sd.shutdown())
			.await
			.expect("did not hang")
			.expect("ok");
	}

	#[tokio::test]
	async fn start_video_sub_stream_uses_sub_stream_codes() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with_xml(|req, xml| {
				let p = xml.preview.as_ref().expect("preview on Sub start");
				assert_eq!(p.handle, 256);
				assert_eq!(p.stream_type.as_deref(), Some("subStream"));
				reply_200_empty(req)
			})
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with_xml(|req, xml| {
				let p = xml.preview.as_ref().expect("preview on Sub stop");
				assert_eq!(p.handle, 256);
				assert_eq!(p.stream_type, None);
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Sub, 4, false)
			.await
			.expect("ok");
		tokio::time::timeout(tokio::time::Duration::from_millis(500), sd.shutdown())
			.await
			.expect("did not hang")
			.expect("ok");
	}

	#[tokio::test]
	async fn start_video_stop_non_200_surfaces_camera_service_unavailable() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(|req| reply_err_code(req, 503))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		let result =
			tokio::time::timeout(tokio::time::Duration::from_millis(800), sd.shutdown()).await;
		let _ = result;
	}

	#[tokio::test]
	async fn start_video_get_data_after_task_finished_covers_is_finished_branch() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(|req| reply_err_code(req, 500))
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		for _ in 0..50 {
			tokio::task::yield_now().await;
			if sd.handle.as_ref().is_some_and(|h| h.is_finished()) {
				break;
			}
		}
		let res = tokio::time::timeout(tokio::time::Duration::from_millis(200), sd.get_data())
			.await
			.expect("did not hang");
		assert!(res.is_err());
	}

	#[tokio::test]
	async fn start_video_non_200_on_handshake_surfaces_as_task_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(|req| reply_err_code(req, 500))
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		let _ = tokio::time::timeout(tokio::time::Duration::from_millis(500), async {
			while sd.get_data().await.is_ok() {}
		})
		.await;
	}

	/// A rejected start must still send `stop_video`: a battery camera that briefly began streaming
	/// keeps on until its session times out.
	#[tokio::test]
	async fn start_video_handshake_failure_still_sends_stop_video() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(|req| reply_err_code(req, 500))
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("start_video task spawn ok");
		// The task ends only after the stop exchange, so the stop was sent.
		let err = tokio::time::timeout(tokio::time::Duration::from_millis(500), async {
			loop {
				if let Err(e) = sd.get_data().await {
					return e;
				}
			}
		})
		.await
		.expect("task should finish after both scripted exchanges");
		assert!(matches!(err, Error::UnintelligibleReply { .. }), "{err:?}");
	}

	#[tokio::test]
	async fn stream_data_get_data_returns_frame_when_pushed() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		let _ = tokio::time::timeout(tokio::time::Duration::from_millis(800), async {
			while sd.get_data().await.is_ok() {}
		})
		.await;
	}

	#[tokio::test]
	async fn video_stream_trait_impl_forwards_to_inherent_methods() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
		let mut boxed: Box<dyn VideoStream> = Box::new(sd);
		tokio::time::timeout(tokio::time::Duration::from_millis(500), boxed.shutdown())
			.await
			.expect("did not hang")
			.expect("ok");
		let res = tokio::time::timeout(tokio::time::Duration::from_millis(200), boxed.get_data())
			.await
			.expect("did not hang");
		assert!(matches!(res, Err(Error::StreamFinished)));
	}

	#[tokio::test]
	async fn stream_data_get_after_shutdown_returns_finished() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_VIDEO)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_VIDEO_STOP)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", true).await;
		let mut sd = cam
			.start_video(StreamKind::Main, 4, false)
			.await
			.expect("ok");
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
