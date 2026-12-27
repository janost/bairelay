use super::{BcCamera, Error, Result, retry_while_waking};
use crate::bc::{model::*, xml::*};
use tokio::time::{Duration, timeout};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_xml};

/// Without a message from the camera. A 4K picture takes longer over a slow link.
const SNAPSHOT_SILENCE: Duration = Duration::from_secs(10);

impl BcCamera {
	/// Take a snapshot; returns a JPEG. Waits up to 12 s for a camera that has just woken up.
	pub async fn get_snapshot(&self) -> Result<Vec<u8>> {
		// Cameras with snapshots advertise `preview`. Without it the error would be a protocol error.
		self.has_ability_ro("preview").await?;
		retry_while_waking(|| self.snapshot()).await
	}

	#[expect(
		clippy::disallowed_methods,
		reason = "one reply and many chunks, each with its limit"
	)]
	async fn snapshot(&self) -> Result<Vec<u8>> {
		let _one_at_a_time = self.snapshot_lock.lock().await;
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection.subscribe(MSG_ID_SNAP, msg_num).await?;
		// Subscribe before the request: the chunks follow the reply at once, with a msg_num that the
		// camera picks. The reply still goes to `sub_get`, because an exact msg_num wins.
		let mut chunk_sub = connection.subscribe_to_id(MSG_ID_SNAP).await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_SNAP,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(self.channel_extension()),
				payload: Some(BcPayloads::BcXml(BcXml {
					snap: Some(Snap {
						version: "1.1".to_string(),
						channel_id: self.channel_id,
						logic_channel: Some(self.channel_id),
						time: 0,
						full_frame: Some(0),
						stream_type: Some("main".to_string()),
						..Default::default()
					}),
					..Default::default()
				})),
			}),
		};

		sub_get.send(get).await?;
		let msg = timeout(SNAPSHOT_SILENCE, sub_get.recv()).await??;
		if msg.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: msg.meta.msg_id,
				code: msg.meta.response_code,
			});
		}

		if let BcBody::ModernMsg(ModernMsg {
			payload:
				Some(BcPayloads::BcXml(BcXml {
					snap:
						Some(Snap {
							file_name: Some(filename),
							picture_size: Some(expected_size),
							..
						}),
					..
				})),
			..
		}) = &msg.body
		{
			log::trace!("Got snap XML {} with size {}", filename, expected_size);
			// No 4K JPEG comes near this limit.
			const MAX_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;
			let expected_size = *expected_size as usize;
			if expected_size > MAX_SNAPSHOT_BYTES {
				return Err(Error::UnintelligibleReply {
					reply: std::sync::Arc::new(msg),
					why: "The picture is larger than 16 MiB",
				});
			}
			drop(sub_get);

			let mut result: Vec<u8> = Vec::with_capacity(expected_size);
			log::trace!("Waiting for packets on {}", msg_num);
			let mut msg = timeout(SNAPSHOT_SILENCE, chunk_sub.recv()).await??;

			while msg.meta.response_code == 200 {
				// 200 while more is to come, 201 when finished.

				if let BcBody::ModernMsg(ModernMsg {
					extension: Some(Extension {
						binary_data: Some(1),
						..
					}),
					payload: Some(BcPayloads::Binary(data)),
				}) = &msg.body
				{
					result.extend_from_slice(data);
					// The loop only ends when the camera says so.
					if result.len() > expected_size {
						return Err(Error::UnintelligibleReply {
							reply: std::sync::Arc::new(msg),
							why: "The picture is larger than announced",
						});
					}
				} else {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(msg),
						why: "Expected binary data but got something else",
					});
				}
				log::trace!(
					"Got packet size is now {} of {}",
					result.len(),
					expected_size
				);
				msg = timeout(SNAPSHOT_SILENCE, chunk_sub.recv()).await??;
			}

			if msg.meta.response_code == 201 {
				if let BcBody::ModernMsg(ModernMsg {
					extension: Some(Extension {
						binary_data: Some(1),
						..
					}),
					payload,
				}) = msg.body
				{
					if let Some(BcPayloads::Binary(data)) = payload {
						// Can be empty.
						result.extend_from_slice(&data);
					}
					log::trace!(
						"Got all packets size is now {} of {}",
						result.len(),
						expected_size
					);
				} else {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(msg),
						why: "Expected binary data but got something else",
					});
				}
			} else {
				return Err(Error::CameraServiceUnavailable {
					id: msg.meta.msg_id,
					code: msg.meta.response_code,
				});
			}

			log::trace!("Snapshot received: {} of {}", result.len(), expected_size);

			// A truncated JPEG must fail, not reach a file or Home Assistant.
			if result.len() != expected_size {
				log::error!(
					"Snap truncated: got {} bytes, expected {}",
					result.len(),
					expected_size
				);
				return Err(Error::UnintelligibleReply {
					reply: std::sync::Arc::new(Bc {
						meta: BcMeta {
							msg_id: MSG_ID_SNAP,
							channel_id: self.channel_id,
							msg_num,
							stream_type: 0,
							response_code: 201,
							class: 0x6414,
						},
						body: BcBody::ModernMsg(ModernMsg {
							extension: None,
							payload: None,
						}),
					}),
					why: "Snap truncated: chunk total did not match advertised picture_size",
				});
			}

			Ok(result)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "Expected Snap xml but it was not received",
			})
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn binary_chunk(msg_num: u16, code: u16, data: Vec<u8>) -> Bc {
		Bc {
			meta: BcMeta {
				msg_id: MSG_ID_SNAP,
				channel_id: 0,
				msg_num,
				stream_type: 0,
				response_code: code,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					binary_data: Some(1),
					..Default::default()
				}),
				payload: Some(BcPayloads::Binary(data)),
			}),
		}
	}

	fn snap_reply(req: &Bc, picture_size: u32) -> Bc {
		reply_200_xml(
			req,
			BcXml {
				snap: Some(Snap {
					file_name: Some("snap.jpg".to_string()),
					picture_size: Some(picture_size),
					..Default::default()
				}),
				..Default::default()
			},
		)
	}

	/// `get_snapshot` on a camera that sends the announced size and the chunks at once
	async fn snapshot(picture_size: u32, chunks: Vec<Bc>) -> Result<Vec<u8>> {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with_many(move |req| {
				let mut replies = vec![snap_reply(req, picture_size)];
				replies.extend(chunks);
				replies
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		tokio::time::timeout(tokio::time::Duration::from_secs(5), cam.get_snapshot())
			.await
			.expect("did not hang")
	}

	#[tokio::test(start_paused = true)]
	async fn get_snapshot_chunks_back_to_back_with_reply() {
		let chunks = vec![
			binary_chunk(42, 200, vec![0xDE, 0xAD]),
			binary_chunk(42, 201, vec![0xBE, 0xEF]),
		];
		let bytes = snapshot(4, chunks).await.expect("ok");
		assert_eq!(bytes, [0xDE, 0xAD, 0xBE, 0xEF]);
	}

	#[tokio::test(start_paused = true)]
	async fn get_snapshot_rejects_a_bad_answer() {
		let no_binary = |code| {
			let mut chunk = binary_chunk(42, code, vec![]);
			chunk.body = BcBody::ModernMsg(ModernMsg::default());
			chunk
		};
		// The code of `CameraServiceUnavailable`, or `None` for `UnintelligibleReply`.
		for (name, picture_size, chunks, want) in [
			("too large", (16 << 20) + 1, vec![], None),
			(
				"larger than announced, without an end",
				4,
				vec![binary_chunk(42, 200, vec![0; 5])],
				None,
			),
			(
				"ends with an error",
				4,
				vec![binary_chunk(42, 500, vec![])],
				Some(500),
			),
			("chunk without data", 4, vec![no_binary(200)], None),
			("end without data", 4, vec![no_binary(201)], None),
			(
				"truncated",
				8,
				vec![
					binary_chunk(42, 200, vec![1, 2]),
					binary_chunk(42, 201, vec![3, 4]),
				],
				None,
			),
		] {
			let err = snapshot(picture_size, chunks).await.expect_err(name);
			let got = match &err {
				Error::CameraServiceUnavailable {
					id: MSG_ID_SNAP,
					code,
				} => Some(*code),
				Error::UnintelligibleReply { .. } => None,
				_ => panic!("{name}: {err:?}"),
			};
			assert_eq!(got, want, "{name}: {err:?}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_slow_picture_arrives_and_a_stalled_one_fails() {
		let chunks = [(200, 1), (200, 2), (201, 3)];
		for (sent, secs) in [(3, 24), (2, 26), (0, 10)] {
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_SNAP)
				.reply_with(|req| snap_reply(req, 3))
				.build()
				.await;
			let injector = mock.injector();
			let cam = BcCamera::from_mock_connection(mock).await;
			let start = tokio::time::Instant::now();
			let camera = async {
				for (code, byte) in &chunks[..sent] {
					tokio::time::sleep(Duration::from_secs(8)).await;
					injector.push(binary_chunk(42, *code, vec![*byte])).await;
				}
			};
			let (picture, ()) = tokio::join!(cam.get_snapshot(), camera);
			match picture {
				Ok(bytes) if sent == 3 => assert_eq!(bytes, [1, 2, 3]),
				Err(Error::Timeout(_)) if sent < 3 => {}
				other => panic!("{sent} chunks: {other:?}"),
			}
			assert_eq!(start.elapsed().as_secs(), secs, "{sent} chunks");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn overlapping_snapshots_each_return_their_own_bytes() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| snap_reply(req, 2))
			.expect_msg(MSG_ID_SNAP)
			.reply_with_many(|req| vec![snap_reply(req, 2), binary_chunk(43, 201, vec![3, 4])])
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;

		let chunk_of_the_first = async {
			tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
			injector.push(binary_chunk(42, 201, vec![1, 2])).await;
		};
		let (first, second, ()) =
			tokio::join!(cam.get_snapshot(), cam.get_snapshot(), chunk_of_the_first);
		assert_eq!(first.expect("first"), [1, 2]);
		assert_eq!(second.expect("second"), [3, 4]);
	}
}
