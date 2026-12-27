use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_err_code};

impl BcCamera {
	/// Take a snapshot; returns a JPEG
	pub async fn get_snapshot(&self) -> Result<Vec<u8>> {
		// Cameras with snapshots advertise `preview`. Without it the error would be a protocol error.
		self.has_ability_ro("preview").await?;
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
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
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
		let msg = sub_get.recv().await?;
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
		}) = msg.body
		{
			log::trace!("Got snap XML {} with size {}", filename, expected_size);
			// The loop below only ends when the camera says so. No 4K JPEG comes near this limit.
			const MAX_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;
			if (expected_size as usize) > MAX_SNAPSHOT_BYTES {
				return Err(Error::CameraServiceUnavailable {
					id: MSG_ID_SNAP,
					code: 200,
				});
			}
			drop(sub_get);
			let expected_size = expected_size as usize;

			let mut result: Vec<u8> = Vec::with_capacity(expected_size);
			log::trace!("Waiting for packets on {}", msg_num);
			let mut msg = chunk_sub.recv().await?;

			while msg.meta.response_code == 200 {
				// 200 while more is to come, 201 when finished.

				if let BcBody::ModernMsg(ModernMsg {
					extension: Some(Extension {
						binary_data: Some(1),
						..
					}),
					payload: Some(BcPayloads::Binary(data)),
				}) = msg.body
				{
					result.extend_from_slice(&data);
					if result.len() > MAX_SNAPSHOT_BYTES {
						return Err(Error::CameraServiceUnavailable {
							id: MSG_ID_SNAP,
							code: 200,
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
				msg = chunk_sub.recv().await?;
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

	#[tokio::test]
	async fn get_snapshot_missing_ability_returns_err() {
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let err = cam.get_snapshot().await.expect_err("should fail");
		assert!(matches!(err, Error::MissingAbility { .. }));
	}

	#[tokio::test]
	async fn get_snapshot_non_200_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;
		let err = cam.get_snapshot().await.expect_err("should fail");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 500, .. }
		));
	}

	#[tokio::test]
	async fn get_snapshot_missing_snap_xml_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(req, BcXml::default())
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;
		let err = cam.get_snapshot().await.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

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

	#[tokio::test]
	async fn get_snapshot_happy_path_multi_chunk() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(
					req,
					BcXml {
						snap: Some(Snap {
							version: "1.1".to_string(),
							channel_id: 0,
							logic_channel: Some(0),
							time: 0,
							full_frame: Some(0),
							stream_type: Some("main".to_string()),
							file_name: Some("snap.jpg".to_string()),
							picture_size: Some(6),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;

		// The chunks must follow the scripted reply.
		let injector_task = tokio::spawn(async move {
			tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
			injector
				.push(binary_chunk(42, 200, vec![0xDE, 0xAD, 0xBE]))
				.await;
			injector
				.push(binary_chunk(42, 201, vec![0xEF, 0xCA, 0xFE]))
				.await;
		});

		let bytes =
			tokio::time::timeout(tokio::time::Duration::from_millis(500), cam.get_snapshot())
				.await
				.expect("did not hang")
				.expect("ok");
		assert_eq!(bytes, vec![0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE]);
		injector_task.await.ok();
	}

	#[tokio::test]
	async fn get_snapshot_chunks_back_to_back_with_reply() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with_many(|req| {
				vec![
					crate::bc_protocol::connection::mock::reply_200_xml(
						req,
						BcXml {
							snap: Some(Snap {
								version: "1.1".to_string(),
								channel_id: 0,
								file_name: Some("snap.jpg".to_string()),
								picture_size: Some(4),
								..Default::default()
							}),
							..Default::default()
						},
					),
					binary_chunk(42, 200, vec![0xDE, 0xAD]),
					binary_chunk(42, 201, vec![0xBE, 0xEF]),
				]
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;
		let bytes =
			tokio::time::timeout(tokio::time::Duration::from_millis(500), cam.get_snapshot())
				.await
				.expect("did not hang")
				.expect("ok");
		assert_eq!(bytes, vec![0xDE, 0xAD, 0xBE, 0xEF]);
	}

	#[tokio::test(start_paused = true)]
	async fn overlapping_snapshots_each_return_their_own_bytes() {
		fn reply(req: &Bc) -> Bc {
			crate::bc_protocol::connection::mock::reply_200_xml(
				req,
				BcXml {
					snap: Some(Snap {
						file_name: Some("snap.jpg".to_string()),
						picture_size: Some(2),
						..Default::default()
					}),
					..Default::default()
				},
			)
		}
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(reply)
			.expect_msg(MSG_ID_SNAP)
			.reply_with_many(|req| vec![reply(req), binary_chunk(43, 201, vec![3, 4])])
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

	#[tokio::test]
	async fn get_snapshot_terminator_not_201_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(
					req,
					BcXml {
						snap: Some(Snap {
							version: "1.1".to_string(),
							channel_id: 0,
							logic_channel: Some(0),
							time: 0,
							full_frame: Some(0),
							stream_type: Some("main".to_string()),
							file_name: Some("snap.jpg".to_string()),
							picture_size: Some(4),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;

		tokio::spawn(async move {
			tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
			injector.push(binary_chunk(42, 500, vec![])).await;
		});
		let err = tokio::time::timeout(tokio::time::Duration::from_millis(500), cam.get_snapshot())
			.await
			.expect("did not hang")
			.expect_err("should fail");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 500, .. }
		));
	}

	#[tokio::test]
	async fn get_snapshot_oversized_picture_size_is_rejected_upfront() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(
					req,
					BcXml {
						snap: Some(Snap {
							version: "1.1".to_string(),
							channel_id: 0,
							logic_channel: Some(0),
							time: 0,
							full_frame: Some(0),
							stream_type: Some("main".to_string()),
							file_name: Some("huge.jpg".to_string()),
							picture_size: Some(32 * 1024 * 1024),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;
		let err = cam.get_snapshot().await.expect_err("should fail");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable {
				id: MSG_ID_SNAP,
				code: 200,
			}
		));
	}

	#[tokio::test]
	async fn get_snapshot_terminator_missing_binary_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(
					req,
					BcXml {
						snap: Some(Snap {
							version: "1.1".to_string(),
							channel_id: 0,
							logic_channel: Some(0),
							time: 0,
							full_frame: Some(0),
							stream_type: Some("main".to_string()),
							file_name: Some("snap.jpg".to_string()),
							picture_size: Some(4),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;

		tokio::spawn(async move {
			tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
			injector
				.push(Bc {
					meta: BcMeta {
						msg_id: MSG_ID_SNAP,
						channel_id: 0,
						msg_num: 42,
						stream_type: 0,
						response_code: 201,
						class: 0x6414,
					},
					body: BcBody::ModernMsg(ModernMsg {
						extension: None,
						payload: None,
					}),
				})
				.await;
		});
		let err = tokio::time::timeout(tokio::time::Duration::from_millis(500), cam.get_snapshot())
			.await
			.expect("did not hang")
			.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn get_snapshot_truncated_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(
					req,
					BcXml {
						snap: Some(Snap {
							version: "1.1".to_string(),
							channel_id: 0,
							logic_channel: Some(0),
							time: 0,
							full_frame: Some(0),
							stream_type: Some("main".to_string()),
							file_name: Some("snap.jpg".to_string()),
							picture_size: Some(8),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;

		tokio::spawn(async move {
			tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
			injector.push(binary_chunk(42, 200, vec![0xAA, 0xBB])).await;
			injector.push(binary_chunk(42, 201, vec![0xCC, 0xDD])).await;
		});
		let err = tokio::time::timeout(tokio::time::Duration::from_millis(500), cam.get_snapshot())
			.await
			.expect("did not hang")
			.expect_err("must surface truncation");
		assert!(
			matches!(err, Error::UnintelligibleReply { .. }),
			"truncated snapshot should be UnintelligibleReply, got {err:?}"
		);
	}

	#[tokio::test]
	async fn get_snapshot_chunk_missing_binary_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_SNAP)
			.reply_with(|req| {
				crate::bc_protocol::connection::mock::reply_200_xml(
					req,
					BcXml {
						snap: Some(Snap {
							version: "1.1".to_string(),
							channel_id: 0,
							logic_channel: Some(0),
							time: 0,
							full_frame: Some(0),
							stream_type: Some("main".to_string()),
							file_name: Some("snap.jpg".to_string()),
							picture_size: Some(4),
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let injector = mock.injector();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("preview", false).await;

		tokio::spawn(async move {
			tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
			injector
				.push(Bc {
					meta: BcMeta {
						msg_id: MSG_ID_SNAP,
						channel_id: 0,
						msg_num: 42,
						stream_type: 0,
						response_code: 200,
						class: 0x6414,
					},
					body: BcBody::ModernMsg(ModernMsg {
						extension: None,
						payload: None,
					}),
				})
				.await;
		});
		let err = tokio::time::timeout(tokio::time::Duration::from_millis(500), cam.get_snapshot())
			.await
			.expect("did not hang")
			.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}
}
