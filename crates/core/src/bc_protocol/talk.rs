use super::{BcCamera, Error, Result};
use crate::{bc::model::*, bc::xml::*, bcmedia::model::*};

impl BcCamera {
	/// Tell the camera that the talk is over. Checks no ability: battery doorbells talk without
	/// advertising `two_way_audio`.
	pub async fn talk_stop(&self) -> Result<()> {
		let connection = self.get_connection();

		let msg_num = self.new_message_num();
		let mut sub = connection.subscribe(MSG_ID_TALKRESET, msg_num).await?;

		let msg = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_TALKRESET,
				channel_id: self.channel_id,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: None,
			}),
		};

		sub.send(msg).await?;
		let msg = sub.recv().await?;

		if let BcMeta {
			response_code: 200, ..
		} = msg.meta
		{
		} else {
			return Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "The camera did not accept the talk stop command.",
			});
		}

		Ok(())
	}

	/// Request the [`TalkAbility`] xml
	pub async fn talk_ability(&self) -> Result<TalkAbility> {
		self.has_ability_ro("two_way_audio").await?;
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection.subscribe(MSG_ID_TALKABILITY, msg_num).await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_TALKABILITY,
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
				payload: None,
			}),
		};

		sub_get.send(get).await?;
		let msg = sub_get.recv().await?;

		if let BcBody::ModernMsg(ModernMsg {
			payload:
				Some(BcPayloads::BcXml(BcXml {
					talk_ability: Some(talk_ability),
					..
				})),
			..
		}) = msg.body
		{
			Ok(talk_ability)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "Expected TalkAbility xml but it was not received",
			})
		}
	}

	/// Play DVI-4 ADPCM as `talk_config` describes it, paced at real time. Checks no ability, like
	/// [`talk_stop`](Self::talk_stop).
	pub async fn talk(&self, adpcm: &[u8], talk_config: TalkConfig) -> Result<()> {
		let connection = self.get_connection();

		let msg_num = self.new_message_num();
		let mut sub = connection.subscribe(MSG_ID_TALKCONFIG, msg_num).await?;

		if &talk_config.audio_config.audio_type != "adpcm" {
			return Err(Error::UnknownTalkEncoding);
		}

		let block_size = talk_config.audio_config.length_per_encoder / 2;
		let sample_rate = talk_config.audio_config.sample_rate;
		// Used as a divisor below.
		if sample_rate == 0 {
			return Err(Error::Other("talk sample_rate must be greater than 0"));
		}

		let build_talk_config_msg = |talk_config: TalkConfig| Bc {
			meta: BcMeta {
				msg_id: MSG_ID_TALKCONFIG,
				channel_id: self.channel_id,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: Some(BcPayloads::BcXml(BcXml {
					talk_config: Some(talk_config),
					..Default::default()
				})),
			}),
		};

		sub.send(build_talk_config_msg(talk_config.clone())).await?;
		let mut msg = sub.recv().await?;

		// 422: another client talks, or a talk was never stopped. Like the official client, stop it
		// and ask again.
		if let BcMeta {
			response_code: 422, ..
		} = msg.meta
		{
			self.talk_stop().await?;
			sub.send(build_talk_config_msg(talk_config)).await?;
			msg = sub.recv().await?;
		}

		if let BcMeta {
			response_code: 200, ..
		} = msg.meta
		{
		} else {
			return Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "The camera did not accept the TalkConfig xml. Audio format is likely incorrect",
			});
		}

		let full_block_size = block_size + 4; // Block size + predictor state
		let msg_num = self.new_message_num();
		let sub = connection.subscribe(MSG_ID_TALK, msg_num).await?;

		const BLOCK_PER_PAYLOAD: usize = 4;
		const BLOCK_HEADER_SIZE: usize = 4;
		const SAMPLES_PER_BYTE: usize = 2;

		// Pace against the end of the audio sent so far: relative sleeps add up their delays.
		let mut audio_end = tokio::time::Instant::now();
		for payload_bytes in adpcm.chunks(full_block_size as usize * BLOCK_PER_PAYLOAD) {
			let mut payload = vec![];
			for bytes in payload_bytes.chunks(full_block_size as usize) {
				let bcmedia_adpcm = BcMedia::Adpcm(BcMediaAdpcm {
					data: bytes.to_vec(),
				});
				payload = bcmedia_adpcm.serialize(payload)?;
			}

			let msg = Bc {
				meta: BcMeta {
					msg_id: MSG_ID_TALK,
					channel_id: self.channel_id,
					msg_num,
					stream_type: 0,
					response_code: 0,
					class: 0x6414,
				},
				body: BcBody::ModernMsg(ModernMsg {
					extension: Some(Extension {
						channel_id: Some(self.channel_id),
						binary_data: Some(1),
						..Default::default()
					}),
					payload: Some(BcPayloads::Binary(payload)),
				}),
			};

			sub.send(msg).await?;

			let adpcm_len = payload_bytes.len();
			// Each block header holds one more sample. The last payload can have fewer blocks, so count
			// them.
			let blocks_in_payload = adpcm_len.div_ceil(full_block_size as usize);
			let samples_sent = adpcm_len.saturating_sub(BLOCK_HEADER_SIZE * blocks_in_payload)
				* SAMPLES_PER_BYTE
				+ blocks_in_payload;

			let play_length =
				std::time::Duration::from_secs_f32(samples_sent as f32 / sample_rate as f32);
			// After a stall longer than one payload the camera has run dry:
			// restart the schedule instead of sending a burst.
			let now = tokio::time::Instant::now();
			if now > audio_end + play_length {
				audio_end = now;
			}
			audio_end += play_length;
			tokio::time::sleep_until(audio_end).await;
		}

		self.talk_stop().await?;

		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::connection::mock::{MockConnection, reply_200_empty, reply_err_code};
	use std::time::Duration;

	fn ok_talk_config() -> TalkConfig {
		TalkConfig {
			version: "1.1".to_string(),
			channel_id: 0,
			duplex: "FDX".to_string(),
			audio_stream_mode: "followVideoStream".to_string(),
			audio_config: AudioConfig {
				priority: None,
				audio_type: "adpcm".to_string(),
				sample_rate: 16000,
				sample_precision: 16,
				length_per_encoder: 1024,
				sound_track: "mono".to_string(),
			},
		}
	}

	#[tokio::test]
	async fn talk_stop_non_200_returns_unintelligible() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_TALKRESET)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("two_way_audio", true).await;
		let err = cam.talk_stop().await.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn talk_ability_happy_path_parses_xml() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_TALKABILITY)
			.reply_with(|req| {
				Bc::new_from_xml(
					BcMeta {
						msg_id: MSG_ID_TALKABILITY,
						channel_id: req.meta.channel_id,
						msg_num: req.meta.msg_num,
						stream_type: 0,
						response_code: 200,
						class: 0x6414,
					},
					BcXml {
						talk_ability: Some(TalkAbility {
							version: "1.1".to_string(),
							duplex_list: vec![DuplexList {
								duplex: vec!["FDX".to_string()],
							}],
							audio_stream_mode_list: vec![AudioStreamModeList {
								audio_stream_mode: vec!["followVideoStream".to_string()],
							}],
							audio_config_list: vec![AudioConfigList {
								audio_config: vec![ok_talk_config().audio_config],
							}],
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("two_way_audio", true).await;
		let ability = cam.talk_ability().await.expect("ability");
		assert_eq!(ability.version, "1.1");
		assert_eq!(ability.duplex_list.len(), 1);
		assert_eq!(ability.audio_config_list.len(), 1);
	}

	#[tokio::test]
	async fn talk_rejects_a_bad_config_before_network() {
		let talk = async |change: fn(&mut AudioConfig)| {
			let mut config = ok_talk_config();
			change(&mut config.audio_config);
			let mock = MockConnection::new().build().await;
			let cam = BcCamera::from_mock_connection(mock).await;
			cam.talk(&[0u8; 16], config).await.expect_err("bad config")
		};
		let err = talk(|audio| audio.audio_type = "aac".to_string()).await;
		assert!(matches!(err, Error::UnknownTalkEncoding), "{err:?}");
		let err = talk(|audio| audio.sample_rate = 0).await;
		assert!(
			matches!(err, Error::Other(why) if why.contains("sample_rate")),
			"{err:?}"
		);
	}

	/// A talk config with blocks of 8 bytes, so that a payload of 4 blocks lasts 2 ms
	fn short_talk_config() -> TalkConfig {
		let mut config = ok_talk_config();
		config.audio_config.length_per_encoder = 8;
		config
	}

	fn accept_config(req: &Bc, xml: &BcXml) -> Bc {
		assert_eq!(xml.talk_config, Some(short_talk_config()));
		reply_200_empty(req)
	}

	#[tokio::test]
	async fn talk_retries_once_on_422_config_reply() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_TALKCONFIG)
			.reply_with(|req| reply_err_code(req, 422))
			.expect_msg(MSG_ID_TALKRESET)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_TALKCONFIG)
			.reply_with_xml(accept_config)
			.expect_msg(MSG_ID_TALK)
			.reply_none()
			.expect_msg(MSG_ID_TALKRESET)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let talk = cam.talk(&[0u8; 32], short_talk_config());
		tokio::time::timeout(Duration::from_secs(2), talk)
			.await
			.expect("no hang")
			.expect("retry ok");
	}

	#[tokio::test]
	async fn talk_sends_the_config_the_audio_and_a_stop() {
		let adpcm: Vec<u8> = (0..32).collect();
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_TALKCONFIG)
			.reply_with_xml(accept_config)
			.expect_msg(MSG_ID_TALK)
			.reply_none()
			.expect_msg(MSG_ID_TALKRESET)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let script = mock.script();
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_abilities_reported().await;
		let talk = cam.talk(&adpcm, short_talk_config());
		tokio::time::timeout(Duration::from_secs(2), talk)
			.await
			.expect("no hang")
			.expect("talk ok without the ability");
		let sent = script.finished().await;
		let to_channel = Extension {
			channel_id: Some(0),
			..Default::default()
		};
		for req in [&sent[0], &sent[2]] {
			assert_eq!((req.meta.stream_type, req.meta.class), (0, 0x6414));
			let BcBody::ModernMsg(ModernMsg { extension, .. }) = &req.body else {
				panic!("legacy message: {req:?}");
			};
			assert_eq!(extension.as_ref(), Some(&to_channel));
		}
		let BcBody::ModernMsg(ModernMsg {
			extension:
				Some(Extension {
					channel_id: Some(0),
					binary_data: Some(1),
					..
				}),
			payload: Some(BcPayloads::Binary(payload)),
		}) = &sent[1].body
		else {
			panic!("no audio in {:?}", sent[1]);
		};
		let mut payload = bytes::BytesMut::from(&payload[..]);
		for block in adpcm.chunks(8) {
			let frame = BcMedia::deserialize(&mut payload).expect("a frame");
			let data = block.to_vec();
			assert_eq!(frame, BcMedia::Adpcm(BcMediaAdpcm { data }));
		}
		assert!(payload.is_empty(), "{payload:?}");
	}

	/// 100 payloads of 2.25 ms. With the 1 ms timer, relative sleeps would take 300 ms, not 225.
	#[tokio::test(start_paused = true)]
	async fn talk_pacing_does_not_drift() {
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_TALKCONFIG)
			.reply_with(reply_200_empty);
		for _ in 0..100 {
			mock = mock.expect_msg(MSG_ID_TALK).reply_none();
		}
		let mock = mock
			.expect_msg(MSG_ID_TALKRESET)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let start = tokio::time::Instant::now();
		cam.talk(&[0u8; 3200], short_talk_config())
			.await
			.expect("talk ok");
		let took = start.elapsed().as_millis();
		assert!((225..=230).contains(&took), "took {took} ms");
	}

	/// One full payload of 32 bytes, then one block of 8.
	#[tokio::test]
	async fn talk_short_last_payload_does_not_underflow() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_TALKCONFIG)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_TALK)
			.reply_none()
			.expect_msg(MSG_ID_TALK)
			.reply_none()
			.expect_msg(MSG_ID_TALKRESET)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("two_way_audio", true).await;
		tokio::time::timeout(
			Duration::from_secs(2),
			cam.talk(&[0u8; 40], short_talk_config()),
		)
		.await
		.expect("no hang")
		.expect("talk ok");
	}
}
