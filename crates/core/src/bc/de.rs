use super::model::*;
use crate::Error;
use bytes::{Buf, BytesMut};
use log::*;
use nom::{
	Parser, bytes::streaming::take, combinator::*, error::context as error_context,
	number::streaming::*,
};

type IResult<I, O, E = nom_language::error::VerboseError<I>> = Result<(I, O), nom::Err<E>>;

impl Bc {
	/// Advances `buf` past the message; leaves it alone on an error.
	pub(crate) fn deserialize(context: &BcContext, buf: &mut BytesMut) -> Result<Bc, Error> {
		let (result, amount) = match consumed(|b| bc_msg(context, b)).parse(buf) {
			Ok((_, (parsed_buff, result))) => Ok((result, parsed_buff.len())),
			Err(e) => Err(Error::from(e)),
		}?;

		buf.advance(amount);
		Ok(result)
	}
}

fn bc_msg<'a>(context: &BcContext, buf: &'a [u8]) -> IResult<&'a [u8], Bc> {
	let (buf, header) = bc_header(buf)?;
	let (buf, body) = bc_body(context, &header, buf)?;

	let bc = Bc {
		meta: header.to_meta(),
		body,
	};

	Ok((buf, bc))
}

fn bc_body<'a>(context: &BcContext, header: &BcHeader, buf: &'a [u8]) -> IResult<&'a [u8], BcBody> {
	if header.is_modern() {
		let (buf, body) = bc_modern_msg(context, header, buf)?;
		Ok((buf, BcBody::ModernMsg(body)))
	} else {
		// Consume the declared body whatever the message is (a login pads with 1772 bytes),
		// or the stream desyncs.
		let (buf, body_buf) = take(header.body_len).parse(buf)?;
		let body = match header.msg_id {
			MSG_ID_LOGIN => complete(bc_legacy_login_msg)
				.parse(body_buf)
				.map(|(_, msg)| msg)
				.unwrap_or(LegacyMsg::UnknownMsg),
			_ => LegacyMsg::UnknownMsg,
		};
		Ok((buf, BcBody::LegacyMsg(body)))
	}
}

fn hex32<'a>()
-> impl Parser<&'a [u8], Output = String, Error = nom_language::error::VerboseError<&'a [u8]>> {
	map_res(take(32usize), |slice: &'a [u8]| {
		String::from_utf8(slice.to_vec())
	})
}

fn bc_legacy_login_msg(buf: &'_ [u8]) -> IResult<&'_ [u8], LegacyMsg> {
	let (buf, username) = hex32().parse(buf)?;
	let (buf, password) = hex32().parse(buf)?;

	Ok((buf, LegacyMsg::LoginMsg { username, password }))
}

fn bc_modern_msg<'a>(
	context: &BcContext,
	header: &BcHeader,
	buf: &'a [u8],
) -> IResult<&'a [u8], ModernMsg> {
	use nom::{
		Err,
		error::{ContextError, ErrorKind, ParseError},
	};

	fn make_error<I, E>(input: I, ctx: &'static str, kind: ErrorKind) -> E
	where
		I: std::marker::Copy,
		E: ParseError<I> + ContextError<I>,
	{
		E::add_context(input, ctx, E::from_error_kind(input, kind))
	}

	let ext_len = header.payload_offset.unwrap_or_default();

	// Both come from the wire: `payload_offset > body_len` would underflow the subtraction below.
	if ext_len > header.body_len {
		return Err(Err::Failure(make_error(
			buf,
			"payload_offset > body_len",
			ErrorKind::Verify,
		)));
	}
	let (buf, ext_buf) = take(ext_len).parse(buf)?;
	let payload_len = header.body_len - ext_len;
	let (buf, payload_buf) = take(payload_len).parse(buf)?;

	let decrypted;
	let processed_ext_buf = match context.get_encrypted() {
		EncryptionProtocol::Unencrypted => ext_buf,
		encryption_protocol => {
			decrypted = encryption_protocol.decrypt(header.channel_id as u32, ext_buf);
			&decrypted
		}
	};

	let mut in_binary = false;
	let mut encrypted_len = None;
	let extension = if ext_len > 0 {
		// Decrypted control messages hold credentials: trace level only.
		if context.debug {
			log::trace!(
				"Extension Txt: {:?}",
				String::from_utf8(processed_ext_buf.to_vec()).unwrap_or("Not Text".to_string())
			);
		}
		// Bad XML still consumes the frame: an error here ends the stream for every subscriber.
		match Extension::try_parse(processed_ext_buf) {
			Ok(parsed) => {
				if let Extension {
					binary_data: Some(1),
					encrypt_len,
					..
				} = parsed
				{
					in_binary = true;
					encrypted_len = encrypt_len;
				}
				Some(parsed)
			}
			Err(e) => {
				// The buffer and the parse error can hold credentials: log them only when debugging.
				warn!(
					"Unable to parse extension XML: msg_id {} ({} bytes); ignoring the extension",
					header.msg_id,
					processed_ext_buf.len()
				);
				if context.debug {
					log::trace!("Extension buffer: {:?}", processed_ext_buf);
					log::trace!("Extension XML error: {e:?}");
				}
				None
			}
		}
	} else {
		None
	};

	let payload;
	if payload_len > 0 {
		const UNENCRYPTED: EncryptionProtocol = EncryptionProtocol::Unencrypted;
		const BC_ENCRYPTED: EncryptionProtocol = EncryptionProtocol::BCEncrypt;
		let encryption_protocol = match header {
			BcHeader {
				msg_id: 1,
				response_code,
				..
			} if (response_code >> 8) & 0xff == 0xdd => {
				// 0xdd is the encryption offer. The nonce is not exchanged yet, so BCEncrypt is the maximum.
				match response_code & 0xff {
					0x00 => &UNENCRYPTED,
					_ => &BC_ENCRYPTED,
				}
			}
			BcHeader { msg_id: 1, .. } => match &context.get_encrypted() {
				EncryptionProtocol::Aes(_) | EncryptionProtocol::FullAes(_) => &BC_ENCRYPTED,
				n => *n,
			},
			_ => context.get_encrypted(),
		};

		if context
			.in_bin_mode
			.contains(&(header.msg_id, header.msg_num))
			|| in_binary
		{
			payload = match (context.get_encrypted(), encrypted_len) {
				(EncryptionProtocol::FullAes(_), Some(encrypted_len)) => {
					// Only the first `encryptLen` bytes are ciphertext. The camera sends that number: clamp it.
					let n = (encrypted_len as usize).min(payload_buf.len());
					let mut data =
						encryption_protocol.decrypt(header.channel_id as u32, &payload_buf[..n]);
					data.extend_from_slice(&payload_buf[n..]);
					Some(BcPayloads::Binary(data))
				}
				_ => Some(BcPayloads::Binary(payload_buf.to_vec())),
			};
		} else {
			let processed_payload_buf =
				encryption_protocol.decrypt(header.channel_id as u32, payload_buf);
			if context.debug {
				log::trace!(
					"Payload Txt: {:?}",
					String::from_utf8(processed_payload_buf.to_vec())
						.unwrap_or("Not Text".to_string())
				);
			}
			payload = match BcXml::try_parse(processed_payload_buf.as_slice()) {
				Ok(xml) => Some(BcPayloads::BcXml(xml)),
				Err(e) => {
					// Passed on as binary, so that one unreadable reply does not end the connection.
					// The error can quote credentials or a webhook URL: log it only when debugging.
					warn!(
						"Unable to parse payload XML: msg_id {} ({} bytes); passing it on as binary",
						header.msg_id,
						processed_payload_buf.len()
					);
					if context.debug {
						log::trace!("Payload XML error: {e:?}");
					}
					Some(BcPayloads::Binary(processed_payload_buf))
				}
			};
		}
	} else {
		payload = None;
	}

	Ok((buf, ModernMsg { extension, payload }))
}

/// Stops a hostile header from growing the `Framed` read buffer to 4 GiB.
/// The largest real messages are 4K snapshots of about 3 MiB.
const MAX_BC_BODY_LEN: u32 = 8 * 1024 * 1024;

fn bc_header(buf: &[u8]) -> IResult<&[u8], BcHeader> {
	let (buf, _magic) = error_context(
		"Magic invalid",
		verify(le_u32, |x| *x == MAGIC_HEADER || *x == MAGIC_HEADER_REV),
	)
	.parse(buf)?;
	let (buf, msg_id) = error_context("MsgID missing", le_u32).parse(buf)?;
	let (buf, body_len) = error_context(
		"BodyLen missing or exceeds cap",
		verify(le_u32, |&n| n <= MAX_BC_BODY_LEN),
	)
	.parse(buf)?;
	let (buf, channel_id) = error_context("ChannelID missing", le_u8).parse(buf)?;
	let (buf, stream_type) = error_context("StreamType missing", le_u8).parse(buf)?;
	let (buf, msg_num) = error_context("MsgNum missing", le_u16).parse(buf)?;
	let (buf, (response_code, class)) =
		error_context("ResponseCode missing", (le_u16, le_u16)).parse(buf)?;

	let (buf, payload_offset) = error_context(
		"Payload Offset is missing",
		cond(has_payload_offset(class), le_u32),
	)
	.parse(buf)?;

	Ok((
		buf,
		BcHeader {
			body_len,
			msg_id,
			channel_id,
			stream_type,
			msg_num,
			response_code,
			class,
			payload_offset,
		},
	))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc::xml::*;
	use assert_matches::assert_matches;

	fn init() {
		crate::test_logs::init();
	}

	#[test]
	fn test_bc_modern_login() {
		init();

		let sample = include_bytes!("samples/model_sample_modern_login.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let (buf, header) = bc_header(&sample[..]).unwrap();
		let (_, body) = bc_body(&context, &header, buf).unwrap();
		assert_eq!(header.msg_id, 1);
		assert_eq!(header.body_len, 145);
		assert_eq!(header.channel_id, 0);
		assert_eq!(header.stream_type, 0);
		assert_eq!(header.payload_offset, None);
		assert_eq!(header.response_code, 0xdd01);
		assert_eq!(header.class, 0x6614);
		match body {
			BcBody::ModernMsg(ModernMsg {
				payload:
					Some(BcPayloads::BcXml(BcXml {
						encryption: Some(encryption),
						..
					})),
				..
			}) => assert_eq!(encryption.nonce, "9E6D1FCB9E69846D"),
			_ => panic!(),
		}
	}

	#[test]
	// This is an 0xdd03 encryption from an Argus 2
	fn test_03_enc_login() {
		init();

		let sample = include_bytes!("samples/battery_enc.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let (buf, header) = bc_header(&sample[..]).unwrap();
		let (_, body) = bc_body(&context, &header, buf).unwrap();
		assert_eq!(header.msg_id, 1);
		assert_eq!(header.body_len, 175);
		assert_eq!(header.channel_id, 0);
		assert_eq!(header.stream_type, 0);
		assert_eq!(header.payload_offset, None);
		assert_eq!(header.response_code, 0xdd03);
		assert_eq!(header.class, 0x6614);
		match body {
			BcBody::ModernMsg(ModernMsg {
				payload:
					Some(BcPayloads::BcXml(BcXml {
						encryption: Some(encryption),
						..
					})),
				..
			}) => assert_eq!(encryption.nonce, "0-AhnEZyUg6eKrJFIWgXPF"),
			_ => panic!(),
		}
	}

	#[test]
	fn test_bc_legacy_login() {
		init();

		let sample = include_bytes!("samples/model_sample_legacy_login.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let (buf, header) = bc_header(&sample[..]).unwrap();
		let (_, body) = bc_body(&context, &header, buf).unwrap();
		assert_eq!(header.msg_id, 1);
		assert_eq!(header.body_len, 1836);
		assert_eq!(header.channel_id, 0);
		assert_eq!(header.stream_type, 0);
		assert_eq!(header.payload_offset, None);
		assert_eq!(header.response_code, 0xdc01);
		assert_eq!(header.class, 0x6514);
		match body {
			BcBody::LegacyMsg(LegacyMsg::LoginMsg { username, password }) => {
				assert_eq!(username, "21232F297A57A5A743894A0E4A801FC\0");
				assert_eq!(password, EMPTY_LEGACY_PASSWORD);
			}
			_ => panic!(),
		}
	}

	#[test]
	fn test_bc_modern_login_failed() {
		init();

		let sample = include_bytes!("samples/modern_login_failed.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let (buf, header) = bc_header(&sample[..]).unwrap();
		let (_, body) = bc_body(&context, &header, buf).unwrap();
		assert_eq!(header.msg_id, 1);
		assert_eq!(header.body_len, 0);
		assert_eq!(header.channel_id, 0);
		assert_eq!(header.stream_type, 0);
		assert_eq!(header.payload_offset, Some(0x0));
		assert_eq!(header.response_code, 0x190); // 400
		assert_eq!(header.class, 0x0000);
		match body {
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: None,
			}) => {}
			_ => panic!(),
		}
	}

	#[test]
	fn test_bc_modern_login_success() {
		init();

		let sample = include_bytes!("samples/modern_login_success.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let (buf, header) = bc_header(&sample[..]).unwrap();
		let (_, body) = bc_body(&context, &header, buf).unwrap();
		assert_eq!(header.msg_id, 1);
		assert_eq!(header.body_len, 2949);
		assert_eq!(header.channel_id, 0);
		assert_eq!(header.stream_type, 0);
		assert_eq!(header.payload_offset, Some(0x0));
		assert_eq!(header.response_code, 0xc8); // 200
		assert_eq!(header.class, 0x0000);

		// `payload_offset == 0` means no extension: all of the body is XML.
		match body {
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: Some(_),
			}) => {}
			_ => panic!(),
		}
	}

	#[test]
	fn test_bc_binary_mode() {
		init();

		let sample1 = include_bytes!("samples/modern_video_start1.bin");
		let sample2 = include_bytes!("samples/modern_video_start2.bin");

		let mut context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let msg1 = Bc::deserialize(&context, &mut BytesMut::from(&sample1[..])).unwrap();
		match msg1.body {
			BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					binary_data: Some(1),
					..
				}),
				payload: Some(BcPayloads::Binary(bin)),
			}) => {
				assert_eq!(bin.len(), 32);
			}
			_ => panic!(),
		}

		context
			.in_bin_mode
			.insert((msg1.meta.msg_id, msg1.meta.msg_num));
		let msg2 = Bc::deserialize(&context, &mut BytesMut::from(&sample2[..])).unwrap();
		match msg2.body {
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: Some(BcPayloads::Binary(bin)),
			}) => {
				assert_eq!(bin.len(), 30344);
			}
			_ => panic!(),
		}
	}

	#[test]
	// From the official client with a B800: `stream_type` and `msg_num` stay 0, and each stream has its
	// own channel id.
	fn test_bc_b800_externstream() {
		init();

		let sample = include_bytes!("samples/xml_externstream_b800.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let e = Bc::deserialize(&context, &mut BytesMut::from(&sample[..]));
		assert_matches!(
			e,
			Ok(Bc {
				meta:
					BcMeta {
						msg_id: 3,
						channel_id: 0x8c,
						stream_type: 0,
						response_code: 0,
						msg_num: 0,
						class: 0x6414,
					},
				body:
					BcBody::ModernMsg(ModernMsg {
						extension: None,
						payload:
							Some(BcPayloads::BcXml(BcXml {
								preview:
									Some(Preview {
										version,
										channel_id: 0,
										handle: 1024,
										stream_type,
									}),
								..
							})),
					}),
			}) if version == "1.1" && stream_type == Some("externStream".to_string())
		);
	}

	#[test]
	fn test_bc_b800_substream() {
		init();

		let sample = include_bytes!("samples/xml_substream_b800.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let e = Bc::deserialize(&context, &mut BytesMut::from(&sample[..]));
		assert_matches!(
			e,
			Ok(Bc {
				meta:
					BcMeta {
						msg_id: 3,
						channel_id: 143,
						stream_type: 0,
						response_code: 0,
						msg_num: 0,
						class: 0x6414,
					},
				body:
					BcBody::ModernMsg(ModernMsg {
						extension: None,
						payload:
							Some(BcPayloads::BcXml(BcXml {
								preview:
									Some(Preview {
										version,
										channel_id: 0,
										handle: 256,
										stream_type,
									}),
								..
							})),
					}),
			}) if version == "1.1" && stream_type == Some("subStream".to_string())
		);
	}

	#[test]
	fn test_bc_b800_mainstream() {
		init();

		let sample = include_bytes!("samples/xml_mainstream_b800.bin");

		let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

		let e = Bc::deserialize(&context, &mut BytesMut::from(&sample[..]));
		assert_matches!(
			e,
			Ok(Bc {
				meta:
					BcMeta {
						msg_id: 3,
						channel_id: 138,
						stream_type: 0,
						response_code: 0,
						msg_num: 0,
						class: 0x6414,
					},
				body:
					BcBody::ModernMsg(ModernMsg {
						extension: None,
						payload:
							Some(BcPayloads::BcXml(BcXml {
								preview:
									Some(Preview {
										version,
										channel_id: 0,
										handle: 0,
										stream_type,
									}),
								..
							})),
					}),
			}) if version == "1.1" && stream_type == Some("mainStream".to_string())
		);
	}

	#[test]
	fn modern_msg_with_unparseable_payload_xml_becomes_binary() {
		init();
		let payload = b"abcde";
		let mut buf = vec![];
		buf.extend_from_slice(&MAGIC_HEADER.to_le_bytes());
		buf.extend_from_slice(&1u32.to_le_bytes()); // msg_id
		buf.extend_from_slice(&(payload.len() as u32).to_le_bytes()); // body_len
		buf.push(0); // channel_id
		buf.push(0); // stream_type
		buf.extend_from_slice(&0u16.to_le_bytes()); // msg_num
		buf.extend_from_slice(&200u16.to_le_bytes()); // response_code
		buf.extend_from_slice(&0x6414u16.to_le_bytes()); // class
		buf.extend_from_slice(&0u32.to_le_bytes()); // payload_offset = 0
		buf.extend_from_slice(payload);
		buf.extend_from_slice(b"next");

		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let mut bytes = BytesMut::from(&buf[..]);
		let bc = Bc::deserialize(&context, &mut bytes).expect("frame survives");
		assert_matches!(
			bc.body,
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: Some(BcPayloads::Binary(b)),
			}) if b == payload
		);
		assert_eq!(&bytes[..], b"next");
	}

	#[test]
	fn modern_msg_with_unparseable_extension_xml_drops_extension() {
		init();
		let ext = b"badext";
		let mut buf = vec![];
		buf.extend_from_slice(&MAGIC_HEADER.to_le_bytes());
		buf.extend_from_slice(&1u32.to_le_bytes());
		buf.extend_from_slice(&(ext.len() as u32).to_le_bytes());
		buf.push(0);
		buf.push(0);
		buf.extend_from_slice(&0u16.to_le_bytes());
		buf.extend_from_slice(&200u16.to_le_bytes());
		buf.extend_from_slice(&0x6414u16.to_le_bytes());
		buf.extend_from_slice(&(ext.len() as u32).to_le_bytes()); // payload_offset = ext_len
		buf.extend_from_slice(ext);

		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let mut bytes = BytesMut::from(&buf[..]);
		let bc = Bc::deserialize(&context, &mut bytes).expect("frame survives");
		assert_matches!(
			bc.body,
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: None,
			})
		);
		assert!(bytes.is_empty());
	}

	#[test]
	fn legacy_unknown_msg_consumes_body() {
		init();
		let mut buf = vec![];
		buf.extend_from_slice(&MAGIC_HEADER.to_le_bytes());
		buf.extend_from_slice(&3u32.to_le_bytes()); // msg_id, not login
		buf.extend_from_slice(&4u32.to_le_bytes()); // body_len
		buf.push(0);
		buf.push(0);
		buf.extend_from_slice(&0u16.to_le_bytes());
		buf.extend_from_slice(&0u16.to_le_bytes());
		buf.extend_from_slice(&0x6514u16.to_le_bytes());
		buf.extend_from_slice(&[1, 2, 3, 4]);
		buf.extend_from_slice(b"next");

		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let mut bytes = BytesMut::from(&buf[..]);
		let bc = Bc::deserialize(&context, &mut bytes).expect("decodes");
		assert_eq!(bc.body, BcBody::LegacyMsg(LegacyMsg::UnknownMsg));
		assert_eq!(&bytes[..], b"next");
	}

	#[test]
	fn full_aes_binary_payload_keeps_plaintext_tail() {
		init();
		let protocol = EncryptionProtocol::full_aes([7u8; 16]);
		let plain: Vec<u8> = (0..64u8).collect();
		let encrypt_len = 20;
		let mut wire = protocol.encrypt(0, &plain[..encrypt_len]);
		wire.extend_from_slice(&plain[encrypt_len..]);
		let bc = Bc::new(
			BcMeta {
				msg_id: MSG_ID_VIDEO,
				channel_id: 0,
				stream_type: 0,
				response_code: 0,
				msg_num: 5,
				class: 0x0000,
			},
			Some(Extension {
				binary_data: Some(1),
				encrypt_len: Some(encrypt_len as u32),
				..Default::default()
			}),
			Some(BcPayloads::Binary(wire)),
		);
		let bytes = bc.serialize(vec![], &protocol).expect("serialize ok");

		let context = BcContext::new_with_encryption(protocol);
		let decoded =
			Bc::deserialize(&context, &mut BytesMut::from(bytes.as_slice())).expect("decode ok");
		assert_matches!(
			decoded.body,
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::Binary(b)),
				..
			}) if b == plain
		);
	}

	#[test]
	fn modern_msg_binary_extension_carries_binary_payload() {
		init();

		let bc = Bc::new(
			BcMeta {
				msg_id: 109,
				channel_id: 0,
				stream_type: 0,
				response_code: 200,
				msg_num: 7,
				class: 0x6414,
			},
			Some(Extension {
				binary_data: Some(1),
				..Default::default()
			}),
			Some(BcPayloads::Binary(vec![0xAA, 0xBB, 0xCC, 0xDD])),
		);
		let bytes = bc
			.serialize(vec![], &EncryptionProtocol::Unencrypted)
			.unwrap();

		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let decoded =
			Bc::deserialize(&context, &mut BytesMut::from(bytes.as_slice())).expect("decode ok");
		match decoded.body {
			BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					binary_data: Some(1),
					..
				}),
				payload: Some(BcPayloads::Binary(b)),
			}) if b == vec![0xAA, 0xBB, 0xCC, 0xDD] => {}
			_ => panic!("expected binary payload"),
		}
	}

	#[test]
	fn modern_msg_zero_body_returns_no_payload() {
		init();
		let mut buf = vec![];
		buf.extend_from_slice(&MAGIC_HEADER.to_le_bytes());
		buf.extend_from_slice(&29u32.to_le_bytes()); // some msg_id
		buf.extend_from_slice(&0u32.to_le_bytes()); // body_len = 0
		buf.push(0);
		buf.push(0);
		buf.extend_from_slice(&0u16.to_le_bytes());
		buf.extend_from_slice(&200u16.to_le_bytes());
		buf.extend_from_slice(&0x6414u16.to_le_bytes());
		buf.extend_from_slice(&0u32.to_le_bytes()); // payload_offset = 0

		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let bc =
			Bc::deserialize(&context, &mut BytesMut::from(&buf[..])).expect("zero-body decodes");
		match bc.body {
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: None,
			}) => {}
			_ => panic!("expected empty ModernMsg"),
		}
	}

	#[test]
	fn body_len_above_cap_rejected() {
		let mut buf = Vec::new();
		buf.extend_from_slice(&MAGIC_HEADER.to_le_bytes());
		buf.extend_from_slice(&1u32.to_le_bytes()); // msg_id
		buf.extend_from_slice(&u32::MAX.to_le_bytes()); // body_len = 4 GiB - 1
		buf.push(0); // channel_id
		buf.push(0); // stream_type
		buf.extend_from_slice(&0u16.to_le_bytes()); // msg_num
		buf.extend_from_slice(&0u16.to_le_bytes()); // response_code
		buf.extend_from_slice(&0u16.to_le_bytes()); // class
		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let result = Bc::deserialize(&context, &mut BytesMut::from(&buf[..]));
		assert!(
			result.is_err(),
			"body_len above MAX_BC_BODY_LEN must be rejected, got {result:?}"
		);
	}

	#[test]
	fn payload_offset_greater_than_body_len_rejected() {
		let mut buf = Vec::new();
		buf.extend_from_slice(&MAGIC_HEADER.to_le_bytes());
		buf.extend_from_slice(&26u32.to_le_bytes()); // msg_id (any modern)
		buf.extend_from_slice(&10u32.to_le_bytes()); // body_len = 10
		buf.push(0); // channel_id
		buf.push(0); // stream_type
		buf.extend_from_slice(&0u16.to_le_bytes()); // msg_num
		buf.extend_from_slice(&0u16.to_le_bytes()); // response_code
		buf.extend_from_slice(&0x6414u16.to_le_bytes()); // class with extension
		buf.extend_from_slice(&100u32.to_le_bytes()); // payload_offset = 100 > body_len
		buf.extend_from_slice(&[0u8; 10][..]); // body bytes
		let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		let result = Bc::deserialize(&context, &mut BytesMut::from(&buf[..]));
		assert!(
			result.is_err(),
			"payload_offset > body_len must reject without panic, got {result:?}"
		);
	}

	use proptest::prelude::*;

	proptest! {
		#![proptest_config(ProptestConfig {
			cases: 1024,
			..ProptestConfig::default()
		})]

		#[test]
		fn bc_deserialize_never_panics_on_arbitrary_bytes(
			bytes in proptest::collection::vec(any::<u8>(), 0..4096),
		) {
			let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
			let mut buf = BytesMut::from(&bytes[..]);
			let _ = Bc::deserialize(&context, &mut buf);
		}

		#[test]
		fn bc_deserialize_with_valid_magic_prefix_never_panics(
			use_rev in any::<bool>(),
			tail in proptest::collection::vec(any::<u8>(), 0..4096),
		) {
			let magic = if use_rev { MAGIC_HEADER_REV } else { MAGIC_HEADER };
			let mut bytes = magic.to_le_bytes().to_vec();
			bytes.extend_from_slice(&tail);
			let context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
			let mut buf = BytesMut::from(&bytes[..]);
			let _ = Bc::deserialize(&context, &mut buf);
		}
	}

	fn modern_msg_bytes(body: &[u8]) -> Vec<u8> {
		let bc = Bc {
			meta: BcMeta {
				msg_id: 806,
				channel_id: 0,
				stream_type: 0,
				response_code: 200,
				msg_num: 7,
				class: 0x0000,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: Some(BcPayloads::Binary(body.to_vec())),
			}),
		};
		bc.serialize(vec![], &EncryptionProtocol::Unencrypted)
			.expect("serialize ok")
	}

	/// Where a modern header holds the payload offset, which is the extension's length.
	const PAYLOAD_OFFSET: std::ops::Range<usize> = 20..24;

	/// Whether `logs` shows `SECRET`, as text or as a byte dump.
	fn shows_secret(logs: &str) -> bool {
		logs.contains("SECRET")
			|| logs.contains(&format!("{:?}", b"SECRET").replace(['[', ']'], ""))
	}

	/// Returns whether it failed, and what it logged.
	fn deserialize_logged(bytes: &[u8], debug: bool) -> (bool, String) {
		let mut context = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
		if debug {
			context.debug_on();
		}
		let (result, logs) =
			crate::test_logs::capture(|| Bc::deserialize(&context, &mut BytesMut::from(bytes)));
		(result.is_err(), logs)
	}

	#[test]
	fn malformed_payload_xml_is_logged_without_secrets() {
		let bytes = modern_msg_bytes(b"<HaCfg><url>http://example.com/hook/SECRET</ur");
		assert_eq!(&bytes[PAYLOAD_OFFSET], &[0; 4]);
		for debug in [false, true] {
			let (failed, logs) = deserialize_logged(&bytes, debug);
			assert!(!failed, "debug={debug}");
			assert!(logs.contains("Unable to parse payload XML"), "{logs}");
			assert_eq!(shows_secret(&logs), debug, "debug={debug}: {logs}");
		}
	}

	#[test]
	fn malformed_extension_xml_is_logged_without_secrets() {
		let body = b"<Extension><userName>SECRET</user";
		let mut bytes = modern_msg_bytes(body);
		bytes[PAYLOAD_OFFSET].copy_from_slice(&(body.len() as u32).to_le_bytes());
		for debug in [false, true] {
			let (failed, logs) = deserialize_logged(&bytes, debug);
			assert!(!failed, "debug={debug}");
			assert!(logs.contains("Unable to parse extension XML"), "{logs}");
			assert_eq!(shows_secret(&logs), debug, "debug={debug}: {logs}");
		}
	}
}
