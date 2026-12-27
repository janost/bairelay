use super::model::*;
use crate::Error;
use bytes::BufMut;
use std::borrow::Cow;

impl Bc {
	/// Appends this message to `buf` and returns it
	pub(crate) fn serialize(
		&self,
		mut buf: Vec<u8>,
		encryption_protocol: &EncryptionProtocol,
	) -> Result<Vec<u8>, Error> {
		let meta = &self.meta;
		let encrypt = |xml: Vec<u8>| encryption_protocol.encrypt(meta.channel_id.into(), &xml);
		let (extension, payload, payload_offset) = match &self.body {
			BcBody::ModernMsg(ModernMsg { extension, payload }) => {
				let extension = match extension {
					Some(extension) => {
						let xml = extension.serialize(vec![]);
						encrypt(xml.map_err(|e| Error::Encode(format!("extension XML: {e}")))?)
					}
					None => vec![],
				};
				let payload = match payload {
					Some(BcPayloads::BcXml(payload)) => {
						let xml = payload.serialize(vec![]);
						let xml = xml.map_err(|e| Error::Encode(format!("payload XML: {e}")))?;
						Cow::Owned(encrypt(xml))
					}
					Some(BcPayloads::Binary(data)) => Cow::Borrowed(data.as_slice()),
					None => Cow::default(),
				};
				let payload_offset = has_payload_offset(meta.class).then_some(extension.len());
				(extension, payload, payload_offset)
			}
			BcBody::LegacyMsg(legacy) => (vec![], Cow::Owned(legacy_body(legacy)?), None),
		};

		buf.put_u32_le(MAGIC_HEADER);
		buf.put_u32_le(meta.msg_id);
		buf.put_u32_le((extension.len() + payload.len()) as u32);
		buf.put_u8(meta.channel_id);
		buf.put_u8(meta.stream_type);
		buf.put_u16_le(meta.msg_num);
		buf.put_u16_le(meta.response_code);
		buf.put_u16_le(meta.class);
		if let Some(offset) = payload_offset {
			buf.put_u32_le(offset as u32);
		}
		buf.put_slice(&extension);
		buf.put_slice(&payload);
		Ok(buf)
	}
}

fn legacy_body(legacy: &LegacyMsg) -> Result<Vec<u8>, Error> {
	match legacy {
		LegacyMsg::LoginMsg { username, password } => {
			if username.len() != 32 || password.len() != 32 {
				let why = "the user name and password of a legacy login need 32 bytes each";
				return Err(Error::Encode(why.into()));
			}
			let mut body = [username.as_bytes(), password.as_bytes()].concat();
			// The camera expects a body of 1836 bytes.
			body.resize(1836, 0);
			Ok(body)
		}
		LegacyMsg::LoginUpgrade => Ok(vec![]),
		// The parser does not keep the bytes of these messages.
		LegacyMsg::UnknownMsg => Err(Error::Encode("unknown legacy message".into())),
	}
}

#[test]
fn test_legacy_login_roundtrip() {
	let context = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);

	let sample = include_bytes!("samples/model_sample_legacy_login.bin");
	let msg = Bc::deserialize(&context, &mut bytes::BytesMut::from(&sample[..])).unwrap();

	let ser_buf = msg
		.serialize(vec![], &EncryptionProtocol::BCEncrypt)
		.unwrap();
	let msg2 = Bc::deserialize(&context, &mut bytes::BytesMut::from(ser_buf.as_slice())).unwrap();
	assert_eq!(msg, msg2);
	assert_eq!(&sample[..], ser_buf.as_slice());
}

#[test]
fn legacy_login_rejects_short_username() {
	use super::model::LegacyMsg;
	let bc = Bc {
		meta: BcMeta {
			msg_id: 1,
			channel_id: 0,
			stream_type: 0,
			response_code: 0,
			msg_num: 0,
			class: 0x6514,
		},
		body: BcBody::LegacyMsg(LegacyMsg::LoginMsg {
			username: "x".repeat(16),
			password: "x".repeat(32),
		}),
	};
	let err = bc.serialize(vec![], &EncryptionProtocol::Unencrypted);
	assert!(err.is_err());
}

#[test]
fn legacy_login_upgrade_serialises_header_only() {
	use super::model::LegacyMsg;
	let bc = Bc {
		meta: BcMeta {
			msg_id: 1,
			channel_id: 0,
			stream_type: 0,
			response_code: 0,
			msg_num: 0,
			class: 0x6514,
		},
		body: BcBody::LegacyMsg(LegacyMsg::LoginUpgrade),
	};
	let bytes = bc
		.serialize(vec![], &EncryptionProtocol::Unencrypted)
		.expect("serialize ok");
	assert_eq!(bytes.len(), 20);
}
