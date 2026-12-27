use bytes::BytesMut;

use super::crypto::EncryptionProtocol;
use super::model::*;
use super::xml::*;

fn roundtrip_modern_meta(meta: BcMeta) {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let bc = Bc::new(meta, None, None);
	let encoded = bc
		.serialize(vec![], &EncryptionProtocol::Unencrypted)
		.expect("serialize");
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(encoded.as_slice()))
		.expect("deserialize roundtripped bc");
	assert_eq!(decoded.meta, bc.meta, "meta differs after round-trip");
	match decoded.body {
		BcBody::ModernMsg(ModernMsg {
			extension: None,
			payload: None,
		}) => {}
		other => panic!("expected empty ModernMsg, got {other:?}"),
	}
}

#[test]
fn bc_header_max_values_roundtrip() {
	roundtrip_modern_meta(BcMeta {
		msg_id: u32::MAX,
		channel_id: u8::MAX,
		stream_type: u8::MAX,
		response_code: u16::MAX,
		msg_num: u16::MAX,
		class: 0x0000, // must be a valid class (has payload offset)
	});
}

fn ptz_control_xml_payload() -> BcXml {
	BcXml {
		ptz_control: Some(PtzControl {
			version: "1.1".to_string(),
			channel_id: 0,
			speed: 32.0,
			command: "left".to_string(),
		}),
		..BcXml::default()
	}
}

#[test]
fn bc_payload_unencrypted_roundtrip_preserves_xml() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let meta = BcMeta {
		msg_id: MSG_ID_PTZ_CONTROL,
		channel_id: 0,
		stream_type: 0,
		response_code: 0,
		msg_num: 1,
		class: 0x0000,
	};
	let bc = Bc::new_from_xml(meta, ptz_control_xml_payload());
	let bytes = bc
		.serialize(vec![], &EncryptionProtocol::Unencrypted)
		.unwrap();
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice())).unwrap();
	match decoded.body {
		BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(BcXml {
				ptz_control: Some(pc),
				..
			})),
			..
		}) => {
			assert_eq!(pc.command, "left");
			assert!((pc.speed - 32.0).abs() < 0.0001);
		}
		other => panic!("expected ptz_control payload, got {other:?}"),
	}
}

#[test]
fn bc_payload_xor_encrypted_roundtrip_preserves_xml() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);
	let meta = BcMeta {
		msg_id: MSG_ID_PTZ_CONTROL,
		channel_id: 0,
		stream_type: 0,
		response_code: 0,
		msg_num: 2,
		class: 0x0000,
	};
	let bc = Bc::new_from_xml(meta, ptz_control_xml_payload());
	let bytes = bc
		.serialize(vec![], &EncryptionProtocol::BCEncrypt)
		.unwrap();
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice())).unwrap();
	match decoded.body {
		BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(BcXml {
				ptz_control: Some(pc),
				..
			})),
			..
		}) => {
			assert_eq!(pc.command, "left");
		}
		other => panic!("expected ptz_control payload, got {other:?}"),
	}
}

#[test]
fn bc_payload_aes_encrypted_roundtrip_preserves_xml() {
	let key: [u8; 16] = *b"bairelay_testkey";
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::aes(key));
	let meta = BcMeta {
		msg_id: MSG_ID_PTZ_CONTROL,
		channel_id: 0,
		stream_type: 0,
		response_code: 0,
		msg_num: 3,
		class: 0x0000,
	};
	let bc = Bc::new_from_xml(meta, ptz_control_xml_payload());
	let enc = EncryptionProtocol::aes(key);
	let bytes = bc.serialize(vec![], &enc).unwrap();
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice())).unwrap();
	match decoded.body {
		BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(BcXml {
				ptz_control: Some(pc),
				..
			})),
			..
		}) => {
			assert_eq!(pc.command, "left");
		}
		other => panic!("expected ptz_control payload, got {other:?}"),
	}
}

#[test]
fn bc_payload_full_aes_encrypted_roundtrip_preserves_xml() {
	let key: [u8; 16] = *b"bairelay_fullaes";
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::full_aes(key));
	let meta = BcMeta {
		msg_id: MSG_ID_PTZ_CONTROL,
		channel_id: 0,
		stream_type: 0,
		response_code: 0,
		msg_num: 4,
		class: 0x0000,
	};
	let bc = Bc::new_from_xml(meta, ptz_control_xml_payload());
	let enc = EncryptionProtocol::full_aes(key);
	let bytes = bc.serialize(vec![], &enc).unwrap();
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice())).unwrap();
	match decoded.body {
		BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(_)),
			..
		}) => {}
		other => panic!("expected BcXml payload, got {other:?}"),
	}
}

#[test]
fn bc_header_short_buffer_rejected() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);
	let mut buf =
		BytesMut::from(&b"\xF0\xDE\xBC\x0A\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"[..]);
	let result = Bc::deserialize(&ctx, &mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for 15-byte buf, got {other:?}"),
	}
}

#[test]
fn bc_header_empty_buffer_rejected() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);
	let mut buf = BytesMut::new();
	let result = Bc::deserialize(&ctx, &mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for empty buf, got {other:?}"),
	}
}

#[test]
fn bc_header_short_body_rejected() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let mut buf = BytesMut::new();
	// magic (LE 0x0abcdef0)
	buf.extend_from_slice(&0x0abcdef0u32.to_le_bytes());
	// msg_id = 1 (LOGIN)
	buf.extend_from_slice(&1u32.to_le_bytes());
	// body_len = 100
	buf.extend_from_slice(&100u32.to_le_bytes());
	// channel_id, stream_type
	buf.extend_from_slice(&[0u8, 0u8]);
	// msg_num
	buf.extend_from_slice(&0u16.to_le_bytes());
	// response_code
	buf.extend_from_slice(&0u16.to_le_bytes());
	// class = 0x0000 (modern, has payload_offset)
	buf.extend_from_slice(&0u16.to_le_bytes());
	// payload_offset = 0
	buf.extend_from_slice(&0u32.to_le_bytes());
	// ... but no body bytes. 24-byte header only.
	let result = Bc::deserialize(&ctx, &mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for truncated body, got {other:?}"),
	}
}

#[test]
fn bc_header_bad_magic_rejected() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::BCEncrypt);
	let mut buf = BytesMut::new();
	buf.extend_from_slice(&0xdeadbeefu32.to_le_bytes());
	// Long enough that the magic is what fails, not the length.
	buf.extend_from_slice(&[0u8; 24]);
	let result = Bc::deserialize(&ctx, &mut buf);
	match result {
		Err(_) => {}
		Ok(bc) => panic!("expected Err for bad magic, got Ok({bc:?})"),
	}
}

#[test]
fn bc_header_reversed_magic_accepted() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let mut buf = BytesMut::new();
	buf.extend_from_slice(&0x0fedcba0u32.to_le_bytes()); // MAGIC_HEADER_REV
	buf.extend_from_slice(&1u32.to_le_bytes()); // msg_id = LOGIN
	buf.extend_from_slice(&0u32.to_le_bytes()); // body_len = 0
	buf.extend_from_slice(&[0u8, 0u8]); // channel_id + stream_type
	buf.extend_from_slice(&0u16.to_le_bytes()); // msg_num
	buf.extend_from_slice(&0u16.to_le_bytes()); // response_code
	buf.extend_from_slice(&0u16.to_le_bytes()); // class = modern
	buf.extend_from_slice(&0u32.to_le_bytes()); // payload_offset = 0
	let bc = Bc::deserialize(&ctx, &mut buf).expect("reversed magic must parse");
	assert_eq!(bc.meta.msg_id, 1);
}

#[test]
fn bc_meta_to_meta_preserves_all_fields() {
	let meta = BcMeta {
		msg_id: MSG_ID_BATTERY_INFO,
		channel_id: 3,
		stream_type: 1,
		response_code: 200,
		msg_num: 17,
		class: 0x0000,
	};
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let bc = Bc::new(meta, None, None);
	let bytes = bc
		.serialize(vec![], &EncryptionProtocol::Unencrypted)
		.unwrap();
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice())).unwrap();
	assert_eq!(decoded.meta.msg_id, MSG_ID_BATTERY_INFO);
	assert_eq!(decoded.meta.channel_id, 3);
	assert_eq!(decoded.meta.stream_type, 1);
	assert_eq!(decoded.meta.response_code, 200);
	assert_eq!(decoded.meta.msg_num, 17);
	assert_eq!(decoded.meta.class, 0x0000);
}

#[test]
fn bc_legacy_class_no_payload_offset_roundtrip() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let meta = BcMeta {
		msg_id: 9999, // unknown msg_id so we fall through to UnknownMsg
		channel_id: 0,
		stream_type: 0,
		response_code: 0,
		msg_num: 0,
		class: 0x6514,
	};
	let bc = Bc {
		meta,
		body: BcBody::LegacyMsg(LegacyMsg::LoginUpgrade),
	};
	let bytes = bc
		.serialize(vec![], &EncryptionProtocol::Unencrypted)
		.unwrap();
	let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice())).unwrap();
	assert_eq!(decoded.meta.class, 0x6514);
	matches!(decoded.body, BcBody::LegacyMsg(_));
}
