use bytes::BytesMut;

use super::crypto::EncryptionProtocol;
use super::model::*;
use super::xml::*;

#[test]
fn bc_payload_round_trips_under_every_cipher() {
	for cipher in [
		EncryptionProtocol::Unencrypted,
		EncryptionProtocol::BCEncrypt,
		EncryptionProtocol::aes(*b"bairelay_testkey"),
		EncryptionProtocol::full_aes(*b"bairelay_fullaes"),
	] {
		let bc = ptz_control();
		let bytes = bc.serialize(vec![], &cipher).unwrap();
		let ctx = BcContext::new_with_encryption(cipher.clone());
		let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice()));
		assert_eq!(decoded.unwrap(), bc, "{cipher:?}");
	}
}

fn ptz_control() -> Bc {
	Bc::new_from_xml(
		BcMeta {
			msg_id: MSG_ID_PTZ_CONTROL,
			channel_id: 0,
			stream_type: 0,
			response_code: 0,
			msg_num: 1,
			class: 0x0000,
		},
		BcXml {
			ptz_control: Some(PtzControl {
				version: "1.1".to_string(),
				channel_id: 0,
				speed: 32.0,
				command: "left".to_string(),
			}),
			..BcXml::default()
		},
	)
}

#[test]
fn every_strict_prefix_of_a_message_is_incomplete() {
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let bytes = ptz_control()
		.serialize(vec![], &EncryptionProtocol::Unencrypted)
		.unwrap();
	for len in 0..bytes.len() {
		let mut buf = BytesMut::from(&bytes[..len]);
		let result = Bc::deserialize(&ctx, &mut buf);
		assert!(
			matches!(result, Err(crate::Error::NomIncomplete(_))),
			"{len} bytes: {result:?}"
		);
		assert_eq!(buf.len(), len, "the buffer stays as it is");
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
	let ctx = BcContext::new_with_encryption(EncryptionProtocol::Unencrypted);
	let battery = || BcMeta {
		msg_id: MSG_ID_BATTERY_INFO,
		channel_id: 3,
		stream_type: 1,
		response_code: 200,
		msg_num: 17,
		class: 0x0000,
	};
	let max = || BcMeta {
		msg_id: u32::MAX,
		channel_id: u8::MAX,
		stream_type: u8::MAX,
		response_code: u16::MAX,
		msg_num: u16::MAX,
		class: 0x0000, // must be a valid class (has payload offset)
	};
	for meta in [battery, max] {
		let bytes = Bc::new(meta(), None, None)
			.serialize(vec![], &EncryptionProtocol::Unencrypted)
			.unwrap();
		let decoded = Bc::deserialize(&ctx, &mut BytesMut::from(bytes.as_slice()));
		assert_eq!(decoded.unwrap(), Bc::new(meta(), None, None));
	}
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
	assert!(matches!(decoded.body, BcBody::LegacyMsg(_)));
}
