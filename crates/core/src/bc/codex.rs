use crate::bc::model::*;
use crate::bc::xml::*;
use crate::{Credentials, Error, Result};
use bytes::BytesMut;
use nom::AsBytes;
use tokio_util::codec::{Decoder, Encoder};

pub(crate) struct BcCodex {
	pub(crate) context: BcContext,
	/// sigV3 only: `(msg_num, key, iv)` of the signed login. A `200` reply to that `msg_num` switches
	/// the session to FullAes; any other reply to it clears this.
	pending_session_aes: Option<(u16, [u8; 16], [u8; 16])>,
	/// The session key is made from the password. Only then may the logout carry the password: the
	/// other side picks the cipher, and can pick again.
	password_keyed: bool,
}

impl BcCodex {
	pub(crate) fn new_with_debug(credentials: Credentials) -> Self {
		let mut context = BcContext::new(credentials);

		context.debug_on();
		Self {
			context,
			pending_session_aes: None,
			password_keyed: false,
		}
	}
	pub(crate) fn new(credentials: Credentials) -> Self {
		Self {
			context: BcContext::new(credentials),
			pending_session_aes: None,
			password_keyed: false,
		}
	}
}

impl Encoder<Bc> for BcCodex {
	type Error = Error;

	fn encode(&mut self, mut item: Bc, dst: &mut BytesMut) -> Result<()> {
		const BC_ENCRYPTED: EncryptionProtocol = EncryptionProtocol::BCEncrypt;
		let buf: Vec<u8> = Default::default();
		// A sigV3 login has no prior encryption negotiation: it and its reply travel as BCEncrypt.
		// Only a signed login carries `publicKey`.
		let signed_login_aes = match &item.body {
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::BcXml(BcXml {
					login_user: Some(lu),
					..
				})),
				..
			}) if lu.public_key.is_some() => Some(lu.session_aes),
			_ => None,
		};
		if let Some(session_aes) = signed_login_aes {
			self.context.set_encrypted(EncryptionProtocol::BCEncrypt);
			self.password_keyed = false;
			self.pending_session_aes = session_aes.map(|(k, iv)| (item.meta.msg_num, k, iv));
		}
		if !self.password_keyed
			&& item.meta.msg_id == MSG_ID_LOGOUT
			&& let BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::BcXml(BcXml {
					login_user: Some(user),
					..
				})),
				..
			}) = &mut item.body
		{
			user.password.clear();
		}
		// `msg_num` wraps: a stale binary entry must not turn the XML reply to a new request into bytes.
		self.context.binary_off(item.meta.msg_id, item.meta.msg_num);
		// The login message is never sent above BCEncrypt, even once AES is negotiated (seen on the wire).
		let enc_protocol: &EncryptionProtocol = match self.context.get_encrypted() {
			EncryptionProtocol::Aes(_) | EncryptionProtocol::FullAes(_)
				if item.meta.msg_id == 1 =>
			{
				&BC_ENCRYPTED
			}
			n => n,
		};
		let buf = item.serialize(buf, enc_protocol)?;
		dst.extend_from_slice(buf.as_slice());
		Ok(())
	}
}

impl Decoder for BcCodex {
	type Item = Bc;
	type Error = Error;

	fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>> {
		match self.decode(buf)? {
			Some(frame) => Ok(Some(frame)),
			None => {
				if buf.is_empty() {
					Ok(None)
				} else {
					log::debug!(
						"bytes remaining on BC stream: {:X?}",
						buf.as_bytes().chunks(25).next()
					);
					Ok(None)
				}
			}
		}
	}

	fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>> {
		let bc = Bc::deserialize(&self.context, src);
		let bc = match bc {
			Ok(bc) => bc,
			Err(Error::NomIncomplete(_)) => return Ok(None),
			Err(e) => return Err(e),
		};
		if let Some((msg_num, key, iv)) = self.pending_session_aes
			&& bc.meta.msg_id == 1
			&& bc.meta.msg_num == msg_num
		{
			if bc.meta.response_code == 200 {
				self.context
					.set_encrypted(EncryptionProtocol::full_aes_with_iv(key, iv));
				self.password_keyed = false;
			}
			self.pending_session_aes = None;
		}
		if let Bc {
			meta: BcMeta {
				msg_id: 1,
				response_code,
				..
			},
			body:
				BcBody::ModernMsg(ModernMsg {
					payload:
						Some(BcPayloads::BcXml(BcXml {
							encryption: Some(Encryption { nonce, .. }),
							..
						})),
					..
				}),
		} = &bc
			&& response_code >> 8 == 0xdd
		{
			let encryption_protocol_byte = (response_code & 0xff) as usize;
			match encryption_protocol_byte {
				0x00 => self.context.set_encrypted(EncryptionProtocol::Unencrypted),
				0x01 => self.context.set_encrypted(EncryptionProtocol::BCEncrypt),
				0x02 => self.context.set_encrypted(EncryptionProtocol::aes(
					self.context.credentials.make_aeskey(nonce),
				)),
				0x03 | 0x12 => self.context.set_encrypted(EncryptionProtocol::full_aes(
					self.context.credentials.make_aeskey(nonce),
				)),
				_ => {
					return Err(Error::UnknownEncryption(encryption_protocol_byte));
				}
			}
			self.password_keyed = matches!(encryption_protocol_byte, 0x02 | 0x03 | 0x12);
		}

		if let BcBody::ModernMsg(ModernMsg {
			extension: Some(Extension {
				binary_data: Some(on_off),
				..
			}),
			..
		}) = bc.body
		{
			if on_off == 0 {
				self.context.binary_off(bc.meta.msg_id, bc.meta.msg_num);
			} else {
				self.context.binary_on(bc.meta.msg_id, bc.meta.msg_num);
			}
		}

		Ok(Some(bc))
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bytes::BytesMut;

	fn empty_creds() -> Credentials {
		Credentials::new("", None::<String>)
	}

	fn meta_login(response_code: u16) -> BcMeta {
		BcMeta {
			msg_id: 1,
			channel_id: 0,
			stream_type: 0,
			response_code,
			msg_num: 0,
			class: 0x6614,
		}
	}

	fn encryption_reply(response_code: u16) -> BytesMut {
		// 0xdd00 is the only offer that the decoder reads as plain text.
		let cipher = match response_code {
			0xdd00 => EncryptionProtocol::Unencrypted,
			_ => EncryptionProtocol::BCEncrypt,
		};
		let bytes = Bc::new_from_xml(
			meta_login(response_code),
			BcXml {
				encryption: Some(Encryption {
					nonce: "AB".to_string(),
					..Default::default()
				}),
				..Default::default()
			},
		)
		.serialize(vec![], &cipher)
		.unwrap();
		BytesMut::from(bytes.as_slice())
	}

	/// A push of the camera, with a payload that parses as XML
	fn push(extension: Option<Extension>) -> Bc {
		Bc::new(
			BcMeta {
				msg_id: MSG_ID_MOTION,
				channel_id: 0,
				stream_type: 0,
				response_code: 200,
				msg_num: 9,
				class: 0x6414,
			},
			extension,
			Some(BcPayloads::BcXml(BcXml {
				link_type: Some(LinkType {
					link_type: "LAN".to_string(),
				}),
				..Default::default()
			})),
		)
	}

	#[test]
	fn login_reply_negotiates_the_session_cipher() {
		let credentials = Credentials::new("admin", Some("secret"));
		let key = credentials.make_aeskey("AB");
		let argus2_key = credentials.make_aeskey("0-AhnEZyUg6eKrJFIWgXPF");
		for (code, session) in [
			(0xdd00, EncryptionProtocol::Unencrypted),
			(0xdd01, EncryptionProtocol::BCEncrypt),
			(0xdd02, EncryptionProtocol::aes(key)),
			(0xdd03, EncryptionProtocol::full_aes(argus2_key)),
			(0xdd12, EncryptionProtocol::full_aes(key)),
		] {
			let mut reply = match code {
				0xdd03 => BytesMut::from(&include_bytes!("samples/battery_enc.bin")[..]),
				_ => encryption_reply(code),
			};
			let mut codex = BcCodex::new(credentials.clone());
			codex
				.context
				.set_encrypted(EncryptionProtocol::aes([7u8; 16]));
			codex.decode(&mut reply).expect("decode");
			let wire = push(None).serialize(vec![], &session).unwrap();
			let got = codex.decode(&mut BytesMut::from(wire.as_slice()));
			assert_eq!(got.unwrap(), Some(push(None)), "{code:#x}");
			// `Aes` and `FullAes` differ only for binary payloads.
			let got = std::mem::discriminant(codex.context.get_encrypted());
			assert_eq!(got, std::mem::discriminant(&session), "{code:#x}");
		}
		// Without 0xdd the code offers no cipher.
		let mut codex = BcCodex::new(credentials.clone());
		codex.context.set_encrypted(EncryptionProtocol::BCEncrypt);
		codex.decode(&mut encryption_reply(200)).expect("code 200");
		let got = codex.context.get_encrypted();
		assert!(matches!(got, EncryptionProtocol::BCEncrypt), "{got:?}");

		let got = BcCodex::new(credentials).decode(&mut encryption_reply(0xdd0a));
		assert!(
			matches!(got, Err(Error::UnknownEncryption(0x0a))),
			"{got:?}"
		);
	}

	#[test]
	fn decode_eof_returns_only_a_complete_message() {
		let wire = push(None)
			.serialize(vec![], &EncryptionProtocol::Unencrypted)
			.unwrap();
		for (len, want) in [(0, None), (3, None), (wire.len(), Some(push(None)))] {
			let mut buf = BytesMut::from(&wire[..len]);
			let got = BcCodex::new(empty_creds()).decode_eof(&mut buf);
			assert_eq!(got.expect("decode_eof ok"), want, "{len} bytes");
		}
	}

	#[test]
	fn login_is_always_sent_with_bcencrypt() {
		let login = || {
			let login_user = LoginUser {
				user_name: "admin".to_string(),
				..Default::default()
			};
			let xml = BcXml {
				login_user: Some(login_user),
				..Default::default()
			};
			Bc::new_from_xml(meta_login(0), xml)
		};
		let want = login().serialize(vec![], &EncryptionProtocol::BCEncrypt);
		let want = want.unwrap();
		for session in [
			EncryptionProtocol::BCEncrypt,
			EncryptionProtocol::aes([7u8; 16]),
			EncryptionProtocol::full_aes([7u8; 16]),
		] {
			let mut codex = BcCodex::new(empty_creds());
			codex.context.set_encrypted(session.clone());
			let mut wire = BytesMut::new();
			codex.encode(login(), &mut wire).expect("encode ok");
			assert_eq!(&wire[..], &want[..], "{session:?}");
			// The camera answers it with the same cipher.
			let got = codex.decode(&mut wire).expect("decode ok");
			assert_eq!(got, Some(login()), "{session:?}");
		}
	}

	#[test]
	fn binary_mode_follows_the_camera_and_ends_with_a_new_request() {
		let mut codex = BcCodex::new(empty_creds());
		// Whether the push comes out as binary; `binaryData` is what its extension says.
		let is_binary = |codex: &mut BcCodex, binary_data: Option<u32>| {
			let extension = binary_data.map(|_| Extension {
				binary_data,
				..Default::default()
			});
			let wire = push(extension)
				.serialize(vec![], &EncryptionProtocol::Unencrypted)
				.unwrap();
			let got = codex.decode(&mut BytesMut::from(wire.as_slice()));
			let BcBody::ModernMsg(msg) = got.expect("decode ok").expect("some").body else {
				panic!("legacy message");
			};
			matches!(msg.payload, Some(BcPayloads::Binary(_)))
		};
		assert!(!is_binary(&mut codex, None), "at the start");

		is_binary(&mut codex, Some(1));
		assert!(is_binary(&mut codex, None), "after binaryData=1");
		// A request with the id and the number of the push.
		codex.encode(push(None), &mut BytesMut::new()).unwrap();
		assert!(!is_binary(&mut codex, None), "after a new request");

		is_binary(&mut codex, Some(1));
		is_binary(&mut codex, Some(0));
		assert!(!is_binary(&mut codex, None), "after binaryData=0");
	}

	#[test]
	fn a_new_request_ends_binary_mode_in_a_capture_too() {
		use crate::pcap_decode_api::{Direction, Session};

		let mut session = Session::new(empty_creds());
		let binary = Extension {
			binary_data: Some(1),
			..Default::default()
		};
		let mut got = vec![];
		for (direction, message) in [
			(Direction::CameraToClient, push(Some(binary))),
			// A request with the id and the number of the push.
			(Direction::ClientToCamera, push(None)),
			(Direction::CameraToClient, push(None)),
		] {
			let wire = message
				.serialize(vec![], &EncryptionProtocol::Unencrypted)
				.unwrap();
			session
				.feed_tcp_payload(direction, &wire, |message| got.push(message.bc))
				.expect("decode ok");
		}
		assert_eq!(got.last(), Some(&push(None)));
	}

	fn signed_login(msg_num: u16, key: [u8; 16], iv: [u8; 16]) -> Bc {
		Bc::new_from_xml(
			BcMeta {
				msg_id: 1,
				channel_id: 0,
				stream_type: 0,
				response_code: 0,
				msg_num,
				class: 0x0000,
			},
			BcXml {
				login_user: Some(LoginUser {
					version: "1.1".to_string(),
					user_name: "u".to_string(),
					public_key: Some("PK".to_string()),
					session_aes: Some((key, iv)),
					..Default::default()
				}),
				..Default::default()
			},
		)
	}

	fn login_reply(msg_num: u16, response_code: u16) -> BytesMut {
		// A login reply is BCEncrypt whatever the session state.
		let bytes = Bc::new_from_xml(
			BcMeta {
				msg_id: 1,
				channel_id: 0,
				stream_type: 0,
				response_code,
				msg_num,
				class: 0x6614,
			},
			BcXml::default(),
		)
		.serialize(vec![], &EncryptionProtocol::BCEncrypt)
		.unwrap();
		BytesMut::from(bytes.as_slice())
	}

	/// The password in the logout that the other side reads
	fn logout_password(codex: &mut BcCodex) -> String {
		let logout = Bc::new_from_xml(
			BcMeta {
				msg_id: MSG_ID_LOGOUT,
				channel_id: 0,
				stream_type: 0,
				response_code: 0,
				msg_num: 1,
				class: 0x6414,
			},
			BcXml {
				login_user: Some(LoginUser {
					user_name: "admin".to_string(),
					password: "secret".to_string(),
					..Default::default()
				}),
				..Default::default()
			},
		);
		let mut wire = BytesMut::new();
		codex.encode(logout, &mut wire).expect("encode");
		let peer = BcContext::new_with_encryption(codex.context.get_encrypted().clone());
		match Bc::deserialize(&peer, &mut wire).expect("decode").body {
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::BcXml(BcXml {
					login_user: Some(user),
					..
				})),
				..
			}) => {
				assert_eq!(user.user_name, "admin");
				user.password
			}
			other => panic!("no LoginUser in {other:?}"),
		}
	}

	#[test]
	fn logout_carries_the_password_only_under_a_key_made_from_it() {
		for (replies, want) in [
			(&[0xdd01][..], ""),
			(&[0xdd02, 0xdd01], ""),
			(&[0xdd02], "secret"),
			(&[0xdd03], "secret"),
			(&[0xdd12], "secret"),
		] {
			let mut codex = BcCodex::new(Credentials::new("admin", Some("secret")));
			for code in replies {
				codex.decode(&mut encryption_reply(*code)).expect("decode");
			}
			assert_eq!(logout_password(&mut codex), want, "after {replies:x?}");
		}
	}

	#[test]
	fn sigv3_encode_arms_pending_with_msg_num() {
		let mut codex = BcCodex::new(empty_creds());
		let (key, iv) = ([1u8; 16], [2u8; 16]);
		let mut dst = BytesMut::new();
		codex.decode(&mut encryption_reply(0xdd02)).expect("decode");
		codex.encode(signed_login(42, key, iv), &mut dst).unwrap();
		assert_eq!(codex.pending_session_aes, Some((42, key, iv)));
		// A 200 that arrives before the login goes out is taken as its reply: BCEncrypt stays.
		assert_eq!(logout_password(&mut codex), "");
	}

	#[test]
	fn sigv3_matching_200_reply_switches_to_full_aes() {
		let mut codex = BcCodex::new(empty_creds());
		let (key, iv) = ([3u8; 16], [4u8; 16]);
		let mut dst = BytesMut::new();
		codex.encode(signed_login(42, key, iv), &mut dst).unwrap();
		// Nothing stops the other side from sending this before its 200.
		codex.decode(&mut encryption_reply(0xdd02)).expect("decode");
		let _ = codex.decode(&mut login_reply(42, 200)).expect("decode");
		let session = EncryptionProtocol::full_aes_with_iv(key, iv);
		let wire = push(None).serialize(vec![], &session).unwrap();
		let got = codex.decode(&mut BytesMut::from(wire.as_slice()));
		assert_eq!(got.unwrap(), Some(push(None)));
		let got = codex.context.get_encrypted();
		assert!(matches!(got, EncryptionProtocol::FullAes(_)), "{got:?}");
		assert!(codex.pending_session_aes.is_none());
		assert_eq!(logout_password(&mut codex), "");
	}

	#[test]
	fn sigv3_non_200_reply_disarms_without_switching() {
		let mut codex = BcCodex::new(empty_creds());
		let mut dst = BytesMut::new();
		codex
			.encode(signed_login(7, [1u8; 16], [2u8; 16]), &mut dst)
			.unwrap();
		let _ = codex.decode(&mut login_reply(7, 417)).expect("decode");
		assert!(matches!(
			codex.context.get_encrypted(),
			EncryptionProtocol::BCEncrypt
		));
		assert!(codex.pending_session_aes.is_none());
	}

	#[test]
	fn sigv3_switch_ignores_mismatched_msg_num() {
		let mut codex = BcCodex::new(empty_creds());
		let (key, iv) = ([1u8; 16], [2u8; 16]);
		let mut dst = BytesMut::new();
		codex.encode(signed_login(7, key, iv), &mut dst).unwrap();
		let _ = codex.decode(&mut login_reply(9, 200)).expect("decode");
		assert!(matches!(
			codex.context.get_encrypted(),
			EncryptionProtocol::BCEncrypt
		));
		assert_eq!(codex.pending_session_aes, Some((7, key, iv)));
	}
}
