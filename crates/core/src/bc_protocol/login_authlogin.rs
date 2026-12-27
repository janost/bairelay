//! Camera-local `getAccesskey` + `authLogin`: a challenge-response login with the camera password,
//! which some new battery firmware offers. Unlike sigV3 it needs no cloud token.
//! Reverse-engineered from the official app (`BaichuanDevice.cpp`, authCodeLogin).

use super::credentials::Credentials;
use super::{Error, Truncate, md5_string};
use crate::bc::crypto::EncryptionProtocol;
use base64::Engine as _;

const B64: base64::engine::general_purpose::GeneralPurpose =
	base64::engine::general_purpose::STANDARD;

/// The challenge holds two NUL-terminated base64 tokens, one per slot.
pub(crate) const CHALLENGE_SLOT: usize = 0x40;

/// Proves the password in the `getAccesskey` step, like the `<password>` of a normal login.
pub(crate) fn auth_code(password: &str, nonce: &str) -> String {
	md5_string(&format!("{}{}", password, nonce), Truncate)
}

pub(crate) fn parse_challenge(payload: &[u8]) -> Option<(String, String)> {
	let slot = |off: usize| -> Option<String> {
		let end = (off + CHALLENGE_SLOT).min(payload.len());
		let raw = payload.get(off..end)?;
		let s: String = raw
			.iter()
			.take_while(|&&b| b != 0)
			.map(|&b| b as char)
			.collect();
		let s = s.trim().to_string();
		if s.is_empty() { None } else { Some(s) }
	};
	Some((slot(0)?, slot(CHALLENGE_SLOT)?))
}

pub(crate) fn decrypt_token(b64: &str, creds: &Credentials, nonce: &str) -> Result<String, Error> {
	let ct = B64
		.decode(b64.trim())
		.map_err(|_| Error::Other("authLogin: challenge token not valid base64"))?;
	let key = creds.make_aeskey(nonce);
	let pt = EncryptionProtocol::aes(key).decrypt(0, &ct);
	let s = String::from_utf8_lossy(&pt);
	Ok(s.trim_end_matches('\0').trim().to_string())
}

/// `userName` from the first token, `password` from the second.
pub(crate) fn authlogin_field(decrypted_token: &str, nonce: &str) -> String {
	md5_string(&format!("{}{}", decrypted_token, nonce), Truncate)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn auth_code_matches_legacy_password_formula() {
		let nonce = "abc123nonce";
		let got = auth_code("hunter2", nonce);
		let want = md5_string(&format!("{}{}", "hunter2", nonce), Truncate);
		assert_eq!(got, want);
		assert_eq!(got.len(), 31);
	}

	#[test]
	fn parse_challenge_extracts_two_nul_terminated_slots() {
		let mut buf = vec![0u8; 0x80];
		buf[..5].copy_from_slice(b"AAAA=");
		buf[0x40..0x45].copy_from_slice(b"BBBB=");
		let (a, b) = parse_challenge(&buf).expect("two tokens");
		assert_eq!(a, "AAAA=");
		assert_eq!(b, "BBBB=");
	}

	#[test]
	fn parse_challenge_rejects_short_or_empty() {
		assert!(parse_challenge(&[]).is_none());
		assert!(parse_challenge(&[0u8; 0x80]).is_none()); // both slots empty
		let mut only_first = vec![0u8; 0x80];
		only_first[..3].copy_from_slice(b"AAA");
		assert!(parse_challenge(&only_first).is_none()); // slot 1 empty
	}

	#[test]
	fn decrypt_token_roundtrips_against_make_aeskey() {
		let creds = Credentials::new("admin", Some("s3cret"));
		let nonce = "noncenoncenonce";
		let key = creds.make_aeskey(nonce);
		let plain = b"TOKEN-ABCDEF";
		let ct = EncryptionProtocol::aes(key).encrypt(0, plain);
		let b64 = B64.encode(ct);
		let got = decrypt_token(&b64, &creds, nonce).expect("decrypts");
		assert_eq!(got, "TOKEN-ABCDEF");
	}

	#[test]
	fn decrypt_token_rejects_bad_base64() {
		let creds = Credentials::new("admin", Some("s3cret"));
		let err = decrypt_token("not valid base64!!!", &creds, "n").unwrap_err();
		assert!(matches!(err, Error::Other(_)));
	}

	#[test]
	fn authlogin_field_is_md5_token_nonce_truncated() {
		let got = authlogin_field("TOKEN-A", "noncexyz");
		assert_eq!(got, md5_string("TOKEN-Anoncexyz", Truncate));
		assert_eq!(got.len(), 31);
	}
}
