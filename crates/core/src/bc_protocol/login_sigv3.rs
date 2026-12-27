//! sigV3 / ECDHE login crypto for newer Reolink firmware.
//!
//! Newer battery-camera firmware rejects the legacy plain-MD5 modern
//! login (response_code 406) and instead negotiates an X25519 ECDHE
//! handshake ("sigV3"). The camera advertises its ephemeral public key
//! in the `<Encryption><ECDHE>` block of its (unauthenticated) login
//! reply; the client generates its own X25519 key and sends, on top of
//! the legacy login fields, its public key plus an AES-encrypted proof
//! (`cipherContent`).
//!
//! Two separate things are proven. The PASSWORD is proven via the
//! unchanged legacy `<password>` = `md5(password+nonce)` field the login
//! still carries — the firmware did not change the password hash, it just
//! additionally requires the ECDHE layer. The ECDHE SESSION BINDING is the
//! `cipherContent`: AES-encrypted under a key derived from `PBKDF2(nonce,
//! salt = X25519 shared secret)`. Both sides compute that from public
//! values (nonce + ECDH), so it does NOT prove the password; it proves we
//! hold the private key for the `publicKey` we sent (anti-replay/MITM).
//!
//! This is fully camera-local: the camera's ECDHE material rides its
//! unauthenticated Encryption reply, and nothing here needs a Reolink
//! cloud account. Construction recovered by reverse-engineering the
//! official app (`BaichuanDevice::signatureLoginV3`).

use base64::Engine as _;
use cfb_mode::cipher::KeyIvInit;
use rand::TryRng;
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};

use super::Error;

/// The camera's public key and iterations from a handshake `pl` line, if it says `P2=v3`.
pub(crate) fn parse_pl(pl: &str) -> Option<(String, u32)> {
	let mut is_v3 = false;
	let mut pubkey: Option<String> = None;
	let mut iters: Option<u32> = None;
	for field in pl.split([',', ';']) {
		if let Some((k, v)) = field.split_once('=') {
			match k.trim() {
				"P2" => is_v3 = v.trim() == "v3",
				"P4" => pubkey = Some(v.trim().to_string()),
				"P6" => iters = v.trim().parse().ok(),
				_ => {}
			}
		}
	}
	if is_v3 {
		Some((pubkey?, iters.unwrap_or(1000)))
	} else {
		None
	}
}

// Like the app's `AES_cfb128_encrypt`; not CBC.
type Aes128CfbEnc = cfb_mode::Encryptor<aes::Aes128>;
const B64: base64::engine::general_purpose::GeneralPurpose =
	base64::engine::general_purpose::STANDARD;

pub(crate) struct Sigv3Extras {
	/// base64 of our ephemeral X25519 public key.
	pub public_key: String,
	/// base64 of `AES-128-CFB-128(cipherContent-JSON)`.
	pub cipher_content: String,
	/// `PBKDF2(nonce, shared, iters)[0..16]`. The camera switches to FullAes with this key and
	/// IV right after the login.
	pub session_key: [u8; 16],
	/// Bytes `[16..32]` of the same output, not the fixed BCEncrypt IV.
	pub session_iv: [u8; 16],
}

/// Build the extras from the camera's `nonce` and `<ECDHE>` offer.
pub(crate) fn build_sigv3_extras(
	nonce: &str,
	camera_public_b64: &str,
	iterations: u32,
	unix_time: i64,
	token_p: &str,
	token_s: &str,
) -> Result<Sigv3Extras, Error> {
	// Camera-supplied: 0 breaks the KDF, a huge value burns CPU. Real cameras send 1000.
	if !(1..=1_000_000).contains(&iterations) {
		return Err(Error::Other(
			"sigV3: camera ECDHE iterations out of sane range (expected 1..=1_000_000)",
		));
	}

	let cam_pub_bytes = B64
		.decode(camera_public_b64.trim())
		.map_err(|_| Error::Other("sigV3: camera publicKey not valid base64"))?;
	let cam_pub: [u8; 32] = cam_pub_bytes
		.as_slice()
		.try_into()
		.map_err(|_| Error::Other("sigV3: camera publicKey not 32 bytes"))?;

	let mut sk_bytes = [0u8; 32];
	rand::rngs::SysRng
		.try_fill_bytes(&mut sk_bytes)
		.map_err(|_| Error::Other("sigV3: OS random source unavailable"))?;
	let our_secret = StaticSecret::from(sk_bytes);
	let our_public = PublicKey::from(&our_secret);

	// Used raw, without a hash, like the app.
	let shared = our_secret.diffie_hellman(&PublicKey::from(cam_pub));

	// The app copies at most 31 bytes of the nonce into a zeroed 32-byte buffer.
	let mut kdf_buf = [0u8; 32];
	let nb = nonce.as_bytes();
	let n = nb.len().min(31);
	kdf_buf[..n].copy_from_slice(&nb[..n]);
	let mut derived = [0u8; 32];
	pbkdf2::pbkdf2_hmac::<Sha256>(&kdf_buf, shared.as_bytes(), iterations, &mut derived);
	let (key, iv) = derived.split_at(16);

	let json = format!(
		r#"{{"nonce":"{}","clientTime":{},"token":{{"p":"{}","s":"{}"}}}}"#,
		json_escape(nonce),
		unix_time,
		json_escape(token_p),
		json_escape(token_s)
	);

	let mut ct = json.clone().into_bytes();
	Aes128CfbEnc::new_from_slices(key, iv)
		.map_err(|_| Error::Other("sigV3: derived AES key/IV not 16 bytes"))?
		.encrypt(&mut ct);

	// Always 16 bytes; the error cannot occur.
	let session_key: [u8; 16] = key
		.try_into()
		.map_err(|_| Error::Other("sigV3: derived key half not 16 bytes"))?;
	let session_iv: [u8; 16] = iv
		.try_into()
		.map_err(|_| Error::Other("sigV3: derived iv half not 16 bytes"))?;
	let extras = Sigv3Extras {
		public_key: B64.encode(our_public.as_bytes()),
		cipher_content: B64.encode(&ct),
		session_key,
		session_iv,
	};

	// Key material only as 4-byte fingerprints.
	log::info!(
		"sigV3: built login extras (iterations={iterations}, cipherContent_len={})",
		ct.len()
	);
	log::debug!(
		"sigV3: our_public(b64)={} cam_public(b64)={} shared_fp={:02x?} derived_fp={:02x?}",
		extras.public_key,
		camera_public_b64.trim(),
		fp(shared.as_bytes()),
		fp(&derived),
	);
	log::trace!("sigV3: cipherContent plaintext = {json}");

	Ok(extras)
}

fn fp(b: &[u8]) -> [u8; 4] {
	let mut o = [0u8; 4];
	o.copy_from_slice(&b[..4]);
	o
}

fn json_escape(s: &str) -> String {
	s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
	use super::*;

	fn unhex(s: &str) -> Vec<u8> {
		(0..s.len())
			.step_by(2)
			.map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
			.collect()
	}

	#[test]
	fn x25519_matches_rfc7748_vector() {
		// RFC 7748 section 6.1.
		let scalar = unhex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a");
		let u = unhex("de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f");
		let expect = unhex("4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742");
		let sk = StaticSecret::from(<[u8; 32]>::try_from(scalar.as_slice()).unwrap());
		let pk = PublicKey::from(<[u8; 32]>::try_from(u.as_slice()).unwrap());
		assert_eq!(
			sk.diffie_hellman(&pk).as_bytes().as_slice(),
			expect.as_slice()
		);
	}

	#[test]
	fn pbkdf2_hmac_sha256_matches_known_vector() {
		let mut out = [0u8; 32];
		pbkdf2::pbkdf2_hmac::<Sha256>(b"password", b"salt", 1, &mut out);
		assert_eq!(
			out.to_vec(),
			unhex("120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b")
		);
	}

	#[test]
	fn aes128_cfb128_roundtrips_and_preserves_length() {
		let key = unhex("000102030405060708090a0b0c0d0e0f");
		let iv = unhex("101112131415161718191a1b1c1d1e1f");
		let pt = b"hello sigv3 proof"; // 17 bytes (not block-aligned)
		let mut buf = pt.to_vec();
		Aes128CfbEnc::new_from_slices(&key, &iv)
			.unwrap()
			.encrypt(&mut buf);
		assert_eq!(buf.len(), pt.len(), "CFB must not pad");
		assert_ne!(&buf, pt, "must actually encrypt");
		cfb_mode::Decryptor::<aes::Aes128>::new_from_slices(&key, &iv)
			.unwrap()
			.decrypt(&mut buf);
		assert_eq!(&buf, pt, "CFB decrypt must recover plaintext");
	}

	#[test]
	fn build_extras_is_deterministic_in_shape() {
		let cam_pub_b64 = B64.encode(unhex(
			"de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f",
		));
		let nonce = "6a2da8d0-IuDIFGJQenDTaXFxRm7w";
		let e = build_sigv3_extras(nonce, &cam_pub_b64, 1000, 1_700_000_000, "", "").unwrap();
		assert_eq!(B64.decode(&e.public_key).unwrap().len(), 32);
		let ct = B64.decode(&e.cipher_content).unwrap();
		let json = format!(
			r#"{{"nonce":"{nonce}","clientTime":{},"token":{{"p":"","s":""}}}}"#,
			1_700_000_000
		);
		assert_eq!(ct.len(), json.len());
	}

	#[test]
	fn rejects_bad_camera_pubkey() {
		assert!(build_sigv3_extras("pw", "not base64!!", 1000, 0, "", "").is_err());
		assert!(build_sigv3_extras("pw", &B64.encode([0u8; 16]), 1000, 0, "", "").is_err());
	}

	#[test]
	fn rejects_out_of_range_iterations() {
		let cam = B64.encode(unhex(
			"de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f",
		));
		assert!(build_sigv3_extras("pw", &cam, 0, 0, "", "").is_err());
		assert!(build_sigv3_extras("pw", &cam, 2_000_000, 0, "", "").is_err());
		assert!(build_sigv3_extras("pw", &cam, 1000, 0, "", "").is_ok());
	}

	#[test]
	fn parse_pl_extracts_pubkey_and_iterations() {
		let pl = "V=1;C=2,N=6,P1=59,P2=v3,P3=X25519,\
		          P4=FkTDv8H1jQKkU/nZkWPfxT8A7JArl7OqWwNQ4jerHCw=,P5=sig,P6=1000;";
		let (pk, iters) = parse_pl(pl).expect("valid v3 pl");
		assert_eq!(pk, "FkTDv8H1jQKkU/nZkWPfxT8A7JArl7OqWwNQ4jerHCw=");
		assert_eq!(iters, 1000);
	}

	#[test]
	fn parse_pl_defaults_iterations_when_absent() {
		let (_, iters) = parse_pl("P2=v3,P4=abc").expect("v3 with pubkey");
		assert_eq!(iters, 1000);
	}

	#[test]
	fn parse_pl_rejects_hostile_or_non_v3() {
		assert!(parse_pl("P2=v1,P4=abc,P6=1000").is_none());
		assert!(parse_pl("P2=v3,P6=1000").is_none());
		assert!(parse_pl("").is_none());
		assert!(parse_pl("garbage;;;,,,").is_none());
		assert!(parse_pl("P2=v3").is_none());
		let (pk, iters) = parse_pl("P2=v3,P4=k,P6=notanumber").expect("v3 with pubkey");
		assert_eq!((pk.as_str(), iters), ("k", 1000));
	}
}
