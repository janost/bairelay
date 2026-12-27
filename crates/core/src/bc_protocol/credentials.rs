//! Camera login credentials. No `Default` on purpose: it would log in with the factory password.

use std::convert::TryInto;

use zeroize::{Zeroize, Zeroizing};

/// Camera login; the password is wiped on drop.
#[derive(Clone)]
pub struct Credentials {
	/// The username to login to the camera with
	pub username: String,
	/// `None` for cameras that allow a login without a password.
	pub password: Option<String>,
}

impl std::fmt::Debug for Credentials {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_map()
			.entry(&"username", &self.username)
			.entry(&"password", &"******")
			.finish()
	}
}

impl Drop for Credentials {
	fn drop(&mut self) {
		if let Some(pw) = self.password.as_mut() {
			pw.zeroize();
		}
	}
}

impl Credentials {
	pub(crate) fn new<T: Into<String>, U: Into<String>>(username: T, password: Option<U>) -> Self {
		Self {
			username: username.into(),
			password: password.map(|t| t.into()),
		}
	}

	/// The AES key from the password and the nonce of the login.
	pub(crate) fn make_aeskey<T: AsRef<str>>(&self, nonce: T) -> [u8; 16] {
		let password = Zeroizing::new(self.password.clone().unwrap_or_default());
		let key_phrase = Zeroizing::new(format!("{}-{}", nonce.as_ref(), *password));
		let key_phrase_hash = format!("{:X}\0", md5::compute(&*key_phrase)).into_bytes();
		key_phrase_hash[0..16].try_into().unwrap()
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn debug_redacts_password() {
		let c = Credentials::new("admin", Some("hunter2"));
		let dbg = format!("{:?}", c);
		assert!(dbg.contains("admin"));
		assert!(!dbg.contains("hunter2"));
		assert!(dbg.contains("******"));
	}

	#[test]
	fn make_aeskey_is_deterministic_and_16_bytes() {
		let c = Credentials::new("admin", Some("password"));
		let k1 = c.make_aeskey("nonce-abc");
		let k2 = c.make_aeskey("nonce-abc");
		assert_eq!(k1, k2);
		let k3 = c.make_aeskey("nonce-xyz");
		assert_ne!(k1, k3);
	}

	#[test]
	fn zeroize_clears_the_inner_string_in_place() {
		// Reading the buffer after a drop is undefined behaviour, so check `zeroize` on a live String.
		let mut pw = String::from("hunter22hunter22hunter22");
		let len = pw.len();
		pw.zeroize();
		assert_eq!(pw.len(), 0);
		assert!(pw.capacity() >= len);
	}
}
