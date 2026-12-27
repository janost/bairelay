//! Camera login credentials. No `Default` on purpose: it would log in with the factory password.

use std::convert::TryInto;

/// Camera login.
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

impl Credentials {
	pub(crate) fn new<T: Into<String>, U: Into<String>>(username: T, password: Option<U>) -> Self {
		Self {
			username: username.into(),
			password: password.map(|t| t.into()),
		}
	}

	/// The AES key from the password and the nonce of the login.
	pub(crate) fn make_aeskey<T: AsRef<str>>(&self, nonce: T) -> [u8; 16] {
		let password = self.password.as_deref().unwrap_or_default();
		let key_phrase = format!("{}-{password}", nonce.as_ref());
		let key_phrase_hash = format!("{:X}\0", md5::compute(key_phrase)).into_bytes();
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
	fn make_aeskey_is_the_start_of_the_md5_of_nonce_and_password() {
		let c = Credentials::new("admin", Some("password"));
		// printf nonce-abc-password | md5sum
		assert_eq!(&c.make_aeskey("nonce-abc"), b"24F5BC74EA5446E6");
	}
}
