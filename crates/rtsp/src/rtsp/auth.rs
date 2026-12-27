use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use thiserror::Error;

use super::session::random_hex_id;
use super::strip_prefix_ignore_case;
use crate::url::{split_track, uri_path};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AuthError {
	#[error("malformed Authorization header")]
	Malformed,
	#[error("unknown auth scheme")]
	UnknownScheme,
	/// Carries the user name that the client sent.
	#[error("bad credentials")]
	BadCredentials(String),
	#[error("stale nonce")]
	StaleNonce,
}

#[derive(Debug, Clone)]
pub struct UserCred {
	pub name: String,
	pub password: String,
}

/// Returns the user name.
pub fn verify_basic<'a>(authz: &str, users: &'a [UserCred]) -> Result<&'a str, AuthError> {
	let rest = strip_prefix_ignore_case(authz, "Basic ").ok_or(AuthError::UnknownScheme)?;
	let decoded = BASE64
		.decode(rest.trim())
		.map_err(|_| AuthError::Malformed)?;
	let s = std::str::from_utf8(&decoded).map_err(|_| AuthError::Malformed)?;
	let (user, pass) = s.split_once(':').ok_or(AuthError::Malformed)?;
	for u in users {
		if u.name == user && ct_eq(&u.password, pass) {
			return Ok(&u.name);
		}
	}
	Err(AuthError::BadCredentials(user.to_string()))
}

/// Constant time, so that timing does not show how much of a guess was right.
fn ct_eq(a: &str, b: &str) -> bool {
	use subtle::ConstantTimeEq as _;
	a.as_bytes().ct_eq(b.as_bytes()).into()
}

pub fn build_basic_challenge(realm: &str) -> String {
	format!("Basic realm=\"{realm}\"")
}

#[derive(Debug, Clone)]
pub struct Nonce {
	pub value: String,
	pub created: tokio::time::Instant,
}

impl Nonce {
	pub fn random() -> Self {
		Self {
			value: random_hex_id(),
			created: tokio::time::Instant::now(),
		}
	}

	pub fn is_stale(&self, ttl: std::time::Duration) -> bool {
		self.created.elapsed() >= ttl
	}
}

/// RFC 7616 with MD5 and `qop=auth`.
#[allow(clippy::too_many_arguments)]
pub fn digest_response(
	username: &str,
	realm: &str,
	password: &str,
	method: &str,
	uri: &str,
	nonce: &str,
	nc: &str,
	cnonce: &str,
	qop: &str,
) -> String {
	let ha1 = md5_hex(format!("{username}:{realm}:{password}").as_bytes());
	let ha2 = md5_hex(format!("{method}:{uri}").as_bytes());
	md5_hex(format!("{ha1}:{nonce}:{nc}:{cnonce}:{qop}:{ha2}").as_bytes())
}

/// RFC 2069 form, without `qop`. live555 clients (VLC, openRTSP) always use it.
pub fn digest_response_no_qop(
	username: &str,
	realm: &str,
	password: &str,
	method: &str,
	uri: &str,
	nonce: &str,
) -> String {
	let ha1 = md5_hex(format!("{username}:{realm}:{password}").as_bytes());
	let ha2 = md5_hex(format!("{method}:{uri}").as_bytes());
	md5_hex(format!("{ha1}:{nonce}:{ha2}").as_bytes())
}

fn md5_hex(input: &[u8]) -> String {
	let digest = md5::compute(input);
	format!("{digest:x}")
}

pub fn build_digest_challenge(realm: &str, nonce: &Nonce, stale: bool) -> String {
	let stale_str = if stale { ", stale=true" } else { "" };
	// Older live555 versions find the nonce only right behind the realm.
	format!(
		"Digest realm=\"{realm}\", nonce=\"{}\"{stale_str}, algorithm=MD5, qop=\"auth\"",
		nonce.value,
	)
}

pub fn parse_digest_params(
	value: &str,
) -> Result<std::collections::HashMap<String, String>, AuthError> {
	let rest = strip_prefix_ignore_case(value, "Digest ").ok_or(AuthError::UnknownScheme)?;
	let mut map = std::collections::HashMap::new();
	for part in split_digest_params(rest) {
		let (k, v) = part.split_once('=').ok_or(AuthError::Malformed)?;
		let v = v.trim().trim_matches('"');
		map.insert(k.trim().to_ascii_lowercase(), v.to_string());
	}
	Ok(map)
}

fn split_digest_params(s: &str) -> Vec<String> {
	let mut out = Vec::new();
	let mut cur = String::new();
	let mut in_quotes = false;
	for ch in s.chars() {
		match ch {
			'"' => {
				in_quotes = !in_quotes;
				cur.push(ch);
			}
			',' if !in_quotes => {
				out.push(std::mem::take(&mut cur));
			}
			_ => cur.push(ch),
		}
	}
	if !cur.trim().is_empty() {
		out.push(cur);
	}
	out
}

/// live555 signs SETUP with the URL of the stream, not with that of the track.
fn digest_uri_paths_match(a: &str, b: &str) -> bool {
	split_track(uri_path(a)).0 == split_track(uri_path(b)).0
}

/// `nonce_ok` must check both the value and the age of the nonce. Returns the user name.
pub fn verify_digest<'a, F>(
	authz: &str,
	method: &str,
	request_uri: &str,
	users: &'a [UserCred],
	realm: &str,
	nonce_ok: F,
) -> Result<&'a str, AuthError>
where
	F: FnOnce(&str) -> bool,
{
	let params = parse_digest_params(authz)?;
	let username = params.get("username").ok_or(AuthError::Malformed)?;
	let nonce = params.get("nonce").ok_or(AuthError::Malformed)?;
	let uri = params.get("uri").ok_or(AuthError::Malformed)?;
	let response = params.get("response").ok_or(AuthError::Malformed)?;
	let qop = params.get("qop").map(String::as_str);
	if qop.is_some_and(|q| !q.eq_ignore_ascii_case("auth")) {
		return Err(AuthError::Malformed);
	}
	let nc = params.get("nc").map(String::as_str).unwrap_or_default();
	let cnonce = params.get("cnonce").map(String::as_str).unwrap_or_default();

	if !nonce_ok(nonce) {
		return Err(AuthError::StaleNonce);
	}

	// The digest covers the URI (RFC 7616 §3.4). Compare path and query only: VLC and ffmpeg sign
	// the absolute form, many embedded clients only the path.
	if !digest_uri_paths_match(uri, request_uri) {
		return Err(AuthError::BadCredentials(username.clone()));
	}

	// Our hex digests are lowercase; normalise the client's before the
	// constant-time compare.
	let response = response.to_ascii_lowercase();
	for user in users {
		if &user.name == username {
			let expected = match qop {
				Some(qop) => digest_response(
					&user.name,
					realm,
					&user.password,
					method,
					uri,
					nonce,
					nc,
					cnonce,
					qop,
				),
				None => {
					digest_response_no_qop(&user.name, realm, &user.password, method, uri, nonce)
				}
			};
			if ct_eq(&expected, &response) {
				return Ok(&user.name);
			}
		}
	}
	Err(AuthError::BadCredentials(username.clone()))
}

#[cfg(test)]
mod basic_tests {
	use super::*;

	pub(super) fn users() -> Vec<UserCred> {
		vec![
			UserCred {
				name: "alice".into(),
				password: "wonderland".into(),
			},
			UserCred {
				name: "bob".into(),
				password: "builder".into(),
			},
		]
	}

	#[test]
	fn a_login_needs_the_name_and_the_password_of_one_user() {
		for (login, result) in [
			("alice:wonderland", Ok("alice")),
			("bob:builder", Ok("bob")),
			("bob:wonderland", Err("bob")),
			("carol:wonderland", Err("carol")),
			// The name goes to the log and must not carry the password.
			("alice:wrong", Err("alice")),
		] {
			let result = result.map_err(|name: &str| AuthError::BadCredentials(name.into()));
			let header = format!("Basic {}", BASE64.encode(login));
			assert_eq!(verify_basic(&header, &users()), result, "{login}");
		}
	}

	#[test]
	fn rejects_other_headers() {
		for (header, error) in [
			("", AuthError::UnknownScheme),
			("Bearer xxx", AuthError::UnknownScheme),
			("Basic", AuthError::UnknownScheme),
			("Basic ", AuthError::Malformed),
			("Basic !!!notbase64!!!", AuthError::Malformed),
		] {
			assert_eq!(verify_basic(header, &users()), Err(error), "{header:?}");
		}
	}
}

#[cfg(test)]
mod digest_tests {
	use super::basic_tests::users;
	use super::*;

	#[test]
	fn digest_response_matches_rfc7616_worked_example() {
		// RFC 7616 Appendix 3.5.1 MD5 example
		let resp = digest_response(
			"Mufasa",
			"http-auth@example.org",
			"Circle of Life",
			"GET",
			"/dir/index.html",
			"7ypf/xlj9XXwfDPEoM4URrv/xwf94BcCAzFZH4GiTo0v",
			"00000001",
			"f2/wE4q74E6zIJEtWaHKaf5wv/H5QzzpXusqGemxURZJ",
			"auth",
		);
		assert_eq!(resp, "8ca523f5e9506fed4657c9700eebdbec");
	}

	#[test]
	fn digest_response_no_qop_matches_rfc2069_example() {
		// RFC 2069 §2.4.
		let resp = digest_response_no_qop(
			"Mufasa",
			"testrealm@host.com",
			"CircleOfLife",
			"GET",
			"/dir/index.html",
			"dcd98b7102dd2f0e8b11d0f600bfb0c093",
		);
		assert_eq!(resp, "1949323746fe6a43ef61f9606e7febea");
	}

	#[test]
	fn verify_accepts_live555_style_no_qop_digest() {
		// live555 omits `qop`, `nc` and `cnonce` although the challenge offers `qop`.
		let users = users();
		let uri = "rtsp://host/cam1/main";
		let resp = digest_response_no_qop("alice", "bairelay", "wonderland", "DESCRIBE", uri, "n1")
			.to_ascii_uppercase();
		let authz = format!(
			r#"Digest username="alice", realm="bairelay", nonce="n1", uri="{uri}", response="{resp}""#
		);
		let got = verify_digest(&authz, "DESCRIBE", uri, &users, "bairelay", |n| n == "n1");
		assert_eq!(got, Ok("alice"));
	}

	#[test]
	fn challenge_format() {
		let n = Nonce {
			value: "abcd".into(),
			created: tokio::time::Instant::now(),
		};
		for (stale, challenge) in [
			(
				false,
				r#"Digest realm="bairelay", nonce="abcd", algorithm=MD5, qop="auth""#,
			),
			(
				true,
				r#"Digest realm="bairelay", nonce="abcd", stale=true, algorithm=MD5, qop="auth""#,
			),
		] {
			assert_eq!(build_digest_challenge("bairelay", &n, stale), challenge);
		}
	}

	#[test]
	fn parse_digest_params_handles_quotes() {
		let params =
			parse_digest_params(r#"Digest realm="r1, r2", username="alice", opaque="""#).unwrap();
		for (name, value) in [("realm", "r1, r2"), ("username", "alice"), ("opaque", "")] {
			assert_eq!(params[name], value, "{name}");
		}
		assert_eq!(parse_digest_params("Digest foo"), Err(AuthError::Malformed));
	}

	#[test]
	fn verify_accepts_correct_response() {
		let users = users();
		let (realm, nonce, uri) = ("bairelay", "fixednonce", "rtsp://host/cam1");
		for UserCred { name, password } in &users {
			let response = digest_response(
				name, realm, password, "DESCRIBE", uri, nonce, "00000001", "c", "auth",
			);
			let authz = format!(
				r#"Digest username="{name}", realm="{realm}", nonce="{nonce}", uri="{uri}", response="{response}", qop=auth, nc=00000001, cnonce="c""#
			);
			let got = verify_digest(&authz, "DESCRIBE", uri, &users, realm, |n| n == nonce);
			assert_eq!(got, Ok(name.as_str()));
		}
	}

	#[test]
	fn verify_rejects_bad_headers() {
		let users = users();
		let refused = |name: &str| AuthError::BadCredentials(name.into());
		let signed = |name: &str, password: &str| {
			let response = digest_response(
				"alice", "bairelay", password, "OPTIONS", "/", "n", "00000001", "c", "auth",
			);
			format!(
				r#"Digest username="{name}", nonce="n", uri="/", response="{response}", qop=auth, nc=00000001, cnonce="c""#
			)
		};
		let no_digest = r#"Digest username="alice", nonce="n", uri="/", response="abcd""#;
		let auth_int = r#"Digest username="alice", nonce="n", uri="/", response="x", qop=auth-int"#;
		let two_schemes = r#"Basic YWxpY2U6d29uZGVybGFuZA== Digest username="alice""#;
		for (header, nonce_ok, error) in [
			("", true, AuthError::UnknownScheme),
			(two_schemes, true, AuthError::UnknownScheme),
			("Digest ", true, AuthError::Malformed),
			(auth_int, true, AuthError::Malformed),
			(no_digest, false, AuthError::StaleNonce),
			(no_digest, true, refused("alice")),
			(&signed("alice", "wrong"), true, refused("alice")),
			(&signed("bob", "wonderland"), true, refused("bob")),
		] {
			let got = verify_digest(header, "OPTIONS", "/", &users, "bairelay", |_| nonce_ok);
			assert_eq!(got, Err(error), "{header:?}, nonce ok: {nonce_ok}");
		}
	}

	#[test]
	fn verify_compares_the_signed_path_with_the_requested_one() {
		let users = users();
		for (signed, requested, accepted) in [
			("rtsp://host/cam1", "rtsp://host/cam1", true),
			("rtsp://host/cam1", "rtsp://host/cam2", false),
			("/cam1", "rtsp://host:8554/cam1", true),
			("/cam1/", "rtsp://host:8554/cam1/trackID=0", true),
			("/cam1/", "rtsp://host:8554/cam2/trackID=0", false),
			("/cam1/", "rtsp://host:8554/cam1/sub/trackID=0", false),
			("/cam1/", "rtsp://host:8554/cam1?x=1", false),
		] {
			let response = digest_response(
				"alice",
				"bairelay",
				"wonderland",
				"SETUP",
				signed,
				"n",
				"00000001",
				"c",
				"auth",
			);
			let authz = format!(
				r#"Digest username="alice", nonce="n", uri="{signed}", response="{response}", qop=auth, nc=00000001, cnonce="c""#
			);
			let got = verify_digest(&authz, "SETUP", requested, &users, "bairelay", |_| true);
			let expected = if accepted {
				Ok("alice")
			} else {
				Err(AuthError::BadCredentials("alice".into()))
			};
			assert_eq!(got, expected, "{signed} for {requested}");
		}
	}

	#[test]
	fn nonce_is_stale_after_ttl() {
		let ttl = std::time::Duration::from_secs(300);
		let mut nonce = Nonce::random();
		assert!(!nonce.is_stale(ttl));
		nonce.created -= ttl;
		assert!(nonce.is_stale(ttl));
	}
}
