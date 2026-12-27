use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use thiserror::Error;

use super::strip_prefix_ignore_case;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AuthError {
	#[error("missing Authorization header")]
	Missing,
	#[error("malformed Authorization header")]
	Malformed,
	#[error("unknown auth scheme")]
	UnknownScheme,
	#[error("bad credentials")]
	BadCredentials,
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
	Err(AuthError::BadCredentials)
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
	pub created: std::time::Instant,
}

impl Nonce {
	pub fn random() -> Self {
		let bytes: [u8; 16] = rand::random();
		let value = bytes.iter().map(|b| format!("{b:02x}")).collect();
		Self {
			value,
			created: std::time::Instant::now(),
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
	let stale_str = if stale { ",stale=true" } else { "" };
	format!(
		"Digest realm=\"{realm}\", qop=\"auth\", nonce=\"{}\", algorithm=MD5{}",
		nonce.value, stale_str,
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

/// Path and query. The query stays in, so that a digest for one query is not valid for another.
pub(crate) fn uri_path(uri: &str) -> &str {
	if let Some(scheme_end) = uri.find("://") {
		let after = &uri[scheme_end + 3..];
		match after.find('/') {
			Some(path_start) => &after[path_start..],
			None => "/",
		}
	} else {
		uri
	}
}

fn digest_uri_paths_match(a: &str, b: &str) -> bool {
	uri_path(a) == uri_path(b)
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
		return Err(AuthError::BadCredentials);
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
	Err(AuthError::BadCredentials)
}

#[cfg(test)]
mod basic_tests {
	use super::*;

	fn users() -> Vec<UserCred> {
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
	fn accepts_valid_creds() {
		// base64("alice:wonderland") = YWxpY2U6d29uZGVybGFuZA==
		assert_eq!(
			verify_basic("Basic YWxpY2U6d29uZGVybGFuZA==", &users()).unwrap(),
			"alice"
		);
	}

	#[test]
	fn rejects_wrong_password() {
		// base64("alice:wrong")
		assert!(matches!(
			verify_basic("Basic YWxpY2U6d3Jvbmc=", &users()),
			Err(AuthError::BadCredentials)
		));
	}

	#[test]
	fn rejects_unknown_scheme() {
		assert!(matches!(
			verify_basic("Bearer xxx", &users()),
			Err(AuthError::UnknownScheme)
		));
	}

	#[test]
	fn rejects_malformed_base64() {
		assert!(matches!(
			verify_basic("Basic !!!notbase64!!!", &users()),
			Err(AuthError::Malformed)
		));
	}

	#[test]
	fn challenge_header_format() {
		assert_eq!(
			build_basic_challenge("bairelay"),
			"Basic realm=\"bairelay\""
		);
	}
}

#[cfg(test)]
mod digest_tests {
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
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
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
	fn verify_rejects_unsupported_qop() {
		let authz = r#"Digest username="alice", realm="bairelay", nonce="n", uri="/", response="x", qop=auth-int, nc=00000001, cnonce="c""#;
		assert_eq!(
			verify_digest(authz, "OPTIONS", "/", &alice(), "bairelay", |_| true).err(),
			Some(AuthError::Malformed)
		);
	}

	#[test]
	fn nonce_staleness() {
		let n = Nonce::random();
		assert!(!n.is_stale(std::time::Duration::from_secs(60)));
	}

	#[test]
	fn challenge_format() {
		let n = Nonce {
			value: "abcd".into(),
			created: std::time::Instant::now(),
		};
		assert!(build_digest_challenge("bairelay", &n, false).contains("nonce=\"abcd\""));
		assert!(!build_digest_challenge("bairelay", &n, false).contains("stale"));
		assert!(build_digest_challenge("bairelay", &n, true).contains("stale=true"));
	}

	#[test]
	fn parse_params_handles_quoted_commas() {
		let header =
			r#"Digest username="alice", realm="r1, r2", nonce="n1", uri="/foo", response="abcd""#;
		let params = parse_digest_params(header).unwrap();
		assert_eq!(params.get("realm").unwrap(), "r1, r2");
		assert_eq!(params.get("username").unwrap(), "alice");
	}

	#[test]
	fn verify_accepts_correct_response() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let realm = "bairelay";
		let nonce = "fixednonce";
		let method = "DESCRIBE";
		let uri = "rtsp://host/cam1";
		let nc = "00000001";
		let cnonce = "mycnonce";
		let qop = "auth";
		let resp = digest_response(
			"alice",
			realm,
			"wonderland",
			method,
			uri,
			nonce,
			nc,
			cnonce,
			qop,
		);
		let authz = format!(
			r#"Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{uri}", response="{resp}", qop={qop}, nc={nc}, cnonce="{cnonce}""#
		);
		let got = verify_digest(&authz, method, uri, &users, realm, |n| n == nonce).unwrap();
		assert_eq!(got, "alice");
	}

	#[test]
	fn verify_rejects_stale_nonce() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let authz =
			r#"Digest username="alice", realm="bairelay", nonce="stale", uri="/", response="xxx""#;
		assert_eq!(
			verify_digest(authz, "OPTIONS", "/", &users, "bairelay", |_| false).err(),
			Some(AuthError::StaleNonce)
		);
	}

	#[test]
	fn verify_rejects_wrong_response() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let authz =
			r#"Digest username="alice", realm="bairelay", nonce="n", uri="/", response="abcd""#;
		assert_eq!(
			verify_digest(authz, "OPTIONS", "/", &users, "bairelay", |_| true).err(),
			Some(AuthError::BadCredentials)
		);
	}

	#[test]
	fn verify_rejects_uri_mismatch() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let realm = "bairelay";
		let nonce = "fixednonce";
		let method = "DESCRIBE";
		let header_uri = "rtsp://host/cam1";
		let request_uri = "rtsp://host/cam2"; // different
		let resp = digest_response(
			"alice",
			realm,
			"wonderland",
			method,
			header_uri,
			nonce,
			"00000001",
			"cn",
			"auth",
		);
		let authz = format!(
			r#"Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{header_uri}", response="{resp}", qop=auth, nc=00000001, cnonce="cn""#
		);
		assert_eq!(
			verify_digest(&authz, method, request_uri, &users, realm, |n| n == nonce).err(),
			Some(AuthError::BadCredentials)
		);
	}

	#[test]
	fn uri_path_extracts_from_absolute_form() {
		assert_eq!(super::uri_path("rtsp://host:8554/cam1"), "/cam1");
		assert_eq!(super::uri_path("rtsps://host/cam1/sub"), "/cam1/sub");
		assert_eq!(super::uri_path("rtsp://host"), "/");
	}

	#[test]
	fn uri_path_passthrough_for_path_only_form() {
		assert_eq!(super::uri_path("/cam1"), "/cam1");
		assert_eq!(super::uri_path("/cam1/sub?x=1"), "/cam1/sub?x=1");
	}

	#[test]
	fn verify_accepts_path_only_digest_against_absolute_request_uri() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let realm = "bairelay";
		let nonce = "fixednonce";
		let method = "DESCRIBE";
		let header_uri = "/cam1";
		let request_uri = "rtsp://host:8554/cam1";
		let resp = digest_response(
			"alice",
			realm,
			"wonderland",
			method,
			header_uri,
			nonce,
			"00000001",
			"cn",
			"auth",
		);
		let authz = format!(
			r#"Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{header_uri}", response="{resp}", qop=auth, nc=00000001, cnonce="cn""#
		);
		let got = verify_digest(&authz, method, request_uri, &users, realm, |n| n == nonce)
			.expect("path-only digest must accept against absolute request URI");
		assert_eq!(got, "alice");
	}

	#[test]
	fn verify_accepts_absolute_digest_against_path_only_request_uri() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let realm = "bairelay";
		let nonce = "fixednonce";
		let method = "PLAY";
		let header_uri = "rtsp://host:8554/cam1";
		let request_uri = "/cam1";
		let resp = digest_response(
			"alice",
			realm,
			"wonderland",
			method,
			header_uri,
			nonce,
			"00000001",
			"cn",
			"auth",
		);
		let authz = format!(
			r#"Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{header_uri}", response="{resp}", qop=auth, nc=00000001, cnonce="cn""#
		);
		let got = verify_digest(&authz, method, request_uri, &users, realm, |n| n == nonce)
			.expect("absolute digest must accept against path-only request URI");
		assert_eq!(got, "alice");
	}

	#[test]
	fn verify_rejects_path_mismatch_across_forms() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let realm = "bairelay";
		let nonce = "fixednonce";
		let method = "DESCRIBE";
		let header_uri = "rtsp://host:8554/cam1";
		let request_uri = "/cam2"; // different path
		let resp = digest_response(
			"alice",
			realm,
			"wonderland",
			method,
			header_uri,
			nonce,
			"00000001",
			"cn",
			"auth",
		);
		let authz = format!(
			r#"Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{header_uri}", response="{resp}", qop=auth, nc=00000001, cnonce="cn""#
		);
		assert_eq!(
			verify_digest(&authz, method, request_uri, &users, realm, |n| n == nonce).err(),
			Some(AuthError::BadCredentials)
		);
	}

	#[test]
	fn verify_accepts_when_uri_matches() {
		let users = vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}];
		let realm = "bairelay";
		let nonce = "fixednonce";
		let method = "PLAY";
		let uri = "rtsp://host/cam1";
		let resp = digest_response(
			"alice",
			realm,
			"wonderland",
			method,
			uri,
			nonce,
			"00000001",
			"cn",
			"auth",
		);
		let authz = format!(
			r#"Digest username="alice", realm="{realm}", nonce="{nonce}", uri="{uri}", response="{resp}", qop=auth, nc=00000001, cnonce="cn""#
		);
		let got = verify_digest(&authz, method, uri, &users, realm, |n| n == nonce).unwrap();
		assert_eq!(got, "alice");
	}

	fn alice() -> Vec<UserCred> {
		vec![UserCred {
			name: "alice".into(),
			password: "wonderland".into(),
		}]
	}

	#[test]
	fn verify_basic_rejects_empty_header() {
		assert!(matches!(
			verify_basic("", &alice()),
			Err(AuthError::UnknownScheme)
		));
	}

	#[test]
	fn verify_basic_rejects_scheme_only() {
		assert!(matches!(
			verify_basic("Basic ", &alice()),
			Err(AuthError::Malformed)
		));
	}

	#[test]
	fn verify_basic_rejects_scheme_only_no_space() {
		assert!(matches!(
			verify_basic("Basic", &alice()),
			Err(AuthError::UnknownScheme)
		));
	}

	#[test]
	fn verify_digest_rejects_empty_header() {
		assert!(matches!(
			verify_digest("", "OPTIONS", "/", &alice(), "bairelay", |_| true),
			Err(AuthError::UnknownScheme)
		));
	}

	#[test]
	fn verify_digest_rejects_scheme_only() {
		let err = verify_digest("Digest ", "OPTIONS", "/", &alice(), "bairelay", |_| true)
			.expect_err("scheme-only digest must reject");
		assert!(
			matches!(err, AuthError::Malformed | AuthError::UnknownScheme),
			"got {err:?}"
		);
	}

	#[test]
	fn verify_digest_rejects_concatenated_schemes() {
		let mixed = r#"Basic YWxpY2U6d29uZGVybGFuZA== Digest username="alice""#;
		assert!(matches!(
			verify_digest(mixed, "OPTIONS", "/", &alice(), "bairelay", |_| true),
			Err(AuthError::UnknownScheme)
		));
	}

	#[test]
	fn verify_digest_rejects_huge_username_without_panic() {
		let big = "a".repeat(16 * 1024);
		let authz = format!(
			r#"Digest username="{big}", realm="bairelay", nonce="n", uri="/", response="x", qop=auth, nc=00000001, cnonce="c""#
		);
		let err = verify_digest(&authz, "OPTIONS", "/", &alice(), "bairelay", |_| true)
			.expect_err("must reject");
		assert!(
			matches!(err, AuthError::BadCredentials | AuthError::Malformed),
			"got {err:?}"
		);
	}

	#[test]
	fn parse_digest_params_rejects_no_equals_pair() {
		let r = parse_digest_params("Digest foo");
		assert_eq!(r.err(), Some(AuthError::Malformed));
	}

	#[test]
	fn parse_digest_params_handles_empty_quoted_value() {
		let r = parse_digest_params(r#"Digest username="""#).unwrap();
		assert_eq!(r.get("username").map(String::as_str), Some(""));
	}

	#[test]
	fn nonce_is_stale_after_ttl() {
		let stale = Nonce {
			value: "old".into(),
			created: std::time::Instant::now()
				.checked_sub(std::time::Duration::from_secs(3600))
				.expect("checked_sub of 1 hour from `now` always succeeds at runtime"),
		};
		assert!(stale.is_stale(std::time::Duration::from_secs(300)));
	}
}
