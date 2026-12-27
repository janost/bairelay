//! Mints the sigV3 login bundle for cameras bound to a Reolink account, as the official app does:
//! password or refresh grant, session grant, then `access-authorization`.

use crate::{Error, Result};
use reqwest::StatusCode;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

const BASE: &str = "https://apis.reolink.com";
/// The official iOS app's identity: the cloud issues tokens only to a client it knows.
const CLIENT_ID: &str = "REO-BHAPEi1tILWrc37S|Zit";
const USER_AGENT: &str = "Reolink iOS App/4.60.3.0 (REO-BHAPEi1tILWrc37S|Zit; iPadOS/26.4)";
/// Limits a response from a hostile endpoint. Real bundles are about 4 KiB.
const MAX_RESP_BYTES: usize = 1 << 20; // 1 MiB
/// A cached bundle is dropped this long before its `exp`, so that no login races the expiry.
const CACHE_MARGIN_SECS: i64 = 120;
/// Long enough to show a whole MFA error envelope.
const SHORT_MAX_CHARS: usize = 2000;

#[cfg(test)]
static TEST_BASE: OnceLock<String> = OnceLock::new();

fn base() -> &'static str {
	#[cfg(test)]
	if let Some(b) = TEST_BASE.get() {
		return b.as_str();
	}
	BASE
}

/// A cloud-signed device-access bundle for the sigV3 login.
#[derive(Debug, Clone)]
pub struct Sigv3Bundle {
	/// `token.p` — the signed claims (JSON string: ver/sid/sub/exp/role/…).
	pub token_p: String,
	/// `token.s` — the RS256 signature over `token_p` (base64).
	pub token_s: String,
	/// `token.k` — the `tokenKey` echoed verbatim in the login (base64).
	pub token_k: String,
	/// PEM chain against which the camera validates `token_s`; newlines are `\n`
	pub cert_chain: String,
}

/// The Reolink account that mints the bundle. No `Debug`: every field but the account is a secret.
#[derive(Clone)]
pub struct CloudLogin {
	/// E-mail address of the account
	pub account: String,
	/// Password of the account, not of the camera
	pub password: String,
	/// See [`CloudAuth::mfa_trust_token`]
	pub mfa_trust_token: Option<String>,
	/// See [`CloudAuth::refresh_token`]
	pub refresh_token: Option<String>,
}

fn cloud<S: Into<String>>(msg: S) -> Error {
	Error::Cloud(msg.into())
}

/// The error for an answer without the token or id it should hold. A 5xx is an outage at Reolink
/// and not a refusal.
fn refused(status: StatusCode, msg: String) -> Error {
	let msg = format!("HTTP {status}: {msg}");
	match status {
		StatusCode::TOO_MANY_REQUESTS => Error::CloudRateLimited(msg),
		_ if status.is_server_error() => Error::Cloud(msg),
		_ => Error::CloudRefused(msg),
	}
}

/// `reqwest::Error` prints only the URL. The cause, such as DNS or a certificate, is in its sources.
fn transport(e: reqwest::Error) -> Error {
	let mut msg = e.to_string();
	let mut source = std::error::Error::source(&e);
	while let Some(cause) = source {
		msg += &format!(": {cause}");
		source = cause.source();
	}
	Error::Cloud(msg)
}

/// One client for all mints. Its timeouts stop a slow endpoint from blocking a camera connect.
fn http() -> Result<&'static reqwest::Client> {
	static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
	if let Some(c) = CLIENT.get() {
		return Ok(c);
	}
	let c = reqwest::Client::builder()
		.user_agent(USER_AGENT)
		.connect_timeout(Duration::from_secs(10))
		.timeout(Duration::from_secs(20))
		.build()
		.map_err(transport)?;
	Ok(CLIENT.get_or_init(|| c))
}

/// Bundles by UID, with their `exp` in unix seconds. Battery cameras wake often, and a full OAuth
/// flow per wake could get the account rate limited.
fn cache() -> &'static Mutex<HashMap<String, (Sigv3Bundle, i64)>> {
	static CACHE: OnceLock<Mutex<HashMap<String, (Sigv3Bundle, i64)>>> = OnceLock::new();
	CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// `exp` (unix seconds) from a `token.p` claims JSON, if present.
fn token_exp(token_p: &str) -> Option<i64> {
	serde_json::from_str::<Value>(token_p)
		.ok()?
		.get("exp")?
		.as_i64()
}

/// Mints the sigV3 bundle for `uid`, or returns the cached one. A stored trust or refresh token
/// gets past MFA on a host that Reolink would challenge.
pub async fn mint_bundle(login: &CloudLogin, uid: &str) -> Result<Sigv3Bundle> {
	let now = time::OffsetDateTime::now_utc().unix_timestamp();
	if let Some((bundle, exp)) = cache().lock().unwrap().get(uid)
		&& *exp - CACHE_MARGIN_SECS > now
	{
		return Ok(bundle.clone());
	}

	let bundle = mint_uncached(login, uid).await?;
	if let Some(exp) = token_exp(&bundle.token_p) {
		cache()
			.lock()
			.unwrap()
			.insert(uid.to_owned(), (bundle.clone(), exp));
	}
	Ok(bundle)
}

async fn mint_uncached(login: &CloudLogin, uid: &str) -> Result<Sigv3Bundle> {
	let with_password = async || session_grant(&password_grant(login).await?).await;
	let bearer = match &login.refresh_token {
		Some(stored) => match session_grant(stored).await {
			Err(Error::CloudRefused(_)) => with_password().await?,
			granted => granted?,
		},
		None => with_password().await?,
	};

	let body = serde_json::json!({ "uid": uid, "protocol": 3, "certChain": true });
	let (mut status, mut resp) = access_authorization(&bearer, &body, None).await?;
	if let Some(challenge) = pow_challenge(&resp) {
		// The hashcash loop is pure CPU and the difficulty is cloud-supplied;
		// keep it off the async worker threads.
		let header = tokio::task::spawn_blocking(move || solve_pow(&challenge))
			.await
			.map_err(|e| cloud(format!("pow task: {e}")))??;
		(status, resp) = access_authorization(&bearer, &body, Some(&header)).await?;
	}

	parse_bundle(status, &resp)
}

/// Returns a refresh token. The trust token of `cloud-authorise` gets the login past MFA.
async fn password_grant(login: &CloudLogin) -> Result<String> {
	let mut form = vec![
		("client_id", CLIENT_ID),
		("grant_type", "password"),
		("username", &login.account),
		("password", &login.password),
	];
	if let Some(token) = &login.mfa_trust_token {
		form.push(("session_mode", "true"));
		form.push(("mfa_trusted", "true"));
		form.push(("mfa_trust_token", token));
	}
	data_str(&oauth(&form).await?, "refresh_token")
		.ok_or_else(|| cloud("login returned no refresh_token (bad account/password?)"))
}

/// Exchanges a refresh token for the bearer of the device-access call.
async fn session_grant(refresh_token: &str) -> Result<String> {
	let session = oauth(&[
		("refresh_token", refresh_token),
		("client_id", CLIENT_ID),
		("grant_session_code", "true"),
		("grant_type", "refresh_token"),
	])
	.await?;
	data_str(&session, "access_token")
		.ok_or_else(|| cloud("session grant returned no access_token"))
}

/// The token is at the top level or inside `data`; an error envelope is rejected.
fn parse_bundle(status: StatusCode, resp: &Value) -> Result<Sigv3Bundle> {
	if let Some(err) = resp.get("error").filter(|e| !e.is_null()) {
		return Err(refused(
			status,
			format!("access-authorization error: {}", short(err)),
		));
	}
	let data = resp.get("data").filter(|d| d.is_object()).unwrap_or(resp);
	let token = data.get("token").filter(|t| t.is_object()).ok_or_else(|| {
		cloud(format!(
			"HTTP {status}: access-authorization had no token: {}",
			short(resp)
		))
	})?;
	let get = |k: &str| -> Result<String> {
		token
			.get(k)
			.and_then(Value::as_str)
			.map(str::to_owned)
			.ok_or_else(|| cloud(format!("token missing field '{k}'")))
	};
	let cert_chain = data
		.get("certChain")
		.and_then(Value::as_str)
		.ok_or_else(|| cloud("access-authorization had no certChain"))?
		.replace("\r\n", "\n");
	Ok(Sigv3Bundle {
		token_p: get("p")?,
		token_s: get("s")?,
		token_k: get("k")?,
		cert_chain,
	})
}

/// Sends the request that `build` completes. Returns the status and the JSON body.
async fn post(
	path: &str,
	build: impl FnOnce(reqwest::RequestBuilder) -> reqwest::RequestBuilder,
) -> Result<(StatusCode, Value)> {
	let req = http()?
		.post(format!("{}{path}", base()))
		.header("x-client-id", CLIENT_ID)
		.header("x-api-challenge-accept", "pow/1,captcha/1")
		.header("accept", "*/*");
	let mut resp = build(req).send().await.map_err(transport)?;
	let status = resp.status();
	// The declared length is only a claim, so the read below is limited too.
	if resp
		.content_length()
		.is_some_and(|n| n as usize > MAX_RESP_BYTES)
	{
		return Err(cloud(format!("HTTP {status}: response too large")));
	}
	let mut buf: Vec<u8> = Vec::new();
	while let Some(chunk) = resp.chunk().await.map_err(transport)? {
		if buf.len() + chunk.len() > MAX_RESP_BYTES {
			return Err(cloud(format!("HTTP {status}: response exceeded cap")));
		}
		buf.extend_from_slice(&chunk);
	}
	let body = serde_json::from_slice(&buf).map_err(|_| {
		cloud(format!(
			"HTTP {status}: non-JSON body ({} bytes)",
			buf.len()
		))
	})?;
	Ok((status, body))
}

async fn oauth(form: &[(&str, &str)]) -> Result<Value> {
	let (status, v) = post("/v1.0/oauth2/token/", |r| r.form(form)).await?;
	// An error envelope can have a `data` key too, so look for the token itself.
	let has_token = |o: &Value| {
		o.get("access_token").and_then(Value::as_str).is_some()
			|| o.get("refresh_token").and_then(Value::as_str).is_some()
	};
	if has_token(&v) || v.get("data").is_some_and(has_token) {
		Ok(v)
	} else {
		Err(oauth_error(status, &v))
	}
}

/// 8208 means login verification: two-step is on, or Reolink does not know the IP. The operator
/// then needs `cloud-authorise`. The raw envelope lists the methods of the account.
fn oauth_error(status: StatusCode, v: &Value) -> Error {
	let code = v
		.pointer("/error/code")
		.or_else(|| v.pointer("/data/error/code"))
		.and_then(Value::as_i64);
	if code == Some(8208) {
		let msg = format!(
			"Reolink account requires login verification (MFA) for this login — \
			 two-step verification, or a risk-based check on an unfamiliar \
			 device/IP (it fires from a new or datacenter IP even with two-step \
			 verification off). Run `bairelay cloud-authorise -c <config>` once on \
			 this host to clear it (it stores a reusable trust/refresh token so \
			 later connects skip MFA), then restart bairelay; re-run it if the \
			 stored token has expired. \
			 Or unbind the camera and use a local login. Server said: {}",
			short(v)
		);
		return refused(status, msg);
	}
	refused(status, format!("oauth failed: {}", short(v)))
}

async fn access_authorization(
	bearer: &str,
	body: &Value,
	challenge: Option<&str>,
) -> Result<(StatusCode, Value)> {
	post("/v2/devices/access-authorization", |r| {
		let r = r.bearer_auth(bearer).json(body);
		match challenge {
			Some(c) => r.header("X-Api-Challenge", c),
			None => r,
		}
	})
	.await
}

/// Cuts on a character boundary: the body comes from outside and can hold multi-byte text.
fn short(v: &Value) -> String {
	let s = v.to_string();
	let truncated: String = s.chars().take(SHORT_MAX_CHARS).collect();
	if truncated.len() < s.len() {
		format!("{truncated}…")
	} else {
		s
	}
}

// MFA bootstrap, for a host whose IP Reolink answers with `8208 mfa_required`.

/// Login-verification scenario for the account password login.
pub const MFA_LOGIN_SCENARIO: &str = "users.login_with_password";

/// Written by `cloud-authorise`, read with the config. Reolink always returns a refresh token, but
/// no second trust token while one is active. A mint uses the refresh token first; if Reolink
/// refuses it, the password with the trust token.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CloudAuth {
	/// The account it belongs to; it is not used for another account
	pub account: String,
	/// Lasts about 30 days. Sent with the password grant to pass MFA.
	#[serde(default)]
	pub mfa_trust_token: Option<String>,
	/// Lasts 90 days. A refresh grant skips the password grant, and so MFA.
	#[serde(default)]
	pub refresh_token: Option<String>,
	/// Absolute expiry, unix seconds, of the token that a mint uses first
	pub expiry_unix_s: i64,
}

impl CloudAuth {
	/// Whether it has a token and is still valid at `now_unix_s`, with a small margin
	pub fn is_valid(&self, now_unix_s: i64) -> bool {
		(self.mfa_trust_token.is_some() || self.refresh_token.is_some())
			&& self.expiry_unix_s - CACHE_MARGIN_SECS > now_unix_s
	}
}

/// A string field read from a JSON body, top-level or nested under `data`.
fn data_str(v: &Value, key: &str) -> Option<String> {
	v.get(key)
		.and_then(Value::as_str)
		.or_else(|| {
			v.get("data")
				.and_then(|d| d.get(key))
				.and_then(Value::as_str)
		})
		.map(str::to_owned)
}

/// Step 1: request a verify `id`. `email` mails a code; for `totp` and `backup_code` the operator
/// has one.
pub async fn mfa_create_code(method: &str, account: &str) -> Result<String> {
	let data = if method == "email" {
		serde_json::json!({ "emailAddress": account })
	} else {
		serde_json::json!({ "account": format!("email:{account}") })
	};
	let body = serde_json::json!({
		"clientId": CLIENT_ID,
		"scenario": MFA_LOGIN_SCENARIO,
		"method": method,
		"data": data,
	});
	let (status, v) = post("/v2/auth/mfa/codes", |r| r.json(&body)).await?;
	data_str(&v, "id")
		.ok_or_else(|| refused(status, format!("mfa/codes returned no id: {}", short(&v))))
}

/// Step 2: exchange `id` and `code` for the `(id, code)` of the `x-verify-*` login headers
pub async fn mfa_create_session(id: &str, code: &str) -> Result<(String, String)> {
	let body = serde_json::json!({ "id": id, "code": code });
	let (status, v) = post("/v2/auth/mfa/sessions", |r| r.json(&body)).await?;
	match (data_str(&v, "id"), data_str(&v, "code")) {
		(Some(sid), Some(scode)) => Ok((sid, scode)),
		_ => Err(refused(
			status,
			format!("mfa/sessions returned no id or no code: {}", short(&v)),
		)),
	}
}

/// Step 3: the verified password login; returns the credential to store
pub async fn mfa_verified_login(
	account: &str,
	password: &str,
	verify_id: &str,
	verify_code: &str,
) -> Result<CloudAuth> {
	let (status, v) = post("/v1.0/oauth2/token/", |r| {
		r.header("x-verify-scenario", MFA_LOGIN_SCENARIO)
			.header("x-verify-id", verify_id)
			.header("x-verify-code", verify_code)
			.form(&[
				("client_id", CLIENT_ID),
				("grant_type", "password"),
				("username", account),
				("password", password),
				("session_mode", "true"),
				("mfa_trusted", "true"),
			])
	})
	.await?;
	let trust = data_str(&v, "mfa_trust_token");
	let refresh = data_str(&v, "refresh_token");
	if trust.is_none() && refresh.is_none() {
		// The answer holds a live access token, so do not quote it.
		return Err(if data_str(&v, "access_token").is_some() {
			cloud("the login worked, but Reolink returned no reusable token")
		} else {
			oauth_error(status, &v)
		});
	}
	let now = time::OffsetDateTime::now_utc().unix_timestamp();
	// `refresh_token_expires_in` is a duration in seconds, `mfa_trust_token_expires_in` an absolute
	// time in ms.
	let number = |key: &str| v.get(key).and_then(Value::as_i64);
	let expiry = if refresh.is_some() {
		number("refresh_token_expires_in")
			.filter(|secs| *secs > 0)
			.map(|secs| now + secs)
	} else {
		number("mfa_trust_token_expires_in")
			.filter(|ms| *ms > 1_000_000_000_000)
			.map(|ms| ms / 1000)
	}
	.unwrap_or(now + 29 * 86_400);
	Ok(CloudAuth {
		account: account.to_owned(),
		mfa_trust_token: trust,
		refresh_token: refresh,
		expiry_unix_s: expiry,
	})
}

/// All three steps. `get_code` receives `method`, asks the operator and returns the code.
pub async fn mfa_bootstrap<F>(
	account: &str,
	password: &str,
	method: &str,
	get_code: F,
) -> Result<CloudAuth>
where
	F: FnOnce(&str) -> String,
{
	let id = mfa_create_code(method, account).await?;
	let code = get_code(method);
	let code = code.trim();
	if code.is_empty() {
		return Err(cloud("no verification code provided"));
	}
	let (sid, scode) = mfa_create_session(&id, code).await?;
	mfa_verified_login(account, password, &sid, &scode).await
}

// Hashcash proof of work, which the cloud asks for with `error.code == 8214`.

struct PowChallenge {
	id: String,
	prefix: String,
	charset: Vec<char>,
	difficulties: Vec<u32>,
}

fn pow_challenge(v: &Value) -> Option<PowChallenge> {
	let err = v.get("error")?;
	if err.get("code")?.as_u64()? != 8214 {
		return None;
	}
	let ch = err.get("metadata")?.get("challenge")?;
	let data = ch.get("data")?;
	Some(PowChallenge {
		id: ch.get("id")?.as_str()?.to_owned(),
		prefix: data.get("r")?.as_str()?.to_owned(),
		charset: data.get("c")?.as_str()?.chars().collect(),
		difficulties: data
			.get("p")?
			.as_array()?
			.iter()
			.filter_map(|p| p.get("d").and_then(Value::as_u64).map(|d| d as u32))
			.collect(),
	})
}

fn leading_zero_bits(bytes: &[u8]) -> u32 {
	let mut n = 0;
	for &b in bytes {
		if b == 0 {
			n += 8;
			continue;
		}
		n += b.leading_zeros();
		break;
	}
	n
}

fn solve_pow(ch: &PowChallenge) -> Result<String> {
	let cs = &ch.charset;
	if cs.is_empty() {
		return Err(cloud("PoW challenge had empty charset"));
	}
	let target = *ch.difficulties.first().unwrap_or(&0);
	let mut i: u64 = 0;
	loop {
		// `checked_shr`, because `>>` panics from 64 bits on.
		let nonce: String = (0..32u32)
			.map(|k| cs[(i.checked_shr(5 * k).unwrap_or(0) as usize) % cs.len()])
			.collect();
		let mut hasher = Sha256::new();
		hasher.update(ch.prefix.as_bytes());
		hasher.update(nonce.as_bytes());
		if leading_zero_bits(&hasher.finalize()) >= target {
			return Ok(format!("type=pow/1;id={};token={nonce}", ch.id));
		}
		i += 1;
		if i > 100_000_000 {
			return Err(cloud(format!("PoW giveup at difficulty {target}")));
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn leading_zero_bits_counts_correctly() {
		assert_eq!(leading_zero_bits(&[0x00, 0x00, 0xff]), 16);
		assert_eq!(leading_zero_bits(&[0x0f, 0xff]), 4);
		assert_eq!(leading_zero_bits(&[0xff]), 0);
		assert_eq!(leading_zero_bits(&[0x00]), 8);
	}

	#[test]
	fn solve_pow_meets_difficulty() {
		let ch = PowChallenge {
			id: "abc".into(),
			prefix: "challenge-".into(),
			charset: "0123456789abcdef".chars().collect(),
			difficulties: vec![8],
		};
		let header = solve_pow(&ch).unwrap();
		let token = header.rsplit("token=").next().unwrap();
		let mut h = Sha256::new();
		h.update(ch.prefix.as_bytes());
		h.update(token.as_bytes());
		assert!(leading_zero_bits(&h.finalize()) >= 8);
		assert!(header.starts_with("type=pow/1;id=abc;token="));
	}

	#[test]
	fn pow_challenge_ignored_when_not_8214() {
		let v = serde_json::json!({"error": {"code": 1234}});
		assert!(pow_challenge(&v).is_none());
	}

	#[test]
	fn pow_challenge_parsed_when_8214() {
		let v = serde_json::json!({
			"error": {
				"code": 8214,
				"metadata": {"challenge": {
					"id": "ID",
					"data": {"r": "RR", "c": "0123", "p": [{"d": 4}]}
				}}
			}
		});
		let ch = pow_challenge(&v).expect("8214 -> challenge");
		assert_eq!(ch.id, "ID");
		assert_eq!(ch.prefix, "RR");
		assert_eq!(ch.charset, vec!['0', '1', '2', '3']);
		assert_eq!(ch.difficulties, vec![4]);
	}

	#[test]
	fn oauth_error_flags_two_factor_8208() {
		let v = serde_json::json!({
			"error": {
				"code": 8208,
				"message": "The extra identification is required.",
				"metadata": {"allowMethods": {"backup_email": {"enabled": true}}}
			}
		});
		let err = oauth_error(StatusCode::BAD_REQUEST, &v);
		assert!(matches!(err, Error::CloudRefused(_)), "got: {err:?}");
		let msg = err.to_string();
		assert!(
			msg.contains("login verification") || msg.contains("MFA"),
			"got: {msg}"
		);
		assert!(msg.contains("two-step verification"), "got: {msg}");
		assert!(msg.contains("allowMethods"), "got: {msg}");
	}

	#[test]
	fn oauth_error_falls_back_to_raw_for_other_codes() {
		let v = serde_json::json!({
			"error": {"code": 8200, "symbol": "incorrect_password"}
		});
		let msg = oauth_error(StatusCode::UNAUTHORIZED, &v).to_string();
		assert!(msg.contains("oauth failed"), "got: {msg}");
		assert!(msg.contains("incorrect_password"), "got: {msg}");
	}

	#[test]
	fn an_error_answer_is_a_refusal_unless_the_server_is_down() {
		let v = serde_json::json!({"error": {"code": 8200}});
		for (status, want) in [
			(200, Error::CloudRefused(String::new())),
			(401, Error::CloudRefused(String::new())),
			(429, Error::CloudRateLimited(String::new())),
			(503, Error::Cloud(String::new())),
		] {
			let status = StatusCode::from_u16(status).unwrap();
			for err in [
				oauth_error(status, &v),
				parse_bundle(status, &v).expect_err("error envelope"),
			] {
				assert_eq!(
					std::mem::discriminant(&err),
					std::mem::discriminant(&want),
					"{status}: {err:?}"
				);
			}
		}
	}

	#[test]
	fn parse_bundle_top_level_and_data_wrapper() {
		let inner = serde_json::json!({
			"uid": "U",
			"token": {"p": "PP", "s": "SS", "k": "KK"},
			"certChain": "a\r\nb\r\n"
		});
		let b = parse_bundle(StatusCode::OK, &inner).unwrap();
		assert_eq!(
			(b.token_p.as_str(), b.token_s.as_str(), b.token_k.as_str()),
			("PP", "SS", "KK")
		);
		assert_eq!(b.cert_chain, "a\nb\n"); // \r\n normalised
		let wrapped = serde_json::json!({ "data": inner });
		assert_eq!(
			parse_bundle(StatusCode::OK, &wrapped).unwrap().token_p,
			"PP"
		);
	}

	#[test]
	fn parse_bundle_rejects_error_envelope_and_missing_fields() {
		let err = serde_json::json!({"error": {"code": 8198, "symbol": "token_expired"}});
		assert!(parse_bundle(StatusCode::OK, &err).is_err());
		assert!(
			parse_bundle(
				StatusCode::OK,
				&serde_json::json!({"uid": "U", "certChain": "x"})
			)
			.is_err()
		);
		let bad_token = serde_json::json!({"token": {"p": "P", "s": "S"}, "certChain": "x"});
		assert!(parse_bundle(StatusCode::OK, &bad_token).is_err());
		let no_cert = serde_json::json!({"token": {"p": "P", "s": "S", "k": "K"}});
		assert!(parse_bundle(StatusCode::OK, &no_cert).is_err());
	}

	#[test]
	fn short_is_char_safe_at_boundary() {
		// A cut by bytes would fall inside a character.
		let v = Value::String("é".repeat(SHORT_MAX_CHARS + 100));
		let out = short(&v);
		assert!(out.ends_with('…'));
		assert!(out.chars().count() <= SHORT_MAX_CHARS + 1);
	}

	#[test]
	fn short_shows_full_error_envelope() {
		let v = serde_json::json!({"error":{"code":8208,
			"message":"The extra identification is required.",
			"metadata":{"allowMethods":{
				"backup_code":{"codeLength":8,"enabled":false},
				"backup_email":{"codeLength":8,"enabled":false,"hint":"a***@example.com"},
				"email":{"codeLength":6,"enabled":true,"hint":"a***@example.com"}}}}});
		let out = short(&v);
		assert!(
			!out.ends_with('…'),
			"envelope should not be truncated: {out}"
		);
		assert!(out.contains("allowMethods") && out.contains("\"email\""));
	}

	#[test]
	fn token_exp_parses_or_none() {
		assert_eq!(token_exp(r#"{"exp": 1781664236}"#), Some(1781664236));
		assert_eq!(token_exp(r#"{"sub": "x"}"#), None);
		assert_eq!(token_exp("not json"), None);
	}

	#[tokio::test]
	async fn mint_bundle_returns_cached_without_network() {
		let uid = "9527000CACHETEST0";
		let now = time::OffsetDateTime::now_utc().unix_timestamp();
		let bundle = Sigv3Bundle {
			token_p: "P".into(),
			token_s: "S".into(),
			token_k: "K".into(),
			cert_chain: "C".into(),
		};
		cache()
			.lock()
			.unwrap()
			.insert(uid.to_owned(), (bundle, now + 3600));
		// These credentials would fail on the network.
		let login = CloudLogin {
			account: "nobody@example.com".into(),
			password: "wrong".into(),
			mfa_trust_token: None,
			refresh_token: None,
		};
		let got = mint_bundle(&login, uid).await.unwrap();
		assert_eq!(got.token_p, "P");
		cache().lock().unwrap().remove(uid);
	}

	#[tokio::test]
	async fn mint_bundle_full_flow_against_mock_server() {
		use tokio::io::{AsyncReadExt, AsyncWriteExt};
		use tokio::net::TcpListener;

		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let port = listener.local_addr().unwrap().port();
		// First setter wins; this is the only test that drives the network.
		let _ = TEST_BASE.set(format!("http://127.0.0.1:{port}"));

		let token_p =
			r#"{"ver":3,"sid":"S","sub":"9527000MOCKTEST0","exp":4102444800,"role":"admin"}"#;
		let bundle = format!(
			"{{\"uid\":\"9527000MOCKTEST0\",\"token\":{{\"p\":{token_p:?},\"s\":\"SIG\",\"k\":\"KEY\"}},\
			 \"certChain\":\"-----BEGIN-----\\r\\nAAAA\\r\\n-----END-----\\r\\n\"}}"
		);

		let requests = std::sync::Arc::new(Mutex::new(Vec::<String>::new()));
		let received = requests.clone();
		let server = tokio::spawn(async move {
			loop {
				let Ok((mut s, _)) = listener.accept().await else {
					break;
				};
				let mut buf = vec![0u8; 8192];
				let mut total = 0;
				loop {
					let n = s.read(&mut buf[total..]).await.unwrap_or(0);
					total += n;
					let txt = String::from_utf8_lossy(&buf[..total]);
					if let Some(h) = txt.find("\r\n\r\n") {
						let cl = txt
							.lines()
							.find_map(|l| {
								l.to_ascii_lowercase()
									.strip_prefix("content-length:")
									.map(|v| v.trim().parse::<usize>().unwrap_or(0))
							})
							.unwrap_or(0);
						if total >= h + 4 + cl {
							break;
						}
					}
					if n == 0 || total >= buf.len() {
						break;
					}
				}
				let req = String::from_utf8_lossy(&buf[..total]).to_string();
				received.lock().unwrap().push(req.clone());
				// Marker strings in the request select the reply: `TEST_BASE` is global, so there is one mock.
				let mut status = "200 OK";
				let body = if req.contains("mfa/codes") {
					if req.contains("noid@") {
						"{}".to_string() // missing id -> mfa_create_code error arm
					} else {
						r#"{"id":"CODEID"}"#.to_string()
					}
				} else if req.contains("mfa/sessions") {
					if req.contains("BADSESS") {
						"{}".to_string() // missing id/code -> mfa_create_session error arm
					} else {
						// `data`-wrapped to exercise data_str's nested-object branch.
						r#"{"data":{"id":"SID","code":"SCODE"}}"#.to_string()
					}
				} else if req.contains("oauth2/token") {
					if req.contains("refresh_token=HANGUP") {
						continue;
					} else if req.contains("refresh_token=REFUSED") {
						status = "400 Bad Request";
						r#"{"error":{"code":8198,"symbol":"token_expired"}}"#.to_string()
					} else if req.contains("refresh_token=OUTAGE") {
						status = "503 Service Unavailable";
						r#"{"error":{"code":1}}"#.to_string()
					} else if req.contains("refresh_token=LIMITED") {
						status = "429 Too Many Requests";
						r#"{"error":{"code":2}}"#.to_string()
					} else if req.contains("x-verify-code") || req.contains("session_mode=true") {
						if req.contains("notoken") {
							r#"{"access_token":"BEARER"}"#.to_string()
						} else if req.contains("datatoken") {
							r#"{"data":{"access_token":"BEARER"}}"#.to_string()
						} else if req.contains("wrongcode") {
							r#"{"error":{"code":8200,"symbol":"incorrect_code"}}"#.to_string()
						} else if req.contains("shortexp") {
							r#"{"access_token":"A","mfa_trust_token":"TT"}"#.to_string()
						} else if req.contains("trustonly") {
							// The real API gives this expiry in absolute milliseconds.
							r#"{"access_token":"A","mfa_trust_token":"TT","mfa_trust_token_expires_in":4102444800000}"#.to_string()
						} else if req.contains("refreshonly") {
							r#"{"access_token":"A","refresh_token":"R","refresh_token_expires_in":7776000}"#.to_string()
						} else {
							r#"{"access_token":"A","refresh_token":"R","refresh_token_expires_in":7776000,"mfa_trust_token":"TT","mfa_trust_token_expires_in":4102444800000}"#.to_string()
						}
					} else if req.contains("grant_type=password") {
						r#"{"refresh_token":"R","access_token":"A1"}"#.to_string()
					} else {
						r#"{"access_token":"BEARER"}"#.to_string()
					}
				} else if req.contains("MOCKPOW") && !req.contains("x-api-challenge:") {
					r#"{"error":{"code":8214,"metadata":{"challenge":{"id":"ID","data":{"r":"RR","c":"0123456789abcdef","p":[{"d":4}]}}}}}"#.to_string()
				} else if req.contains("MOCKHUGE") {
					// Valid JSON, so that only its size is wrong.
					bundle.clone() + &" ".repeat(MAX_RESP_BYTES)
				} else {
					bundle.clone()
				};
				let length = if req.contains("MOCKHUGE") {
					String::new()
				} else {
					format!("Content-Length: {}\r\n", body.len())
				};
				let resp = format!("HTTP/1.1 {status}\r\n{length}Connection: close\r\n\r\n{body}");
				let _ = s.write_all(resp.as_bytes()).await;
				let _ = s.shutdown().await;
			}
		});

		let mint = async |uid: &str, trust: Option<&str>, refresh: Option<&str>| {
			requests.lock().unwrap().clear();
			let login = CloudLogin {
				account: "me@example.com".into(),
				password: "pw".into(),
				mfa_trust_token: trust.map(Into::into),
				refresh_token: refresh.map(Into::into),
			};
			let got = mint_bundle(&login, uid).await;
			(got, std::mem::take(&mut *requests.lock().unwrap()))
		};

		let (got, sent) = mint("9527000MOCKTEST0", None, None).await;
		let got = got.expect("mint against mock");
		assert_eq!(got.token_s, "SIG");
		assert_eq!(got.token_k, "KEY");
		assert!(got.token_p.contains("\"role\":\"admin\""));
		assert_eq!(got.cert_chain, "-----BEGIN-----\nAAAA\n-----END-----\n");
		assert_eq!(sent.len(), 3, "{sent:#?}");
		assert!(sent[0].contains("grant_type=password"), "{}", sent[0]);

		// An entry inside the margin counts as expired.
		let old = Sigv3Bundle {
			token_s: "OLD".into(),
			..got
		};
		let exp = time::OffsetDateTime::now_utc().unix_timestamp() + CACHE_MARGIN_SECS - 5;
		cache()
			.lock()
			.unwrap()
			.insert("9527000MOCKTEST0".into(), (old, exp));
		let (got, _) = mint("9527000MOCKTEST0", None, None).await;
		assert_eq!(got.expect("mint again").token_s, "SIG");

		let (got, sent) = mint("9527000MOCKTEST2", Some("TRUST"), None).await;
		assert_eq!(got.expect("mint with trust token").token_s, "SIG");
		assert!(sent[0].contains("mfa_trusted=true"), "{}", sent[0]);
		assert!(sent[0].contains("mfa_trust_token=TRUST"), "{}", sent[0]);

		let (got, sent) = mint("9527000MOCKTEST3", Some("TRUST"), Some("R")).await;
		assert_eq!(got.expect("mint via stored refresh token").token_s, "SIG");
		assert!(sent[0].contains("refresh_token=R&"), "{}", sent[0]);
		assert!(!sent.concat().contains("grant_type=password"), "{sent:#?}");

		let (got, sent) = mint("9527000MOCKTEST4", Some("TRUST"), Some("REFUSED")).await;
		assert_eq!(got.expect("mint after a refused token").token_s, "SIG");
		assert!(sent[1].contains("mfa_trust_token=TRUST"), "{}", sent[1]);

		// No answer about the token itself, so it is not replaced with a password login.
		for (refresh, cause) in [
			("OUTAGE", "HTTP 503"),
			("LIMITED", "HTTP 429"),
			("HANGUP", "connection closed"),
		] {
			let (got, sent) = mint("9527000MOCKTEST5", Some("TRUST"), Some(refresh)).await;
			let err = got.expect_err(refresh);
			assert!(err.to_string().contains(cause), "{refresh}: {err}");
			assert_eq!(sent.len(), 1, "{refresh}: {sent:#?}");
		}

		let (got, sent) = mint("9527000MOCKPOW00", None, None).await;
		assert_eq!(got.expect("mint with proof of work").token_s, "SIG");
		assert!(sent[3].contains("x-api-challenge: type=pow/1;id=ID;token="));

		let (got, _) = mint("9527000MOCKHUGE0", None, None).await;
		let err = got.expect_err("over the size limit").to_string();
		assert!(err.contains("exceeded cap"), "{err}");

		// `TEST_BASE` is global, so the MFA bootstrap is tested here too.
		let auth = mfa_bootstrap("me@example.com", "pw", "email", |m| {
			assert_eq!(m, "email");
			"12345678".to_string()
		})
		.await
		.expect("mfa bootstrap");
		assert_eq!(auth.account, "me@example.com");
		assert_eq!(auth.mfa_trust_token.as_deref(), Some("TT"));
		assert_eq!(auth.refresh_token.as_deref(), Some("R"));
		assert!(auth.is_valid(time::OffsetDateTime::now_utc().unix_timestamp()));

		// `totp` exercises the non-email `data:{account:…}` request shape.
		let totp = mfa_bootstrap("me@example.com", "pw", "totp", |m| {
			assert_eq!(m, "totp");
			"999111".to_string()
		})
		.await
		.expect("totp bootstrap");
		assert_eq!(totp.mfa_trust_token.as_deref(), Some("TT"));

		// An empty code is rejected before the session call.
		let empty = mfa_bootstrap("me@example.com", "pw", "email", |_| "  ".to_string()).await;
		assert!(empty.is_err(), "empty code must error");

		let now = time::OffsetDateTime::now_utc().unix_timestamp();
		for (code, trust, refresh, expiry) in [
			("both", Some("TT"), Some("R"), now + 90 * 86_400),
			("refreshonly", None, Some("R"), now + 90 * 86_400),
			("trustonly", Some("TT"), None, 4_102_444_800),
			("shortexp", Some("TT"), None, now + 29 * 86_400),
		] {
			let auth = mfa_verified_login("me@example.com", "pw", "vid", code)
				.await
				.expect(code);
			assert_eq!(auth.mfa_trust_token.as_deref(), trust, "{code}");
			assert_eq!(auth.refresh_token.as_deref(), refresh, "{code}");
			assert!((auth.expiry_unix_s - expiry).abs() < 60, "{code}: {auth:?}");
		}
		for (code, text) in [
			("notoken", "no reusable token"),
			("datatoken", "no reusable token"),
			("wrongcode", "incorrect_code"),
		] {
			let err = mfa_verified_login("me@example.com", "pw", "vid", code)
				.await
				.expect_err(code)
				.to_string();
			assert!(err.contains(text), "{code}: {err}");
			assert!(!err.contains("BEARER"), "{code}: {err}");
		}

		assert!(
			mfa_create_code("email", "noid@example.com").await.is_err(),
			"missing id -> error"
		);
		assert!(
			mfa_create_session("BADSESS", "x").await.is_err(),
			"missing session id/code -> error"
		);
		server.abort();
	}
}
