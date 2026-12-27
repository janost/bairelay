use super::{BcCamera, Error, Result, Truncate, md5_string};
use crate::bc::{model::*, xml::*};
use std::sync::atomic::Ordering;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_xml};

/// The highest encryption we accept; the camera answers with the one it uses, never a higher one.
const LEGACY_LOGIN_ENC_NONE: u16 = 0xdc00;
const LEGACY_LOGIN_ENC_BCENCRYPT: u16 = 0xdc01;
const LEGACY_LOGIN_ENC_AES: u16 = 0xdc12;

const MSG_CLASS_LEGACY_LOGIN: u16 = 0x6514;
const MSG_CLASS_MODERN_LOGIN: u16 = 0x6414;
/// Selects the camera's sigV3 login handler. The handler for `0x6414` refuses the cloud token
/// with 417.
const MSG_CLASS_SIGV3_LOGIN: u16 = 0x0000;

/// The highest encryption to offer; the camera may choose a lower one.
#[derive(Debug, Clone, Copy)]
pub enum MaxEncryption {
	/// No encryption
	None,
	/// XOR with a fixed key, on many older models
	BcEncrypt,
	/// AES; some cameras also encrypt the start of each media payload
	Aes,
}

impl BcCamera {
	/// Log in with `max_encryption` as the highest encryption. Most other commands need a login
	/// first.
	#[expect(
		clippy::disallowed_methods,
		reason = "the callers limit the whole login"
	)]
	pub async fn login_with_maxenc(&self, max_encryption: MaxEncryption) -> Result<DeviceInfo> {
		// After an lver=3 handshake the camera does not answer a LoginUpgrade: send the sigV3 login
		// at once, with the nonce of the handshake.
		if let Some(bundle) = &self.cloud
			&& let Some((nonce, pl)) = &self.sigv3_handshake
			&& let Some((cam_pub, iters)) = super::login_sigv3::parse_pl(pl)
		{
			let di = self
				.run_sigv3_login(&nonce.to_string(), &cam_pub, iters, bundle)
				.await?;
			return self.finish_login(di).await;
		}

		let device_info;
		{
			let credentials = self.get_credentials();
			let connection = self.get_connection();
			let msg_num = self.new_message_num();
			let mut sub_login = connection.subscribe(MSG_ID_LOGIN, msg_num).await?;

			// The legacy message gets the Encryption details back, the modern one a DeviceInfo.

			let enc_byte = match max_encryption {
				MaxEncryption::None => LEGACY_LOGIN_ENC_NONE,
				MaxEncryption::BcEncrypt => LEGACY_LOGIN_ENC_BCENCRYPT,
				MaxEncryption::Aes => LEGACY_LOGIN_ENC_AES,
			};
			let legacy_login = Bc {
				meta: BcMeta {
					msg_id: MSG_ID_LOGIN,
					channel_id: self.channel_id,
					msg_num,
					stream_type: 0,
					response_code: enc_byte,
					class: MSG_CLASS_LEGACY_LOGIN,
				},
				body: BcBody::LegacyMsg(LegacyMsg::LoginUpgrade),
			};

			sub_login.send(legacy_login).await?;

			let legacy_reply = sub_login.recv().await?;

			let nonce: String;
			let sigv3: Option<(String, u32)>;
			let auth_types: Vec<String>;
			match &legacy_reply.body {
				BcBody::ModernMsg(ModernMsg {
					payload:
						Some(BcPayloads::BcXml(BcXml {
							encryption: Some(encryption),
							..
						})),
					..
				}) => {
					nonce = encryption.nonce.clone();
					auth_types = encryption
						.auth_type_list
						.as_ref()
						.map(|l| l.auth_type.clone())
						.unwrap_or_default();
					sigv3 = match (&encryption.ecdhe, encryption.sig_ver.as_deref()) {
						(Some(ecdhe), Some("v3")) => {
							log::debug!(
								"login: camera offers sigV3/ECDHE (algo={}, iterations={})",
								ecdhe.public_key_algo,
								ecdhe.iterations
							);
							Some((ecdhe.public_key.clone(), ecdhe.iterations))
						}
						_ => None,
					};
				}
				_ => {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(legacy_reply),
						why: "Expected an Encryption message back",
					});
				}
			}

			log::debug!(
				"login: camera offered auth types {:?} (sigV3={})",
				auth_types,
				sigv3.is_some()
			);

			// Discovery without the lver=3 handshake (remote, map, relay): the nonce and the key offer
			// come with the Encryption reply instead.
			if let Some(bundle) = &self.cloud {
				// Other cameras advertise sigV3 too, but take the password.
				if let Some((cam_pub, iters)) = sigv3.clone() {
					drop(sub_login);
					let di = self
						.run_sigv3_login(&nonce, &cam_pub, iters, bundle)
						.await?;
					return self.finish_login(di).await;
				}
				return Err(Error::CameraLoginFail {
					code: None,
					hint: "it does not offer the cloud login",
				});
			}

			// The nonce stops a replay, but not offline guessing: use a long random password.

			{
				let modern_password = credentials.password.clone().unwrap_or_default();
				let concat_username = format!("{}{}", credentials.username, nonce);
				let concat_password = format!("{}{}", modern_password, nonce);
				let md5_username = md5_string(&concat_username, Truncate);
				let md5_password = md5_string(&concat_password, Truncate);

				let login_user = LoginUser {
					version: xml_ver(),
					user_name: md5_username,
					password: md5_password,
					user_ver: 1,
					..Default::default()
				};

				let modern_login = Bc::new_from_xml(
					BcMeta {
						msg_id: MSG_ID_LOGIN,
						channel_id: self.channel_id,
						msg_num,
						stream_type: 0,
						response_code: 0,
						class: MSG_CLASS_MODERN_LOGIN,
					},
					BcXml {
						login_user: Some(login_user),
						login_net: Some(LoginNet::default()),
						..Default::default()
					},
				);

				sub_login.send(modern_login).await?;
				let reply = sub_login.recv().await?;
				// Some firmware accepts the plain login although it offers sigV3.
				let hint = match sigv3 {
					Some(_) => {
						"if the password is correct, this camera wants the cloud login: remove it \
						 from the Reolink account, or set discovery=\"cloud\" (see docs/cloud-account.md)"
					}
					None => "check username and password",
				};
				device_info = self.accept_login(reply, hint)?;
			}
		}

		self.finish_login(device_info).await
	}

	/// The device information in the answer to a login. `hint` is for a refusal.
	fn accept_login(&self, reply: Bc, hint: &'static str) -> Result<DeviceInfo> {
		let code = reply.meta.response_code;
		if code != 200 {
			log::warn!("login reject reply body: {:?}", reply.body);
			let hint = match code {
				400 => "it may still be waking up",
				_ => hint,
			};
			let code = Some(code);
			return Err(Error::CameraLoginFail { code, hint });
		}
		match reply.body {
			BcBody::ModernMsg(ModernMsg {
				payload:
					Some(BcPayloads::BcXml(BcXml {
						device_info: Some(info),
						..
					})),
				..
			}) => {
				self.logged_in.store(true, Ordering::Relaxed);
				Ok(info)
			}
			BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: None,
			}) => Err(Error::AuthFailed),
			body => Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(Bc {
					meta: reply.meta,
					body,
				}),
				why: "Expected a DeviceInfo message back from login",
			}),
		}
	}

	/// The abilities are advisory, and account cameras refuse the query with 421: neither that nor
	/// silence may fail a login that the camera has accepted.
	async fn finish_login(&self, device_info: DeviceInfo) -> Result<DeviceInfo> {
		log::debug!("Populating abilities");
		match self.populate_abilities().await {
			Err(
				e @ (Error::CameraServiceUnavailable { .. }
				| Error::UnintelligibleReply { .. }
				| Error::Timeout(_)),
			) => log::warn!("AbilityInfo unavailable ({e}); continuing without it"),
			populated => populated?,
		}
		Ok(device_info)
	}

	#[expect(
		clippy::disallowed_methods,
		reason = "the callers limit the whole login"
	)]
	async fn run_sigv3_login(
		&self,
		nonce: &str,
		cam_pub: &str,
		iters: u32,
		bundle: &crate::cloud::Sigv3Bundle,
	) -> Result<DeviceInfo> {
		let credentials = self.get_credentials();
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub = connection.subscribe(MSG_ID_LOGIN, msg_num).await?;

		// The cloud token authenticates, not the password: like the official app, send
		// md5("" + nonce).
		let md5_username = md5_string(&format!("{}{}", credentials.username, nonce), Truncate);
		let md5_password = md5_string(nonce, Truncate);
		let unix_time = time::OffsetDateTime::now_utc().unix_timestamp();

		let extras = super::login_sigv3::build_sigv3_extras(
			nonce,
			cam_pub,
			iters,
			unix_time,
			&bundle.token_p,
			&bundle.token_s,
		)?;
		// Never sent: the codec takes the AES key for the time after the login from it.
		let session_aes = Some((extras.session_key, extras.session_iv));
		let login_user = LoginUser {
			version: xml_ver(),
			user_name: md5_username,
			password: md5_password,
			user_ver: 1,
			client_type: Some("app".to_string()),
			public_key: Some(extras.public_key),
			cipher_content: Some(extras.cipher_content),
			token_key: Some(bundle.token_k.clone()),
			cert_chain: Some(bundle.cert_chain.clone()),
			session_aes,
		};
		let modern_login = Bc::new_from_xml(
			BcMeta {
				msg_id: MSG_ID_LOGIN,
				channel_id: self.channel_id,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: MSG_CLASS_SIGV3_LOGIN,
			},
			BcXml {
				login_user: Some(login_user),
				login_net: Some(LoginNet::default()),
				..Default::default()
			},
		);
		log::debug!("sigV3 login: sending (nonce={nonce}, iterations={iters})");
		log::debug!("sigV3 login body: {:?}", modern_login.body);
		sub.send(modern_login).await?;
		let reply = sub.recv().await?;
		log::debug!(
			"sigV3 login: camera replied response_code={}",
			reply.meta.response_code
		);
		self.accept_login(reply, "it did not accept the cloud login")
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::connection::mock::{inspect_xml, reply_200_empty, reply_err_code};

	/// A camera before the login, for user `admin` with password `hunter2`
	async fn camera(mock: MockConnection) -> BcCamera {
		let credentials = crate::Credentials::new("admin", Some("hunter2"));
		let cam = BcCamera::from_mock_connection_with_credentials(mock, credentials).await;
		cam.logged_in.store(false, Ordering::Relaxed);
		cam
	}

	fn encryption(nonce: &str) -> Encryption {
		Encryption {
			version: "1".into(),
			nonce: nonce.into(),
			type_: "md5".into(),
			..Default::default()
		}
	}

	fn sigv3_encryption(nonce: &str) -> Encryption {
		Encryption {
			auth_type_list: Some(AuthTypeList {
				auth_type: vec!["sigV3".into()],
			}),
			sig_ver: Some("v3".into()),
			ecdhe: Some(Ecdhe {
				public_key_algo: "X25519".into(),
				public_key: CAM_PUB.into(),
				public_key_sign: String::new(),
				iterations: 1000,
			}),
			..encryption(nonce)
		}
	}

	fn reply_encryption(req: &Bc, encryption: Encryption) -> Bc {
		let xml = BcXml {
			encryption: Some(encryption),
			..Default::default()
		};
		reply_200_xml(req, xml)
	}

	fn reply_device_info(req: &Bc) -> Bc {
		let xml = BcXml {
			device_info: Some(DeviceInfo {
				version: Some("9".into()),
				..Default::default()
			}),
			..Default::default()
		};
		reply_200_xml(req, xml)
	}

	fn reply_can_reboot(req: &Bc) -> Bc {
		let xml = BcXml {
			ability_info: Some(AbilityInfo {
				username: "admin".into(),
				system: Some(AbilityInfoToken {
					sub_module: vec![AbilityInfoSubModule {
						channel_id: Some(0),
						ability_value: "reboot_rw".into(),
					}],
				}),
				..Default::default()
			}),
			..Default::default()
		};
		reply_200_xml(req, xml)
	}

	#[tokio::test]
	async fn the_first_message_offers_the_highest_encryption() {
		for (max_encryption, code) in [
			(MaxEncryption::None, 0xdc00),
			(MaxEncryption::BcEncrypt, 0xdc01),
			(MaxEncryption::Aes, 0xdc12),
		] {
			let mut mock = MockConnection::new()
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(|req| reply_200_xml(req, BcXml::default()))
				.build()
				.await;
			let script = mock.script();
			let login = camera(mock).await.login_with_maxenc(max_encryption).await;
			assert!(matches!(login, Err(Error::UnintelligibleReply { .. })));
			let sent = &script.finished().await[0].meta;
			assert_eq!((sent.class, sent.response_code), (0x6514, code));
		}
	}

	#[tokio::test]
	async fn a_password_login_sends_digests_and_reads_the_abilities() {
		let mut mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_encryption(req, encryption("nonce-xyz")))
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(reply_device_info)
			.expect_msg(MSG_ID_ABILITY_INFO)
			.reply_with(reply_can_reboot)
			.build()
			.await;
		let script = mock.script();
		let cam = camera(mock).await;
		let info = cam.login_with_maxenc(MaxEncryption::Aes).await.expect("ok");
		assert_eq!(info.version.as_deref(), Some("9"));
		assert!(cam.logged_in.load(Ordering::Relaxed));
		cam.has_ability_rw("reboot").await.expect("listed");
		cam.has_ability_ro("ledState")
			.await
			.expect_err("not listed");

		let login = &script.finished().await[1];
		assert_eq!(login.meta.class, 0x6414);
		let user = inspect_xml(login).login_user.as_ref().expect("LoginUser");
		// printf adminnonce-xyz | md5sum, without the last character
		assert_eq!(user.user_name, "9CBDC71C8739EA5FBA3FEC7200DD256");
		assert_eq!(user.password, "A3E3B8AFE41DEFB8308FD6331D1E39E");
	}

	fn test_bundle() -> crate::cloud::Sigv3Bundle {
		crate::cloud::Sigv3Bundle {
			token_p: "TOKENP".into(),
			token_s: "TOKENS".into(),
			token_k: "TOKENK".into(),
			cert_chain: "-----BEGIN-----\nAAAA\n-----END-----\n".into(),
		}
	}

	const CAM_PUB: &str = "FkTDv8H1jQKkU/nZkWPfxT8A7JArl7OqWwNQ4jerHCw=";

	/// The offer of the camera comes from the discovery, or with the answer to the first message.
	#[tokio::test]
	async fn a_cloud_login_sends_the_token_on_both_ways() {
		for from_discovery in [true, false] {
			let mut mock = MockConnection::new();
			if !from_discovery {
				mock = mock
					.expect_msg(MSG_ID_LOGIN)
					.reply_with(|req| reply_encryption(req, sigv3_encryption("123456")));
			}
			let mut mock = mock
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(reply_device_info)
				.expect_msg(MSG_ID_ABILITY_INFO)
				.reply_with(|req| reply_err_code(req, 421))
				.build()
				.await;
			let script = mock.script();
			let mut cam = camera(mock).await;
			cam.cloud = Some(test_bundle());
			cam.sigv3_handshake =
				from_discovery.then(|| (123456, format!("P2=v3,P4={CAM_PUB},P6=1000")));
			let info = cam.login_with_maxenc(MaxEncryption::Aes).await.expect("ok");
			assert_eq!(info.version.as_deref(), Some("9"));
			assert!(cam.logged_in.load(Ordering::Relaxed));

			let sent = script.finished().await;
			let login = &sent[sent.len() - 2];
			assert_eq!(login.meta.class, 0);
			let user = inspect_xml(login).login_user.as_ref().expect("LoginUser");
			// printf 123456 | md5sum, without the last character
			assert_eq!(user.password, "E10ADC3949BA59ABBE56E057F20F883");
			assert_eq!(user.client_type.as_deref(), Some("app"));
			assert_eq!(user.token_key.as_deref(), Some("TOKENK"));
			assert_eq!(user.cert_chain, Some(test_bundle().cert_chain));
			assert!(user.public_key.is_some() && user.cipher_content.is_some());
		}
	}

	/// The start of the error, and whether it advises the cloud login.
	#[tokio::test]
	async fn a_refused_login_says_why() {
		type Reply = fn(&Bc) -> Bc;
		let plain: fn() -> Encryption = || encryption("1");
		let sigv3: fn() -> Encryption = || sigv3_encryption("1");
		let refused: Reply = |req| reply_err_code(req, 401);
		let waking: Reply = |req| reply_err_code(req, 400);
		let empty: Reply = reply_200_empty;
		let other: Reply = |req| reply_encryption(req, encryption("1"));
		for (cloud, offer, reply, want, cloud_advice) in [
			(
				false,
				plain,
				Some(refused),
				"CameraLoginFail { code: Some(401)",
				false,
			),
			(
				false,
				sigv3,
				Some(refused),
				"CameraLoginFail { code: Some(401)",
				true,
			),
			(
				false,
				sigv3,
				Some(waking),
				"CameraLoginFail { code: Some(400)",
				false,
			),
			(false, plain, Some(empty), "AuthFailed", false),
			(false, plain, Some(other), "UnintelligibleReply", false),
			(
				true,
				sigv3,
				Some(refused),
				"CameraLoginFail { code: Some(401)",
				false,
			),
			(true, sigv3, Some(empty), "AuthFailed", false),
			// The camera is awake, so not `Error::Cloud`: that would wake it again every minute.
			(true, plain, None, "CameraLoginFail { code: None", false),
		] {
			let mut mock = MockConnection::new()
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(move |req| reply_encryption(req, offer()));
			if let Some(reply) = reply {
				mock = mock.expect_msg(MSG_ID_LOGIN).reply_with(reply);
			}
			let mut cam = camera(mock.build().await).await;
			cam.cloud = cloud.then(test_bundle);
			let err = cam.login_with_maxenc(MaxEncryption::Aes).await;
			let err = format!("{:?}", err.expect_err(want));
			assert!(err.starts_with(want), "{want}: {err}");
			assert_eq!(err.contains("cloud-account.md"), cloud_advice, "{err}");
			assert!(!cam.logged_in.load(Ordering::Relaxed), "{want}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn only_a_lost_connection_in_the_ability_query_ends_the_login() {
		type Replies = fn(&Bc) -> Vec<Bc>;
		let rows: [(&str, Option<Replies>, bool); 3] = [
			("refused", Some(|req| vec![reply_err_code(req, 400)]), true),
			("no reply", Some(|_| vec![]), true),
			("connection lost", None, false),
		];
		for (name, replies, logged_in) in rows {
			let mut mock = MockConnection::new()
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(|req| reply_encryption(req, encryption("1")))
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(reply_device_info);
			if let Some(replies) = replies {
				mock = mock
					.expect_msg(MSG_ID_ABILITY_INFO)
					.reply_with_many(replies);
			}
			let cam = camera(mock.build().await).await;
			let login = cam.login_with_maxenc(MaxEncryption::Aes).await;
			assert_eq!(login.is_ok(), logged_in, "{name}: {login:?}");
		}
	}
}
