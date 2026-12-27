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
			return Ok(self.finish_cloud_login(di).await);
		}

		let device_info;
		{
			let credentials = self.get_credentials();
			let connection = self.get_connection();
			let msg_num = self.new_message_num();
			let mut sub_login = connection.subscribe(MSG_ID_LOGIN, msg_num).await?;

			// The legacy message gets the Encryption details back, the modern one a DeviceInfo.

			// Without a password the camera answers with a plain 401, which hides the config mistake.
			if self.cloud.is_none() {
				match max_encryption {
					MaxEncryption::Aes | MaxEncryption::BcEncrypt => {
						let pw_present = credentials
							.password
							.as_deref()
							.map(|p| !p.is_empty())
							.unwrap_or(false);
						if !pw_present {
							log::warn!(
								"login refused: {:?} requires a non-empty password",
								max_encryption
							);
							return Err(Error::AuthFailed);
						}
					}
					MaxEncryption::None => {}
				}
			}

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
							log::info!(
								"login: camera requires sigV3/ECDHE (algo={}, iterations={})",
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

			log::info!(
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
					return Ok(self.finish_cloud_login(di).await);
				}
				log::warn!(
					"cloud camera did not offer sigV3 over the login negotiation \
					 (auth types {auth_types:?}); cannot complete a cloud login"
				);
				return Err(Error::CameraLoginFail);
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

				// Some firmware accepts the plain login although it advertises sigV3.
				if sigv3.is_some() {
					log::warn!(
						"login: camera advertises sigV3 but is not configured \
						 discovery=\"cloud\"; sending the plain password login"
					);
				}
				sub_login.send(modern_login).await?;
				let modern_reply = sub_login.recv().await?;
				if modern_reply.meta.response_code != 200 {
					log::warn!(
						"login rejected: camera replied response_code={} to the modern login",
						modern_reply.meta.response_code
					);
					if sigv3.is_some() {
						log::warn!(
							"login: this camera requires sigV3 — set discovery=\"cloud\" with \
							 cloud_account/cloud_password (see docs/cloud-account.md)"
						);
					}
					log::warn!("login reject reply body: {:?}", modern_reply.body);
					return Err(Error::CameraLoginFail);
				}

				match modern_reply.body {
					BcBody::ModernMsg(ModernMsg {
						payload:
							Some(BcPayloads::BcXml(BcXml {
								device_info: Some(info),
								..
							})),
						..
					}) => {
						self.logged_in.store(true, Ordering::Relaxed);
						device_info = info;
					}
					BcBody::ModernMsg(ModernMsg {
						extension: None,
						payload: None,
					}) => {
						log::warn!(
							"login rejected: camera replied 200 with an empty body (no DeviceInfo)"
						);
						return Err(Error::AuthFailed);
					}
					other => {
						return Err(Error::UnintelligibleReply {
							reply: std::sync::Arc::new(Bc {
								meta: modern_reply.meta,
								body: other,
							}),
							why: "Expected a DeviceInfo message back from login",
						});
					}
				}
			}
		}

		log::debug!("Populating abilities");
		self.populate_abilities().await?;
		Ok(device_info)
	}

	/// Account cameras answer the ability query right after the login with 421. The abilities are
	/// advisory, so that must not fail the login.
	async fn finish_cloud_login(&self, device_info: DeviceInfo) -> DeviceInfo {
		if let Err(e) = self.populate_abilities().await {
			log::warn!("sigV3: AbilityInfo unavailable ({e}); continuing without it");
		}
		device_info
	}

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
		log::info!("sigV3 login: sending (nonce={nonce}, iterations={iters})");
		log::debug!("sigV3 login body: {:?}", modern_login.body);
		sub.send(modern_login).await?;
		let reply = sub.recv().await?;
		log::info!(
			"sigV3 login: camera replied response_code={}",
			reply.meta.response_code
		);
		if reply.meta.response_code != 200 {
			log::warn!("sigV3 login reject body: {:?}", reply.body);
			return Err(Error::CameraLoginFail);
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
				log::info!("sigV3 login accepted by camera (response_code=200)");
				self.logged_in.store(true, Ordering::Relaxed);
				Ok(info)
			}
			other => Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(Bc {
					meta: reply.meta,
					body: other,
				}),
				why: "Expected a DeviceInfo message back from sigV3 login",
			}),
		}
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

	#[tokio::test]
	async fn a_refused_login_says_why() {
		type Reply = fn(&Bc) -> Bc;
		let no_offer: fn() -> Encryption = || encryption("1");
		let offer: fn() -> Encryption = || sigv3_encryption("1");
		let refused: Reply = |req| reply_err_code(req, 401);
		let other: Reply = |req| reply_encryption(req, encryption("1"));
		for (cloud, offered, reply, want) in [
			(false, no_offer, Some(refused), "CameraLoginFail"),
			(false, offer, Some(refused), "CameraLoginFail"),
			(
				false,
				no_offer,
				Some(reply_200_empty as Reply),
				"AuthFailed",
			),
			(false, no_offer, Some(other), "UnintelligibleReply"),
			(true, offer, Some(refused), "CameraLoginFail"),
			(true, offer, Some(other), "UnintelligibleReply"),
			(true, no_offer, None, "CameraLoginFail"),
		] {
			let mut mock = MockConnection::new()
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(move |req| reply_encryption(req, offered()));
			if let Some(reply) = reply {
				mock = mock.expect_msg(MSG_ID_LOGIN).reply_with(reply);
			}
			let mut cam = camera(mock.build().await).await;
			cam.cloud = cloud.then(test_bundle);
			let err = cam.login_with_maxenc(MaxEncryption::Aes).await;
			let err = format!("{:?}", err.expect_err(want));
			assert!(err.starts_with(want), "{want}: {err}");
			assert!(!cam.logged_in.load(Ordering::Relaxed), "{want}");
		}
	}

	#[tokio::test]
	async fn a_login_without_a_password_fails_before_wire_io() {
		for (password, max_encryption) in [
			(None, MaxEncryption::Aes),
			(Some(""), MaxEncryption::BcEncrypt),
		] {
			let mock = MockConnection::new().build().await;
			let credentials = crate::Credentials::new("admin", password);
			let cam = BcCamera::from_mock_connection_with_credentials(mock, credentials).await;
			let login = cam.login_with_maxenc(max_encryption).await;
			assert!(matches!(login, Err(Error::AuthFailed)), "{login:?}");
		}
	}
}
