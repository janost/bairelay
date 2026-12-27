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
	/// Log in with AES as the highest encryption. Most other commands need a login first.
	pub async fn login(&self) -> Result<DeviceInfo> {
		self.login_with_maxenc(MaxEncryption::Aes).await
	}
	/// Log in with `max_encryption` as the highest encryption.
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

	#[tokio::test]
	async fn login_legacy_reply_missing_encryption_returns_err() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, BcXml::default()))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	fn encryption_reply(nonce: &str) -> BcXml {
		BcXml {
			encryption: Some(Encryption {
				version: "1".into(),
				nonce: nonce.into(),
				type_: "md5".into(),
				..Default::default()
			}),
			..Default::default()
		}
	}

	fn encryption_reply_sigv3(nonce: &str, cam_pub: &str) -> BcXml {
		BcXml {
			encryption: Some(Encryption {
				version: "1".into(),
				nonce: nonce.into(),
				type_: "md5".into(),
				auth_type_list: Some(AuthTypeList {
					auth_type: vec!["sigV3".into()],
				}),
				sig_ver: Some("v3".into()),
				ecdhe: Some(Ecdhe {
					public_key_algo: "X25519".into(),
					public_key: cam_pub.into(),
					public_key_sign: String::new(),
					iterations: 1000,
				}),
			}),
			..Default::default()
		}
	}

	#[tokio::test]
	async fn login_all_three_max_encryption_variants_hit_enc_byte_branch() {
		use crate::bc_protocol::Credentials;
		for max_enc in [
			MaxEncryption::None,
			MaxEncryption::BcEncrypt,
			MaxEncryption::Aes,
		] {
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_LOGIN)
				.reply_with(|req| reply_200_xml(req, BcXml::default()))
				.build()
				.await;
			let creds = Credentials::new("admin", Some("hunter2"));
			let cam = BcCamera::from_mock_connection_with_credentials(mock, creds).await;
			let err = cam.login_with_maxenc(max_enc).await.expect_err("err");
			assert!(matches!(err, Error::UnintelligibleReply { .. }));
		}
	}

	#[tokio::test]
	async fn login_modern_reply_non_200_returns_credential_error() {
		use crate::bc_protocol::connection::mock::reply_err_code;
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("abc123")))
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_err_code(req, 401))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect_err("err");
		assert!(matches!(err, Error::CameraLoginFail));
	}

	#[tokio::test]
	async fn login_modern_reply_empty_modern_msg_is_auth_failed() {
		use crate::bc_protocol::connection::mock::reply_200_empty;
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("abc123")))
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect_err("err");
		assert!(matches!(err, Error::AuthFailed));
	}

	#[tokio::test]
	async fn login_happy_path_full_three_exchange_round_trip() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("nonce-xyz")))
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						device_info: Some(DeviceInfo {
							version: Some("1".into()),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_ABILITY_INFO)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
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
					},
				)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let info = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect("ok");
		assert_eq!(info.version.as_deref(), Some("1"));
		assert!(cam.logged_in.load(Ordering::Relaxed));
	}

	#[tokio::test]
	async fn login_default_calls_login_with_maxenc_aes() {
		use crate::bc_protocol::Credentials;
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, BcXml::default()))
			.build()
			.await;
		let creds = Credentials::new("admin", Some("hunter2"));
		let cam = BcCamera::from_mock_connection_with_credentials(mock, creds).await;
		let err = cam.login().await.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn login_aes_with_no_password_fails_before_wire_io() {
		// The mock expects no message: the login must fail before anything is sent.
		use crate::bc_protocol::Credentials;
		let mock = MockConnection::new().build().await;
		let creds = Credentials::new("admin", None::<String>);
		let cam = BcCamera::from_mock_connection_with_credentials(mock, creds).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::Aes)
			.await
			.expect_err("must refuse AES + empty");
		assert!(matches!(err, Error::AuthFailed));
	}

	#[tokio::test]
	async fn login_bcencrypt_with_empty_password_fails_before_wire_io() {
		use crate::bc_protocol::Credentials;
		let mock = MockConnection::new().build().await;
		let creds = Credentials::new("admin", Some(""));
		let cam = BcCamera::from_mock_connection_with_credentials(mock, creds).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::BcEncrypt)
			.await
			.expect_err("must refuse BcEncrypt + empty");
		assert!(matches!(err, Error::AuthFailed));
	}

	#[tokio::test]
	async fn login_none_with_empty_password_proceeds_to_wire() {
		use crate::bc_protocol::Credentials;
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, BcXml::default()))
			.build()
			.await;
		let creds = Credentials::new("admin", Some(""));
		let cam = BcCamera::from_mock_connection_with_credentials(mock, creds).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect_err("legacy reply was empty → UnintelligibleReply");
		// The missing Encryption xml proves that the request was sent.
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn login_modern_reply_missing_device_info_returns_unintelligible() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("abc123")))
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("xyz")))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect_err("err");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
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

	#[tokio::test]
	async fn run_sigv3_login_builds_login_and_parses_device_info() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						device_info: Some(DeviceInfo {
							version: Some("9".into()),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let info = cam
			.run_sigv3_login("123456", CAM_PUB, 1000, &test_bundle())
			.await
			.expect("sigV3 login ok");
		assert_eq!(info.version.as_deref(), Some("9"));
		assert!(cam.logged_in.load(Ordering::Relaxed));
	}

	#[tokio::test]
	async fn run_sigv3_login_rejects_non_200() {
		use crate::bc_protocol::connection::mock::reply_err_code;
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_err_code(req, 417))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam
			.run_sigv3_login("1", CAM_PUB, 1000, &test_bundle())
			.await
			.expect_err("417 -> CameraLoginFail");
		assert!(matches!(err, Error::CameraLoginFail));
	}

	#[tokio::test]
	async fn run_sigv3_login_rejects_non_device_info_200() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("nonce")))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam
			.run_sigv3_login("1", CAM_PUB, 1000, &test_bundle())
			.await
			.expect_err("non-DeviceInfo 200 -> err");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}

	#[tokio::test]
	async fn cloud_camera_without_sigv3_offer_is_a_failed_login() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply("abc123")))
			.build()
			.await;
		let mut cam = BcCamera::from_mock_connection(mock).await;
		cam.cloud = Some(test_bundle());
		let err = cam.login().await.expect_err("no sigV3 offer");
		// Not `Error::Cloud`: the camera is awake, and that error would wake it again every minute.
		assert!(matches!(err, Error::CameraLoginFail), "got {err:?}");
	}

	#[tokio::test]
	async fn cloud_camera_logs_in_via_encryption_negotiation() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| reply_200_xml(req, encryption_reply_sigv3("987654321", CAM_PUB)))
			.expect_msg(MSG_ID_LOGIN)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						device_info: Some(DeviceInfo {
							version: Some("5".into()),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.expect_msg(MSG_ID_ABILITY_INFO)
			.reply_with(|req| {
				reply_200_xml(
					req,
					BcXml {
						ability_info: Some(AbilityInfo {
							username: "admin".into(),
							..Default::default()
						}),
						..Default::default()
					},
				)
			})
			.build()
			.await;
		let mut cam = BcCamera::from_mock_connection(mock).await;
		cam.cloud = Some(test_bundle());
		let info = cam
			.login_with_maxenc(MaxEncryption::None)
			.await
			.expect("cloud login over Encryption negotiation");
		assert_eq!(info.version.as_deref(), Some("5"));
		assert!(cam.logged_in.load(Ordering::Relaxed));
	}
}
