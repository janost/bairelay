use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, reply_200_block, reply_200_empty, reply_200_xml, sent_block,
};

/// Written when the camera sends no version.
const HA_CFG_VERSION: &str = "1.1";

impl BcCamera {
	/// Read the camera's `<HaCfg>` webhook configuration; `None` if the 200 reply has none. No
	/// ability check: `Support.webhook` does not cover it, only a good reply proves support.
	pub async fn get_ha_cfg(&self) -> Result<Option<HaCfg>> {
		let settings = self.ha_cfg_settings().await?;
		settings.map(|s| s.read()).transpose()
	}

	async fn ha_cfg_settings(&self) -> Result<Option<Settings>> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection.subscribe(MSG_ID_GET_HA_CFG, msg_num).await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_GET_HA_CFG,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: None,
			}),
		};

		sub_get.send(get).await?;
		let msg = sub_get.recv().await?;
		if msg.meta.response_code != 200 {
			return Err(Error::CameraServiceUnavailable {
				id: msg.meta.msg_id,
				code: msg.meta.response_code,
			});
		}

		Ok(match msg.body {
			BcBody::ModernMsg(ModernMsg {
				payload: Some(BcPayloads::BcXml(BcXml { ha_cfg, .. })),
				..
			}) => ha_cfg,
			_ => None,
		})
	}

	/// Write `cfg` into the camera's webhook configuration, then read back what the camera stored.
	pub async fn set_ha_cfg(&self, cfg: &HaCfg) -> Result<Option<HaCfg>> {
		let settings = self.ha_cfg_settings().await?;
		let mut settings = settings.ok_or(Error::Other("the camera sent no HaCfg to change"))?;
		if settings.text("@version").is_none_or(str::is_empty) {
			settings.set("@version", HA_CFG_VERSION);
		}
		settings.set("enable", cfg.enable);
		settings.set("url", &cfg.url);
		settings.set("verify_cert", cfg.verify_cert);

		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_set = connection.subscribe(MSG_ID_SET_HA_CFG, msg_num).await?;
		let set = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_SET_HA_CFG,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: Some(Extension {
					channel_id: Some(self.channel_id),
					..Default::default()
				}),
				payload: Some(BcPayloads::BcXml(BcXml {
					ha_cfg: Some(settings),
					..Default::default()
				})),
			}),
		};

		sub_set.send(set).await?;
		super::set_helpers::await_set_reply_with_quirk(
			&mut sub_set,
			super::set_helpers::SET_QUIRK_TIMEOUT,
		)
		.await?;
		drop(sub_set);
		self.get_ha_cfg().await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const URL: &str = "http://192.0.2.10:8080/hook/cam1";
	const ARMED: &str = "<HaCfg version=\"1.1\"><enable>1</enable>\
		<url>http://192.0.2.10:8080/hook/cam1</url><verify_cert>0</verify_cert></HaCfg>";

	fn armed() -> HaCfg {
		HaCfg {
			enable: 1,
			url: URL.into(),
			verify_cert: 0,
		}
	}

	fn assert_channel_extension(req: &Bc) {
		let BcBody::ModernMsg(ModernMsg { extension, .. }) = &req.body else {
			panic!("modern body expected");
		};
		let ext = extension.as_ref().expect("extension on request");
		assert_eq!(ext.channel_id, Some(0));
	}

	#[tokio::test]
	async fn without_the_block_ha_cfg_is_unsupported_and_never_written() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_HA_CFG)
			.reply_with(reply_200_empty)
			.expect_msg(MSG_ID_GET_HA_CFG)
			.reply_with(|req| reply_200_xml(req, BcXml::default()))
			.expect_msg(MSG_ID_GET_HA_CFG)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		assert_eq!(cam.get_ha_cfg().await.expect("empty body"), None);
		assert_eq!(cam.get_ha_cfg().await.expect("empty XML"), None);
		// A write would end the mock connection and give another error.
		let err = cam
			.set_ha_cfg(&armed())
			.await
			.expect_err("nothing to change");
		assert!(
			err.to_string()
				.ends_with("the camera sent no HaCfg to change"),
			"{err}"
		);
	}

	#[tokio::test]
	async fn set_ha_cfg_changes_only_its_elements_then_reads_back() {
		let more = "<HaCfg version=\"1.2\" id=\"7\"><enable>0</enable><events><type>1</type></events>\
			<url>http://192.0.2.9/a?b=1&amp;c=2</url><verify_cert>1</verify_cert><name>x</name></HaCfg>";
		let more_armed = more
			.replace("<enable>0<", "<enable>1<")
			.replace("http://192.0.2.9/a?b=1&amp;c=2", URL)
			.replace("<verify_cert>1<", "<verify_cert>0<");
		for (stored, want) in [
			(ARMED, ARMED),
			("<HaCfg/>", ARMED),
			("<HaCfg version=\"\"><enable>0</enable></HaCfg>", ARMED),
			(more, more_armed.as_str()),
		] {
			let sent = want.to_string();
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_GET_HA_CFG)
				.reply_with(move |req| {
					assert_channel_extension(req);
					reply_200_block(req, stored)
				})
				.expect_msg(MSG_ID_SET_HA_CFG)
				.reply_with(move |req| {
					assert_channel_extension(req);
					assert_eq!(sent_block(req), sent);
					reply_200_empty(req)
				})
				.expect_msg(MSG_ID_GET_HA_CFG)
				.reply_with(|req| reply_200_block(req, ARMED))
				.build()
				.await;
			let cam = BcCamera::from_mock_connection(mock).await;
			let back = cam.set_ha_cfg(&armed()).await.expect(stored);
			assert_eq!(back, Some(armed()), "{stored}");
		}
	}
}
