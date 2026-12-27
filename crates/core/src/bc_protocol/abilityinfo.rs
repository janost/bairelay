use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};
use log::*;

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_xml, reply_err_code};

impl AbilityInfo {
	/// The section, the name and `"rw"` or `"ro"` of each ability.
	pub fn abilities(&self) -> impl Iterator<Item = (&'static str, String, &'static str)> {
		let sections = [
			("system", &self.system),
			("network", &self.network),
			("alarm", &self.alarm),
			("image", &self.image),
			("video", &self.video),
			("security", &self.security),
			("replay", &self.replay),
			("ptz", &self.ptz),
			("io", &self.io),
			("streaming", &self.streaming),
		];
		sections.into_iter().flat_map(|(section, token)| {
			let modules = token.iter().flat_map(|token| &token.sub_module);
			let values = modules.flat_map(|module| module.ability_value.split(','));
			values.filter_map(move |ability| {
				let ability = ability.replace(' ', "");
				// Split at the last `_`: names such as `two_way_audio_rw` hold more of them.
				let (name, kind) = ability.rsplit_once('_')?;
				let kind = ["rw", "ro"].into_iter().find(|k| *k == kind)?;
				Some((section, name.to_string(), kind))
			})
		})
	}
}

impl BcCamera {
	/// The abilities of the logged-in user.
	pub async fn get_abilityinfo(&self) -> Result<AbilityInfo> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection.subscribe(MSG_ID_ABILITY_INFO, msg_num).await?;
		let get = Bc {
            meta: BcMeta {
                msg_id: MSG_ID_ABILITY_INFO,
                channel_id: self.channel_id,
                msg_num,
                response_code: 0,
                stream_type: 0,
                class: 0x6414,
            },
            body: BcBody::ModernMsg(ModernMsg {
                extension: Some(Extension {
                    user_name: Some(self.get_credentials().username.clone()),
                    token: Some("system, streaming, PTZ, IO, security, replay, disk,  network, alarm, record, video, image".to_string()),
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

		if let BcBody::ModernMsg(ModernMsg {
			payload:
				Some(BcPayloads::BcXml(BcXml {
					ability_info: Some(ability_info),
					..
				})),
			..
		}) = msg.body
		{
			Ok(ability_info)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "Expected AbilityInfo xml but it was not received",
			})
		}
	}

	/// Fetch the abilities and store them for `check_ability`.
	pub async fn populate_abilities(&self) -> Result<()> {
		let info = self.get_abilityinfo().await?;
		if let Ok(info_str) = quick_xml::se::to_string(&info) {
			debug!("Abilities: {}", info_str);
		}

		let mut abilities = self.abilities.write().await;
		for (_, name, kind) in info.abilities() {
			let kind = match kind {
				"rw" => super::ReadKind::ReadWrite,
				_ => super::ReadKind::ReadOnly,
			};
			abilities.insert(name, kind);
		}

		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn populate_abilities_parses_ro_rw_and_skips_garbage() {
		let mock = MockConnection::new()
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
									ability_value:
										"reboot_rw, general_ro, nothing, odd_xx, , two_way_audio_rw"
											.into(),
								}],
							}),
							network: Some(AbilityInfoToken {
								sub_module: vec![AbilityInfoSubModule {
									channel_id: Some(0),
									ability_value: "ping_rw".into(),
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
		cam.populate_abilities().await.expect("ok");
		cam.has_ability_ro("reboot").await.expect("ro ok");
		cam.has_ability_rw("reboot").await.expect("rw ok");
		cam.has_ability_ro("general").await.expect("ro ok");
		cam.has_ability_rw("two_way_audio").await.expect("rw ok");
		cam.has_ability_rw("general").await.expect_err("only ro");
		assert_eq!(cam.ability_advertised("general").await, Some(true));
		for garbage in ["nothing", "odd", ""] {
			assert_eq!(cam.ability_advertised(garbage).await, Some(false));
		}
	}

	#[tokio::test]
	async fn populate_abilities_propagates_err_from_get_abilityinfo() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_ABILITY_INFO)
			.reply_with(|req| reply_err_code(req, 500))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let err = cam.populate_abilities().await.expect_err("err");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 500, .. }
		));
	}
}
