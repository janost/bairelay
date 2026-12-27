use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_block, settings_camera};

impl BcCamera {
	/// Get the night-vision mode (`state`) and the status LED (`lightState`); a feature that the
	/// camera lacks holds a placeholder. Checks no ability: some Argus models omit `ledState`.
	pub async fn get_ledstate(&self) -> Result<LedState> {
		self.led_settings().await?.read()
	}

	async fn led_settings(&self) -> Result<Settings> {
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_get = connection.subscribe(MSG_ID_GET_LED_STATUS, msg_num).await?;
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_GET_LED_STATUS,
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

		if let BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(BcXml {
				led_state: Some(ledstate),
				..
			})),
			..
		}) = msg.body
		{
			Ok(ledstate)
		} else {
			Err(Error::UnintelligibleReply {
				reply: std::sync::Arc::new(msg),
				why: "Expected LEDState xml but it was not received",
			})
		}
	}

	async fn set_led_settings(&self, mut led_state: Settings) -> Result<()> {
		let connection = self.get_connection();

		let msg_num = self.new_message_num();
		let mut sub_set = connection.subscribe(MSG_ID_SET_LED_STATUS, msg_num).await?;

		// Only the camera sends this one.
		led_state.remove("ledVersion");
		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_SET_LED_STATUS,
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
					led_state: Some(led_state),
					..Default::default()
				})),
			}),
		};

		sub_set.send(get).await?;
		super::set_helpers::await_set_reply_with_quirk(
			&mut sub_set,
			super::set_helpers::SET_QUIRK_TIMEOUT,
		)
		.await
	}

	/// Set the infrared night-vision mode
	pub async fn irled_light_set(&self, state: LightState) -> Result<()> {
		let mut led_state = self.led_settings().await?;
		let mode = match state {
			LightState::On => "open",
			LightState::Off => "close",
			LightState::Auto => "auto",
		};
		led_state.set("state", mode);
		self.set_led_settings(led_state).await
	}

	/// Switch the blue status LED on or off
	pub async fn led_light_set(&self, state: bool) -> Result<()> {
		let mut led_state = self.led_settings().await?;
		led_state.set("lightState", if state { "open" } else { "close" });
		self.set_led_settings(led_state).await
	}
}

/// Mode of the infrared night vision
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LightState {
	/// Turn the light on
	On,
	/// Turn the light off
	Off,
	/// Follow the ambient light
	Auto,
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The last two elements are only known from other clients.
	const LEDS: &str = "<LedState version=\"1.1\"><channelId>0</channelId><ledVersion>2</ledVersion>\
		<state>auto</state><lightState>close</lightState><doorbellLightState>open</doorbellLightState>\
		<IRLedBrightness>60</IRLedBrightness></LedState>";

	#[tokio::test]
	async fn get_ledstate_reads_both_leds() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_LED_STATUS)
			.reply_with(|req| reply_200_block(req, LEDS))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let leds = cam.get_ledstate().await.expect("ok");
		assert_eq!((&*leds.state, &*leds.light_state), ("auto", "close"));
	}

	/// The camera whose `from` must go back as `to`, without its `ledVersion`
	async fn camera(from: &str, to: &str) -> BcCamera {
		let want = LEDS
			.replace("<ledVersion>2</ledVersion>", "")
			.replace(from, to);
		settings_camera((MSG_ID_GET_LED_STATUS, LEDS), (MSG_ID_SET_LED_STATUS, want)).await
	}

	#[tokio::test]
	async fn irled_light_set_changes_only_the_state() {
		for (mode, to) in [
			(LightState::On, "<state>open<"),
			(LightState::Off, "<state>close<"),
			(LightState::Auto, "<state>auto<"),
		] {
			let cam = camera("<state>auto<", to).await;
			let done = cam.irled_light_set(mode).await;
			done.unwrap_or_else(|e| panic!("{mode:?}: {e}"));
		}
	}

	#[tokio::test]
	async fn led_light_set_changes_only_the_light_state() {
		for (on, to) in [(true, "<lightState>open<"), (false, "<lightState>close<")] {
			let cam = camera("<lightState>close<", to).await;
			let done = cam.led_light_set(on).await;
			done.unwrap_or_else(|e| panic!("{on}: {e}"));
		}
	}
}
