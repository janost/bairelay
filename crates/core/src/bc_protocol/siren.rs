use super::{BcCamera, Result};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_200_empty};

impl BcCamera {
	/// Trigger the siren
	pub async fn siren(&self) -> Result<()> {
		self.has_ability_rw("siren").await?;
		let play = BcXml {
			audio_play_info: Some(AudioPlayInfo {
				channel_id: self.channel_id,
				play_mode: 0,
				play_duration: 0,
				play_times: 1,
				on_off: 0,
			}),
			..Default::default()
		};
		let channel = Some(self.channel_extension());
		self.request(MSG_ID_PLAY_AUDIO, channel, Some(play)).await?;
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn siren_happy_path() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_PLAY_AUDIO)
			.reply_with_xml(|req, xml| {
				let info = xml
					.audio_play_info
					.as_ref()
					.expect("audio_play_info on siren request");
				// `play_times` 0 would make the command a silent no-op.
				assert_eq!(info.play_times, 1);
				assert_eq!(info.play_mode, 0);
				assert_eq!(info.play_duration, 0);
				assert_eq!(info.on_off, 0);
				assert_eq!(info.channel_id, 0);
				reply_200_empty(req)
			})
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("siren", true).await;
		cam.siren().await.expect("siren should succeed");
	}
}
