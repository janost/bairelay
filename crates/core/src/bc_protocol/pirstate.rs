use super::{BcCamera, Result, retry_while_waking};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::settings_camera;

impl BcCamera {
	/// Get the [RfAlarmCfg] xml which contains the PIR status of the camera
	pub async fn get_pirstate(&self) -> Result<RfAlarmCfg> {
		self.pir_settings().await?.read()
	}

	async fn pir_settings(&self) -> Result<Settings> {
		self.has_ability_ro("rfAlarm").await?;
		let why = "Expected PirState xml but it was not received";
		retry_while_waking(|| {
			self.request_xml(
				MSG_ID_GET_PIR_ALARM,
				Some(self.pir_extension()),
				|xml| xml.rf_alarm_cfg.take(),
				why,
			)
		})
		.await
	}

	async fn set_pir_settings(&self, rf_alarm_cfg: Settings) -> Result<()> {
		self.has_ability_rw("rfAlarm").await?;
		let xml = BcXml {
			rf_alarm_cfg: Some(rf_alarm_cfg),
			..Default::default()
		};
		self.request_set(MSG_ID_START_PIR_ALARM, Some(self.pir_extension()), xml)
			.await
	}

	fn pir_extension(&self) -> Extension {
		Extension {
			rf_id: Some(self.channel_id),
			..Default::default()
		}
	}

	/// Turns the PIR sensor on or off.
	pub async fn pir_set(&self, state: bool) -> Result<()> {
		let mut pir_state = self.pir_settings().await?;
		pir_state.set("enable", u8::from(state));
		self.set_pir_settings(pir_state).await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// From a battery camera
	const PIR_ON: &str = "<rfAlarmCfg version=\"1.1\"><enable>1</enable><sensiValue>11</sensiValue>\
		<reduceFalseAlarm>0</reduceFalseAlarm><interval>0</interval>\
		<maxAlarmTime>6320216</maxAlarmTime><intervalUseRange>1</intervalUseRange>\
		<intervalSecMin>5</intervalSecMin><intervalSecMax>120</intervalSecMax></rfAlarmCfg>";

	#[tokio::test]
	async fn pir_set_changes_only_enable() {
		for (on, enable) in [(true, "<enable>1<"), (false, "<enable>0<")] {
			let want = PIR_ON.replace("<enable>1<", enable);
			let read = (MSG_ID_GET_PIR_ALARM, PIR_ON);
			let cam = settings_camera(read, (MSG_ID_START_PIR_ALARM, want)).await;
			let done = cam.pir_set(on).await;
			done.unwrap_or_else(|e| panic!("{on}: {e}"));
		}
	}
}
