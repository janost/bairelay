use std::time::Duration;

use super::Error;
use super::connection::BcSubscription;
use crate::Result;

/// Cameras that answer a SET at all do so within tens of ms; the rest is for slow replies on a
/// busy session.
pub(super) const SET_QUIRK_TIMEOUT: Duration = Duration::from_millis(500);

/// Waits for the reply to a SET. Some firmwares stay silent on success, so no reply within
/// `quirk` counts as accepted.
pub(super) async fn await_set_reply_with_quirk(
	sub: &mut BcSubscription<'_>,
	quirk: Duration,
) -> Result<()> {
	let Ok(reply) = tokio::time::timeout(quirk, sub.recv()).await else {
		return Ok(());
	};
	let msg = reply?;
	if msg.meta.response_code == 200 {
		Ok(())
	} else {
		Err(Error::CameraServiceUnavailable {
			id: msg.meta.msg_id,
			code: msg.meta.response_code,
		})
	}
}
