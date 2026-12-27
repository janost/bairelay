use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use time::format_description::well_known::Rfc3339;

use crate::local_time;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	// Carries the UTC offset, so the camera shows local time.
	let now = local_time::now_local().replace_nanosecond(0)?;
	cam.set_time(now).await.context("set_time failed")?;
	Ok(Outcome::SetTime {
		time: now.format(&Rfc3339)?,
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	#[tokio::test]
	async fn set_time_reports_the_time_that_the_camera_got() {
		let fake = FakeCameraBuilder::new().build();
		let outcome = run(&*fake).await.unwrap();
		let calls = fake.calls().set_time.lock().unwrap();
		assert_eq!(calls.len(), 1);
		assert_eq!(calls[0].nanosecond(), 0);
		let time = calls[0].format(&Rfc3339).unwrap();
		assert_eq!(outcome, Outcome::SetTime { time });
	}
}
