use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use crate::local_time;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	// Carries the UTC offset, so the camera shows local time.
	let now = local_time::now_local();
	cam.set_time(now).await.context("set_time failed")?;
	Ok(Outcome::SetTime {
		utc: now.to_string(),
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	#[tokio::test]
	async fn set_time_records_call_and_returns_utc_string() {
		let fake = FakeCameraBuilder::new().build();
		let outcome = run(&*fake).await.unwrap();
		let Outcome::SetTime { utc } = outcome else {
			panic!("wrong variant");
		};
		assert!(!utc.is_empty());
		let calls = fake.calls().set_time.lock().unwrap();
		assert_eq!(calls.len(), 1);
		let year = calls[0].year();
		assert!(utc.starts_with(&year.to_string()));
	}
}
