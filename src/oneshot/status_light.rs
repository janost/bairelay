use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver, set: Option<bool>) -> Result<Outcome> {
	if let Some(on) = set {
		cam.led_light_set(on)
			.await
			.context("led_light_set failed")?;
	}
	let led = cam.get_ledstate().await.context("get_ledstate failed")?;
	let state = matches!(led.light_state.as_str(), "open");
	Ok(Outcome::StatusLight { state })
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::LedState;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	#[tokio::test]
	async fn status_light_sets_when_asked_and_reports_the_state_it_reads() {
		for (set, light_state, state) in [
			(None, "open", true),
			(None, "close", false),
			(Some(true), "open", true),
			(Some(false), "close", false),
		] {
			let fake = FakeCameraBuilder::new()
				.with_ledstate(move || {
					Ok(LedState {
						light_state: light_state.into(),
						..Default::default()
					})
				})
				.build();
			let outcome = run(&*fake, set).await.unwrap();
			assert_eq!(outcome, Outcome::StatusLight { state }, "{set:?}");
			let sent = fake.calls().led_light_set.lock().unwrap();
			assert_eq!(*sent, Vec::from_iter(set));
		}
	}
}
