use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver, set: Option<bool>) -> Result<Outcome> {
	if let Some(on) = set {
		cam.pir_set(on).await.context("pir_set failed")?;
	}
	// Always read back so both paths return the current state.
	let cfg = cam.get_pirstate().await.context("get_pirstate failed")?;
	Ok(Outcome::Pir {
		enable: cfg.enable != 0,
		sensitivity: cfg.sensiValue.or(cfg.sensitivity),
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::RfAlarmCfg;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	fn cfg_with(enable: u8, sensi: Option<u8>, old: Option<u8>) -> RfAlarmCfg {
		RfAlarmCfg {
			enable,
			sensiValue: sensi,
			sensitivity: old,
			..Default::default()
		}
	}

	#[tokio::test]
	async fn pir_sets_when_asked_and_reports_the_state_it_reads() {
		for (set, reply, enable, sensitivity) in [
			(None, cfg_with(1, Some(50), None), true, Some(50)),
			(Some(true), cfg_with(1, None, Some(80)), true, Some(80)),
			(Some(false), cfg_with(0, None, None), false, None),
		] {
			let fake = FakeCameraBuilder::new()
				.with_pirstate(move || Ok(reply.clone()))
				.build();
			let want = Outcome::Pir {
				enable,
				sensitivity,
			};
			assert_eq!(run(&*fake, set).await.unwrap(), want, "{set:?}");
			assert_eq!(*fake.calls().pir_set.lock().unwrap(), Vec::from_iter(set));
		}
	}
}
