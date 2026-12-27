use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	let info = cam.version().await.context("camera version query failed")?;
	Ok(Outcome::Version {
		model: info.model.unwrap_or_else(|| "unknown".into()),
		firmware: info.firmwareVersion,
		hardware: info.hardwareVersion,
		build_day: info.buildDay,
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::VersionInfo;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	#[tokio::test]
	async fn version_maps_all_fields() {
		for (sent, model) in [(Some("Argus 3 Pro"), "Argus 3 Pro"), (None, "unknown")] {
			let fake = FakeCameraBuilder::new()
				.with_version(move || {
					Ok(VersionInfo {
						model: sent.map(Into::into),
						firmwareVersion: "v3.1.0.1234_23112233".into(),
						hardwareVersion: "IPC_523SD8MP".into(),
						buildDay: "build 23112233".into(),
						..Default::default()
					})
				})
				.build();
			assert_eq!(
				run(&*fake).await.unwrap(),
				Outcome::Version {
					model: model.into(),
					firmware: "v3.1.0.1234_23112233".into(),
					hardware: "IPC_523SD8MP".into(),
					build_day: "build 23112233".into(),
				}
			);
		}
	}
}
