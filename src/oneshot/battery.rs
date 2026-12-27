use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{CameraDriver, Error};
use tokio_util::sync::CancellationToken;

use super::output::Outcome;
use crate::camera_tasks::battery_info_with_retry;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	let info = battery_info_with_retry(cam, "oneshot", &CancellationToken::new())
		.await
		.context("cancelled")?
		.context("battery_info timed out")?
		.map_err(|e| {
			let hint = match e {
				Error::CameraServiceUnavailable { .. } => " (maybe no battery)",
				_ => "",
			};
			anyhow::Error::new(e).context(format!("battery_info failed{hint}"))
		})?;
	// Some Argus firmwares briefly report 101 % on a warm boot.
	Ok(Outcome::Battery {
		percent: info.battery_percent.min(100),
		voltage_mv: info.voltage.max(0) as u32,
		charge_status: info.charge_status,
		low_power: info.low_power != 0,
		temperature_c: info.temperature,
		adapter_status: Some(info.adapter_status).filter(|a| !a.is_empty()),
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::camera_tasks::battery_refused;
	use bairelay_neolink_core::bc::xml::BatteryInfo;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	#[tokio::test(start_paused = true)]
	async fn battery_waits_for_a_waking_camera_and_maps_fields() {
		let waking = std::sync::atomic::AtomicBool::new(true);
		let fake = FakeCameraBuilder::new()
			.with_battery_info(move || {
				if waking.swap(false, std::sync::atomic::Ordering::Relaxed) {
					return Err(battery_refused());
				}
				Ok(BatteryInfo {
					battery_percent: 87,
					voltage: 3942,
					charge_status: "charging".into(),
					adapter_status: "solarPanel".into(),
					temperature: Some(11),
					low_power: 0,
					..Default::default()
				})
			})
			.build();
		let outcome = run(&*fake).await.unwrap();
		assert_eq!(
			outcome,
			Outcome::Battery {
				percent: 87,
				voltage_mv: 3942,
				charge_status: "charging".into(),
				low_power: false,
				temperature_c: Some(11),
				adapter_status: Some("solarPanel".into()),
			}
		);
	}

	#[tokio::test]
	async fn battery_clamps_percent_to_100() {
		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 101,
					voltage: 4200,
					charge_status: "none".into(),
					low_power: 1,
					..Default::default()
				})
			})
			.build();
		let outcome = run(&*fake).await.unwrap();
		let Outcome::Battery {
			percent, low_power, ..
		} = outcome
		else {
			panic!("wrong variant");
		};
		assert_eq!(percent, 100);
		assert!(low_power);
	}

	#[tokio::test]
	async fn battery_missing_temperature_and_adapter_are_none() {
		let fake = FakeCameraBuilder::new()
			.with_battery_info(|| {
				Ok(BatteryInfo {
					battery_percent: 50,
					..Default::default()
				})
			})
			.build();
		let Outcome::Battery {
			temperature_c,
			adapter_status,
			..
		} = run(&*fake).await.unwrap()
		else {
			panic!("wrong variant");
		};
		assert_eq!(temperature_c, None);
		assert_eq!(adapter_status, None);
	}

	#[tokio::test(start_paused = true)]
	async fn battery_error_blames_the_battery_only_after_a_refusal() {
		let rows: [(fn() -> Error, bool); 2] = [
			(battery_refused, true),
			(|| Error::DroppedConnection, false),
		];
		for (error, hint) in rows {
			let fake = FakeCameraBuilder::new()
				.with_battery_info(move || Err(error()))
				.build();
			let err = format!("{:#}", run(&*fake).await.unwrap_err());
			assert!(err.contains("battery_info failed"), "{err}");
			assert_eq!(err.contains("maybe no battery"), hint, "{err}");
		}
	}
}
