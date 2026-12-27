use std::time::Duration;

use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;

// As in `mqtt_dispatch`.
const FLOODLIGHT_HOLD_SECS: u16 = 30;

// `listen_on_floodlight` only returns pushes, so without one a read would never end. A battery camera
// fresh from sleep needs more than 3 s for its first push.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn run(cam: &dyn CameraDriver, set: Option<bool>) -> Result<Outcome> {
	if let Some(on) = set {
		cam.set_floodlight_manual(on, FLOODLIGHT_HOLD_SECS)
			.await
			.context("floodlight command failed")?;
		return Ok(Outcome::Floodlight { state: on });
	}
	let state = read_current_state(cam).await?;
	Ok(Outcome::Floodlight { state })
}

async fn read_current_state(cam: &dyn CameraDriver) -> Result<bool> {
	let mut rx = cam
		.listen_on_floodlight()
		.await
		.context("listen_on_floodlight failed")?;
	match tokio::time::timeout(READ_TIMEOUT, rx.recv()).await {
		Ok(Some(list)) => Ok(list
			.floodlight_status_list
			.first()
			.map(|f| f.status != 0)
			.unwrap_or(false)),
		Ok(None) => anyhow::bail!("camera closed the floodlight status channel before sending"),
		Err(_) => anyhow::bail!(
			"the camera did not report its floodlight state within {} s",
			READ_TIMEOUT.as_secs()
		),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{FloodlightStatus, FloodlightStatusList};
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
	use tokio::sync::mpsc;
	use tokio::time::Instant;

	fn single_status(on: bool) -> FloodlightStatusList {
		FloodlightStatusList {
			floodlight_status_list: vec![FloodlightStatus {
				channel_id: 0,
				status: if on { 1 } else { 0 },
			}],
			..Default::default()
		}
	}

	#[tokio::test]
	async fn floodlight_read_on() {
		let (tx, rx) = mpsc::channel(1);
		tx.send(single_status(true)).await.unwrap();
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let outcome = run(&*fake, None).await.unwrap();
		assert_eq!(outcome, Outcome::Floodlight { state: true });
	}

	#[tokio::test]
	async fn floodlight_read_off() {
		let (tx, rx) = mpsc::channel(1);
		tx.send(single_status(false)).await.unwrap();
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let outcome = run(&*fake, None).await.unwrap();
		assert_eq!(outcome, Outcome::Floodlight { state: false });
	}

	#[tokio::test(start_paused = true)]
	async fn floodlight_set_needs_no_status_push() {
		for on in [true, false] {
			let (_tx, rx) = mpsc::channel::<FloodlightStatusList>(1);
			let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
			let outcome = run(&*fake, Some(on)).await.unwrap();
			assert_eq!(outcome, Outcome::Floodlight { state: on });
			assert_eq!(
				*fake.calls().set_floodlight_manual.lock().unwrap(),
				vec![(on, FLOODLIGHT_HOLD_SECS)]
			);
		}
	}

	#[tokio::test]
	async fn floodlight_empty_list_returns_false() {
		let (tx, rx) = mpsc::channel(1);
		tx.send(FloodlightStatusList::default()).await.unwrap();
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let outcome = run(&*fake, None).await.unwrap();
		assert_eq!(outcome, Outcome::Floodlight { state: false });
	}

	#[tokio::test]
	async fn floodlight_channel_closed_errors() {
		let (tx, rx) = mpsc::channel::<FloodlightStatusList>(1);
		drop(tx);
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let err = run(&*fake, None).await.unwrap_err();
		assert!(format!("{:#}", err).contains("closed the floodlight status channel"));
	}

	#[tokio::test(start_paused = true)]
	async fn floodlight_timeout_surfaces_message() {
		let (_tx, rx) = mpsc::channel::<FloodlightStatusList>(1);
		let fake = FakeCameraBuilder::new().with_floodlight_stream(rx).build();
		let start = Instant::now();
		let err = run(&*fake, None).await.unwrap_err();
		assert!(start.elapsed() >= READ_TIMEOUT);
		assert!(format!("{:#}", err).contains("did not report its floodlight state"));
	}
}
