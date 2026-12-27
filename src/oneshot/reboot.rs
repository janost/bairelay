use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	cam.reboot().await.context("reboot command failed")?;
	Ok(Outcome::Reboot)
}
