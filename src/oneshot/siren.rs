use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	cam.siren().await.context("siren trigger failed")?;
	Ok(Outcome::Siren)
}
