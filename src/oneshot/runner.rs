use std::time::Duration;

use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{BcCamera, BcCameraOpt, CameraDriver};
use futures::future::BoxFuture;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::bc_opts::{build_bc_opts_resolved, max_encryption};
use crate::camera::CameraHandle;
use crate::config::{CameraConfig, Config, Power};
use crate::oneshot::errors::InterruptedError;

// Above the ~80 s that discovery needs for its 5 retries with backoff: it only ends a real hang.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(100);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const OP_TIMEOUT: Duration = Duration::from_secs(30);

/// No detection in a one-shot: only an explicit `power` counts.
pub(crate) async fn connect_options(config: &Config, cfg: &CameraConfig) -> Result<BcCameraOpt> {
	let power = cfg.effective_power(Power::Unknown);
	build_bc_opts_resolved(cfg, power, config.cloud_login(cfg).as_ref()).await
}

/// A signal skips the logout: once the connection drops, the camera parks by itself.
pub async fn run<F, T>(
	config: &Config,
	cfg: &CameraConfig,
	cancel: CancellationToken,
	op: F,
) -> Result<T>
where
	F: for<'a> FnOnce(&'a BcCamera) -> BoxFuture<'a, Result<T>>,
{
	run_with_op_timeout(config, cfg, cancel, OP_TIMEOUT, op).await
}

pub async fn run_with_op_timeout<F, T>(
	config: &Config,
	cfg: &CameraConfig,
	cancel: CancellationToken,
	op_timeout: Duration,
	op: F,
) -> Result<T>
where
	F: for<'a> FnOnce(&'a BcCamera) -> BoxFuture<'a, Result<T>>,
{
	let max_enc = max_encryption(cfg);

	tokio::select! {
		_ = cancel.cancelled() => Err(InterruptedError::new().into()),
		res = async move {
			let opts = connect_options(config, cfg).await?;
			let camera = timeout(CONNECT_TIMEOUT, BcCamera::new(&opts))
				.await
				.context("connect timed out")?
				.context("connect failed")?;
			timeout(LOGIN_TIMEOUT, camera.login_with_maxenc(max_enc))
				.await
				.context("login timed out")?
				.context("login failed")?;
			// Log out after a failed or timed-out `op` too, or the camera keeps our session slot
			// until its idle timer runs out.
			let op_result: Result<T> = match timeout(op_timeout, op(&camera)).await {
				Ok(inner) => inner,
				// Keep the `Elapsed` so it classifies as EXIT_CONNECTION.
				Err(elapsed) => Err(anyhow::Error::new(elapsed).context("operation timed out")),
			};
			let _ = camera.logout().await;
			let _ = camera.shutdown().await;
			op_result
		} => res,
	}
}

/// For an `op` that goes on for seconds without a question to the camera: a UDP session ends after
/// 10 s without data from it. A lost session fails `op` too, so the probe's error is dropped.
pub(super) async fn with_probes<T>(cam: &dyn CameraDriver, op: impl Future<Output = T>) -> T {
	let probes = async {
		loop {
			tokio::time::sleep(CameraHandle::KEEPALIVE_INTERVAL).await;
			let _ = cam.keepalive_probe().await;
		}
	};
	tokio::select! {
		out = op => out,
		never = probes => never,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::config::test_helpers::minimal_camera_config;

	#[tokio::test]
	async fn pre_cancelled_token_short_circuits_with_interrupted_error() {
		let cfg = minimal_camera_config("cancel-test");
		let cancel = CancellationToken::new();
		cancel.cancel();

		let op_ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
		let op_ran_inner = op_ran.clone();

		let result: Result<()> = run(&Config::default(), &cfg, cancel, move |_cam| {
			let op_ran_inner = op_ran_inner.clone();
			Box::pin(async move {
				op_ran_inner.store(true, std::sync::atomic::Ordering::Relaxed);
				Ok(())
			})
		})
		.await;

		let err = result.expect_err("pre-cancel must error");
		assert!(
			err.downcast_ref::<InterruptedError>().is_some(),
			"expected InterruptedError, got: {err:#}"
		);
		assert!(
			!op_ran.load(std::sync::atomic::Ordering::Relaxed),
			"op closure must not run when cancel fires first"
		);
	}
}
