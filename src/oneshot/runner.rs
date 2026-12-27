use std::time::Duration;

use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{BcCamera, BcCameraOpt, CameraDriver, Direction};
use futures::future::BoxFuture;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::bc_opts::{build_bc_opts_resolved, max_encryption};
use crate::camera::CameraHandle;
use crate::cli::{Command, PtzCommand};
use crate::config::{CameraConfig, Config, Power};
use crate::oneshot::errors::InterruptedError;

// Above the ~80 s that discovery needs for its 5 retries with backoff: it only ends a real hang.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(100);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const OP_TIMEOUT: Duration = Duration::from_secs(30);
/// From a signal to the exit.
const INTERRUPT_LIMIT: Duration = Duration::from_secs(1);
/// For the login or the stop, so that a camera that does not answer them still gets the logout.
const STOP_TIMEOUT: Duration = Duration::from_millis(500);

/// No detection in a one-shot: only an explicit `power` counts.
pub(crate) async fn connect_options(config: &Config, cfg: &CameraConfig) -> Result<BcCameraOpt> {
	let power = cfg.effective_power(Power::Unknown);
	build_bc_opts_resolved(cfg, power, config.cloud_login(cfg).as_ref()).await
}

pub async fn run<F, T>(
	config: &Config,
	cfg: &CameraConfig,
	cmd: &Command,
	cancel: CancellationToken,
	op: F,
) -> Result<T>
where
	F: for<'a> FnOnce(&'a BcCamera) -> BoxFuture<'a, Result<T>>,
{
	run_with_op_timeout(config, cfg, cmd, cancel, OP_TIMEOUT, op).await
}

pub async fn run_with_op_timeout<F, T>(
	config: &Config,
	cfg: &CameraConfig,
	cmd: &Command,
	cancel: CancellationToken,
	op_timeout: Duration,
	op: F,
) -> Result<T>
where
	F: for<'a> FnOnce(&'a BcCamera) -> BoxFuture<'a, Result<T>>,
{
	let connect = async {
		let opts = connect_options(config, cfg).await?;
		timeout(CONNECT_TIMEOUT, BcCamera::new(&opts))
			.await
			.context("connect timed out")?
			.context("connect failed")
	};
	let camera = cancel
		.run_until_cancelled(connect)
		.await
		.ok_or_else(InterruptedError::new)??;
	let login = async {
		timeout(LOGIN_TIMEOUT, camera.login_with_maxenc(max_encryption(cfg)))
			.await
			.context("login timed out")?
			.context("login failed")?;
		Ok(())
	};
	run_session(&camera, cmd, &cancel, login, op_timeout, op(&camera)).await
}

/// Logs out after a failure and a signal too, or the camera keeps our session slot until its idle
/// timer runs out.
async fn run_session<T>(
	camera: &BcCamera,
	cmd: &Command,
	cancel: &CancellationToken,
	login: impl Future<Output = Result<()>>,
	op_timeout: Duration,
	op: impl Future<Output = Result<T>>,
) -> Result<T> {
	let after_signal = async |wait| {
		cancel.cancelled().await;
		tokio::time::sleep(wait).await;
	};
	let work = async {
		// Not dropped at once: `logout` does nothing until the camera has accepted the login.
		tokio::select! {
			done = login => done?,
			_ = after_signal(STOP_TIMEOUT) => {}
		}
		if cancel.is_cancelled() {
			return Err(InterruptedError::new().into());
		}
		let dropped = match cancel.run_until_cancelled(timeout(op_timeout, op)).await {
			Some(Ok(result)) => return result,
			// Keep the `Elapsed` so it classifies as EXIT_CONNECTION.
			Some(Err(elapsed)) => anyhow::Error::new(elapsed).context("operation timed out"),
			None => InterruptedError::new().into(),
		};
		let _ = timeout(STOP_TIMEOUT, stop_dropped(camera, cmd)).await;
		Err(dropped)
	};
	let session = async {
		let result = work.await;
		let _ = camera.logout().await;
		let _ = camera.shutdown().await;
		result
	};
	tokio::select! {
		result = session => if !cancel.is_cancelled() {
			return result;
		},
		_ = after_signal(INTERRUPT_LIMIT) => {}
	}
	Err(InterruptedError::new().into())
}

/// Ends what the camera goes on with when the command is dropped half-way.
async fn stop_dropped(camera: &BcCamera, cmd: &Command) -> Result<()> {
	match cmd {
		Command::Talk { .. } => camera.talk_stop().await?,
		Command::Ptz {
			cmd: Some(PtzCommand::Control { speed, .. }),
			..
		} => {
			super::ptz::control(camera, Direction::Stop, 0, *speed).await?;
		}
		_ => {}
	}
	Ok(())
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

		let cmd = Command::CheckConfig;
		let result: Result<()> = run(&Config::default(), &cfg, &cmd, cancel, move |_cam| {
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

	#[tokio::test(start_paused = true)]
	async fn a_dropped_command_is_stopped_and_logged_out_within_a_second() {
		use crate::oneshot::classify::{EXIT_CONNECTION, EXIT_INTERRUPTED, classify};
		use bairelay_neolink_core::bc::model::*;
		use bairelay_neolink_core::bc_protocol::connection::mock::{
			MockConnection, inspect_xml, reply_200_empty,
		};
		use clap::Parser;
		use std::future::pending;

		const STOP: &[u32] = &[MSG_ID_PTZ_CONTROL, MSG_ID_LOGOUT];
		const HUSH: &[u32] = &[MSG_ID_TALKRESET, MSG_ID_LOGOUT];
		const LOGOUT: &[u32] = &[MSG_ID_LOGOUT];
		let turn = "ptz cam control 99 left";
		let talk = "talk cam -f a.wav";
		// What comes after the drop, whether the camera answers it, and the milliseconds to the end.
		for (line, signal_in, requests, answers, millis) in [
			(turn, "login", LOGOUT, true, 0),
			(turn, "refused login", LOGOUT, true, 0),
			(turn, "hung login", LOGOUT, true, 500),
			("battery cam", "op", LOGOUT, true, 0),
			(turn, "op", STOP, true, 0),
			(turn, "op", STOP, false, 1000),
			(talk, "op", HUSH, true, 0),
			(turn, "never", STOP, true, 30_000),
		] {
			let row = format!("{line}, signal in {signal_in}, answers: {answers}");
			let mut mock = MockConnection::new();
			for msg_id in requests {
				let request = mock.expect_msg(*msg_id);
				mock = match answers {
					true => request.reply_with(reply_200_empty),
					false => request.reply_none(),
				};
			}
			let mut mock = mock.build().await;
			let script = mock.script();
			let camera = BcCamera::from_mock_connection(mock).await;
			let args = std::iter::once("bairelay").chain(line.split(' '));
			let cmd = crate::cli::Cli::try_parse_from(args).unwrap().command;

			let cancel = CancellationToken::new();
			let login = async {
				if signal_in.ends_with("login") {
					cancel.cancel();
				}
				if signal_in == "hung login" {
					pending::<()>().await;
				}
				anyhow::ensure!(signal_in != "refused login");
				Ok(())
			};
			let op = async {
				if signal_in == "op" {
					cancel.cancel();
				}
				pending::<Result<()>>().await
			};
			let start = tokio::time::Instant::now();
			let session = run_session(&camera, &cmd, &cancel, login, OP_TIMEOUT, op);
			let err = session.await.unwrap_err();
			assert_eq!(start.elapsed().as_millis(), millis, "{row}");
			let code = match signal_in {
				"never" => EXIT_CONNECTION,
				_ => EXIT_INTERRUPTED,
			};
			assert_eq!(classify(&err), code, "{row}: {err:#}");
			for request in script.finished().await {
				if request.meta.msg_id == MSG_ID_PTZ_CONTROL {
					let ptz = inspect_xml(&request).ptz_control.as_ref().unwrap();
					assert_eq!(ptz.command, "stop", "{row}");
				}
			}
		}
	}
}
