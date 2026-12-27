use super::errors::{InterruptedError, UsageError};
use bairelay_neolink_core::bc_protocol::Error as CoreError;

pub const EXIT_OK: i32 = 0;
pub const EXIT_UNEXPECTED: i32 = 1;
pub const EXIT_USAGE: i32 = 2;
pub const EXIT_CONFIG: i32 = 3;
pub const EXIT_CONNECTION: i32 = 4;
pub const EXIT_PROTOCOL: i32 = 5;
/// This model or user lacks the capability, e.g. `status-light` on an Argus.
pub const EXIT_UNSUPPORTED: i32 = 6;
pub const EXIT_INTERRUPTED: i32 = 130;

pub fn classify(err: &anyhow::Error) -> i32 {
	for cause in err.chain() {
		if cause.is::<InterruptedError>() {
			return EXIT_INTERRUPTED;
		}
		if cause.is::<UsageError>() {
			return EXIT_USAGE;
		}
		if let Some(e) = cause.downcast_ref::<crate::run_support::LoadError>() {
			return e.exit_code();
		}
		if let Some(core_err) = cause.downcast_ref::<CoreError>() {
			return classify_core(core_err);
		}
		// A connect, login or operation deadline.
		if cause.is::<tokio::time::error::Elapsed>() {
			return EXIT_CONNECTION;
		}
	}
	EXIT_UNEXPECTED
}

fn classify_core(err: &CoreError) -> i32 {
	match err {
		CoreError::CameraLoginFail { .. }
		| CoreError::AuthFailed
		| CoreError::CloudRefused(_)
		| CoreError::CloudRateLimited(_)
		| CoreError::DiscoveryTimeout
		| CoreError::DiscoveryIgnored
		| CoreError::NoDev
		| CoreError::RegisterError
		| CoreError::DroppedConnection
		| CoreError::ConnectionShutdown
		| CoreError::ConnectionUnavailable
		| CoreError::CameraNotFound(_)
		| CoreError::RelayTerminate
		| CoreError::CameraTerminate
		| CoreError::AddrResolutionError
		| CoreError::AddrParseError(_)
		| CoreError::Timeout(_)
		| CoreError::BcUdpTimeout
		| CoreError::BcUdpDropReceiver(_)
		| CoreError::BcUdpDropSender
		| CoreError::BcUdpPayloadDroppedInner
		| CoreError::Io(_) => EXIT_CONNECTION,
		CoreError::MissingAbility { .. } => EXIT_UNSUPPORTED,
		_ => EXIT_PROTOCOL,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test(start_paused = true)]
	async fn classify_maps_each_error_to_its_exit_code() {
		let parse = crate::run_support::LoadError::Parse {
			path: "config.toml".into(),
			msg: "missing".into(),
		};
		let deadline = std::time::Duration::from_secs(1);
		let elapsed = tokio::time::timeout(deadline, std::future::pending::<()>())
			.await
			.unwrap_err();
		let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
		let no_ability = CoreError::MissingAbility {
			name: "ledState".into(),
			requested: "read",
			actual: "none",
		};
		let rows: [(anyhow::Error, i32); 14] = [
			(UsageError::new("no --output").into(), EXIT_USAGE),
			(InterruptedError::new().into(), EXIT_INTERRUPTED),
			(
				anyhow::Error::from(parse)
					.context("loading")
					.context("start"),
				EXIT_CONFIG,
			),
			(
				anyhow::Error::from(elapsed).context("login timed out"),
				EXIT_CONNECTION,
			),
			(
				CoreError::CameraLoginFail {
					code: Some(401),
					hint: "",
				}
				.into(),
				EXIT_CONNECTION,
			),
			(CoreError::AuthFailed.into(), EXIT_CONNECTION),
			(
				CoreError::CloudRefused("8200".into()).into(),
				EXIT_CONNECTION,
			),
			(
				CoreError::CloudRateLimited("429".into()).into(),
				EXIT_CONNECTION,
			),
			(CoreError::DroppedConnection.into(), EXIT_CONNECTION),
			(
				CoreError::CameraNotFound("192.0.2.1:9000: no answer in time".into()).into(),
				EXIT_CONNECTION,
			),
			(CoreError::Io(refused.into()).into(), EXIT_CONNECTION),
			(
				CoreError::CameraServiceUnavailable { id: 23, code: 500 }.into(),
				EXIT_PROTOCOL,
			),
			(no_ability.into(), EXIT_UNSUPPORTED),
			(anyhow::anyhow!("something weird"), EXIT_UNEXPECTED),
		];
		for (err, code) in rows {
			assert_eq!(classify(&err), code, "{err:#}");
		}
	}
}
