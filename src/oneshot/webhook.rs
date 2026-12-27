//! Also the support probe: only a successful read proves that the firmware has `HaCfg`.

use anyhow::Result;
use bairelay_neolink_core::bc_protocol::CameraDriver;
use tokio_util::sync::CancellationToken;

use super::output::Outcome;
use crate::camera_tasks::HaCfgSupport;

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	let support =
		crate::camera_tasks::ha_cfg_support(cam, "oneshot", &CancellationToken::new()).await?;
	Ok(match support {
		HaCfgSupport::Supported(c) => Outcome::Webhook {
			supported: true,
			code: None,
			enable: Some(c.enable != 0),
			url: Some(c.url),
			verify_cert: Some(c.verify_cert != 0),
		},
		unsupported => Outcome::Webhook {
			supported: false,
			code: unsupported.error_code(),
			enable: None,
			url: None,
			verify_cert: None,
		},
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::HaCfg;
	use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};

	#[tokio::test]
	async fn webhook_reports_the_stored_values_or_that_it_is_unsupported() {
		let unsupported = |code| Outcome::Webhook {
			supported: false,
			code,
			enable: None,
			url: None,
			verify_cert: None,
		};
		type Reply = fn() -> Result<Option<HaCfg>, Error>;
		let rows: [(Reply, Outcome); 3] = [
			(
				|| {
					Ok(Some(HaCfg {
						version: "1.1".into(),
						enable: 1,
						url: "http://192.0.2.10/h".into(),
						verify_cert: 0,
					}))
				},
				Outcome::Webhook {
					supported: true,
					code: None,
					enable: Some(true),
					url: Some("http://192.0.2.10/h".into()),
					verify_cert: Some(false),
				},
			),
			(|| Ok(None), unsupported(None)),
			(
				|| Err(Error::CameraServiceUnavailable { id: 806, code: 404 }),
				unsupported(Some(404)),
			),
		];
		for (reply, want) in rows {
			let fake = FakeCameraBuilder::new().with_ha_cfg(reply).build();
			assert_eq!(run(&*fake).await.unwrap(), want);
			assert!(fake.calls().set_ha_cfg.lock().unwrap().is_empty());
		}
	}

	#[tokio::test]
	async fn webhook_read_error_propagates() {
		let fake = FakeCameraBuilder::new()
			.with_ha_cfg(|| Err(Error::Other("boom")))
			.build();
		let err = run(&*fake).await.unwrap_err();
		assert!(format!("{:#}", err).contains("get_ha_cfg failed"));
	}
}
