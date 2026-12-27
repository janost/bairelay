use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{CameraDriver, Error, Service, ServicePort};

use super::output::{Outcome, ServiceEntry};

fn label(service: Service) -> &'static str {
	match service {
		Service::Baichuan => "baichuan",
		Service::Http => "http",
		Service::Https => "https",
		Service::Rtmp => "rtmp",
		Service::Rtsp => "rtsp",
		Service::Onvif => "onvif",
	}
}

#[derive(Debug, Clone)]
pub enum Action {
	Get,
	On,
	Off,
	Port(u16),
	Set { port: u16, enabled: bool },
}

pub async fn run(cam: &dyn CameraDriver, service: Service, action: Action) -> Result<Outcome> {
	let name = label(service);
	let (on, port) = match action {
		Action::Get => (None, None),
		Action::On => (Some(true), None),
		Action::Off => (Some(false), None),
		Action::Port(port) => (None, Some(port)),
		Action::Set { port, enabled } => (Some(enabled), Some(port)),
	};
	if (on, port) != (None, None) {
		cam.set_service_port(service, on, port.map(u32::from))
			.await
			.with_context(|| format!("changing {name} failed"))?;
	}

	if let (Service::Baichuan, Some(port)) = (service, port) {
		tracing::warn!(
			"bairelay reaches the camera on this port: if its config has an `address`, change the port there to {port}"
		);
	}

	// Always read back, so the outcome is the camera's state.
	let ServicePort { port, enabled } = service_ports(cam)
		.await?
		.into_iter()
		.find_map(|(listed, port)| (listed == service).then_some(port))
		.ok_or(Error::Other("the camera does not list this service"))
		.with_context(|| format!("reading {name} failed"))?;
	Ok(Outcome::Service {
		service: name.into(),
		port,
		enabled,
	})
}

/// Older firmwares lack some services: such an entry has port 0 and `enabled = None`.
pub async fn run_all(cam: &dyn CameraDriver) -> Result<Outcome> {
	let ports = service_ports(cam).await?;
	let entry = |service| {
		let port = ports.iter().find(|(listed, _)| *listed == service);
		ServiceEntry {
			name: label(service).into(),
			port: port.map_or(0, |(_, p)| p.port),
			enabled: port.and_then(|(_, p)| p.enabled),
		}
	};
	Ok(Outcome::ServiceList {
		services: Service::ALL.map(entry).into(),
	})
}

async fn service_ports(cam: &dyn CameraDriver) -> Result<Vec<(Service, ServicePort)>> {
	cam.get_service_ports()
		.await
		.context("reading the service ports failed")
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	fn port(service: Service, port: u32, enabled: Option<bool>) -> (Service, ServicePort) {
		(service, ServicePort { port, enabled })
	}

	fn all_ports() -> Vec<(Service, ServicePort)> {
		vec![
			port(Service::Baichuan, 9000, None),
			port(Service::Http, 80, Some(true)),
			port(Service::Https, 443, Some(false)),
			port(Service::Rtmp, 1935, Some(true)),
			port(Service::Rtsp, 554, Some(true)),
			port(Service::Onvif, 8000, Some(true)),
		]
	}

	#[tokio::test]
	async fn an_action_reaches_its_service_and_the_state_is_read_back() {
		let set = |port, enabled| Action::Set { port, enabled };
		type Row = (Service, Action, Option<(Option<bool>, Option<u32>)>);
		let rows: [Row; 7] = [
			(Service::Http, Action::Get, None),
			(Service::Baichuan, Action::On, Some((Some(true), None))),
			(Service::Http, Action::On, Some((Some(true), None))),
			(Service::Https, Action::Off, Some((Some(false), None))),
			(
				Service::Rtmp,
				set(1936, false),
				Some((Some(false), Some(1936))),
			),
			(Service::Rtsp, Action::Port(8554), Some((None, Some(8554)))),
			(
				Service::Onvif,
				set(8001, true),
				Some((Some(true), Some(8001))),
			),
		];
		for (service, action, change) in rows {
			let fake = FakeCameraBuilder::new()
				.with_service_ports(|| Ok(all_ports()))
				.build();
			let (_, state) = all_ports()
				.into_iter()
				.find(|(s, _)| *s == service)
				.unwrap();
			// The fake keeps its state, so the outcome shows what was read back.
			assert_eq!(
				run(&*fake, service, action).await.unwrap(),
				Outcome::Service {
					service: label(service).into(),
					port: state.port,
					enabled: state.enabled,
				}
			);
			let want = Vec::from_iter(change.map(|(on, port)| (service, on, port)));
			assert_eq!(*fake.calls().set_service_port.lock().unwrap(), want);
		}
	}

	#[tokio::test]
	async fn run_all_lists_six_services_also_one_that_the_camera_lacks() {
		let fake = FakeCameraBuilder::new().with_service_ports(|| {
			let mut ports = all_ports();
			ports.retain(|(service, _)| *service != Service::Rtsp);
			Ok(ports)
		});
		let entry = |name: &str, port, enabled| ServiceEntry {
			name: name.into(),
			port,
			enabled,
		};
		let services = vec![
			entry("baichuan", 9000, None),
			entry("http", 80, Some(true)),
			entry("https", 443, Some(false)),
			entry("rtmp", 1935, Some(true)),
			entry("rtsp", 0, None),
			entry("onvif", 8000, Some(true)),
		];
		let outcome = run_all(&*fake.build()).await.unwrap();
		assert_eq!(outcome, Outcome::ServiceList { services });
	}

	#[tokio::test]
	async fn a_failed_read_and_an_unlisted_service_are_errors() {
		let silent = FakeCameraBuilder::new()
			.with_service_ports(|| Err(Error::DroppedConnection))
			.build();
		let err = run_all(&*silent).await.unwrap_err();
		assert_eq!(crate::oneshot::classify::classify(&err), 4, "{err:#}");
		let empty = FakeCameraBuilder::new()
			.with_service_ports(|| Ok(vec![]))
			.build();
		let err = run(&*empty, Service::Rtsp, Action::Get).await.unwrap_err();
		assert!(
			format!("{err:#}").contains("reading rtsp failed"),
			"{err:#}"
		);
	}
}
