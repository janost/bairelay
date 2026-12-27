use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::errors::UsageError;
use super::output::{Outcome, ServiceEntry};

#[derive(Debug, Clone, Copy)]
pub enum Service {
	Baichuan,
	Http,
	Https,
	Rtmp,
	Rtsp,
	Onvif,
}

impl Service {
	fn label(self) -> &'static str {
		match self {
			Service::Baichuan => "baichuan",
			Service::Http => "http",
			Service::Https => "https",
			Service::Rtmp => "rtmp",
			Service::Rtsp => "rtsp",
			Service::Onvif => "onvif",
		}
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
	// Always read back, so the outcome is the camera's state.
	match &action {
		Action::Get => {}
		Action::On => apply_toggle(cam, service, Some(true), None).await?,
		Action::Off => apply_toggle(cam, service, Some(false), None).await?,
		Action::Port(p) => apply_toggle(cam, service, None, Some(*p)).await?,
		Action::Set { port, enabled } => {
			apply_toggle(cam, service, Some(*enabled), Some(*port)).await?
		}
	}

	let (port, enabled) = read(cam, service).await?;
	Ok(Outcome::Service {
		service: service.label().into(),
		port,
		enabled,
	})
}

/// One hung read must not use up `runner::OP_TIMEOUT`, which would lose the other results too.
const PER_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(4);
const _: () = assert!(
	PER_RPC_TIMEOUT.as_secs() * 6 < super::runner::OP_TIMEOUT.as_secs(),
	"run_all's six reads must finish inside the one-shot op timeout"
);

/// A failed or late read becomes an entry with `enabled = None`: older firmwares lack some services.
pub async fn run_all(cam: &dyn CameraDriver) -> Result<Outcome> {
	const ALL: [Service; 6] = [
		Service::Baichuan,
		Service::Http,
		Service::Https,
		Service::Rtmp,
		Service::Rtsp,
		Service::Onvif,
	];
	let mut services = Vec::with_capacity(ALL.len());
	for svc in ALL {
		match tokio::time::timeout(PER_RPC_TIMEOUT, read(cam, svc)).await {
			Ok(Ok((port, enabled))) => services.push(ServiceEntry {
				name: svc.label().into(),
				port,
				enabled,
			}),
			Ok(Err(_)) | Err(_) => services.push(ServiceEntry {
				name: svc.label().into(),
				port: 0,
				enabled: None,
			}),
		}
	}
	Ok(Outcome::ServiceList { services })
}

async fn apply_toggle(
	cam: &dyn CameraDriver,
	service: Service,
	set_on: Option<bool>,
	set_port: Option<u16>,
) -> Result<()> {
	if matches!(set_port, Some(0)) {
		return Err(UsageError::new(format!("port 0 is not valid for {}", service.label())).into());
	}
	let set_port = set_port.map(u32::from);
	match service {
		Service::Baichuan => cam
			.set_serverport(set_on, set_port)
			.await
			.context("set_serverport failed")?,
		Service::Http => cam
			.set_http(set_on, set_port)
			.await
			.context("set_http failed")?,
		Service::Https => cam
			.set_https(set_on, set_port)
			.await
			.context("set_https failed")?,
		Service::Rtmp => cam
			.set_rtmp(set_on, set_port)
			.await
			.context("set_rtmp failed")?,
		Service::Rtsp => cam
			.set_rtsp(set_on, set_port)
			.await
			.context("set_rtsp failed")?,
		Service::Onvif => cam
			.set_onvif(set_on, set_port)
			.await
			.context("set_onvif failed")?,
	}
	Ok(())
}

async fn read(cam: &dyn CameraDriver, service: Service) -> Result<(u32, Option<bool>)> {
	let (port, enable) = match service {
		Service::Baichuan => {
			let s = cam
				.get_serverport()
				.await
				.context("get_serverport failed")?;
			(s.port, s.enable)
		}
		Service::Http => {
			let s = cam.get_http().await.context("get_http failed")?;
			(s.port, s.enable)
		}
		Service::Https => {
			let s = cam.get_https().await.context("get_https failed")?;
			(s.port, s.enable)
		}
		Service::Rtmp => {
			let s = cam.get_rtmp().await.context("get_rtmp failed")?;
			(s.port, s.enable)
		}
		Service::Rtsp => {
			let s = cam.get_rtsp().await.context("get_rtsp failed")?;
			(s.port, s.enable)
		}
		Service::Onvif => {
			let s = cam.get_onvif().await.context("get_onvif failed")?;
			(s.port, s.enable)
		}
	};
	Ok((port, enable.map(|e| e != 0)))
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{
		HttpPort, HttpsPort, OnvifPort, RtmpPort, RtspPort, ServerPort,
	};
	use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};

	fn all_enabled_fake() -> std::sync::Arc<bairelay_neolink_core::bc_protocol::FakeCamera> {
		FakeCameraBuilder::new()
			.with_serverport(|| {
				Ok(ServerPort {
					port: 9000,
					enable: Some(1),
					..Default::default()
				})
			})
			.with_http(|| {
				Ok(HttpPort {
					port: 80,
					enable: Some(1),
					..Default::default()
				})
			})
			.with_https(|| {
				Ok(HttpsPort {
					port: 443,
					enable: Some(0),
					..Default::default()
				})
			})
			.with_rtsp(|| {
				Ok(RtspPort {
					port: 554,
					enable: Some(1),
					..Default::default()
				})
			})
			.with_rtmp(|| {
				Ok(RtmpPort {
					port: 1935,
					enable: Some(1),
					..Default::default()
				})
			})
			.with_onvif(|| {
				Ok(OnvifPort {
					port: 8000,
					enable: Some(1),
					..Default::default()
				})
			})
			.build()
	}

	#[tokio::test]
	async fn set_actions_reach_their_service() {
		use bairelay_neolink_core::bc_protocol::FakeCalls;
		type SetCalls = fn(&FakeCalls) -> &std::sync::Mutex<Vec<(Option<bool>, Option<u32>)>>;
		let logs: [(&str, SetCalls); 6] = [
			("baichuan", |c| &c.set_serverport),
			("http", |c| &c.set_http),
			("https", |c| &c.set_https),
			("rtmp", |c| &c.set_rtmp),
			("rtsp", |c| &c.set_rtsp),
			("onvif", |c| &c.set_onvif),
		];
		let set = |port, enabled| Action::Set { port, enabled };
		for (service, action, sent, port, enabled) in [
			(Service::Http, Action::Get, None, 80, true),
			(
				Service::Baichuan,
				Action::On,
				Some((Some(true), None)),
				9000,
				true,
			),
			(
				Service::Http,
				Action::On,
				Some((Some(true), None)),
				80,
				true,
			),
			(
				Service::Https,
				Action::Off,
				Some((Some(false), None)),
				443,
				false,
			),
			(
				Service::Rtmp,
				set(1936, false),
				Some((Some(false), Some(1936))),
				1935,
				true,
			),
			(
				Service::Rtsp,
				Action::Port(8554),
				Some((None, Some(8554))),
				554,
				true,
			),
			(
				Service::Onvif,
				set(8001, true),
				Some((Some(true), Some(8001))),
				8000,
				true,
			),
		] {
			let fake = all_enabled_fake();
			// The fake keeps its state, so the outcome shows what was read back.
			assert_eq!(
				run(&*fake, service, action).await.unwrap(),
				Outcome::Service {
					service: service.label().into(),
					port,
					enabled: Some(enabled),
				}
			);
			for (name, log) in logs {
				let want = sent.filter(|_| name == service.label());
				let got = log(fake.calls()).lock().unwrap();
				assert_eq!(*got, Vec::from_iter(want), "{service:?}: set {name}");
			}
		}
	}

	#[tokio::test]
	async fn run_all_lists_all_six_services() {
		let entry = |name: &str, port, on| ServiceEntry {
			name: name.into(),
			port,
			enabled: Some(on),
		};
		let services = vec![
			entry("baichuan", 9000, true),
			entry("http", 80, true),
			entry("https", 443, false),
			entry("rtmp", 1935, true),
			entry("rtsp", 554, true),
			entry("onvif", 8000, true),
		];
		let outcome = run_all(&*all_enabled_fake()).await.unwrap();
		assert_eq!(outcome, Outcome::ServiceList { services });
	}

	#[tokio::test]
	async fn run_all_failing_service_becomes_unknown_entry() {
		let fake = FakeCameraBuilder::new()
			.with_serverport(|| Err(Error::Other("bc down")))
			.with_http(|| {
				Ok(HttpPort {
					port: 80,
					enable: Some(1),
					..Default::default()
				})
			})
			.with_https(|| Err(Error::Other("none")))
			.with_rtsp(|| {
				Ok(RtspPort {
					port: 554,
					enable: None,
					..Default::default()
				})
			})
			.with_rtmp(|| Err(Error::Other("none")))
			.with_onvif(|| Err(Error::Other("none")))
			.build();
		let outcome = run_all(&*fake).await.unwrap();
		let Outcome::ServiceList { services } = outcome else {
			panic!("wrong variant");
		};
		assert_eq!(services[0].name, "baichuan");
		assert_eq!(services[0].port, 0);
		assert!(services[0].enabled.is_none());
		assert_eq!(services[1].name, "http");
		assert_eq!(services[1].port, 80);
		assert_eq!(services[1].enabled, Some(true));
		assert_eq!(services[4].name, "rtsp");
		assert_eq!(services[4].port, 554);
		assert!(services[4].enabled.is_none());
	}

	#[tokio::test]
	async fn run_port_zero_is_usage_error() {
		let set = Action::Set {
			port: 0,
			enabled: true,
		};
		for action in [Action::Port(0), set] {
			let fake = all_enabled_fake();
			let err = run(&*fake, Service::Http, action).await.unwrap_err();
			assert!(err.is::<UsageError>(), "{err:#}");
			assert!(fake.calls().set_http.lock().unwrap().is_empty());
		}
	}
}
