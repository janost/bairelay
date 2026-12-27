use super::{BcCamera, Error, Result, retry_while_waking};
use crate::bc::{model::*, xml::*};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{
	MockConnection, reply_200_block, reply_200_empty, sent_block,
};

/// A network service of the camera
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Service {
	/// The protocol of this crate
	Baichuan,
	/// The web page and the HTTP API
	Http,
	/// The same over TLS
	Https,
	/// Streams for Flash players
	Rtmp,
	/// The camera's own RTSP server
	Rtsp,
	/// The API of other camera software
	Onvif,
}

/// Where a service listens
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServicePort {
	/// The TCP port
	pub port: u32,
	/// `None` when the camera does not say, as for its Baichuan port
	pub enabled: Option<bool>,
}

impl Service {
	/// In the order of a list for the operator
	pub const ALL: [Self; 6] = [
		Self::Baichuan,
		Self::Http,
		Self::Https,
		Self::Rtmp,
		Self::Rtsp,
		Self::Onvif,
	];

	/// Its block in `xml`, and the element of the port in there
	fn block(self, xml: &mut BcXml) -> (&mut Option<Settings>, &'static str) {
		match self {
			Self::Baichuan => (&mut xml.server_port, "serverPort"),
			Self::Http => (&mut xml.http_port, "httpPort"),
			Self::Https => (&mut xml.https_port, "httpsPort"),
			Self::Rtmp => (&mut xml.rtmp_port, "rtmpPort"),
			Self::Rtsp => (&mut xml.rtsp_port, "rtspPort"),
			Self::Onvif => (&mut xml.onvif_port, "onvifPort"),
		}
	}
}

impl BcCamera {
	async fn get_services(&self) -> Result<BcXml> {
		self.has_ability_ro("port").await?;
		let why = "Expected ModernMsg payload but it was not received";
		retry_while_waking(|| {
			self.request_xml(
				MSG_ID_GET_SERVICE_PORTS,
				None,
				|xml| Some(std::mem::take(xml)),
				why,
			)
		})
		.await
	}

	/// The services with a port in the reply; older firmwares lack some.
	pub async fn get_service_ports(&self) -> Result<Vec<(Service, ServicePort)>> {
		let mut xml = self.get_services().await?;
		let number = |block: &Settings, name| block.text(name)?.trim().parse::<u32>().ok();
		let ports = Service::ALL.into_iter().filter_map(|service| {
			let (block, port) = service.block(&mut xml);
			let block = block.as_ref()?;
			let port = ServicePort {
				port: number(block, port)?,
				enabled: number(block, "enable").map(|on| on != 0),
			};
			Some((service, port))
		});
		Ok(ports.collect())
	}

	/// Changes the port of a service, or switches it on or off. `None` leaves the value alone.
	pub async fn set_service_port(
		&self,
		service: Service,
		on: Option<bool>,
		port: Option<u32>,
	) -> Result<()> {
		let mut xml = self.get_services().await?;
		let (block, port_name) = service.block(&mut xml);
		let not_listed = Error::Other("the camera does not list this service");
		let mut block = block.take().ok_or(not_listed)?;
		if let Some(on) = on {
			block.set("enable", u8::from(on));
		}
		if let Some(port) = port {
			block.set(port_name, port);
		}
		let mut change = BcXml::default();
		*service.block(&mut change).0 = Some(block);

		self.has_ability_rw("port").await?;
		self.request_set(MSG_ID_SET_SERVICE_PORTS, None, change)
			.await
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const SERVER: &str = "<ServerPort version=\"1.1\"><serverPort>9000</serverPort></ServerPort>";
	const HTTP: &str =
		"<HttpPort version=\"1.1\"><httpPort>80</httpPort><enable>1</enable></HttpPort>";
	/// No camera sent `forceHttps`.
	const HTTPS: &str = "<HttpsPort version=\"1.1\"><httpsPort>443</httpsPort><enable>1</enable>\
		<forceHttps>0</forceHttps></HttpsPort>";
	const RTMP: &str =
		"<RtmpPort version=\"1.1\"><rtmpPort>1935</rtmpPort><enable>0</enable></RtmpPort>";
	const RTSP: &str =
		"<RtspPort version=\"1.1\"><rtspPort>554</rtspPort><enable>0</enable></RtspPort>";
	const ONVIF: &str =
		"<OnvifPort version=\"1.1\"><onvifPort>8000</onvifPort><enable>1</enable></OnvifPort>";

	fn reply_services(req: &Bc) -> Bc {
		reply_200_block(req, &[SERVER, HTTP, HTTPS, RTMP, RTSP, ONVIF].concat())
	}

	#[tokio::test]
	async fn get_service_ports_lists_the_services_with_a_port() {
		let some = |req: &Bc| {
			let no_port = "<RtmpPort><enable>1</enable></RtmpPort><OnvifPort/>";
			reply_200_block(req, &(HTTP.to_string() + no_port))
		};
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_SERVICE_PORTS)
			.reply_with(reply_services)
			.expect_msg(MSG_ID_GET_SERVICE_PORTS)
			.reply_with(some)
			.expect_msg(MSG_ID_GET_SERVICE_PORTS)
			.reply_with(reply_200_empty);
		let cam = BcCamera::from_mock_connection(mock.build().await).await;
		let entry = |service, port, enabled| (service, ServicePort { port, enabled });
		assert_eq!(
			cam.get_service_ports().await.unwrap(),
			[
				entry(Service::Baichuan, 9000, None),
				entry(Service::Http, 80, Some(true)),
				entry(Service::Https, 443, Some(true)),
				entry(Service::Rtmp, 1935, Some(false)),
				entry(Service::Rtsp, 554, Some(false)),
				entry(Service::Onvif, 8000, Some(true)),
			]
		);
		let http = entry(Service::Http, 80, Some(true));
		assert_eq!(cam.get_service_ports().await.unwrap(), [http]);
		let err = cam.get_service_ports().await.expect_err("no payload");
		assert!(matches!(err, Error::UnintelligibleReply { .. }), "{err:?}");
	}

	/// The camera sent no `<enable>` for its own port, so that one goes to the end of the block.
	#[tokio::test]
	async fn set_service_port_sends_only_its_own_service() {
		let services = [
			(Service::Baichuan, SERVER, ">9000<"),
			(Service::Http, HTTP, ">80<"),
			(Service::Https, HTTPS, ">443<"),
			(Service::Rtmp, RTMP, ">1935<"),
			(Service::Rtsp, RTSP, ">554<"),
			(Service::Onvif, ONVIF, ">8000<"),
		];
		let requests = [(Some(true), None), (Some(false), None), (None, Some(1234))];
		for ((service, block, old_port), (on, port)) in services
			.into_iter()
			.flat_map(|service| requests.map(|request| (service, request)))
		{
			let want = match on.map(|on| format!("<enable>{}</enable>", u8::from(on))) {
				None => block.replace(old_port, ">1234<"),
				Some(enable) if block.contains("<enable>") => block
					.replace("<enable>0</enable>", &enable)
					.replace("<enable>1</enable>", &enable),
				Some(enable) => block.replace("</ServerPort>", &format!("{enable}</ServerPort>")),
			};
			let mock = MockConnection::new()
				.expect_msg(MSG_ID_GET_SERVICE_PORTS)
				.reply_with(reply_services)
				.expect_msg(MSG_ID_SET_SERVICE_PORTS)
				.reply_with(move |req| {
					assert_eq!(sent_block(req), want);
					reply_200_empty(req)
				})
				.build()
				.await;
			let cam = BcCamera::from_mock_connection(mock).await;
			let done = cam.set_service_port(service, on, port).await;
			done.unwrap_or_else(|e| panic!("{service:?}: {e}"));
		}
	}

	#[tokio::test]
	async fn a_service_that_the_camera_does_not_list_is_not_written() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_SERVICE_PORTS)
			.reply_with(|req| reply_200_block(req, HTTP));
		let cam = BcCamera::from_mock_connection(mock.build().await).await;
		// A write would end the mock connection and give another error.
		let err = cam.set_service_port(Service::Rtsp, Some(true), None).await;
		let err = err.expect_err("no RTSP").to_string();
		assert!(err.ends_with("does not list this service"), "{err}");
	}
}
