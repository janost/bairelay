use super::{BcCamera, Error, Result};
use crate::bc::{model::*, xml::*};
use tokio::time::{Duration, interval};

#[cfg(test)]
use crate::bc_protocol::connection::mock::{MockConnection, reply_err_code};

impl BcCamera {
	async fn set_services(&self, bcxml: BcXml) -> Result<()> {
		self.has_ability_rw("port").await?;
		let connection = self.get_connection();
		let msg_num = self.new_message_num();
		let mut sub_set = connection
			.subscribe(MSG_ID_SET_SERVICE_PORTS, msg_num)
			.await?;

		let get = Bc {
			meta: BcMeta {
				msg_id: MSG_ID_SET_SERVICE_PORTS,
				channel_id: self.channel_id,
				msg_num,
				response_code: 0,
				stream_type: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg {
				extension: None,
				payload: Some(BcPayloads::BcXml(bcxml)),
			}),
		};

		sub_set.send(get).await?;
		super::set_helpers::await_set_reply_with_quirk(
			&mut sub_set,
			super::set_helpers::SET_QUIRK_TIMEOUT,
		)
		.await
	}

	async fn get_services(&self) -> Result<BcXml> {
		self.has_ability_ro("port").await?;
		let connection = self.get_connection();
		let mut reties: usize = 0;
		let mut retry_interval = interval(Duration::from_millis(500));
		loop {
			retry_interval.tick().await;
			let msg_num = self.new_message_num();
			let mut sub_get = connection
				.subscribe(MSG_ID_GET_SERVICE_PORTS, msg_num)
				.await?;
			let get = Bc {
				meta: BcMeta {
					msg_id: MSG_ID_GET_SERVICE_PORTS,
					channel_id: self.channel_id,
					msg_num,
					response_code: 0,
					stream_type: 0,
					class: 0x6414,
				},
				body: BcBody::ModernMsg(ModernMsg {
					extension: None,
					payload: None,
				}),
			};

			sub_get.send(get).await?;
			let msg = sub_get.recv().await?;
			if msg.meta.response_code == 400 {
				if reties < 5 {
					reties += 1;
					continue;
				} else {
					return Err(Error::CameraServiceUnavailable {
						id: msg.meta.msg_id,
						code: msg.meta.response_code,
					});
				}
			} else if msg.meta.response_code != 200 {
				return Err(Error::CameraServiceUnavailable {
					id: msg.meta.msg_id,
					code: msg.meta.response_code,
				});
			} else {
				if let BcBody::ModernMsg(ModernMsg {
					payload: Some(BcPayloads::BcXml(xml)),
					..
				}) = msg.body
				{
					return Ok(xml);
				} else {
					return Err(Error::UnintelligibleReply {
						reply: std::sync::Arc::new(msg),
						why: "Expected ModernMsg payload but it was not received",
					});
				}
			}
		}
	}

	/// Get the [`ServerPort`] XML
	pub async fn get_serverport(&self) -> Result<ServerPort> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			server_port: Some(xml),
			..
		} = bcxml
		{
			xml.read()
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected ServerPort xml but it was not received",
			})
		}
	}

	/// Set the server port
	pub async fn set_serverport(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			server_port: Some(mut xml),
			..
		} = bcxml
		{
			if let Some(enabled) = set_on {
				xml.set("enable", u8::from(enabled));
			}
			if let Some(port) = set_port {
				xml.set("serverPort", port);
			}
			self.set_services(BcXml {
				server_port: Some(xml),
				..Default::default()
			})
			.await
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected ServerPort xml but it was not received",
			})
		}
	}

	/// Get the [`HttpPort`] XML
	pub async fn get_http(&self) -> Result<HttpPort> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			http_port: Some(xml),
			..
		} = bcxml
		{
			xml.read()
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected HttpPort xml but it was not received",
			})
		}
	}

	/// Set the http port
	pub async fn set_http(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			http_port: Some(mut xml),
			..
		} = bcxml
		{
			if let Some(enabled) = set_on {
				xml.set("enable", u8::from(enabled));
			}
			if let Some(port) = set_port {
				xml.set("httpPort", port);
			}
			self.set_services(BcXml {
				http_port: Some(xml),
				..Default::default()
			})
			.await
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected HttpPort xml but it was not received",
			})
		}
	}

	/// Get the [`HttpsPort`] XML
	pub async fn get_https(&self) -> Result<HttpsPort> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			https_port: Some(xml),
			..
		} = bcxml
		{
			xml.read()
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected HttpsPort xml but it was not received",
			})
		}
	}

	/// Set the https port
	pub async fn set_https(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			https_port: Some(mut xml),
			..
		} = bcxml
		{
			if let Some(enabled) = set_on {
				xml.set("enable", u8::from(enabled));
			}
			if let Some(port) = set_port {
				xml.set("httpsPort", port);
			}
			self.set_services(BcXml {
				https_port: Some(xml),
				..Default::default()
			})
			.await
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected HttpsPort xml but it was not received",
			})
		}
	}

	/// Get the [`RtspPort`] XML
	pub async fn get_rtsp(&self) -> Result<RtspPort> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			rtsp_port: Some(xml),
			..
		} = bcxml
		{
			xml.read()
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected RtspPort xml but it was not received",
			})
		}
	}

	/// Set the rtsp port
	pub async fn set_rtsp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			rtsp_port: Some(mut xml),
			..
		} = bcxml
		{
			if let Some(enabled) = set_on {
				xml.set("enable", u8::from(enabled));
			}
			if let Some(port) = set_port {
				xml.set("rtspPort", port);
			}
			self.set_services(BcXml {
				rtsp_port: Some(xml),
				..Default::default()
			})
			.await
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected RtspPort xml but it was not received",
			})
		}
	}

	/// Get the [`RtmpPort`] XML
	pub async fn get_rtmp(&self) -> Result<RtmpPort> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			rtmp_port: Some(xml),
			..
		} = bcxml
		{
			xml.read()
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected RtmpPort xml but it was not received",
			})
		}
	}

	/// Set the rtmp port
	pub async fn set_rtmp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			rtmp_port: Some(mut xml),
			..
		} = bcxml
		{
			if let Some(enabled) = set_on {
				xml.set("enable", u8::from(enabled));
			}
			if let Some(port) = set_port {
				xml.set("rtmpPort", port);
			}
			self.set_services(BcXml {
				rtmp_port: Some(xml),
				..Default::default()
			})
			.await
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected RtmpPort xml but it was not received",
			})
		}
	}

	/// Get the [`OnvifPort`] XML
	pub async fn get_onvif(&self) -> Result<OnvifPort> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			onvif_port: Some(xml),
			..
		} = bcxml
		{
			xml.read()
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected OnvifPort xml but it was not received",
			})
		}
	}

	/// Set the onvif port
	pub async fn set_onvif(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		let bcxml = self.get_services().await?;
		if let BcXml {
			onvif_port: Some(mut xml),
			..
		} = bcxml
		{
			if let Some(enabled) = set_on {
				xml.set("enable", u8::from(enabled));
			}
			if let Some(port) = set_port {
				xml.set("onvifPort", port);
			}
			self.set_services(BcXml {
				onvif_port: Some(xml),
				..Default::default()
			})
			.await
		} else {
			Err(Error::UnintelligibleXml {
				reply: std::sync::Arc::new(bcxml),
				why: "Expected OnvifPort xml but it was not received",
			})
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::CameraDriver;
	use crate::bc_protocol::connection::mock::{reply_200_block, reply_200_empty, sent_block};

	const SERVER: &str = "<ServerPort version=\"1.1\"><serverPort>9000</serverPort></ServerPort>";
	const HTTP: &str =
		"<HttpPort version=\"1.1\"><httpPort>80</httpPort><enable>1</enable></HttpPort>";
	/// No camera sent `forceHttps`.
	const HTTPS: &str = "<HttpsPort version=\"1.1\"><httpsPort>443</httpsPort><enable>1</enable>\
		<forceHttps>0</forceHttps></HttpsPort>";
	const RTSP: &str =
		"<RtspPort version=\"1.1\"><rtspPort>554</rtspPort><enable>0</enable></RtspPort>";
	const RTMP: &str =
		"<RtmpPort version=\"1.1\"><rtmpPort>1935</rtmpPort><enable>0</enable></RtmpPort>";
	const ONVIF: &str =
		"<OnvifPort version=\"1.1\"><onvifPort>8000</onvifPort><enable>1</enable></OnvifPort>";

	fn reply_services(req: &Bc) -> Bc {
		reply_200_block(req, &[SERVER, HTTP, HTTPS, RTSP, RTMP, ONVIF].concat())
	}

	#[tokio::test]
	async fn each_getter_returns_its_own_service() {
		let mut mock = MockConnection::new();
		for _ in 0..6 {
			mock = mock
				.expect_msg(MSG_ID_GET_SERVICE_PORTS)
				.reply_with(reply_services);
		}
		let cam = BcCamera::from_mock_connection(mock.build().await).await;
		let cam: &dyn CameraDriver = &cam;
		let server = cam.get_serverport().await.unwrap();
		assert_eq!((server.port, server.enable), (9000, None));
		let http = cam.get_http().await.unwrap();
		assert_eq!((http.port, http.enable), (80, Some(1)));
		let https = cam.get_https().await.unwrap();
		assert_eq!((https.port, https.enable), (443, Some(1)));
		let rtsp = cam.get_rtsp().await.unwrap();
		assert_eq!((rtsp.port, rtsp.enable), (554, Some(0)));
		let rtmp = cam.get_rtmp().await.unwrap();
		assert_eq!((rtmp.port, rtmp.enable), (1935, Some(0)));
		let onvif = cam.get_onvif().await.unwrap();
		assert_eq!((onvif.port, onvif.enable), (8000, Some(1)));
	}

	/// The camera sent no `<enable>` for its own port, so that one goes to the end of the block.
	#[tokio::test]
	async fn each_setter_sends_only_its_own_service() {
		let services = [
			("server", SERVER, ">9000<"),
			("http", HTTP, ">80<"),
			("https", HTTPS, ">443<"),
			("rtsp", RTSP, ">554<"),
			("rtmp", RTMP, ">1935<"),
			("onvif", ONVIF, ">8000<"),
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
			let cam: &dyn CameraDriver = &cam;
			match service {
				"server" => cam.set_serverport(on, port).await,
				"http" => cam.set_http(on, port).await,
				"https" => cam.set_https(on, port).await,
				"rtsp" => cam.set_rtsp(on, port).await,
				"rtmp" => cam.set_rtmp(on, port).await,
				_ => cam.set_onvif(on, port).await,
			}
			.unwrap_or_else(|e| panic!("{service}: {e}"));
		}
	}

	#[tokio::test]
	async fn get_services_400_retries_then_fails() {
		// One reply more than the retry budget of 5.
		tokio::time::pause();
		let mut mock = MockConnection::new();
		for _ in 0..6 {
			mock = mock
				.expect_msg(MSG_ID_GET_SERVICE_PORTS)
				.reply_with(|req| reply_err_code(req, 400));
		}
		let mock = mock.build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("port", true).await;

		let task = tokio::spawn(async move { cam.get_http().await });
		for _ in 0..6 {
			tokio::time::advance(Duration::from_millis(600)).await;
			tokio::task::yield_now().await;
		}
		let err = task.await.expect("join").expect_err("should fail");
		assert!(matches!(
			err,
			Error::CameraServiceUnavailable { code: 400, .. }
		));
	}

	#[tokio::test]
	async fn get_services_missing_payload_returns_unintelligible() {
		let mock = MockConnection::new()
			.expect_msg(MSG_ID_GET_SERVICE_PORTS)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		cam.test_set_ability("port", true).await;
		let err = cam.get_http().await.expect_err("should fail");
		assert!(matches!(err, Error::UnintelligibleReply { .. }));
	}
}
