use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use rumqttc::{
	AsyncClient, Event, EventLoop, LastWill, MqttOptions, Outgoing, Packet, Publish, QoS, Request,
};
use tracing;

use crate::error::MqttError;
use crate::topics;

#[derive(Debug, Clone)]
pub struct ClientAuth {
	pub cert_pem: String,
	pub key_pem: String,
}

#[derive(Debug, Clone)]
pub struct MqttConfig {
	pub broker_addr: String,
	pub port: u16,
	pub credentials: Option<(String, String)>,
	/// PEM text, not a path.
	pub ca: Option<String>,
	pub client_auth: Option<ClientAuth>,
}

impl MqttConfig {
	pub fn to_mqtt_options(&self, client_id: &str) -> MqttOptions {
		let mut opts = MqttOptions::new(client_id, &self.broker_addr, self.port);
		opts.set_keep_alive(Duration::from_secs(30));
		// The default is 10 KiB, but `status/preview` carries a base64 JPEG of 400 KiB to 1.5 MiB,
		// more for 4K cameras.
		opts.set_max_packet_size(16 * 1024 * 1024, 16 * 1024 * 1024);
		// The default of 100 is less than the retained topics deferred during an outage, and rumqttc
		// drops what does not fit.
		opts.set_inflight(1000);

		if let Some((ref user, ref pass)) = self.credentials {
			opts.set_credentials(user, pass);
		}

		if let Some(ref ca_pem) = self.ca {
			let tls_config = rumqttc::TlsConfiguration::Simple {
				ca: ca_pem.as_bytes().to_vec(),
				alpn: None,
				client_auth: self.client_auth.as_ref().map(|auth| {
					(
						auth.cert_pem.as_bytes().to_vec(),
						auth.key_pem.as_bytes().to_vec(),
					)
				}),
			};
			opts.set_transport(rumqttc::Transport::Tls(tls_config));
		}

		opts
	}
}

/// `(topic, payload, retained)`
pub(crate) type CaptureRow = (String, Vec<u8>, bool);

#[derive(Default)]
pub(crate) struct Capture {
	pub(crate) published: Mutex<Vec<CaptureRow>>,
	pub(crate) subscribed: Mutex<Vec<String>>,
}

pub(crate) type CaptureSink = Arc<Capture>;

/// The event loop drains the channel at network speed, so reaching this means that it has stalled.
const PUBLISH_SLOT_TIMEOUT: Duration = Duration::from_secs(10);

pub const BRIDGE_ONLINE: &str = "online";
pub const BRIDGE_OFFLINE: &str = "offline";

#[derive(Default)]
struct Link {
	/// rumqttc drains its request channel only while connected.
	connected: bool,
	/// The latest retained payload per topic, sent after the next ConnAck. The number of topics
	/// bounds it.
	deferred: HashMap<String, Vec<u8>>,
}

#[derive(Clone)]
pub struct SharedMqttClient {
	client: AsyncClient,
	link: Arc<Mutex<Link>>,
	/// Test sink; `None` in production.
	capture: Option<CaptureSink>,
}

impl SharedMqttClient {
	pub(crate) fn new(client: AsyncClient, capture: Option<CaptureSink>) -> Self {
		Self {
			client,
			link: Arc::default(),
			capture,
		}
	}

	/// Makes a publish wait for a channel slot, so that a test can fill the channel.
	#[cfg(any(test, feature = "test-util"))]
	pub(crate) fn assume_connected(self) -> Self {
		lock_link(&self.link).connected = true;
		self
	}

	pub async fn publish_retained(&self, topic: &str, payload: &[u8]) -> Result<(), MqttError> {
		self.send_publish(topic, payload, true).await
	}

	pub async fn publish(&self, topic: &str, payload: &[u8]) -> Result<(), MqttError> {
		self.send_publish(topic, payload, false).await
	}

	/// rumqttc does not drain its channel while it reconnects, so a plain `publish().await` could
	/// block for the whole outage. Then retained messages are deferred, others dropped when full.
	async fn send_publish(
		&self,
		topic: &str,
		payload: &[u8],
		retain: bool,
	) -> Result<(), MqttError> {
		self.record_publish(topic, payload, retain);
		{
			// One lock for check and insert: a ConnAck in between would leave this entry behind.
			let mut link = lock_link(&self.link);
			tracing::debug!(
				topic,
				retain,
				len = payload.len(),
				payload = ?String::from_utf8_lossy(&payload[..payload.len().min(64)]),
				deferred = retain && !link.connected,
				"MQTT publish"
			);
			if !link.connected {
				if !retain {
					return self
						.client
						.try_publish(topic, QoS::AtLeastOnce, false, payload)
						.map_err(|e| {
							MqttError::PublishError(format!(
								"broker disconnected, publish dropped: {e}"
							))
						});
				}
				// The channel would refuse an invalid topic. A deferred one skips it, and the
				// broker would drop the connection.
				if !rumqttc::valid_topic(topic) {
					return Err(MqttError::PublishError(format!("invalid topic {topic:?}")));
				}
				link.deferred.insert(topic.to_string(), payload.to_vec());
				return Ok(());
			}
		}
		match tokio::time::timeout(
			PUBLISH_SLOT_TIMEOUT,
			self.client
				.publish(topic, QoS::AtLeastOnce, retain, payload),
		)
		.await
		{
			Ok(res) => res.map_err(|e| MqttError::PublishError(e.to_string())),
			Err(_) => Err(MqttError::PublishError(format!(
				"request queue full for {PUBLISH_SLOT_TIMEOUT:?}, publish dropped"
			))),
		}
	}

	fn record_publish(&self, topic: &str, payload: &[u8], retained: bool) {
		if let Some(ref sink) = self.capture {
			sink.published
				.lock()
				.unwrap_or_else(|p| p.into_inner())
				.push((topic.to_string(), payload.to_vec(), retained));
		}
	}

	pub async fn subscribe(&self, topic: &str) -> Result<(), MqttError> {
		self.client
			.subscribe(topic, QoS::AtLeastOnce)
			.await
			.map_err(|e| MqttError::SubscribeError(e.to_string()))?;
		if let Some(ref sink) = self.capture {
			sink.subscribed
				.lock()
				.unwrap_or_else(|p| p.into_inner())
				.push(topic.to_string());
		}
		Ok(())
	}

	pub async fn subscribe_all(
		&self,
		topic_prefix: &str,
		camera_name: &str,
	) -> Result<(), MqttError> {
		for topic in topics::subscribe_topics(topic_prefix, camera_name) {
			tracing::debug!(topic = %topic, "subscribing to topic");
			self.subscribe(&topic).await?;
		}
		Ok(())
	}
}

pub struct MqttEventLoop {
	event_loop: EventLoop,
	client: AsyncClient,
	bridge_status_topic: String,
	link: Arc<Mutex<Link>>,
}

impl MqttEventLoop {
	/// `host:port`.
	pub fn broker(&self) -> String {
		let (host, port) = self.event_loop.mqtt_options.broker_address();
		format!("{host}:{port}")
	}

	/// On each ConnAck the retained bridge status `online` goes out first, over the `offline` that the
	/// Last Will left, then the retained publishes deferred while disconnected.
	pub async fn poll(&mut self) -> Result<Event, Box<rumqttc::ConnectionError>> {
		let event = self.event_loop.poll().await.map_err(Box::new);
		match &event {
			Ok(Event::Incoming(Packet::ConnAck(_))) => {
				let mut link = lock_link(&self.link);
				link.connected = true;
				// rumqttc sends `pending` before the request channel, so
				// these go out first even when the channel is full.
				let pending = &mut self.event_loop.pending;
				for (topic, payload) in link.deferred.drain() {
					pending.push_front(retained(&topic, payload));
				}
				pending.push_front(retained(&self.bridge_status_topic, BRIDGE_ONLINE));
			}
			Err(_) => {
				lock_link(&self.link).connected = false;
				// rumqttc keeps it across the reconnect and reads no requests until its ack, which
				// a clean session never brings.
				self.event_loop.state.collision = None;
			}
			Ok(_) => {}
		}
		event
	}

	/// Sends what is queued and returns when the broker has acknowledged it. Without a connection, or
	/// when it breaks, it returns at once. The caller limits the time.
	pub async fn finish(&mut self) {
		// rumqttc does not show its queue. This request does no harm, and it is sent after the others.
		let (mut queued, mut sent) = (false, false);
		while lock_link(&self.link).connected && !(sent && self.event_loop.state.inflight() == 0) {
			// Again when the queue was full.
			queued = queued
				|| self
					.client
					.try_unsubscribe(&self.bridge_status_topic)
					.is_ok();
			let event = self.poll().await;
			sent |= matches!(event, Ok(Event::Outgoing(Outgoing::Unsubscribe(_))));
		}
	}
}

/// The retained Last Will `offline` also goes out on a normal exit, because we never send
/// DISCONNECT.
pub fn connect(
	config: &MqttConfig,
	client_id: &str,
	topic_prefix: &str,
) -> (SharedMqttClient, MqttEventLoop) {
	let mut opts = config.to_mqtt_options(client_id);
	let bridge_status_topic = topics::bridge_status(topic_prefix);
	opts.set_last_will(LastWill::new(
		&bridge_status_topic,
		BRIDGE_OFFLINE,
		QoS::AtLeastOnce,
		true,
	));
	let (sender, event_loop) = AsyncClient::new(opts, 256);
	let client = SharedMqttClient::new(sender.clone(), None);
	let link = Arc::clone(&client.link);
	(
		client,
		MqttEventLoop {
			event_loop,
			client: sender,
			bridge_status_topic,
			link,
		},
	)
}

fn retained(topic: &str, payload: impl Into<Vec<u8>>) -> Request {
	let mut publish = Publish::new(topic, QoS::AtLeastOnce, payload);
	publish.retain = true;
	Request::Publish(publish)
}

/// Safe to recover from poison: every critical section is a single write or map operation.
fn lock_link(link: &Mutex<Link>) -> MutexGuard<'_, Link> {
	link.lock().unwrap_or_else(|p| p.into_inner())
}

#[cfg(test)]
mod tests {
	use super::*;

	fn loopback_config() -> MqttConfig {
		MqttConfig {
			broker_addr: "127.0.0.1".into(),
			port: 1883,
			credentials: None,
			ca: None,
			client_auth: None,
		}
	}

	async fn read_packet(sock: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
		use tokio::io::AsyncReadExt;
		let header = sock.read_u8().await.unwrap();
		let (mut len, mut shift) = (0usize, 0);
		loop {
			let b = sock.read_u8().await.unwrap();
			len |= usize::from(b & 0x7f) << shift;
			shift += 7;
			if b & 0x80 == 0 {
				break;
			}
		}
		let mut body = vec![0; len];
		sock.read_exact(&mut body).await.unwrap();
		(header, body)
	}

	#[tokio::test]
	async fn connack_publishes_online_then_deferred_retained() {
		use tokio::io::AsyncWriteExt;
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let cfg = MqttConfig {
			port: listener.local_addr().unwrap().port(),
			..loopback_config()
		};
		let (client, mut event_loop) = connect(&cfg, "lwt-test", "neolink");
		client
			.publish_retained("neolink/cam/status", b"connected")
			.await
			.unwrap();
		client
			.publish_retained("neolink/cam/status", b"disconnected")
			.await
			.unwrap();
		let poller = tokio::spawn(async move {
			loop {
				let _ = event_loop.poll().await;
			}
		});

		let (mut sock, _) = listener.accept().await.unwrap();
		let (header, connect) = read_packet(&mut sock).await;
		assert_eq!(header, 0x10, "CONNECT");
		let flags = connect[7];
		assert_ne!(flags & 0x04, 0, "will flag");
		assert_ne!(flags & 0x20, 0, "will retain");
		let will = b"\x00\x0eneolink/status\x00\x07offline";
		assert!(connect.windows(will.len()).any(|w| w == will));

		sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
		// PUBLISH, QoS 1, retain: topic, 2-byte packet id, payload.
		let (header, publish) = read_packet(&mut sock).await;
		assert_eq!(header, 0x33);
		assert_eq!(&publish[..16], b"\x00\x0eneolink/status");
		assert_eq!(&publish[18..], BRIDGE_ONLINE.as_bytes());
		let (header, publish) = read_packet(&mut sock).await;
		assert_eq!(header, 0x33);
		assert_eq!(&publish[..20], b"\x00\x12neolink/cam/status");
		assert_eq!(&publish[22..], b"disconnected");
		assert!(lock_link(&client.link).deferred.is_empty());
		poller.abort();
	}

	#[tokio::test]
	async fn the_end_waits_until_the_broker_has_every_message() {
		use tokio::io::AsyncWriteExt;
		for cut in [false, true] {
			let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
			let cfg = MqttConfig {
				port: listener.local_addr().unwrap().port(),
				..loopback_config()
			};
			let (client, mut event_loop) = connect(&cfg, "end-test", "bairelay");
			let limit = Duration::from_secs(5);
			let unconnected = tokio::time::timeout(limit, event_loop.finish()).await;
			unconnected.expect("nothing to wait for");
			// As many as the queue holds.
			for _ in 0..256 {
				client.publish("bairelay/cam/reply", b"x").await.unwrap();
			}
			let mut end = tokio::spawn(async move {
				event_loop.poll().await.expect("ConnAck");
				event_loop.finish().await;
			});

			let (mut sock, _) = listener.accept().await.unwrap();
			read_packet(&mut sock).await;
			sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
			let mut ids = vec![];
			loop {
				let (header, packet) = read_packet(&mut sock).await;
				if header == 0xa2 {
					break;
				}
				let topic = usize::from(packet[1]);
				ids.push([packet[2 + topic], packet[3 + topic]]);
			}
			assert_eq!(ids.len(), 1 + 256, "the bridge status and the replies");
			let last = ids.pop().unwrap();
			for [high, low] in ids {
				sock.write_all(&[0x40, 0x02, high, low]).await.unwrap();
			}
			let early = tokio::time::timeout(Duration::from_millis(100), &mut end).await;
			assert!(early.is_err(), "one message has no acknowledgement");
			if cut {
				drop(sock);
			} else {
				sock.write_all(&[0x40, 0x02, last[0], last[1]])
					.await
					.unwrap();
			}
			let ended = tokio::time::timeout(limit, end).await;
			ended.unwrap_or_else(|_| panic!("cut: {cut}")).unwrap();
		}
	}

	/// 1000 packet numbers: the last deferred publish gets the number of the unacknowledged `online`.
	#[tokio::test]
	async fn a_link_cut_before_the_first_ack_does_not_block_the_next_one() {
		use tokio::io::AsyncWriteExt;
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let cfg = MqttConfig {
			port: listener.local_addr().unwrap().port(),
			..loopback_config()
		};
		let (client, mut event_loop) = connect(&cfg, "cut-test", "bairelay");
		for n in 0..1000 {
			let topic = format!("bairelay/cam{n}/status");
			client.publish_retained(&topic, b"connected").await.unwrap();
		}
		let parked = Arc::new(tokio::sync::Notify::new());
		let on_parked = Arc::clone(&parked);
		let poller = tokio::spawn(async move {
			loop {
				let event = event_loop.poll().await;
				if let Ok(Event::Outgoing(rumqttc::Outgoing::AwaitAck(_))) = event {
					on_parked.notify_one();
				}
			}
		});
		let limit = Duration::from_secs(5);

		let (mut sock, _) = listener.accept().await.unwrap();
		read_packet(&mut sock).await;
		sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
		for n in 0..1000 {
			let (header, _) = tokio::time::timeout(limit, read_packet(&mut sock))
				.await
				.unwrap_or_else(|_| panic!("publish {n} never came"));
			assert_eq!(header, 0x33);
		}
		tokio::time::timeout(limit, parked.notified())
			.await
			.expect("rumqttc parks the last publish");
		drop(sock);

		let (mut sock, _) = listener.accept().await.unwrap();
		read_packet(&mut sock).await;
		sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
		let (header, _) = read_packet(&mut sock).await;
		assert_eq!(header, 0x33, "online");
		client.subscribe("bairelay/cam0/control/led").await.unwrap();
		let (header, _) = tokio::time::timeout(limit, read_packet(&mut sock))
			.await
			.expect("SUBSCRIBE on the second connection");
		assert_eq!(header, 0x82);
		poller.abort();
	}

	/// 256 is the channel size given to rumqttc in `connect`.
	#[tokio::test]
	async fn publish_while_disconnected_never_waits() {
		let (client, _event_loop) = connect(&loopback_config(), "drop-test", "bairelay");
		for _ in 0..256 {
			client.publish("bairelay/cam/reply", b"x").await.unwrap();
		}
		assert!(client.publish("bairelay/cam/reply", b"x").await.is_err());
		client
			.publish_retained("bairelay/cam/status", b"x")
			.await
			.unwrap();
		assert!(
			client
				.publish_retained("bairelay/+/status", b"x")
				.await
				.is_err()
		);
		assert_eq!(lock_link(&client.link).deferred.len(), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn publish_while_connected_times_out_on_full_queue() {
		let (client, _event_loop) = connect(&loopback_config(), "stall-test", "bairelay");
		for _ in 0..256 {
			client.publish("bairelay/cam/reply", b"x").await.unwrap();
		}
		let client = client.assume_connected();
		let start = tokio::time::Instant::now();
		assert!(client.publish("bairelay/cam/reply", b"x").await.is_err());
		assert_eq!(start.elapsed(), PUBLISH_SLOT_TIMEOUT);
	}

	#[test]
	fn to_mqtt_options_carries_login_and_tls() {
		use rumqttc::{TlsConfiguration, Transport};
		let plain = MqttConfig {
			credentials: Some(("user".into(), "secret".into())),
			..loopback_config()
		};
		let opts = plain.to_mqtt_options("cid");
		assert_eq!(opts.broker_address(), ("127.0.0.1".into(), 1883));
		let login = opts.credentials().unwrap();
		assert_eq!((&*login.username, &*login.password), ("user", "secret"));
		assert!(matches!(opts.transport(), Transport::Tcp));
		// The incoming limit.
		assert_eq!(opts.max_packet_size(), 16 * 1024 * 1024);

		let auth = ClientAuth {
			cert_pem: "CERT".into(),
			key_pem: "KEY".into(),
		};
		let pair = (b"CERT".to_vec(), b"KEY".to_vec());
		for (client_auth, want) in [(None, None), (Some(auth), Some(pair))] {
			let tls = MqttConfig {
				ca: Some("CA".into()),
				client_auth,
				..loopback_config()
			};
			let transport = tls.to_mqtt_options("cid").transport();
			let Transport::Tls(TlsConfiguration::Simple {
				ca, client_auth, ..
			}) = transport
			else {
				panic!("a CA means TLS");
			};
			assert_eq!((ca, client_auth), (b"CA".to_vec(), want));
		}
	}
}
