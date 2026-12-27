//! An MQTT client that records its publishes and subscribes. Its event loop is leaked, so it never connects.

use std::sync::Arc;

use rumqttc::{AsyncClient, MqttOptions};

use crate::client::{CaptureSink, SharedMqttClient};

#[derive(Clone)]
pub struct MockHandle {
	buf: CaptureSink,
}

fn capture_lock(buf: &CaptureSink) -> std::sync::MutexGuard<'_, Vec<crate::client::CaptureRow>> {
	buf.published.lock().unwrap_or_else(|p| p.into_inner())
}

impl MockHandle {
	/// `(topic, payload, retained)`, in arrival order.
	pub fn published(&self) -> Vec<(String, Vec<u8>, bool)> {
		capture_lock(&self.buf).clone()
	}

	/// `(payload, retained)` of each publish on `topic`, in arrival order.
	pub fn on(&self, topic: &str) -> Vec<(Vec<u8>, bool)> {
		self.published()
			.into_iter()
			.filter(|(t, _, _)| t == topic)
			.map(|(_, payload, retained)| (payload, retained))
			.collect()
	}

	pub fn published_topics(&self) -> Vec<String> {
		capture_lock(&self.buf)
			.iter()
			.map(|(t, _, _)| t.clone())
			.collect()
	}

	pub fn published_payloads(&self) -> Vec<(String, Vec<u8>)> {
		capture_lock(&self.buf)
			.iter()
			.map(|(t, p, _)| (t.clone(), p.clone()))
			.collect()
	}

	pub fn count(&self) -> usize {
		capture_lock(&self.buf).len()
	}

	pub fn subscribed(&self) -> Vec<String> {
		self.buf
			.subscribed
			.lock()
			.unwrap_or_else(|p| p.into_inner())
			.clone()
	}
}

pub fn mock_client() -> (SharedMqttClient, MockHandle) {
	let buf = CaptureSink::default();
	let (client, event_loop) =
		AsyncClient::new(MqttOptions::new("mock-client", "127.0.0.1", 1883), 1024);
	Box::leak(Box::new(event_loop));
	let shared = SharedMqttClient::__test_new_with_capture(client, Arc::clone(&buf));
	(shared, MockHandle { buf })
}
