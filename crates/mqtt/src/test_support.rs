//! MQTT clients without a broker. Their event loops are leaked, so they never connect.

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

/// Its broker reads nothing: every publish waits for its time limit and fails.
pub fn stalled_client() -> SharedMqttClient {
	let (client, event_loop) =
		AsyncClient::new(MqttOptions::new("stalled-client", "127.0.0.1", 1883), 0);
	Box::leak(Box::new(event_loop));
	SharedMqttClient::for_test(client).assume_connected()
}

/// Records its publishes and subscribes.
pub fn mock_client() -> (SharedMqttClient, MockHandle) {
	let buf = CaptureSink::default();
	let (client, event_loop) =
		AsyncClient::new(MqttOptions::new("mock-client", "127.0.0.1", 1883), 1024);
	Box::leak(Box::new(event_loop));
	let shared = SharedMqttClient::__test_new_with_capture(client, Arc::clone(&buf));
	(shared, MockHandle { buf })
}
