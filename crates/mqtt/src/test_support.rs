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

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn mock_client_captures_retained_and_non_retained_publishes() {
		let (client, mock) = mock_client();
		client
			.publish_retained("bairelay/cam/status/motion", b"on")
			.await
			.unwrap();
		client
			.publish("bairelay/cam/control/reboot/reply", b"OK")
			.await
			.unwrap();

		let rows = mock.published();
		assert_eq!(rows.len(), 2);
		assert_eq!(rows[0].0, "bairelay/cam/status/motion");
		assert_eq!(rows[0].1, b"on".to_vec());
		assert!(rows[0].2, "first publish should be retained");
		assert_eq!(rows[1].0, "bairelay/cam/control/reboot/reply");
		assert_eq!(rows[1].1, b"OK".to_vec());
		assert!(!rows[1].2, "second publish should not be retained");
	}

	#[tokio::test]
	async fn mock_handle_views_agree() {
		let (client, mock) = mock_client();
		client.publish_retained("bairelay/a", b"1").await.unwrap();
		client.publish("bairelay/b", b"2").await.unwrap();

		assert_eq!(mock.count(), 2);
		assert_eq!(
			mock.published_topics(),
			vec!["bairelay/a".to_string(), "bairelay/b".to_string()]
		);
		assert_eq!(
			mock.published_payloads(),
			vec![
				("bairelay/a".to_string(), b"1".to_vec()),
				("bairelay/b".to_string(), b"2".to_vec()),
			]
		);
	}
}
