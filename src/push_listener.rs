//! On motion a sleeping Argus connects to `pushx.reolink.com`, which DNS sends here. It pins the
//! certificate, so the accept alone is the signal, and whoever has the camera's IP can fake one.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use bairelay_mqtt::SharedMqttClient;
use bairelay_rtsp::log_limit::LogLimit;
use bairelay_rtsp::log_limited;
use bairelay_wake_server::registry::CameraRegistry;

use crate::camera::CameraHandle;

/// A lasting error, e.g. no free file descriptors, must not spin the loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
	pub motion_wake_hold: Duration,
	/// The wake server's `stale_after_ms`.
	pub stale_after: Duration,
}

#[expect(
	clippy::disallowed_methods,
	reason = "waits ACCEPT_ERROR_BACKOFF after an error"
)]
pub async fn run_with_listener(
	listener: TcpListener,
	cfg: RuntimeConfig,
	registry: Arc<CameraRegistry>,
	cameras: Arc<HashMap<String, Arc<CameraHandle>>>,
	mqtt: Option<SharedMqttClient>,
	topic_prefix: String,
	cancel: CancellationToken,
) {
	let log_limit = LogLimit::default();
	loop {
		tokio::select! {
			_ = cancel.cancelled() => {
				tracing::debug!("Push listener cancelled");
				return;
			}
			accept = listener.accept() => {
				match accept {
					Ok((sock, peer)) => {
						drop(sock);
						handle_push(peer.ip(), &registry, &cameras, mqtt.as_ref(), &topic_prefix, &cfg, &log_limit, &cancel);
					}
					Err(e) => {
						tracing::warn!(error = %e, "push listener accept failed");
						if !crate::run_support::sleep_or_cancel(ACCEPT_ERROR_BACKOFF, &cancel).await {
							return;
						}
					}
				}
			}
		}
	}
}

#[allow(clippy::too_many_arguments)]
fn handle_push(
	peer: IpAddr,
	registry: &Arc<CameraRegistry>,
	cameras: &Arc<HashMap<String, Arc<CameraHandle>>>,
	mqtt: Option<&SharedMqttClient>,
	topic_prefix: &str,
	cfg: &RuntimeConfig,
	log_limit: &LogLimit,
	cancel: &CancellationToken,
) {
	// A `::` bind reports an IPv4 camera as `::ffff:a.b.c.d`.
	let peer_ip = peer.to_canonical();
	let uids = registry.lookup_by_ip(
		peer_ip,
		tokio::time::Instant::now().into_std(),
		cfg.stale_after,
	);
	if uids.len() > 1 {
		tracing::debug!(peer_ip = %peer_ip, "push from an IP that several cameras share; it counts for none");
		return;
	}
	let by_registry = uids
		.first()
		.and_then(|uid| match_camera_by_uid(cameras, uid));
	let Some(handle) = by_registry.or_else(|| match_camera_by_address(cameras, peer_ip)) else {
		tracing::debug!(peer_ip = %peer_ip, "push from unknown IP; no registry or address match");
		return;
	};

	if crate::wake_events::push_edge(
		Arc::clone(handle),
		mqtt,
		topic_prefix,
		cfg.motion_wake_hold,
		cancel,
	) {
		log_limited!(
			log_limit.due(peer_ip, handle.name()),
			info,
			camera = %handle.name(), peer_ip = %peer_ip,
			"Motion push from camera (treating TCP-accept as motion edge)"
		);
	}
}

pub(crate) fn match_camera_by_uid<'a>(
	cameras: &'a HashMap<String, Arc<CameraHandle>>,
	uid: &str,
) -> Option<&'a Arc<CameraHandle>> {
	cameras
		.values()
		.find(|h| h.config().uid.as_deref() == Some(uid))
}

/// Two cameras at one IP match neither.
pub(crate) fn match_camera_by_address(
	cameras: &HashMap<String, Arc<CameraHandle>>,
	peer_ip: IpAddr,
) -> Option<&Arc<CameraHandle>> {
	let mut matches = cameras.values().filter(|h| h.is_at(peer_ip));
	let first = matches.next()?;
	matches.next().is_none().then_some(first)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::camera::CameraHandle;
	use crate::config::test_helpers::minimal_camera_config;
	use std::sync::Arc;
	use std::time::Instant;
	use tokio_util::sync::CancellationToken;

	fn handle_with_uid(name: &str, uid: Option<&str>) -> Arc<CameraHandle> {
		let mut cfg = minimal_camera_config(name);
		cfg.uid = uid.map(str::to_string);
		Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None))
	}

	fn handle_with_address(name: &str, address: Option<&str>) -> Arc<CameraHandle> {
		let mut cfg = minimal_camera_config(name);
		cfg.address = address.map(str::to_string);
		Arc::new(CameraHandle::new(cfg, CancellationToken::new(), None))
	}

	#[test]
	fn match_by_address_uses_the_literal_configured_ip() {
		let cameras = HashMap::from([
			(
				"front".into(),
				handle_with_address("front", Some("192.168.1.20:9000")),
			),
			(
				"back".into(),
				handle_with_address("back", Some("192.168.1.21")),
			),
			(
				"named".into(),
				handle_with_address("named", Some("cam.local:9000")),
			),
		]);
		let at =
			|ip: &str| match_camera_by_address(&cameras, ip.parse().unwrap()).map(|h| h.name());
		assert_eq!(at("192.168.1.20"), Some("front"));
		assert_eq!(at("192.168.1.21"), Some("back"));
		assert_eq!(at("192.168.1.22"), None);
	}

	#[test]
	fn match_by_address_uses_the_last_session_ip() {
		let named = handle_with_address("named", Some("cam.local:9000"));
		let cameras = HashMap::from([("named".into(), Arc::clone(&named))]);
		let ip: IpAddr = "192.168.1.30".parse().unwrap();
		assert!(match_camera_by_address(&cameras, ip).is_none());
		named.set_camera_ip_for_test(ip);
		assert_eq!(
			match_camera_by_address(&cameras, ip).map(|h| h.name()),
			Some("named")
		);
	}

	#[test]
	fn match_by_address_refuses_an_ambiguous_ip() {
		let cameras = HashMap::from([
			("a".into(), handle_with_address("a", Some("192.168.1.20"))),
			(
				"b".into(),
				handle_with_address("b", Some("192.168.1.20:9000")),
			),
		]);
		assert!(match_camera_by_address(&cameras, "192.168.1.20".parse().unwrap()).is_none());
	}

	fn config(motion_wake_hold: Duration) -> RuntimeConfig {
		RuntimeConfig {
			motion_wake_hold,
			stale_after: Duration::from_secs(80),
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_push_wakes_the_one_camera_behind_its_address() {
		for (peer, claimed, woken) in [
			("10.0.0.1", false, Some("known")),
			("10.0.0.2", false, Some("fixed")),
			// What a `::` bind reports for an IPv4 peer.
			("::ffff:10.0.0.1", false, Some("known")),
			("::ffff:10.0.0.2", false, Some("fixed")),
			// The webhook has already reported this wake.
			("10.0.0.1", true, None),
			// Two registered cameras, and a third one with this address in the config.
			("10.0.0.3", false, None),
			// Registered, but not in the config.
			("10.0.0.4", false, None),
			("10.0.0.5", false, None),
		] {
			let registry = bairelay_wake_server::make_registry();
			for (uid, addr) in [
				("KNOWN", "10.0.0.1:5000"),
				("NAT1", "10.0.0.3:5000"),
				("NAT2", "10.0.0.3:5001"),
				("STRANGER", "10.0.0.4:5000"),
			] {
				let now = tokio::time::Instant::now().into_std();
				registry.upsert(uid, addr.parse().unwrap(), now);
			}
			let handles = [
				handle_with_uid("known", Some("KNOWN")),
				handle_with_uid("nat1", Some("NAT1")),
				handle_with_uid("nat2", Some("NAT2")),
				handle_with_address("fixed", Some("10.0.0.2:9000")),
				handle_with_address("forwarded", Some("10.0.0.3:9000")),
			];
			let cameras = Arc::new(HashMap::from(
				handles.map(|handle| (handle.name().to_string(), handle)),
			));
			if claimed {
				let source = crate::status_cache::WakeSource::Webhook;
				assert!(crate::wake_events::claim_wake(&cameras["known"], source));
			}
			let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
			handle_push(
				peer.parse().unwrap(),
				&registry,
				&cameras,
				Some(&mqtt),
				"bairelay",
				&config(Duration::from_secs(5)),
				&LogLimit::default(),
				&CancellationToken::new(),
			);
			tokio::time::sleep(Duration::from_secs(1)).await;

			let motion_on = |name| {
				let topic = format!("bairelay/{name}/status/motion");
				(topic, b"on".to_vec(), true)
			};
			let expected: Vec<_> = woken.map(motion_on).into_iter().collect();
			assert_eq!(mock.published(), expected, "{peer}, claimed: {claimed}");
			for handle in cameras.values() {
				let holds = usize::from(woken == Some(handle.name()));
				assert_eq!(
					handle.wake_lock().count(),
					holds,
					"{peer} {}",
					handle.name()
				);
			}
		}
	}

	#[tokio::test]
	async fn end_to_end_tcp_connect_drives_wake_lock_and_motion_publish() {
		let logs = crate::test_logs::capture_at(tracing::Level::DEBUG);
		let handle = handle_with_address("front", Some("127.0.0.1"));
		let cameras = HashMap::from([("front".to_string(), Arc::clone(&handle))]);
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr = listener.local_addr().unwrap();
		let cancel = CancellationToken::new();
		let server = tokio::spawn(run_with_listener(
			listener,
			config(Duration::from_secs(60)),
			bairelay_wake_server::make_registry(),
			Arc::new(cameras),
			Some(mqtt),
			"bairelay".into(),
			cancel.clone(),
		));

		let _conn = tokio::net::TcpStream::connect(addr).await.unwrap();
		let saw_on = poll_published(&mock, Duration::from_secs(2), |t, p| {
			t == "bairelay/front/status/motion" && p == b"on"
		})
		.await;
		assert!(saw_on, "{:?}", mock.published_topics());
		assert_eq!(handle.wake_lock().count(), 1);

		for holds in [2, 3] {
			let _conn = tokio::net::TcpStream::connect(addr).await.unwrap();
			while handle.wake_lock().count() < holds {
				tokio::time::sleep(Duration::from_millis(1)).await;
			}
		}
		let logs = logs.text();
		let pushes = logs.lines().filter(|l| l.contains("Motion push from"));
		let (debug, info): (Vec<_>, Vec<_>) = pushes.partition(|l| l.contains("DEBUG"));
		assert_eq!((info.len(), debug.len()), (1, 2), "{logs}");

		cancel.cancel();
		tokio::time::timeout(Duration::from_secs(2), server)
			.await
			.expect("the listener ends after the cancel")
			.unwrap();
	}

	async fn poll_published(
		mock: &bairelay_mqtt::test_support::MockHandle,
		deadline: Duration,
		mut pred: impl FnMut(&str, &[u8]) -> bool,
	) -> bool {
		let start = Instant::now();
		while start.elapsed() < deadline {
			if mock.published().iter().any(|(t, p, _)| pred(t, p)) {
				return true;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
		false
	}
}
