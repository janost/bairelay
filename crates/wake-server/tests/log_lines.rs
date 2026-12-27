//! One test per binary: a log call that another test reaches first, without a subscriber, stays off.
#![allow(clippy::disallowed_methods)]

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bairelay_neolink_core::bcudp::xml::{
	C2mQ, C2rC, C2rCfm, D2mQ, D2rDisc, D2rHb, D2rR, IpPort, UdpXml,
};
use bairelay_wake_server::config::RuntimeConfig;
use bairelay_wake_server::packet::{decode_discovery, encode_discovery};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

const CAM: &str = "9527000TESTCAM01";

#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl io::Write for Sink {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		self.0.lock().unwrap().extend_from_slice(bytes);
		Ok(bytes.len())
	}

	fn flush(&mut self) -> io::Result<()> {
		Ok(())
	}
}

/// Sends `packets` and then `last`, and waits for the answer to `last`.
async fn send_all(to: SocketAddr, packets: Vec<UdpXml>, last: UdpXml) {
	let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
	for (tid, packet) in (0..).zip(packets) {
		let packet = encode_discovery(tid, packet).unwrap();
		sock.send_to(&packet, to).await.unwrap();
	}
	sock.send_to(&encode_discovery(99, last).unwrap(), to)
		.await
		.unwrap();
	let mut buf = [0u8; 4096];
	loop {
		let n = tokio::time::timeout(Duration::from_secs(2), sock.recv(&mut buf))
			.await
			.expect("the server answers")
			.unwrap();
		if decode_discovery(&buf[..n]).unwrap().0 == 99 {
			return;
		}
	}
}

#[tokio::test]
async fn a_camera_that_is_not_served_is_named_once_and_text_from_packets_is_quoted() {
	let sink = Sink::default();
	let writer = sink.clone();
	let _guard = tracing::subscriber::set_default(
		tracing_subscriber::fmt()
			.with_ansi(false)
			.with_max_level(tracing::Level::DEBUG)
			.with_writer(move || writer.clone())
			.finish(),
	);
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
	let register = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
	let (mid, reg) = (
		middleman.local_addr().unwrap(),
		register.local_addr().unwrap(),
	);
	tokio::spawn(bairelay_wake_server::run_with_sockets(
		RuntimeConfig {
			bind: mid.ip(),
			middleman_port: mid.port(),
			register_port: reg.port(),
			heartbeat_ms: 20000,
			stale_after_ms: 80000,
			allowed_uids: vec![CAM.into()],
		},
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let forged = |i: usize| format!("UID{i}\nLINE");
	let d2m_q = |uid: String| {
		UdpXml::D2mQ(D2mQ {
			uid,
			revision: None,
		})
	};
	let hb = |uid: String| {
		UdpXml::D2rHb(D2rHb {
			uid,
			dev: None,
			needrsp: Some(1),
			token: 1,
		})
	};
	let c2r_c = |uid: String, ip: String| {
		UdpXml::C2rC(C2rC {
			uid,
			cli: IpPort { ip, port: 1 },
			relay: IpPort::default(),
			cid: 1,
			debug: false,
			family: 4,
			os: "MAC".into(),
			revision: None,
		})
	};
	let mut queries: Vec<_> = (0..80).map(|i| d2m_q(forged(i / 2))).collect();
	queries.push(UdpXml::C2mQ(C2mQ {
		uid: forged(0),
		os: "MAC".into(),
	}));
	send_all(mid, queries, d2m_q(CAM.into())).await;
	let packets = vec![
		c2r_c(CAM.into(), String::new()),
		c2r_c(CAM.into(), String::new()),
		hb(forged(0)),
		hb(CAM.into()),
		UdpXml::D2rR(D2rR {
			uid: forged(0),
			token: 1,
			revision: None,
		}),
		c2r_c(forged(0), String::new()),
		c2r_c(CAM.into(), forged(0)),
		UdpXml::C2rCfm(C2rCfm {
			sid: 1,
			conn: forged(0),
			rsp: 0,
			cid: 1,
			did: 1,
		}),
	];
	let done = || UdpXml::D2rDisc(D2rDisc { sid: 1 });
	send_all(reg, packets, done()).await;
	tokio::time::pause();
	tokio::time::advance(Duration::from_secs(90)).await;
	tokio::time::resume();
	let twice = vec![c2r_c(CAM.into(), String::new()); 2];
	send_all(reg, twice, done()).await;
	cancel.cancel();

	let log = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
	let named: Vec<_> = log
		.lines()
		.filter(|l| l.contains(" INFO ") && l.contains("[[cameras]]"))
		.collect();
	assert_eq!(named.len(), 32, "{named:#?}");
	let refused: Vec<_> = log
		.lines()
		.filter(|l| l.contains(" INFO ") && l.contains("cannot wake"))
		.map(|l| (l.contains("no heartbeat since"), l.contains(" 90 s ago")))
		.collect();
	assert_eq!(refused, [(true, false), (false, true)], "{log}");
	assert_eq!(log.matches("claimed_cli_ip").count(), 1, "{log}");
	assert!(!log.contains("\nLINE"), "{log}");
	assert!(!log.contains(" WARN "), "{log}");
	// Info lines end up in bug reports, so they show only the end of a UID.
	let mut info = log.lines().filter(|l| l.contains(" INFO "));
	assert!(!info.any(|l| l.contains(CAM) || l.contains("UID")), "{log}");
}
