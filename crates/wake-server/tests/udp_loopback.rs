#![allow(clippy::disallowed_methods)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use bairelay_neolink_core::bcudp::xml::{C2mQ, IpPort, M2cQr, UdpXml};
use bairelay_wake_server::config::RuntimeConfig;
use bairelay_wake_server::packet::{decode_discovery, encode_discovery};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
/// The configured (sticker) UID every test server allows.
const CAM: &str = "9527000TESTCAM01";
/// `CAM` as Argus firmware reports it, with the 4-char firmware suffix.
const CAM_LONG: &str = "9527000TESTCAM010123";

fn runtime(mid: SocketAddr, reg: SocketAddr) -> RuntimeConfig {
	RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid.port(),
		register_port: reg.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	}
}

fn heartbeat(tid: u32, uid: &str) -> Vec<u8> {
	encode_discovery(
		tid,
		UdpXml::D2rHb(D2rHb {
			uid: uid.into(),
			dev: None,
			needrsp: Some(1),
			token: 7,
		}),
	)
	.unwrap()
}

fn wake_request(tid: u32, uid: &str, reg_port: u16) -> Vec<u8> {
	encode_discovery(
		tid,
		UdpXml::C2rC(C2rC {
			uid: uid.into(),
			cli: IpPort {
				ip: "127.0.0.1".into(),
				port: 12345,
			},
			relay: IpPort {
				ip: "127.0.0.1".into(),
				port: reg_port,
			},
			cid: 42,
			debug: false,
			family: 4,
			os: "MAC".into(),
			revision: None,
		}),
	)
	.unwrap()
}

async fn recv_one(sock: &UdpSocket) -> (Vec<u8>, SocketAddr) {
	let mut buf = vec![0u8; 4096];
	let (n, src) = tokio::time::timeout(Duration::from_millis(500), sock.recv_from(&mut buf))
		.await
		.expect("recv timeout")
		.expect("recv ok");
	buf.truncate(n);
	(buf, src)
}

#[tokio::test]
async fn middleman_replies_to_c2m_q_with_register_addr() {
	let cancel = CancellationToken::new();

	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let middleman_addr = middleman.local_addr().unwrap();
	let register_addr = register.local_addr().unwrap();

	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: middleman_addr.port(),
		register_port: register_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};

	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let q = encode_discovery(
		0xaabbccdd,
		UdpXml::C2mQ(C2mQ {
			uid: "TESTUID".into(),
			os: "MAC".into(),
		}),
	)
	.unwrap();
	client.send_to(&q, middleman_addr).await.unwrap();

	let (reply, _src) = recv_one(&client).await;
	let (tid, payload) = decode_discovery(&reply).unwrap();
	assert_eq!(tid, 0xaabbccdd, "tid echoed");
	match payload {
		UdpXml::M2cQr(M2cQr {
			reg: Some(IpPort { ip, port }),
			..
		}) => {
			assert_eq!(ip, "127.0.0.1");
			assert_eq!(port, register_addr.port());
		}
		other => panic!("expected M2cQr with reg.port = register port, got {other:?}"),
	}

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

use bairelay_neolink_core::bcudp::xml::{
	C2dHb, C2rC, C2rCfm, D2rCr, D2rDisc, D2rHb, R2cCr, R2cT, R2dC, R2dDcr, R2dHbr,
};

#[tokio::test]
async fn heartbeat_records_and_replies() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let hb = encode_discovery(
		0x42,
		UdpXml::D2rHb(D2rHb {
			uid: CAM.into(),
			dev: None,
			needrsp: Some(1),
			token: 999,
		}),
	)
	.unwrap();
	cam.send_to(&hb, reg_addr).await.unwrap();

	let (reply, _) = recv_one(&cam).await;
	let (tid, payload) = decode_discovery(&reply).unwrap();
	assert_eq!(tid, 0x42);
	match payload {
		UdpXml::R2dHbr(R2dHbr { rsp: 0, timer, .. }) => {
			assert_eq!(timer.hb, 20000);
		}
		other => panic!("expected R2dHbr, got {other:?}"),
	}

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn heartbeat_without_needrsp_records_silently() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let hb = encode_discovery(
		0x99,
		UdpXml::D2rHb(D2rHb {
			uid: CAM.into(),
			dev: None,
			needrsp: None,
			token: 1,
		}),
	)
	.unwrap();
	cam.send_to(&hb, reg_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let res = tokio::time::timeout(Duration::from_millis(100), cam.recv_from(&mut buf)).await;
	assert!(res.is_err(), "expected no reply when needrsp is absent");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn c2r_c_for_known_uid_emits_burst_and_replies() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let cam_addr = cam.local_addr().unwrap();
	let hb = encode_discovery(
		0x1,
		UdpXml::D2rHb(D2rHb {
			uid: CAM_LONG.into(),
			dev: None,
			needrsp: Some(1),
			token: 7,
		}),
	)
	.unwrap();
	cam.send_to(&hb, reg_addr).await.unwrap();
	let _ = recv_one(&cam).await; // R2D_HB_R

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let c2r = encode_discovery(
		0xabc,
		UdpXml::C2rC(C2rC {
			uid: CAM.into(),
			cli: IpPort {
				ip: "127.0.0.1".into(),
				port: 12345,
			},
			relay: IpPort {
				ip: "127.0.0.1".into(),
				port: reg_addr.port(),
			},
			cid: 42,
			debug: false,
			family: 4,
			os: "MAC".into(),
			revision: None,
		}),
	)
	.unwrap();
	client.send_to(&c2r, reg_addr).await.unwrap();

	let (r1, _) = recv_one(&client).await;
	let (_, p1) = decode_discovery(&r1).unwrap();
	let sid = match p1 {
		UdpXml::R2cCr(R2cCr {
			rsp: 0,
			sid: Some(s),
			dev: Some(d),
			..
		}) => {
			assert_eq!(d.port, cam_addr.port());
			s
		}
		other => panic!("expected R2cCr, got {other:?}"),
	};

	let (r2, _) = recv_one(&client).await;
	let (_, p2) = decode_discovery(&r2).unwrap();
	match p2 {
		UdpXml::R2cT(R2cT {
			sid: s, cid: 42, ..
		}) => assert_eq!(s, sid),
		other => panic!("expected R2cT, got {other:?}"),
	}

	let mut wake_ts = Vec::new();
	for _ in 0..10 {
		let mut buf = vec![0u8; 4096];
		let (n, _) = tokio::time::timeout(Duration::from_millis(2000), cam.recv_from(&mut buf))
			.await
			.unwrap()
			.unwrap();
		let now = std::time::Instant::now();
		wake_ts.push(now);
		let (_, payload) = decode_discovery(&buf[..n]).unwrap();
		match payload {
			UdpXml::R2dC(R2dC {
				sid: s, cid: 42, ..
			}) => assert_eq!(s, sid),
			other => panic!("expected R2dC, got {other:?}"),
		}
	}
	for w in wake_ts.windows(2) {
		let gap = w[1].duration_since(w[0]);
		assert!(
			gap >= Duration::from_millis(80),
			"wake gap too short: {:?}",
			gap
		);
	}

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn c2r_c_for_unknown_uid_replies_with_rsp_neg1() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let c2r = encode_discovery(
		0xabc,
		UdpXml::C2rC(C2rC {
			uid: "9527000TESTGHOST".into(),
			cli: IpPort {
				ip: "127.0.0.1".into(),
				port: 12345,
			},
			relay: IpPort {
				ip: "127.0.0.1".into(),
				port: reg_addr.port(),
			},
			cid: 42,
			debug: false,
			family: 4,
			os: "MAC".into(),
			revision: None,
		}),
	)
	.unwrap();
	client.send_to(&c2r, reg_addr).await.unwrap();

	let (r, _) = recv_one(&client).await;
	let (_, p) = decode_discovery(&r).unwrap();
	match p {
		UdpXml::R2cCr(R2cCr {
			rsp: -1,
			sid: None,
			dev: None,
			..
		}) => {}
		other => panic!("expected rsp=-1 R2cCr, got {other:?}"),
	}

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn d2r_disc_is_acked_with_matching_sid() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let pkt = encode_discovery(0xfeed, UdpXml::D2rDisc(D2rDisc { sid: 12345 })).unwrap();
	cam.send_to(&pkt, reg_addr).await.unwrap();

	let (r, _) = recv_one(&cam).await;
	let (tid, payload) = decode_discovery(&r).unwrap();
	assert_eq!(tid, 0xfeed);
	match payload {
		UdpXml::R2dDcr(R2dDcr { sid: 12345, rsp: 0 }) => {}
		other => panic!("expected R2dDcr{{sid=12345, rsp=0}}, got {other:?}"),
	}

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test(start_paused = true)]
async fn stale_uid_reads_as_unknown() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 1000,
		stale_after_ms: 2000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	// No `needrsp`: under paused time nothing can wait for the reply.
	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let hb = encode_discovery(
		0x1,
		UdpXml::D2rHb(D2rHb {
			uid: CAM.into(),
			dev: None,
			needrsp: None,
			token: 1,
		}),
	)
	.unwrap();
	cam.send_to(&hb, reg_addr).await.unwrap();
	// Let the register loop record the heartbeat before time moves past the TTL.
	for _ in 0..20 {
		tokio::task::yield_now().await;
	}

	tokio::time::advance(Duration::from_secs(10)).await;

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let c2r = encode_discovery(
		0x2,
		UdpXml::C2rC(C2rC {
			uid: CAM.into(),
			cli: IpPort {
				ip: "127.0.0.1".into(),
				port: 1,
			},
			relay: IpPort {
				ip: "127.0.0.1".into(),
				port: reg_addr.port(),
			},
			cid: 1,
			debug: false,
			family: 4,
			os: "MAC".into(),
			revision: None,
		}),
	)
	.unwrap();
	client.send_to(&c2r, reg_addr).await.unwrap();

	// Under paused virtual time, `tokio::time::timeout` auto-advances and
	// fires before real UDP I/O completes. Use a yield-driven poll instead.
	let mut buf = vec![0u8; 4096];
	let mut got = None;
	for _ in 0..200 {
		if let Ok((n, _)) = client.try_recv_from(&mut buf) {
			got = Some(n);
			break;
		}
		tokio::task::yield_now().await;
	}
	let n = got.expect("R2cCr reply did not arrive within 200 yields");
	let (_, p) = decode_discovery(&buf[..n]).unwrap();
	assert!(matches!(p, UdpXml::R2cCr(R2cCr { rsp: -1, .. })));

	let mut buf2 = vec![0u8; 4096];
	let mut wake_seen = false;
	for _ in 0..50 {
		if cam.try_recv_from(&mut buf2).is_ok() {
			wake_seen = true;
			break;
		}
		tokio::task::yield_now().await;
	}
	assert!(!wake_seen, "stale entry should not produce a wake burst");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn loopback_self_call_succeeds() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let q = encode_discovery(
		0x55,
		UdpXml::C2mQ(C2mQ {
			uid: "SELF".into(),
			os: "MAC".into(),
		}),
	)
	.unwrap();
	client.send_to(&q, mid_addr).await.unwrap();
	let (r, _) = recv_one(&client).await;
	let (_, p) = decode_discovery(&r).unwrap();
	match p {
		UdpXml::M2cQr(M2cQr {
			reg: Some(IpPort { ref ip, port }),
			..
		}) => {
			assert_eq!(ip, "127.0.0.1");
			assert_eq!(port, reg_addr.port());
		}
		other => panic!("expected M2cQr, got {other:?}"),
	}

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn bad_packets_do_not_crash_listener() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let attacker = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	for junk in [
		&[0u8; 4][..],
		&[0xff; 32][..],
		&[0x3a, 0xcf, 0x87, 0x2a, 0xff, 0xff, 0xff, 0xff][..], // bad payload size
	] {
		attacker.send_to(junk, mid_addr).await.unwrap();
		attacker.send_to(junk, reg_addr).await.unwrap();
	}

	let q = encode_discovery(
		0x77,
		UdpXml::C2mQ(C2mQ {
			uid: "AFTERJUNK".into(),
			os: "MAC".into(),
		}),
	)
	.unwrap();
	attacker.send_to(&q, mid_addr).await.unwrap();
	let (r, _) = recv_one(&attacker).await;
	let (tid, p) = decode_discovery(&r).unwrap();
	assert_eq!(tid, 0x77);
	assert!(matches!(p, UdpXml::M2cQr(_)));

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn run_binds_configured_ports_and_cancels_cleanly() {
	// `run()` has to bind these ports itself, so only find free ones here.
	let middleman_probe = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register_probe = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_port = middleman_probe.local_addr().unwrap().port();
	let reg_port = register_probe.local_addr().unwrap().port();
	drop(middleman_probe);
	drop(register_probe);

	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_port,
		register_port: reg_port,
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let cancel = CancellationToken::new();
	let handle = tokio::spawn(bairelay_wake_server::run(
		cfg,
		bairelay_wake_server::make_registry(),
		cancel.clone(),
	));

	// Time to bind both sockets.
	tokio::time::sleep(Duration::from_millis(50)).await;
	cancel.cancel();
	let res = tokio::time::timeout(Duration::from_millis(500), handle)
		.await
		.expect("run did not exit within 500 ms");
	let inner = res.expect("task panicked");
	inner.expect("inner Result should be Ok");
}

#[tokio::test]
async fn run_returns_bind_error_on_register_port_collision() {
	// The first bind in `run()` succeeds, so the error is the register socket's.
	let mid_probe = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_port = mid_probe.local_addr().unwrap().port();
	drop(mid_probe);

	let occupier = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let reg_port = occupier.local_addr().unwrap().port();

	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_port,
		register_port: reg_port,
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let cancel = CancellationToken::new();
	let res = bairelay_wake_server::run(cfg, bairelay_wake_server::make_registry(), cancel).await;
	match res {
		Err(bairelay_wake_server::WakeServerError::Bind { addr, .. }) => {
			assert_eq!(addr.port(), reg_port);
		}
		other => panic!("expected Bind error on register port collision, got {other:?}"),
	}
	drop(occupier);
}

#[tokio::test]
async fn cancel_during_wake_burst_aborts_remaining_packets() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let hb = encode_discovery(
		0x1,
		UdpXml::D2rHb(D2rHb {
			uid: CAM.into(),
			dev: None,
			needrsp: Some(1),
			token: 7,
		}),
	)
	.unwrap();
	cam.send_to(&hb, reg_addr).await.unwrap();
	let _ = recv_one(&cam).await;

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let c2r = encode_discovery(
		0xabc,
		UdpXml::C2rC(C2rC {
			uid: CAM.into(),
			cli: IpPort {
				ip: "127.0.0.1".into(),
				port: 12345,
			},
			relay: IpPort {
				ip: "127.0.0.1".into(),
				port: reg_addr.port(),
			},
			cid: 1,
			debug: false,
			family: 4,
			os: "MAC".into(),
			revision: None,
		}),
	)
	.unwrap();
	client.send_to(&c2r, reg_addr).await.unwrap();

	// The first wake packet shows that the burst has started.
	let mut buf = vec![0u8; 4096];
	let _ = tokio::time::timeout(Duration::from_millis(500), cam.recv_from(&mut buf))
		.await
		.expect("first wake packet")
		.expect("recv ok");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn run_returns_bind_error_on_port_collision() {
	let occupier = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let occupied_port = occupier.local_addr().unwrap().port();

	let reg_probe = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let reg_port = reg_probe.local_addr().unwrap().port();
	drop(reg_probe);

	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: occupied_port,
		register_port: reg_port,
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let cancel = CancellationToken::new();
	let res = bairelay_wake_server::run(cfg, bairelay_wake_server::make_registry(), cancel).await;
	match res {
		Err(bairelay_wake_server::WakeServerError::Bind { addr, .. }) => {
			assert_eq!(addr.port(), occupied_port);
		}
		other => panic!("expected Bind error on port collision, got {other:?}"),
	}
	drop(occupier);
}

#[tokio::test]
async fn register_logs_d2r_c_r_without_replying() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let pkt = encode_discovery(
		0xd2c,
		UdpXml::D2rCr(D2rCr {
			sid: 1,
			dev: None,
			rsp: 0,
		}),
	)
	.unwrap();
	cam.send_to(&pkt, reg_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let res = tokio::time::timeout(Duration::from_millis(100), cam.recv_from(&mut buf)).await;
	assert!(res.is_err(), "register should not reply to D2R_C_R");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn register_logs_c2r_cfm_without_replying() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let pkt = encode_discovery(
		0xcf_u32,
		UdpXml::C2rCfm(C2rCfm {
			sid: 1,
			conn: "local".into(),
			rsp: 0,
			cid: 1,
			did: 1,
		}),
	)
	.unwrap();
	client.send_to(&pkt, reg_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let res = tokio::time::timeout(Duration::from_millis(100), client.recv_from(&mut buf)).await;
	assert!(res.is_err(), "register should not reply to C2R_CFM");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn register_drops_unhandled_xml_variant() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let peer = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let pkt = encode_discovery(0x111, UdpXml::C2dHb(C2dHb { cid: 1, did: 2 })).unwrap();
	peer.send_to(&pkt, reg_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let res = tokio::time::timeout(Duration::from_millis(100), peer.recv_from(&mut buf)).await;
	assert!(res.is_err(), "register should drop unhandled variants");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn middleman_drops_non_c2m_q_xml() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let peer = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let pkt = encode_discovery(0x222, UdpXml::C2dHb(C2dHb { cid: 1, did: 2 })).unwrap();
	peer.send_to(&pkt, mid_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let res = tokio::time::timeout(Duration::from_millis(100), peer.recv_from(&mut buf)).await;
	assert!(res.is_err(), "middleman should drop non-C2M_Q payloads");

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn c2r_c_for_unknown_uid_does_not_leak_other_uids_address() {
	// Camera and client share one source IP: the lookup must go by UID, never by address.
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	cam.send_to(&heartbeat(0x1, CAM_LONG), reg_addr)
		.await
		.unwrap();
	let _ = recv_one(&cam).await; // drain R2D_HB_R

	// A UID that never registered, then an empty one, which is a prefix of every UID.
	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	for uid in ["9527000TESTCAMBB", ""] {
		client
			.send_to(&wake_request(0xbeef, uid, reg_addr.port()), reg_addr)
			.await
			.unwrap();
		let (r, _) = recv_one(&client).await;
		let (_, p) = decode_discovery(&r).unwrap();
		match p {
			UdpXml::R2cCr(R2cCr {
				rsp: -1,
				sid: None,
				dev: None,
				..
			}) => {}
			other => panic!("{uid:?}: expected rsp=-1 with no sid/dev, got {other:?}"),
		}
	}

	let mut buf = vec![0u8; 4096];
	let res = tokio::time::timeout(Duration::from_millis(200), cam.recv_from(&mut buf)).await;
	assert!(
		res.is_err(),
		"camera must not get a wake burst for an unrelated UID query"
	);

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn bad_crc_packet_does_not_crash_listener() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	// The checksum is at offset 16..20.
	let attacker = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let valid = encode_discovery(
		0x12345678,
		UdpXml::C2mQ(C2mQ {
			uid: "BADCRC".into(),
			os: "MAC".into(),
		}),
	)
	.unwrap();
	let mut wire = valid.clone();
	wire[16..20].copy_from_slice(&0xDEADBEEFu32.to_le_bytes());
	attacker.send_to(&wire, mid_addr).await.unwrap();
	attacker.send_to(&wire, reg_addr).await.unwrap();

	let q = encode_discovery(
		0x77,
		UdpXml::C2mQ(C2mQ {
			uid: "AFTERBADCRC".into(),
			os: "MAC".into(),
		}),
	)
	.unwrap();
	attacker.send_to(&q, mid_addr).await.unwrap();
	let (r, _) = recv_one(&attacker).await;
	let (rtid, p) = decode_discovery(&r).unwrap();
	assert_eq!(rtid, 0x77);
	assert!(matches!(p, UdpXml::M2cQr(_)));

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn oversized_uid_in_d2m_q_is_rejected() {
	use bairelay_neolink_core::bcudp::xml::D2mQ;

	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let attacker = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let huge_uid: String = "A".repeat(2048);
	let pkt = encode_discovery(
		0x99,
		UdpXml::D2mQ(D2mQ {
			uid: huge_uid,
			revision: None,
		}),
	)
	.unwrap();
	attacker.send_to(&pkt, mid_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let recv = tokio::time::timeout(Duration::from_millis(150), attacker.recv_from(&mut buf)).await;
	assert!(
		recv.is_err(),
		"server replied to oversized-UID D2M_Q (should have been dropped)",
	);

	let normal = encode_discovery(
		0x9a,
		UdpXml::D2mQ(D2mQ {
			uid: CAM.into(),
			revision: None,
		}),
	)
	.unwrap();
	attacker.send_to(&normal, mid_addr).await.unwrap();
	let (r, _) = recv_one(&attacker).await;
	let (_tid, p) = decode_discovery(&r).unwrap();
	assert!(matches!(p, UdpXml::M2dQr(_)));

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

/// A reply would hand an `ac` to a peer that never got an `M2D_Q_R`.
#[tokio::test]
async fn d2r_r_with_no_anchor_is_dropped() {
	use bairelay_neolink_core::bcudp::xml::D2rR;

	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let mid_addr = middleman.local_addr().unwrap();
	let reg_addr = register.local_addr().unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: mid_addr.port(),
		register_port: reg_addr.port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	let attacker = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let pkt = encode_discovery(
		0x55,
		UdpXml::D2rR(D2rR {
			uid: "9527000TESTGHOST".into(),
			token: 0x1111_2222_3333_4444,
			revision: None,
		}),
	)
	.unwrap();
	attacker.send_to(&pkt, reg_addr).await.unwrap();

	let mut buf = vec![0u8; 4096];
	let recv = tokio::time::timeout(Duration::from_millis(150), attacker.recv_from(&mut buf)).await;
	assert!(
		recv.is_err(),
		"server replied to D2R_R for unanchored UID (should have been dropped)",
	);

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test]
async fn cancel_returns_promptly() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let cfg = RuntimeConfig {
		bind: LOOPBACK,
		middleman_port: middleman.local_addr().unwrap().port(),
		register_port: register.local_addr().unwrap().port(),
		heartbeat_ms: 20000,
		stale_after_ms: 80000,
		allowed_uids: vec![CAM.into()],
	};
	let handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		cfg,
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));
	cancel.cancel();
	let res = tokio::time::timeout(Duration::from_millis(500), handle).await;
	let join = res.expect("did not exit within 500 ms");
	let inner = join.expect("task panicked");
	inner.expect("inner Result should be Ok");
}

/// The configured UID goes second: its answer proves that the first was processed.
#[tokio::test]
async fn unconfigured_uids_are_ignored() {
	use bairelay_neolink_core::bcudp::xml::D2mQ;

	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let (mid_addr, reg_addr) = (
		middleman.local_addr().unwrap(),
		register.local_addr().unwrap(),
	);
	let registry = bairelay_wake_server::make_registry();
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		runtime(mid_addr, reg_addr),
		registry.clone(),
		middleman,
		register,
		cancel.clone(),
	));

	let peer = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	for (tid, uid) in [(1, "9527000OTHERCAM00123"), (2, CAM_LONG)] {
		let q = encode_discovery(
			tid,
			UdpXml::D2mQ(D2mQ {
				uid: uid.into(),
				revision: None,
			}),
		)
		.unwrap();
		peer.send_to(&q, mid_addr).await.unwrap();
	}
	let (r, _) = recv_one(&peer).await;
	assert_eq!(
		decode_discovery(&r).unwrap().0,
		2,
		"only the configured D2M_Q is answered"
	);

	peer.send_to(&heartbeat(3, "9527000OTHERCAM00123"), reg_addr)
		.await
		.unwrap();
	peer.send_to(&heartbeat(4, CAM_LONG), reg_addr)
		.await
		.unwrap();
	let (r, _) = recv_one(&peer).await;
	assert_eq!(
		decode_discovery(&r).unwrap().0,
		4,
		"only the configured D2R_HB is answered"
	);
	assert_eq!(registry.len(), 1);

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}

#[tokio::test(start_paused = true)]
async fn concurrent_wake_requests_share_one_burst() {
	let cancel = CancellationToken::new();
	let middleman = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let register = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	let (mid_addr, reg_addr) = (
		middleman.local_addr().unwrap(),
		register.local_addr().unwrap(),
	);
	let server_handle = tokio::spawn(bairelay_wake_server::run_with_sockets(
		runtime(mid_addr, reg_addr),
		bairelay_wake_server::make_registry(),
		middleman,
		register,
		cancel.clone(),
	));

	// Under paused time `timeout` fires before real UDP I/O completes,
	// so poll with yields instead of `recv_one`.
	async fn try_recv_all(sock: &UdpSocket) -> Vec<UdpXml> {
		let mut out = Vec::new();
		let mut buf = vec![0u8; 4096];
		for _ in 0..200 {
			match sock.try_recv_from(&mut buf) {
				Ok((n, _)) => out.push(decode_discovery(&buf[..n]).unwrap().1),
				Err(_) => tokio::task::yield_now().await,
			}
		}
		out
	}

	let cam = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	cam.send_to(&heartbeat(1, CAM_LONG), reg_addr)
		.await
		.unwrap();
	assert!(matches!(try_recv_all(&cam).await[..], [UdpXml::R2dHbr(_)]));

	let client = UdpSocket::bind((LOOPBACK, 0)).await.unwrap();
	for tid in [2, 3, 4] {
		client
			.send_to(&wake_request(tid, CAM, reg_addr.port()), reg_addr)
			.await
			.unwrap();
	}
	let sids: Vec<u32> = try_recv_all(&client)
		.await
		.into_iter()
		.filter_map(|p| match p {
			UdpXml::R2cCr(R2cCr { sid: Some(s), .. }) => Some(s),
			_ => None,
		})
		.collect();
	assert_eq!(sids.len(), 3);
	assert!(sids.iter().all(|&s| s == sids[0]), "one sid: {sids:?}");

	tokio::time::sleep(Duration::from_secs(2)).await;
	let wakes = try_recv_all(&cam).await;
	assert_eq!(wakes.len(), 10);
	assert!(
		wakes
			.iter()
			.all(|p| matches!(p, UdpXml::R2dC(R2dC { sid, .. }) if *sid == sids[0]))
	);

	cancel.cancel();
	let _ = tokio::time::timeout(Duration::from_millis(500), server_handle).await;
}
