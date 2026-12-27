use bairelay_rtsp::codec::{VideoCodec, packetize_nal};
use bairelay_rtsp::rtp::RtpCounters;
use bairelay_rtsp::server::session_task::PACKETS_PER_WRITE;
use bairelay_rtsp::server::transport::{TcpInterleavedTransport, Transport};
use std::hint::black_box;
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use tokio::sync::Mutex;

fn packetize(c: &mut Criterion) {
	let filled = |header: &[u8], len| {
		let mut nal = header.to_vec();
		nal.resize(len, 0xa5);
		nal
	};
	for (group, id, codec, nal) in [
		(
			"h264_packetize_single",
			"32B",
			VideoCodec::H264,
			filled(&[0x67], 32),
		),
		(
			"h264_packetize_fu_a",
			"32KiB",
			VideoCodec::H264,
			filled(&[0x65], 32 * 1024),
		),
		(
			"h265_packetize_single",
			"4B",
			VideoCodec::H265,
			filled(&[0x40, 0x01], 4),
		),
		// Keyframes of the Argus 4K main stream are this big.
		(
			"h265_packetize_fu",
			"64KiB",
			VideoCodec::H265,
			filled(&[0x26, 0x01], 2 + 64 * 1024),
		),
	] {
		let mut group = c.benchmark_group(group);
		group.throughput(Throughput::Bytes(nal.len() as u64));
		group.bench_function(id, |b| {
			let mut counters = RtpCounters::new(0xdead_beef, 0);
			b.iter(|| {
				black_box(packetize_nal(
					codec,
					black_box(&nal),
					&mut counters,
					90_000,
					true,
				))
			});
		});
		group.finish();
	}
}

/// A large 4K keyframe over loopback to a player that reads at once.
fn write_keyframe(c: &mut Criterion) {
	let listener = TcpListener::bind("127.0.0.1:0").unwrap();
	let server = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
	let (mut player, _) = listener.accept().unwrap();
	std::thread::spawn(move || std::io::copy(&mut player, &mut std::io::sink()));
	server.set_nodelay(true).unwrap();
	server.set_nonblocking(true).unwrap();

	let runtime = tokio::runtime::Runtime::new().unwrap();
	let _guard = runtime.enter();
	let server = tokio::net::TcpStream::from_std(server).unwrap();
	let transport = TcpInterleavedTransport::new(Arc::new(Mutex::new(Box::new(server))), 0);
	let mut nal = vec![0xa5; 500_000];
	nal[..2].copy_from_slice(&[0x26, 0x01]);
	let mut counters = RtpCounters::new(0xdead_beef, 0);
	let packets = packetize_nal(VideoCodec::H265, &nal, &mut counters, 90_000, true);

	let mut group = c.benchmark_group("tcp_write_keyframe");
	group.throughput(Throughput::Bytes(nal.len() as u64));
	group.bench_function("500KB", |b| {
		b.iter(|| {
			runtime.block_on(async {
				for batch in packets.chunks(PACKETS_PER_WRITE) {
					transport.send_packets(batch).await.unwrap();
				}
			})
		});
	});
	group.finish();
}

criterion_group!(benches, packetize, write_keyframe);
criterion_main!(benches);
