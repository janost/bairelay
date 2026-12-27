use bairelay_rtsp::buffer::{LastFrameBuffer, VideoBurst};
use bytes::Bytes;
use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};

fn video_replace_snapshot(c: &mut Criterion) {
	let buf = LastFrameBuffer::new();
	let burst = VideoBurst {
		codec: bairelay_rtsp::codec::VideoCodec::H264,
		iframe_nals: vec![Bytes::from(vec![0x65u8; 16 * 1024]); 4],
		captured_pts_90khz: 0,
		audio_pts: 1,
	};

	let mut group = c.benchmark_group("last_frame_buffer/video");
	group.throughput(Throughput::Bytes(64 * 1024));

	group.bench_function("replace_video/64KiB", |b| {
		b.iter(|| {
			buf.replace_video(black_box(burst.clone()));
		});
	});

	buf.replace_video(burst.clone());
	group.bench_function("video_snapshot/64KiB", |b| {
		b.iter(|| {
			let snap = buf.video_snapshot();
			black_box(snap);
		});
	});

	group.finish();
}

criterion_group!(benches, video_replace_snapshot);
criterion_main!(benches);
