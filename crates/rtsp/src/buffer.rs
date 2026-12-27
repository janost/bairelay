use bytes::Bytes;
use std::sync::RwLock;

use crate::codec::VideoCodec;

/// The latest keyframe, replayed so that a new client need not wait for the next one. It has no
/// parameter sets: those travel in the SDP.
#[derive(Debug, Clone)]
pub struct VideoBurst {
	pub codec: VideoCodec,
	pub iframe_nals: Vec<Bytes>,
	/// The camera's own timestamp, so that the replay and the live stream share one clock.
	pub captured_pts_90khz: u32,
}

/// One per stream: a burst of another stream has another codec and another clock.
pub struct LastFrameBuffer {
	video: RwLock<Option<VideoBurst>>,
}

impl LastFrameBuffer {
	pub fn new() -> Self {
		Self {
			video: RwLock::new(None),
		}
	}

	pub fn replace_video(&self, burst: VideoBurst) {
		*self.video.write().expect("video lock poisoned") = Some(burst);
	}

	pub fn video_snapshot(&self) -> Option<VideoBurst> {
		self.video.read().expect("video lock poisoned").clone()
	}

	pub fn has_video(&self) -> bool {
		self.video.read().expect("video lock poisoned").is_some()
	}
}

impl Default for LastFrameBuffer {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::Arc;
	use std::thread;

	fn sample_burst() -> VideoBurst {
		VideoBurst {
			codec: VideoCodec::H264,
			iframe_nals: vec![Bytes::from_static(&[0x65, 0xaa])],
			captured_pts_90khz: 0,
		}
	}

	#[test]
	fn empty_buffer_has_no_video() {
		let b = LastFrameBuffer::new();
		assert!(!b.has_video());
	}

	#[test]
	fn replace_then_snapshot_returns_burst() {
		let b = LastFrameBuffer::new();
		b.replace_video(sample_burst());
		let s = b.video_snapshot().unwrap();
		assert_eq!(s.codec, VideoCodec::H264);
	}

	#[test]
	fn default_constructs_empty_buffer() {
		let b = LastFrameBuffer::default();
		assert!(!b.has_video());
	}

	#[test]
	fn concurrent_readers_and_writers() {
		let b = Arc::new(LastFrameBuffer::new());
		let mut handles = vec![];

		for _ in 0..4 {
			let b = Arc::clone(&b);
			handles.push(thread::spawn(move || {
				for _ in 0..500 {
					b.replace_video(sample_burst());
				}
			}));
		}
		for _ in 0..8 {
			let b = Arc::clone(&b);
			handles.push(thread::spawn(move || {
				for _ in 0..500 {
					let _ = b.video_snapshot();
				}
			}));
		}
		for h in handles {
			h.join().unwrap();
		}
		assert!(b.has_video());
	}
}
