use bytes::Bytes;
use std::sync::RwLock;

use crate::codec::VideoCodec;

/// The latest keyframe, replayed so that a new client need not wait for the next one. It has no
/// parameter sets: those travel in the SDP.
#[derive(Debug, Clone)]
pub struct VideoBurst {
	pub codec: VideoCodec,
	pub iframe_nals: Vec<Vec<u8>>,
	/// The camera's own timestamp, so that the replay and the live stream share one clock.
	pub captured_pts_90khz: u32,
}

pub struct LastFrameBuffer {
	video: RwLock<Option<VideoBurst>>,
	jpeg: RwLock<Option<Bytes>>,
}

impl LastFrameBuffer {
	pub fn new() -> Self {
		Self {
			video: RwLock::new(None),
			jpeg: RwLock::new(None),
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

	pub fn set_jpeg(&self, bytes: Bytes) {
		*self.jpeg.write().expect("jpeg lock poisoned") = Some(bytes);
	}

	pub fn jpeg(&self) -> Option<Bytes> {
		self.jpeg.read().expect("jpeg lock poisoned").clone()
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
			iframe_nals: vec![vec![0x65, 0xaa]],
			captured_pts_90khz: 0,
		}
	}

	#[test]
	fn empty_buffer_has_no_video_or_jpeg() {
		let b = LastFrameBuffer::new();
		assert!(!b.has_video());
		assert!(b.jpeg().is_none());
	}

	#[test]
	fn replace_then_snapshot_returns_burst() {
		let b = LastFrameBuffer::new();
		b.replace_video(sample_burst());
		let s = b.video_snapshot().unwrap();
		assert_eq!(s.codec, VideoCodec::H264);
	}

	#[test]
	fn jpeg_round_trip() {
		let b = LastFrameBuffer::new();
		b.set_jpeg(Bytes::from_static(b"\xFF\xD8\xFF"));
		assert_eq!(b.jpeg().unwrap().len(), 3);
	}

	#[test]
	fn default_constructs_empty_buffer() {
		let b = LastFrameBuffer::default();
		assert!(!b.has_video());
		assert!(b.jpeg().is_none());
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
