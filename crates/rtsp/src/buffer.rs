use bytes::Bytes;
use std::sync::RwLock;
use std::time::Duration;
use tokio::time::Instant;

use crate::codec::VideoCodec;

/// The latest keyframe, replayed so that a new client need not wait for the next one. It has no
/// parameter sets: those travel in the SDP.
#[derive(Debug, Clone)]
pub struct VideoBurst {
	pub codec: VideoCodec,
	pub iframe_nals: Vec<Bytes>,
	/// On the clock of the live stream. Each repeat in a gap moves it and `audio_pts` on.
	pub captured_pts_90khz: u32,
	/// The RTP time of the sound at that moment. Never 0: ffmpeg ignores `rtptime=0`.
	pub audio_pts: u32,
}

/// One per stream: a burst of another stream has another codec and another clock.
pub struct LastFrameBuffer {
	video: RwLock<Option<VideoBurst>>,
	/// When a picture of the live stream is due, and its PTS.
	live: RwLock<Option<(Instant, u32)>>,
}

impl LastFrameBuffer {
	pub fn new() -> Self {
		Self {
			video: RwLock::new(None),
			live: RwLock::new(None),
		}
	}

	pub fn replace_video(&self, burst: VideoBurst) {
		*self.video.write().expect("video lock poisoned") = Some(burst);
	}

	pub fn video_snapshot(&self) -> Option<VideoBurst> {
		self.video.read().expect("video lock poisoned").clone()
	}

	pub fn set_live_pts(&self, due: Instant, pts_90khz: u32) {
		*self.live.write().expect("live lock poisoned") = Some((due, pts_90khz));
	}

	/// The time that the live stream has now. It goes on while the camera is silent.
	pub fn live_pts(&self) -> Option<u32> {
		let (due, pts) = (*self.live.read().expect("live lock poisoned"))?;
		let ticks = |time: Duration| (time.as_micros() * 9 / 100) as u32;
		let now = Instant::now();
		Some(match now.checked_duration_since(due) {
			Some(late) => pts.wrapping_add(ticks(late)),
			None => pts.wrapping_sub(ticks(due - now)),
		})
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

	fn sample_burst() -> VideoBurst {
		VideoBurst {
			codec: VideoCodec::H264,
			iframe_nals: vec![Bytes::from_static(&[0x65, 0xaa])],
			captured_pts_90khz: 0,
			audio_pts: 1,
		}
	}

	#[test]
	fn replace_then_snapshot_returns_burst() {
		let b = LastFrameBuffer::new();
		b.replace_video(sample_burst());
		let s = b.video_snapshot().unwrap();
		assert_eq!(s.codec, VideoCodec::H264);
	}
}
