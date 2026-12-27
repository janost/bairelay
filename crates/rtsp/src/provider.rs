use std::sync::Arc;

use bytes::Bytes;
use thiserror::Error;
use tokio::sync::broadcast;

use crate::buffer::LastFrameBuffer;
use crate::codec::{AudioCodec, VideoCodec};
use crate::sdp::SdpParams;
use crate::url::StreamKind;

/// Kept for the whole RTSP session: dropping it releases the wake lock.
pub type SessionGuard = Box<dyn Send + Sync>;

/// One access unit.
#[derive(Debug, Clone)]
pub enum Frame {
	Video {
		codec: VideoCodec,
		/// Without start codes, in order.
		nals: Vec<Bytes>,
		pts_90khz: u32,
		keyframe: bool,
		/// The last of `nals` ends the access unit.
		access_unit_end: bool,
	},
	Audio {
		payload: AudioPayload,
		/// In the codec's own clock rate.
		pts: u32,
	},
}

#[derive(Debug, Clone)]
pub enum AudioPayload {
	Aac {
		/// Without the ADTS header.
		au_data: Bytes,
		sample_rate: u32,
		channels: u8,
	},
	/// 8 kHz mono.
	G711Ulaw { samples: Bytes },
}

impl AudioPayload {
	pub fn codec(&self) -> AudioCodec {
		match self {
			AudioPayload::Aac { .. } => AudioCodec::Aac,
			AudioPayload::G711Ulaw { .. } => AudioCodec::G711Ulaw,
		}
	}
}

pub struct SubscriptionHandle {
	pub frames: broadcast::Receiver<Frame>,
	pub sdp_params: SdpParams,
	pub last_frame: Arc<LastFrameBuffer>,
	pub guard: SessionGuard,
}

#[derive(Debug, Error)]
pub enum StreamError {
	#[error("unknown camera")]
	UnknownCamera,
	#[error("access denied")]
	AccessDenied,
	#[error("stream unavailable: {0}")]
	Unavailable(String),
	#[error("internal error: {0}")]
	Internal(String),
}

#[async_trait::async_trait]
pub trait StreamProvider: Send + Sync + 'static {
	async fn subscribe(
		&self,
		camera: &str,
		kind: StreamKind,
		authenticated_user: Option<&str>,
	) -> Result<SubscriptionHandle, StreamError>;
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::Mutex;
	use tokio::sync::broadcast;

	struct MockProvider {
		guard_drops: Arc<Mutex<u32>>,
	}

	struct CountingGuard(Arc<Mutex<u32>>);
	impl Drop for CountingGuard {
		fn drop(&mut self) {
			*self.0.lock().unwrap() += 1;
		}
	}

	#[async_trait::async_trait]
	impl StreamProvider for MockProvider {
		async fn subscribe(
			&self,
			camera: &str,
			_kind: StreamKind,
			_user: Option<&str>,
		) -> Result<SubscriptionHandle, StreamError> {
			if camera != "cam1" {
				return Err(StreamError::UnknownCamera);
			}
			let (_tx, rx) = broadcast::channel::<Frame>(32);
			Ok(SubscriptionHandle {
				frames: rx,
				sdp_params: SdpParams {
					server_ip: "127.0.0.1".into(),
					session_id: "1".into(),
					session_name: camera.into(),
					video: None,
					audio: None,
				},
				last_frame: Arc::new(LastFrameBuffer::new()),
				guard: Box::new(CountingGuard(Arc::clone(&self.guard_drops))),
			})
		}
	}

	#[tokio::test]
	async fn drop_subscription_drops_guard() {
		let drops = Arc::new(Mutex::new(0u32));
		let p = MockProvider {
			guard_drops: Arc::clone(&drops),
		};
		let sub = p.subscribe("cam1", StreamKind::Main, None).await.unwrap();
		assert_eq!(*drops.lock().unwrap(), 0);
		drop(sub);
		assert_eq!(*drops.lock().unwrap(), 1);
	}

	#[tokio::test]
	async fn unknown_camera_returns_error() {
		let p = MockProvider {
			guard_drops: Arc::new(Mutex::new(0)),
		};
		let res = p.subscribe("missing", StreamKind::Main, None).await;
		assert!(matches!(res, Err(StreamError::UnknownCamera)));
	}

	#[test]
	fn audio_payload_codec_maps_each_variant() {
		let aac = AudioPayload::Aac {
			au_data: Bytes::from_static(b""),
			sample_rate: 48_000,
			channels: 2,
		};
		assert_eq!(aac.codec(), AudioCodec::Aac);

		let ulaw = AudioPayload::G711Ulaw {
			samples: Bytes::from_static(b""),
		};
		assert_eq!(ulaw.codec(), AudioCodec::G711Ulaw);
	}
}
