use std::net::IpAddr;
use std::sync::Arc;

use bytes::Bytes;
use thiserror::Error;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::buffer::LastFrameBuffer;
use crate::codec::VideoCodec;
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
	},
	/// 8 kHz mono.
	G711Ulaw { samples: Bytes },
}

pub struct SubscriptionHandle {
	pub frames: broadcast::Receiver<Frame>,
	/// Cancelled when `sdp_params` turns out wrong. The session then ends, so that the player connects
	/// again.
	pub outdated: CancellationToken,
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
}

#[async_trait::async_trait]
pub trait StreamProvider: Send + Sync + 'static {
	async fn subscribe(
		&self,
		camera: &str,
		kind: StreamKind,
		authenticated_user: Option<&str>,
		peer: IpAddr,
	) -> Result<SubscriptionHandle, StreamError>;
}
