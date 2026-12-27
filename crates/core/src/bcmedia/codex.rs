use crate::bcmedia::de::is_bcmedia_magic;
use crate::bcmedia::model::*;
use crate::{Error, Result};
use bytes::{Buf, BytesMut};
use log::*;
use tokio_util::codec::{Decoder, Encoder};

pub struct BcMediaCodex {
	/// Return an error for a bad frame instead of searching for the next one
	strict: bool,
	amount_skipped: usize,
}

impl BcMediaCodex {
	pub(crate) fn new(strict: bool) -> Self {
		Self {
			strict,
			amount_skipped: 0,
		}
	}
}

impl Encoder<BcMedia> for BcMediaCodex {
	type Error = Error;

	fn encode(&mut self, item: BcMedia, dst: &mut BytesMut) -> Result<()> {
		let buf: Vec<u8> = Default::default();
		let buf = item.serialize(buf)?;
		dst.extend_from_slice(buf.as_slice());
		Ok(())
	}
}

/// Limits how many bytes one resync step searches, so that it yields on a long corrupt stretch.
const MAX_RESYNC_SCAN: usize = 1024 * 1024;

/// Bytes to drop after a bad frame: up to the next magic or, without one, all but the last 3, which
/// can start a split magic. At least 1, so that the decoder makes progress.
fn resync_offset(buf: &[u8]) -> usize {
	let scan = &buf[..buf.len().min(MAX_RESYNC_SCAN)];
	scan.windows(4)
		.skip(1)
		.position(|w| is_bcmedia_magic(u32::from_le_bytes([w[0], w[1], w[2], w[3]])))
		.map(|p| p + 1)
		.unwrap_or_else(|| scan.len().saturating_sub(3))
		.max(1)
}

impl Decoder for BcMediaCodex {
	type Item = BcMedia;
	type Error = Error;

	/// The default returns an error for leftover bytes, but a frame can continue in a later read.
	fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>> {
		match self.decode(buf)? {
			Some(frame) => Ok(Some(frame)),
			None => Ok(None),
		}
	}

	fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>> {
		loop {
			match BcMedia::deserialize(src) {
				Ok(bc) => {
					if self.amount_skipped > 0 {
						trace!("Amount skipped to restore stream: {}", self.amount_skipped);
						self.amount_skipped = 0;
					}
					return Ok(Some(bc));
				}
				Err(Error::NomIncomplete(_)) => {
					if self.amount_skipped > 0 {
						trace!("Amount skipped to restore stream: {}", self.amount_skipped);
						self.amount_skipped = 0;
					}
					return Ok(None);
				}
				Err(e) => {
					if self.strict {
						return Err(e);
					} else if src.is_empty() {
						return Ok(None);
					} else {
						if self.amount_skipped == 0 {
							debug!("Error in stream attempting to restore");
							trace!("   Stream Error: {:?}", e);
						}
						let skip = resync_offset(src);
						self.amount_skipped += skip;
						src.advance(skip);
						continue;
					}
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bcmedia::model::{BcMedia, BcMediaAac, BcMediaIframe, VideoType};
	use bytes::BytesMut;
	use tokio_util::codec::{Decoder, Encoder};

	fn sample_iframe() -> BcMedia {
		BcMedia::Iframe(BcMediaIframe {
			video_type: VideoType::H264,
			microseconds: 123,
			time: Some(456),
			data: vec![0u8; 32],
		})
	}

	#[test]
	fn encode_writes_serialized_bytes() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::new();
		codec.encode(sample_iframe(), &mut buf).expect("encode");
		assert!(!buf.is_empty(), "encoder should have produced bytes");
		let magic = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
		assert_eq!(magic, 0x63643030);
	}

	#[test]
	fn encode_then_decode_roundtrips() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::new();
		codec.encode(sample_iframe(), &mut buf).expect("encode");
		let out = codec.decode(&mut buf).expect("decode ok").expect("some");
		match out {
			BcMedia::Iframe(f) => {
				assert_eq!(f.microseconds, 123);
				assert_eq!(f.time, Some(456));
				assert_eq!(f.data.len(), 32);
			}
			other => panic!("expected Iframe, got {other:?}"),
		}
	}

	#[test]
	fn decode_empty_returns_none() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::new();
		let out = codec.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
	}

	#[test]
	fn decode_incomplete_returns_none() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::from(&[0x30, 0x30][..]);
		let out = codec.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
	}

	#[test]
	fn decode_eof_matches_decode_for_complete_frame() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::new();
		codec
			.encode(BcMedia::Aac(BcMediaAac { data: vec![0u8; 8] }), &mut buf)
			.expect("encode");
		let out = codec.decode_eof(&mut buf).expect("eof ok").expect("some");
		assert!(matches!(out, BcMedia::Aac(_)));
	}

	#[test]
	fn decode_eof_returns_none_for_empty() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::new();
		let out = codec.decode_eof(&mut buf).expect("eof ok");
		assert!(out.is_none());
	}

	#[test]
	fn decode_strict_bubbles_parse_error() {
		let mut codec = BcMediaCodex::new(true);
		let mut buf = BytesMut::from(&[0xffu8, 0xff, 0xff, 0xff][..]);
		let result = codec.decode(&mut buf);
		assert!(result.is_err(), "expected Err in strict mode");
	}

	#[test]
	fn decode_non_strict_skips_garbage_and_returns_none() {
		let mut codec = BcMediaCodex::new(false);
		// The 3 bytes that stay could start a split magic.
		let mut buf = BytesMut::from(&[0xffu8, 0xff, 0xff, 0xff][..]);
		let out = codec.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
		assert_eq!(buf.len(), 3);
	}

	#[test]
	fn decode_non_strict_resync_skips_then_parses_next_frame() {
		let mut codec = BcMediaCodex::new(false);
		let mut buf = BytesMut::new();
		buf.extend_from_slice(&[0xffu8, 0xff, 0xff, 0xff]);
		let out = codec.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
		codec.encode(sample_iframe(), &mut buf).expect("encode");
		let out = codec.decode(&mut buf).expect("decode ok").expect("some");
		assert!(matches!(out, BcMedia::Iframe(_)));
	}

	#[test]
	fn decode_non_strict_resyncs_to_frame_behind_garbage() {
		let mut codec = BcMediaCodex::new(false);
		let mut buf = BytesMut::from(&[0x12u8, 0x34, 0x56, 0x78, 0x9a][..]);
		codec.encode(sample_iframe(), &mut buf).expect("encode");
		let out = codec.decode(&mut buf).expect("decode ok").expect("some");
		assert!(matches!(out, BcMedia::Iframe(_)));
		assert!(buf.is_empty());
	}

	#[test]
	fn decode_non_strict_resyncs_across_split_magic() {
		let mut codec = BcMediaCodex::new(false);
		let mut frame = BytesMut::new();
		codec.encode(sample_iframe(), &mut frame).expect("encode");

		let mut buf = BytesMut::from(&[0x12u8; 40][..]);
		buf.extend_from_slice(&frame[..2]);
		assert!(codec.decode(&mut buf).expect("decode ok").is_none());
		buf.extend_from_slice(&frame[2..]);
		let out = codec.decode(&mut buf).expect("decode ok").expect("some");
		assert!(matches!(out, BcMedia::Iframe(_)));
	}

	#[test]
	fn decode_non_strict_amount_skipped_reset_on_incomplete() {
		let mut codec = BcMediaCodex::new(false);
		let mut buf = BytesMut::new();
		buf.extend_from_slice(&[0xffu8, 0xff, 0xff, 0xff]);
		assert!(codec.decode(&mut buf).expect("decode ok").is_none());
		buf.extend_from_slice(&[0x30u8, 0x30, 0x64, 0x63]); // IFRAME magic LE
		let out = codec.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
	}
}
