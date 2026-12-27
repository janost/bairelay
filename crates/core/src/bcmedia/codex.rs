use crate::bcmedia::de::is_bcmedia_magic;
use crate::bcmedia::model::*;
use crate::{Error, Result};
use bytes::{Buf, BytesMut};
use log::*;
use tokio_util::codec::Decoder;

/// Skips damaged data up to the next frame instead of returning an error.
pub struct BcMediaCodex;

/// Bytes to drop after a bad frame: up to the next magic or, without one, all but the last 3, which
/// can start a split magic. At least 1, so that the decoder makes progress.
fn resync_offset(buf: &[u8]) -> usize {
	buf.windows(4)
		.skip(1)
		.position(|w| is_bcmedia_magic(u32::from_le_bytes([w[0], w[1], w[2], w[3]])))
		.map(|p| p + 1)
		.unwrap_or_else(|| buf.len().saturating_sub(3))
		.max(1)
}

impl Decoder for BcMediaCodex {
	type Item = BcMedia;
	type Error = Error;

	/// The default returns an error for leftover bytes, but a frame can continue in a later read.
	fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>> {
		self.decode(buf)
	}

	fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>> {
		loop {
			match BcMedia::deserialize(src) {
				Ok(bc) => return Ok(Some(bc)),
				Err(Error::NomIncomplete(_)) => return Ok(None),
				Err(e) => {
					let skip = resync_offset(src);
					trace!("BcMedia: skipping {skip} bytes: {e}");
					src.advance(skip);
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
	use tokio_util::codec::Decoder;

	fn sample_iframe() -> BcMedia {
		BcMedia::Iframe(BcMediaIframe {
			video_type: VideoType::H264,
			microseconds: 123,
			time: Some(456),
			data: vec![0u8; 32],
		})
	}

	fn append(buf: &mut BytesMut, frame: BcMedia) {
		buf.extend_from_slice(&frame.serialize(vec![]).expect("serialize"));
	}

	#[test]
	fn decode_incomplete_returns_none() {
		for bytes in [&[][..], &[0x30, 0x30]] {
			for decode in [BcMediaCodex::decode, BcMediaCodex::decode_eof] {
				let mut buf = BytesMut::from(bytes);
				let out = decode(&mut BcMediaCodex, &mut buf).expect("decode ok");
				assert!(out.is_none(), "{bytes:?}");
				assert_eq!(&buf[..], bytes);
			}
		}
	}

	#[test]
	fn decode_eof_matches_decode_for_complete_frame() {
		let mut buf = BytesMut::new();
		append(&mut buf, BcMedia::Aac(BcMediaAac { data: vec![0u8; 8] }));
		let out = BcMediaCodex
			.decode_eof(&mut buf)
			.expect("eof ok")
			.expect("some");
		assert!(matches!(out, BcMedia::Aac(_)));
	}

	#[test]
	fn decode_skips_garbage_and_returns_none() {
		// The 3 bytes that stay could start a split magic.
		let mut buf = BytesMut::from(&[0xffu8, 0xff, 0xff, 0xff][..]);
		let out = BcMediaCodex.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
		assert_eq!(buf.len(), 3);
	}

	#[test]
	fn decode_resync_skips_then_parses_next_frame() {
		let mut buf = BytesMut::new();
		buf.extend_from_slice(&[0xffu8, 0xff, 0xff, 0xff]);
		let out = BcMediaCodex.decode(&mut buf).expect("decode ok");
		assert!(out.is_none());
		append(&mut buf, sample_iframe());
		let out = BcMediaCodex
			.decode(&mut buf)
			.expect("decode ok")
			.expect("some");
		assert!(matches!(out, BcMedia::Iframe(_)));
	}

	#[test]
	fn decode_resyncs_to_frame_behind_garbage() {
		let mut buf = BytesMut::from(&[0x12u8, 0x34, 0x56, 0x78, 0x9a][..]);
		append(&mut buf, sample_iframe());
		let out = BcMediaCodex
			.decode(&mut buf)
			.expect("decode ok")
			.expect("some");
		assert!(matches!(out, BcMedia::Iframe(_)));
		assert!(buf.is_empty());
	}

	#[test]
	fn decode_resyncs_across_split_magic() {
		let mut frame = BytesMut::new();
		append(&mut frame, sample_iframe());

		let mut buf = BytesMut::from(&[0x12u8; 40][..]);
		buf.extend_from_slice(&frame[..2]);
		assert!(BcMediaCodex.decode(&mut buf).expect("decode ok").is_none());
		buf.extend_from_slice(&frame[2..]);
		let out = BcMediaCodex
			.decode(&mut buf)
			.expect("decode ok")
			.expect("some");
		assert!(matches!(out, BcMedia::Iframe(_)));
	}

	use crate::bcmedia::de::tests::frame;
	use proptest::collection::vec;
	use proptest::prelude::*;
	use proptest::sample::Index;

	fn decode_all(pieces: &[&[u8]]) -> Vec<BcMedia> {
		let mut buf = BytesMut::new();
		let mut out = Vec::new();
		for piece in pieces {
			buf.extend_from_slice(piece);
			while let Some(media) = BcMediaCodex.decode(&mut buf).expect("never an error") {
				out.push(media);
			}
		}
		out
	}

	proptest! {
		#[test]
		fn any_stream_decodes_the_same_in_any_pieces(
			frames in vec(frame(), 1..6),
			damage in prop::option::of((any::<Index>(), any::<u8>())),
			cuts in vec(any::<Index>(), 0..8),
		) {
			let mut bytes = frames.concat();
			if let Some((at, byte)) = damage {
				let at = at.index(bytes.len());
				bytes[at] = byte;
			}
			let mut cuts: Vec<_> = cuts.iter().map(|c| c.index(bytes.len())).collect();
			cuts.extend([0, bytes.len()]);
			cuts.sort_unstable();
			let pieces: Vec<_> = cuts.windows(2).map(|c| &bytes[c[0]..c[1]]).collect();
			prop_assert_eq!(decode_all(&pieces), decode_all(&[&bytes]));
		}
	}
}
