use super::VideoCodec;

/// H.265 allows 600 slice segments in a picture, and Reolink cameras send fewer than ten NALs.
pub const MAX_NALS_PER_ACCESS_UNIT: usize = 1024;

/// Returns the NAL units without their start codes, or `None` for more than
/// [`MAX_NALS_PER_ACCESS_UNIT`]: every NAL costs far more memory than its 4 bytes on the wire.
pub fn split_annex_b(stream: &[u8]) -> Option<Vec<&[u8]>> {
	let mut nals = Vec::new();
	let mut i = 0;
	let mut nal_start: Option<usize> = None;

	while i + 2 < stream.len() {
		let three_byte = stream[i] == 0 && stream[i + 1] == 0 && stream[i + 2] == 1;
		let four_byte = i + 3 < stream.len()
			&& stream[i] == 0
			&& stream[i + 1] == 0
			&& stream[i + 2] == 0
			&& stream[i + 3] == 1;
		let start_code_len = match (four_byte, three_byte) {
			(true, _) => 4,
			(_, true) => 3,
			_ => {
				i += 1;
				continue;
			}
		};
		if let Some(start) = nal_start
			&& i > start
		{
			if nals.len() == MAX_NALS_PER_ACCESS_UNIT {
				return None;
			}
			nals.push(&stream[start..i]);
		}
		nal_start = Some(i + start_code_len);
		i += start_code_len;
	}
	if let Some(start) = nal_start
		&& start < stream.len()
	{
		nals.push(&stream[start..]);
	}
	(nals.len() <= MAX_NALS_PER_ACCESS_UNIT).then_some(nals)
}

pub struct H264NalType;

impl H264NalType {
	pub fn from_header_byte(b: u8) -> u8 {
		b & 0x1F
	}

	pub const NON_IDR_SLICE: u8 = 1;
	pub const IDR_SLICE: u8 = 5;
	pub const SEI: u8 = 6;
	pub const SPS: u8 = 7;
	pub const PPS: u8 = 8;
	pub const AUD: u8 = 9;
}

pub struct H265NalType;

impl H265NalType {
	pub fn from_header_byte(b: u8) -> u8 {
		(b >> 1) & 0x3F
	}

	pub const VPS: u8 = 32;
	pub const SPS: u8 = 33;
	pub const PPS: u8 = 34;
	pub const AUD: u8 = 35;
	pub const BLA_W_LP: u8 = 16;
	pub const IDR_W_RADL: u8 = 19;
	pub const IDR_N_LP: u8 = 20;
	pub const CRA: u8 = 21;
}

/// True for standard single-layer NAL types. Argus cameras also send proprietary ones (HEVC type
/// 62), which break ffmpeg's depacketizer and show as a broken picture in Home Assistant.
pub fn is_decodable_nal(nal: &[u8], codec: VideoCodec) -> bool {
	if nal.is_empty() {
		tracing::trace!(?codec, "is_decodable_nal: dropping empty NAL");
		return false;
	}
	match codec {
		VideoCodec::H264 => {
			let ty = H264NalType::from_header_byte(nal[0]);
			let ok = (1..=13).contains(&ty);
			if !ok {
				tracing::trace!(
					codec = "h264",
					nal_type = ty,
					len = nal.len(),
					"is_decodable_nal: dropping H.264 NAL outside type range 1..=13"
				);
			}
			ok
		}
		VideoCodec::H265 => {
			if nal.len() < 2 {
				tracing::trace!(
					codec = "h265",
					len = nal.len(),
					"is_decodable_nal: dropping short H.265 NAL (need ≥2 bytes for layer/tid)"
				);
				return false;
			}
			let ty = H265NalType::from_header_byte(nal[0]);
			let type_ok = matches!(ty, 0..=9 | 16..=21 | 32..=40);
			if !type_ok {
				tracing::trace!(
					codec = "h265",
					nal_type = ty,
					len = nal.len(),
					"is_decodable_nal: dropping H.265 NAL outside type ranges 0..=9 | 16..=21 | 32..=40"
				);
				return false;
			}
			let layer_id = ((nal[0] & 0x01) << 5) | (nal[1] >> 3);
			if layer_id != 0 {
				tracing::trace!(
					codec = "h265",
					nal_type = ty,
					layer_id,
					"is_decodable_nal: dropping multi-layer H.265 NAL (nuh_layer_id != 0)"
				);
			}
			layer_id == 0
		}
	}
}

/// Guesses from the header bytes and falls back to H.264.
pub fn detect_codec(nal: &[u8]) -> Option<VideoCodec> {
	if nal.is_empty() {
		return None;
	}
	let byte0 = nal[0];
	// forbidden_zero_bit, the same in both codecs.
	if byte0 & 0x80 != 0 {
		return None;
	}
	let h264_type = H264NalType::from_header_byte(byte0);
	let h265_type = H265NalType::from_header_byte(byte0);

	if matches!(h264_type, 7 | 8) && h265_type < 32 {
		return Some(VideoCodec::H264);
	}
	// Non-VCL types. H.265 stores the temporal id plus one, so the field is never 0 there; that tells
	// them from H.264 slices such as 0x41.
	if matches!(h265_type, 32..=40) && nal.len() >= 2 && (nal[1] & 0x07) >= 1 {
		return Some(VideoCodec::H265);
	}
	if h264_type == 5 && !(19..=21).contains(&h265_type) {
		return Some(VideoCodec::H264);
	}
	if (19..=21).contains(&h265_type) && nal.len() >= 2 {
		let tid_plus1 = nal[1] & 0x07;
		if tid_plus1 >= 1 {
			return Some(VideoCodec::H265);
		}
	}
	Some(VideoCodec::H264)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn split_table() {
		let sps = &[0x67, 0x42, 0x00, 0x1f][..];
		let pps = &[0x68, 0xce, 0x38, 0x80][..];
		let (short, long) = (&[0, 0, 1][..], &[0, 0, 0, 1][..]);
		for (case, stream, nals) in [
			("empty", vec![], vec![]),
			("no start code", vec![sps], vec![]),
			("start code only", vec![short], vec![]),
			("3-byte start code", vec![short, sps], vec![sps]),
			("4-byte start code", vec![long, sps], vec![sps]),
			("mixed", vec![long, sps, short, pps], vec![sps, pps]),
			("two of 4 bytes", vec![long, sps, long, pps], vec![sps, pps]),
			("empty NAL", vec![short, short, sps], vec![sps]),
		] {
			assert_eq!(split_annex_b(&stream.concat()).unwrap(), nals, "{case}");
		}
	}

	#[test]
	fn split_refuses_more_nals_than_the_limit() {
		let nal = [0x00, 0x00, 0x01, 0x65];
		let at_limit = nal.repeat(MAX_NALS_PER_ACCESS_UNIT);
		assert_eq!(split_annex_b(&at_limit).unwrap().len(), 1024);
		for too_many in [1025, 1026, 100_000] {
			assert_eq!(split_annex_b(&nal.repeat(too_many)), None, "{too_many}");
		}
	}

	#[test]
	fn detect_codec_table() {
		use VideoCodec::{H264, H265};
		for (case, nal, codec) in [
			("empty", &[][..], None),
			("forbidden_zero_bit", &[0x80, 0x00], None),
			("forbidden_zero_bit, 1 byte", &[0xFF], None),
			("H.264 SPS", &[0x67, 0x42, 0x00, 0x1f], Some(H264)),
			("H.264 SPS, low nal_ref_idc", &[0x07, 0x00], Some(H264)),
			("H.264 PPS, low nal_ref_idc", &[0x08, 0x00], Some(H264)),
			("H.264 IDR", &[0x65, 0x00], Some(H264)),
			// Reads as type 32 (VPS) in H.265; only the second byte tells them apart.
			("H.264 slice", &[0x41, 0x98, 0x00, 0x00], Some(H264)),
			("H.265 VPS without its second byte", &[0x40], Some(H264)),
			("ambiguous", &[0x01, 0x00], Some(H264)),
			("H.265 VPS", &[0x40, 0x01, 0x0c, 0x01], Some(H265)),
			("H.265 IDR", &[0x26, 0x01], Some(H265)),
			// An SEI in H.264.
			("H.265 AUD", &[0x46, 0x01], Some(H265)),
			("H.265 prefix SEI", &[0x4E, 0x01], Some(H265)),
		] {
			assert_eq!(detect_codec(nal), codec, "{case}");
		}
	}

	#[test]
	fn is_decodable_nal_h264_accepts_types_1_to_13() {
		for ty in 0u8..=31 {
			assert_eq!(
				is_decodable_nal(&[0x60 | ty, 0x00], VideoCodec::H264),
				(1..=13).contains(&ty),
				"type {ty}"
			);
		}
	}

	#[test]
	fn is_decodable_nal_h265_drops_reserved_and_unspecified_types() {
		// Argus cameras send their own metadata as type 62.
		for ty in 0u8..=63 {
			assert_eq!(
				is_decodable_nal(&[ty << 1, 0x01], VideoCodec::H265),
				matches!(ty, 0..=9 | 16..=21 | 32..=40),
				"type {ty}"
			);
		}
	}

	#[test]
	fn is_decodable_nal_h265_drops_multi_layer() {
		// Layer 32: the high bit of the layer is in byte 0.
		assert!(!is_decodable_nal(&[0x27, 0x01], VideoCodec::H265));
		// Layer 1.
		assert!(!is_decodable_nal(&[0x42, 0x09], VideoCodec::H265));
	}

	#[test]
	fn is_decodable_nal_drops_short_nals() {
		assert!(!is_decodable_nal(&[], VideoCodec::H264));
		assert!(!is_decodable_nal(&[], VideoCodec::H265));
		assert!(!is_decodable_nal(&[0x40], VideoCodec::H265));
	}

	use proptest::prelude::*;

	proptest! {
		#![proptest_config(ProptestConfig {
			cases: 256,
			..ProptestConfig::default()
		})]

		#[test]
		fn split_annex_b_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..1024)) {
			let _ = split_annex_b(&bytes);
		}
	}
}
