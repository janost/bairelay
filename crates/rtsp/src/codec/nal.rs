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
	fn split_single_nal_three_byte_start() {
		let stream = &[0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1f];
		let nals = split_annex_b(stream).unwrap();
		assert_eq!(nals.len(), 1);
		assert_eq!(nals[0], &[0x67, 0x42, 0x00, 0x1f]);
	}

	#[test]
	fn split_single_nal_four_byte_start() {
		let stream = &[0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1f];
		let nals = split_annex_b(stream).unwrap();
		assert_eq!(nals.len(), 1);
		assert_eq!(nals[0], &[0x67, 0x42, 0x00, 0x1f]);
	}

	#[test]
	fn split_two_nals_mixed_start_codes() {
		let stream = &[
			0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1f, 0x00, 0x00, 0x01, 0x68, 0xce, 0x38,
			0x80,
		];
		let nals = split_annex_b(stream).unwrap();
		assert_eq!(nals.len(), 2);
		assert_eq!(nals[0], &[0x67, 0x42, 0x00, 0x1f]);
		assert_eq!(nals[1], &[0x68, 0xce, 0x38, 0x80]);
	}

	#[test]
	fn split_empty() {
		assert!(split_annex_b(&[]).unwrap().is_empty());
	}

	#[test]
	fn h264_nal_type_extraction() {
		assert_eq!(H264NalType::from_header_byte(0x67), 7);
		assert_eq!(H264NalType::from_header_byte(0x68), 8);
		assert_eq!(H264NalType::from_header_byte(0x65), 5);
		assert_eq!(H264NalType::from_header_byte(0x41), 1);
	}

	#[test]
	fn h265_nal_type_extraction() {
		assert_eq!(H265NalType::from_header_byte(0x40), 32);
		assert_eq!(H265NalType::from_header_byte(0x42), 33);
		assert_eq!(H265NalType::from_header_byte(0x44), 34);
		assert_eq!(H265NalType::from_header_byte(0x26), 19);
	}

	#[test]
	fn detect_h264_from_sps() {
		assert_eq!(
			detect_codec(&[0x67, 0x42, 0x00, 0x1f]),
			Some(VideoCodec::H264)
		);
	}

	#[test]
	fn detect_h265_from_vps() {
		assert_eq!(
			detect_codec(&[0x40, 0x01, 0x0c, 0x01]),
			Some(VideoCodec::H265)
		);
	}

	#[test]
	fn detect_h265_from_idr_with_layer_byte() {
		assert_eq!(detect_codec(&[0x26, 0x01]), Some(VideoCodec::H265));
	}

	#[test]
	fn detect_rejects_forbidden_zero_bit() {
		assert_eq!(detect_codec(&[0x80]), None);
	}

	#[test]
	fn split_skips_empty_nal_for_back_to_back_start_codes() {
		let stream = &[0x00, 0x00, 0x01, 0x00, 0x00, 0x01, 0x67, 0x42];
		let nals = split_annex_b(stream).unwrap();
		assert_eq!(nals.len(), 1);
		assert_eq!(nals[0], &[0x67, 0x42]);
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
	fn split_no_start_code_returns_empty() {
		let stream = &[0xAA, 0xBB, 0xCC];
		assert!(split_annex_b(stream).unwrap().is_empty());
	}

	#[test]
	fn split_tail_only_start_code_returns_empty() {
		let stream = &[0x00, 0x00, 0x01];
		assert!(split_annex_b(stream).unwrap().is_empty());
	}

	#[test]
	fn detect_does_not_misclassify_h264_slice_as_h265() {
		// 0x41 reads as type 32 (VPS) in H.265; only the second byte tells them apart.
		assert_eq!(
			detect_codec(&[0x41, 0x98, 0x00, 0x00]),
			Some(VideoCodec::H264)
		);
	}

	#[test]
	fn detect_h264_nal_type_constants_match_raw_values() {
		assert_eq!(H264NalType::NON_IDR_SLICE, 1);
		assert_eq!(H264NalType::IDR_SLICE, 5);
		assert_eq!(H264NalType::SEI, 6);
		assert_eq!(H264NalType::SPS, 7);
		assert_eq!(H264NalType::PPS, 8);
		assert_eq!(H264NalType::AUD, 9);
	}

	#[test]
	fn detect_codec_rejects_empty_slice() {
		assert_eq!(detect_codec(&[]), None);
	}

	#[test]
	fn detect_codec_rejects_forbidden_zero_bit() {
		assert_eq!(detect_codec(&[0x80, 0x00]), None);
		assert_eq!(detect_codec(&[0xFF]), None);
	}

	#[test]
	fn detect_codec_h264_idr_slice() {
		assert_eq!(detect_codec(&[0x65, 0x00]), Some(VideoCodec::H264));
	}

	#[test]
	fn detect_codec_h265_idr_slice_with_valid_second_byte() {
		assert_eq!(detect_codec(&[0x26, 0x01]), Some(VideoCodec::H265));
	}

	#[test]
	fn detect_codec_falls_through_to_h264_on_ambiguous() {
		assert_eq!(detect_codec(&[0x01, 0x00]), Some(VideoCodec::H264));
	}

	#[test]
	fn detect_codec_h264_sps_with_low_nal_ref_idc() {
		assert_eq!(detect_codec(&[0x07, 0x00]), Some(VideoCodec::H264));
	}

	#[test]
	fn detect_codec_h265_aud_led_access_unit() {
		// 0x46 is an AUD in H.265 and an SEI in H.264.
		assert_eq!(detect_codec(&[0x46, 0x01]), Some(VideoCodec::H265));
	}

	#[test]
	fn detect_codec_h265_sei_prefix_led_access_unit() {
		assert_eq!(detect_codec(&[0x4E, 0x01]), Some(VideoCodec::H265));
	}

	#[test]
	fn detect_codec_h264_pps_with_low_nal_ref_idc() {
		assert_eq!(detect_codec(&[0x08, 0x00]), Some(VideoCodec::H264));
	}

	#[test]
	fn is_decodable_nal_drops_empty() {
		assert!(!is_decodable_nal(&[], VideoCodec::H264));
		assert!(!is_decodable_nal(&[], VideoCodec::H265));
	}

	#[test]
	fn is_decodable_nal_h264_accepts_standard_types() {
		// Non-IDR slice (1), IDR slice (5), SEI (6), SPS (7), PPS (8), AUD (9).
		assert!(is_decodable_nal(&[0x41, 0x00], VideoCodec::H264));
		assert!(is_decodable_nal(&[0x65, 0x00], VideoCodec::H264));
		assert!(is_decodable_nal(&[0x06, 0x00], VideoCodec::H264));
		assert!(is_decodable_nal(&[0x67, 0x00], VideoCodec::H264));
		assert!(is_decodable_nal(&[0x68, 0x00], VideoCodec::H264));
		assert!(is_decodable_nal(&[0x09, 0x00], VideoCodec::H264));
	}

	#[test]
	fn is_decodable_nal_h264_drops_undefined_and_extension_types() {
		// Type 0 (undefined).
		assert!(!is_decodable_nal(&[0x00, 0x00], VideoCodec::H264));
		// Type 14 (prefix NAL, MVC/SVC extension) — drop.
		assert!(!is_decodable_nal(&[0x0E, 0x00], VideoCodec::H264));
		// Type 24 (STAP-A — RTP packetization, never in Annex-B) — drop.
		assert!(!is_decodable_nal(&[0x18, 0x00], VideoCodec::H264));
		// Type 31 — drop.
		assert!(!is_decodable_nal(&[0x1F, 0x00], VideoCodec::H264));
	}

	#[test]
	fn is_decodable_nal_h265_accepts_vcl_irap_and_non_vcl() {
		// TRAIL_N (0), TRAIL_R (1), all standard VCL up to 9 (RASL_R).
		assert!(is_decodable_nal(&[0x00, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x02, 0x01], VideoCodec::H265));
		// IDR_W_RADL (19), IDR_N_LP (20), CRA (21), BLA_W_LP (16).
		assert!(is_decodable_nal(&[0x26, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x28, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x2A, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x20, 0x01], VideoCodec::H265));
		// VPS (32), SPS (33), PPS (34), AUD (35), SEI prefix (39),
		// SEI suffix (40).
		assert!(is_decodable_nal(&[0x40, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x42, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x44, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x46, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x4E, 0x01], VideoCodec::H265));
		assert!(is_decodable_nal(&[0x50, 0x01], VideoCodec::H265));
	}

	#[test]
	fn is_decodable_nal_h265_drops_unspec62_argus_payload() {
		// Type 62, the proprietary metadata of Argus cameras.
		assert!(!is_decodable_nal(&[0x7C, 0x01], VideoCodec::H265));
		// Same type with layer_id_msb=1 (byte0 = 0x7D) — also dropped.
		assert!(!is_decodable_nal(&[0x7D, 0x09], VideoCodec::H265));
	}

	#[test]
	fn is_decodable_nal_h265_drops_reserved_ranges() {
		assert!(!is_decodable_nal(&[0x14, 0x01], VideoCodec::H265)); // type 10
		assert!(!is_decodable_nal(&[0x1E, 0x01], VideoCodec::H265)); // type 15
		assert!(!is_decodable_nal(&[0x2C, 0x01], VideoCodec::H265)); // type 22
		assert!(!is_decodable_nal(&[0x3E, 0x01], VideoCodec::H265)); // type 31
		assert!(!is_decodable_nal(&[0x52, 0x01], VideoCodec::H265)); // type 41
		assert!(!is_decodable_nal(&[0x5E, 0x01], VideoCodec::H265)); // type 47
		// Unspecified 48..=63 (48=AP, 49=FU in RTP, but in Annex-B
		// they're proprietary application data — drop them all).
		assert!(!is_decodable_nal(&[0x60, 0x01], VideoCodec::H265)); // type 48
		assert!(!is_decodable_nal(&[0x7E, 0x01], VideoCodec::H265)); // type 63
	}

	#[test]
	fn is_decodable_nal_h265_drops_every_unspec_type_48_through_63() {
		for ty in 48u8..=63 {
			let byte0 = ty << 1; // forbidden_zero=0, layer_msb=0
			let byte1 = 0x01; // layer_lsb=0, tid+1=1
			assert!(
				!is_decodable_nal(&[byte0, byte1], VideoCodec::H265),
				"H.265 UNSPEC type {ty} must be rejected"
			);
		}
	}

	#[test]
	fn is_decodable_nal_h265_drops_every_reserved_vcl_22_through_31() {
		for ty in 22u8..=31 {
			let byte0 = ty << 1;
			let byte1 = 0x01;
			assert!(
				!is_decodable_nal(&[byte0, byte1], VideoCodec::H265),
				"H.265 reserved VCL type {ty} must be rejected"
			);
		}
	}

	#[test]
	fn is_decodable_nal_h265_drops_every_reserved_non_vcl_41_through_47() {
		for ty in 41u8..=47 {
			let byte0 = ty << 1;
			let byte1 = 0x01;
			assert!(
				!is_decodable_nal(&[byte0, byte1], VideoCodec::H265),
				"H.265 reserved non-VCL type {ty} must be rejected"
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
	fn is_decodable_nal_h265_requires_two_byte_header() {
		assert!(!is_decodable_nal(&[0x40], VideoCodec::H265));
	}

	#[test]
	fn split_two_nals_with_four_byte_start_codes() {
		let stream = &[
			0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x00, 0x00, 0x01, 0x68, 0xce,
		];
		let nals = split_annex_b(stream).unwrap();
		assert_eq!(nals.len(), 2);
		assert_eq!(nals[0], &[0x67, 0x42]);
		assert_eq!(nals[1], &[0x68, 0xce]);
	}

	use proptest::prelude::*;

	proptest! {
		#![proptest_config(ProptestConfig {
			cases: 256,
			..ProptestConfig::default()
		})]

		#[test]
		fn detect_codec_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
			let _ = detect_codec(&bytes);
		}

		#[test]
		fn is_decodable_nal_never_panics_h264(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
			let _ = is_decodable_nal(&bytes, VideoCodec::H264);
		}

		#[test]
		fn is_decodable_nal_never_panics_h265(bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
			let _ = is_decodable_nal(&bytes, VideoCodec::H265);
		}

		#[test]
		fn split_annex_b_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..1024)) {
			let _ = split_annex_b(&bytes);
		}
	}
}
