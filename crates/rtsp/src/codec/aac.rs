pub fn sample_rate_index(hz: u32) -> Option<u8> {
	match hz {
		96000 => Some(0),
		88200 => Some(1),
		64000 => Some(2),
		48000 => Some(3),
		44100 => Some(4),
		32000 => Some(5),
		24000 => Some(6),
		22050 => Some(7),
		16000 => Some(8),
		12000 => Some(9),
		11025 => Some(10),
		8000 => Some(11),
		7350 => Some(12),
		_ => None,
	}
}

/// The `config=` value for the SDP. `None` for what its 16 bits cannot express: object type 31 (an
/// escape code) and channel configuration 0 (the layout is in the stream).
pub fn build_audio_specific_config_hex(aot: u8, sample_rate: u32, channels: u8) -> Option<String> {
	if !(1..=29).contains(&aot) {
		return None;
	}
	let sr_idx = sample_rate_index(sample_rate)?;
	if channels == 0 || channels > 7 {
		return None;
	}
	let bits = ((aot as u32 & 0x1F) << 11)
		| ((sr_idx as u32 & 0x0F) << 7)
		| ((channels as u32 & 0x0F) << 3);
	let byte0 = (bits >> 8) as u8;
	let byte1 = bits as u8;
	Some(format!("{:02X}{:02X}", byte0, byte1))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdtsHeader {
	/// 7, or 9 when a CRC follows.
	pub header_len: usize,
	/// Audio Object Type (e.g. 2 for AAC-LC).
	pub aot: u8,
	pub sample_rate: u32,
	pub channels: u8,
	/// Includes the ADTS header.
	pub frame_length: usize,
	/// Number of raw AAC frames carried in this ADTS packet (1..=4).
	/// ADTS encodes `n - 1` in the low 2 bits of byte 6. Each AAC frame
	/// is exactly the codec's per-AU sample count (1024 for AAC-LC at
	/// 16 kHz; 2048 for HE-AAC). When the camera packs multiple frames
	/// in one ADTS packet, the RTP timestamp must advance by
	/// `aac_frames * samples_per_au` per packet, not by a single AU.
	///
	/// RFC 3640 carries one raw_data_block per AU, and splitting a
	/// multi-block frame needs `raw_data_block_position` (CRC-protected
	/// frames) or a bitstream parse (unprotected ones). Callers that
	/// forward `[header_len..frame_length]` as one AU must drop frames
	/// with `aac_frames > 1` instead.
	pub aac_frames: u8,
}

/// Does not check that `buf` holds the whole `frame_length`.
pub fn parse_adts(buf: &[u8]) -> Option<AdtsHeader> {
	if buf.len() < ADTS_HEADER_LEN {
		return None;
	}
	if buf[0] != 0xFF || (buf[1] & 0xF0) != 0xF0 {
		return None;
	}
	// protection_absent == 0: a 16-bit CRC follows the 7-byte header.
	let header_len = if buf[1] & 0x01 == 0 {
		ADTS_HEADER_LEN + 2
	} else {
		ADTS_HEADER_LEN
	};
	if buf.len() < header_len {
		return None;
	}
	let profile = (buf[2] >> 6) & 0x03;
	let aot = profile + 1; // ADTS profile = AOT - 1
	let sr_idx = (buf[2] >> 2) & 0x0F;
	let channels_high = (buf[2] & 0x01) << 2;
	let channels_low = (buf[3] >> 6) & 0x03;
	let channels = channels_high | channels_low;
	let frame_length = (((buf[3] as usize) & 0x03) << 11)
		| ((buf[4] as usize) << 3)
		| (((buf[5] as usize) >> 5) & 0x07);
	if frame_length < header_len {
		return None;
	}
	let sample_rates = [
		96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350,
	];
	let sample_rate = *sample_rates.get(sr_idx as usize)?;
	// The header stores the count minus one.
	let aac_frames = (buf[6] & 0x03) + 1;
	Some(AdtsHeader {
		header_len,
		aot,
		sample_rate,
		channels,
		frame_length,
		aac_frames,
	})
}

/// Without a CRC; see [`AdtsHeader::header_len`].
pub const ADTS_HEADER_LEN: usize = 7;

/// RFC 3640 AAC-hbr: header length in bits (16), a 16-bit AU header with the size, then the data.
pub fn build_au_hbr_payload(au: &[u8]) -> Vec<u8> {
	let au_header = ((au.len() as u16) << 3).to_be_bytes();
	let mut out = Vec::with_capacity(4 + au.len());
	out.extend_from_slice(&[0x00, 0x10]);
	out.extend_from_slice(&au_header);
	out.extend_from_slice(au);
	out
}

pub const AAC_PAYLOAD_TYPE: u8 = 97;

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn config_hex_aac_lc_48k_stereo() {
		assert_eq!(
			build_audio_specific_config_hex(2, 48000, 2),
			Some("1190".to_string())
		);
	}

	#[test]
	fn config_hex_aac_lc_16k_mono() {
		assert_eq!(
			build_audio_specific_config_hex(2, 16000, 1),
			Some("1408".to_string())
		);
	}

	#[test]
	fn config_hex_invalid_sample_rate() {
		assert_eq!(build_audio_specific_config_hex(2, 9000, 2), None);
	}

	#[test]
	fn parses_known_adts_header() {
		// MPEG-4, no CRC, AAC-LC, 44.1 kHz, stereo, frame length 100.
		let buf = &[0xFF, 0xF1, 0x50, 0x80, 0x0C, 0x80, 0x00];
		let h = parse_adts(buf).unwrap();
		assert_eq!(h.aot, 2);
		assert_eq!(h.sample_rate, 44100);
		assert_eq!(h.channels, 2);
		assert_eq!(h.frame_length, 100);
		assert_eq!(h.header_len, 7);
		assert_eq!(h.aac_frames, 1);
	}

	#[test]
	fn crc_protected_header_is_nine_bytes() {
		// With a CRC and two raw data blocks.
		let buf = &[0xFF, 0xF0, 0x50, 0x80, 0x0C, 0x80, 0x01, 0xAB, 0xCD];
		let h = parse_adts(buf).unwrap();
		assert_eq!(h.header_len, 9);
		assert_eq!(h.aac_frames, 2);
		// Truncated before the CRC: not a whole header.
		assert_eq!(parse_adts(&buf[..8]), None);
		// frame_length 8 can't hold a 9-byte header.
		let short = &[0xFF, 0xF0, 0x50, 0x80, 0x01, 0x00, 0x00, 0xAB, 0xCD];
		assert_eq!(parse_adts(short), None);
	}

	#[test]
	fn parse_adts_rejects_bad_sync() {
		assert_eq!(parse_adts(&[0xFE, 0xF1, 0, 0, 0, 0, 0]), None);
	}

	#[test]
	fn build_au_hbr_payload_correct_shape() {
		let au = &[0xAA; 100];
		let payload = build_au_hbr_payload(au);
		assert_eq!(payload.len(), 4 + 100);
		assert_eq!(u16::from_be_bytes([payload[0], payload[1]]), 16);
		// AU-size = 100 in top 13 bits
		let au_header = u16::from_be_bytes([payload[2], payload[3]]);
		assert_eq!(au_header >> 3, 100);
	}

	#[test]
	fn sample_rate_index_covers_all_known_rates() {
		let table: &[(u32, u8)] = &[
			(96000, 0),
			(88200, 1),
			(64000, 2),
			(48000, 3),
			(44100, 4),
			(32000, 5),
			(24000, 6),
			(22050, 7),
			(16000, 8),
			(12000, 9),
			(11025, 10),
			(8000, 11),
			(7350, 12),
		];
		for (hz, idx) in table {
			assert_eq!(sample_rate_index(*hz), Some(*idx), "rate {hz}");
		}
	}

	#[test]
	fn sample_rate_index_rejects_unknown_rate() {
		assert_eq!(sample_rate_index(1234), None);
	}

	#[test]
	fn config_hex_rejects_too_many_channels() {
		assert_eq!(build_audio_specific_config_hex(2, 48000, 8), None);
	}

	#[test]
	fn config_hex_rejects_zero_channels_pce_specified() {
		assert_eq!(build_audio_specific_config_hex(2, 48000, 0), None);
	}

	#[test]
	fn config_hex_rejects_aot_zero_and_above_29() {
		assert_eq!(build_audio_specific_config_hex(0, 48000, 2), None);
		assert_eq!(build_audio_specific_config_hex(30, 48000, 2), None);
		assert_eq!(build_audio_specific_config_hex(31, 48000, 2), None);
		for aot in 1u8..=29 {
			assert!(build_audio_specific_config_hex(aot, 48000, 2).is_some());
		}
	}

	#[test]
	fn parse_adts_rejects_frame_length_below_header() {
		// frame_length 5, spread over bytes 3 to 5.
		let buf = &[0xFF, 0xF1, 0x50, 0x80, 0x00, 0xA0, 0x00];
		assert_eq!(parse_adts(buf), None);
	}

	#[test]
	fn parse_adts_rejects_short_buffer() {
		assert_eq!(parse_adts(&[0xFF, 0xF1, 0x50]), None);
	}

	#[test]
	fn build_au_hbr_payload_handles_empty_au() {
		let payload = build_au_hbr_payload(&[]);
		assert_eq!(payload.len(), 4);
		assert_eq!(u16::from_be_bytes([payload[0], payload[1]]), 16);
		assert_eq!(u16::from_be_bytes([payload[2], payload[3]]), 0);
	}

	use proptest::prelude::*;

	proptest! {
		#![proptest_config(ProptestConfig {
			cases: 256,
			..ProptestConfig::default()
		})]

		#[test]
		fn parse_adts_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..128)) {
			let _ = parse_adts(&bytes);
		}

		#[test]
		fn parse_adts_with_valid_sync_never_panics(
			bits in proptest::collection::vec(any::<u8>(), 6..32),
		) {
			// A valid sync word gets the input past the first check.
			let mut buf = vec![0xFFu8, 0xF0u8 | (bits[0] & 0x0F)];
			buf.extend_from_slice(&bits[1..]);
			let _ = parse_adts(&buf);
		}

		#[test]
		fn build_au_hbr_payload_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..2048)) {
			let _ = build_au_hbr_payload(&bytes);
		}
	}
}
