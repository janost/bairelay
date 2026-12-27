use crate::rtp::{RtpCounters, build_packet};

pub mod aac;
pub mod g711;
pub mod nal;

/// Largest RTP packet, header included.
pub const DEFAULT_MTU: usize = 1400;

const RTP_HEADER_LEN: usize = 12;

pub const VIDEO_PAYLOAD_TYPE: u8 = 96;

const FU_A_TYPE: u8 = 28;
const FU_TYPE: u8 = 49;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoCodec {
	H264,
	H265,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioCodec {
	Aac,
	G711Ulaw,
}

/// One packet, or fragments for a NAL that is too large (H.264: RFC 6184 §5.8, H.265: RFC 7798
/// §4.4.3). The `marker` goes on the last one. Never aggregates: go2rtc cannot split an HEVC AP.
pub fn packetize_nal(
	codec: VideoCodec,
	nal: &[u8],
	counters: &mut RtpCounters,
	pts_90khz: u32,
	marker: bool,
) -> Vec<Vec<u8>> {
	let mut packet = |payload: &[&[u8]], marker| {
		let seq = counters.next_seq();
		build_packet(
			VIDEO_PAYLOAD_TYPE,
			seq,
			pts_90khz,
			counters.ssrc,
			marker,
			payload,
		)
	};
	if RTP_HEADER_LEN + nal.len() <= DEFAULT_MTU {
		return vec![packet(&[nal], marker)];
	}

	// Only the type changes in the NAL header. The FU header behind it holds the real one.
	let (header, nal_type, body): (&[u8], u8, &[u8]) = match codec {
		VideoCodec::H264 => (&[(nal[0] & 0xE0) | FU_A_TYPE], nal[0] & 0x1F, &nal[1..]),
		VideoCodec::H265 => (
			&[(nal[0] & 0x81) | (FU_TYPE << 1), nal[1]],
			(nal[0] >> 1) & 0x3F,
			&nal[2..],
		),
	};
	let fragments = body.chunks(DEFAULT_MTU - RTP_HEADER_LEN - header.len() - 1);
	let last = fragments.len() - 1;
	fragments
		.enumerate()
		.map(|(i, fragment)| {
			let start_end = u8::from(i == 0) << 7 | u8::from(i == last) << 6;
			packet(
				&[header, &[start_end | nal_type], fragment],
				marker && i == last,
			)
		})
		.collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_nal_is_one_packet_up_to_the_mtu_and_fragments_above() {
		// F=1 (a NAL that a middlebox flagged as damaged), NRI=3, type 5.
		let h264 = (VideoCodec::H264, &[0xE5][..], &[0xE0 | FU_A_TYPE][..], 5);
		// F=1, IDR_W_RADL, layer 33, temporal id 1.
		let h265 = (
			VideoCodec::H265,
			&[0xA7, 0x0A][..],
			&[0x81 | FU_TYPE << 1, 0x0A][..],
			19,
		);
		for (codec, nal_header, fu_header, nal_type) in [h264, h265] {
			let fragment = DEFAULT_MTU - 13 - nal_header.len();
			let whole = DEFAULT_MTU - 12 - nal_header.len();
			for (body_len, count) in [
				(1, 1),
				(whole, 1),
				(whole + 1, 2),
				(2 * fragment, 2),
				(2 * fragment + 1, 3),
			] {
				for marker in [true, false] {
					let case = format!("{codec:?}, {body_len} bytes, marker {marker}");
					let body = (0..=250).cycle().take(body_len);
					let nal: Vec<u8> = nal_header.iter().copied().chain(body).collect();
					let mut counters = RtpCounters::new(1, 65_535);
					let packets = packetize_nal(codec, &nal, &mut counters, 9000, marker);
					assert_eq!(packets.len(), count, "{case}");
					let mut joined = Vec::new();
					for (i, p) in packets.iter().enumerate() {
						let (first, last) = (i == 0, i + 1 == count);
						assert!(p.len() <= DEFAULT_MTU, "{case}, {i}");
						let marker_bit = u8::from(marker && last) << 7;
						assert_eq!(p[1], marker_bit | VIDEO_PAYLOAD_TYPE, "{case}, {i}");
						let seq = 65_535u16.wrapping_add(i as u16);
						assert_eq!(p[2..4], seq.to_be_bytes(), "{case}, {i}");
						assert_eq!(p[4..8], 9000u32.to_be_bytes(), "{case}, {i}");
						if count == 1 {
							joined.extend_from_slice(&p[12..]);
							continue;
						}
						let (header, rest) = p[12..].split_at(fu_header.len());
						assert_eq!(header, fu_header, "{case}, {i}");
						let start_end = u8::from(first) << 7 | u8::from(last) << 6;
						assert_eq!(rest[0], start_end | nal_type, "{case}, {i}");
						if first {
							joined.extend_from_slice(nal_header);
						}
						joined.extend_from_slice(&rest[1..]);
					}
					assert_eq!(joined, nal, "{case}");
				}
			}
		}
	}
}
