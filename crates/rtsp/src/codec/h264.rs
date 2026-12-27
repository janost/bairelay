//! No STAP-A: SPS and PPS are stripped from the stream and travel in the SDP.

use crate::rtp::{RtpCounters, build_packet};

pub const H264_PAYLOAD_TYPE: u8 = 96;

pub const H264_CLOCK_HZ: u32 = 90_000;

/// `nal` must fit in the MTU.
pub fn packetize_single(
	nal: &[u8],
	counters: &mut RtpCounters,
	timestamp_90khz: u32,
	marker: bool,
) -> Vec<u8> {
	let seq = counters.next_seq();
	build_packet(
		H264_PAYLOAD_TYPE,
		seq,
		timestamp_90khz,
		counters.ssrc,
		marker,
		nal,
	)
}

const FU_A_TYPE: u8 = 28;

/// RFC 6184 §5.8. `marker_on_last` says that this NAL ends the access unit.
pub fn packetize_fu_a(
	nal: &[u8],
	counters: &mut RtpCounters,
	timestamp_90khz: u32,
	marker_on_last: bool,
	mtu: usize,
) -> Vec<Vec<u8>> {
	assert!(nal.len() >= 2, "H.264 NAL must have header + ≥1 body byte");
	if mtu <= 14 {
		tracing::error!(
			"packetize_fu_a: mtu={mtu} too small for RTP+FU headers (need >14); emitting nothing"
		);
		return Vec::new();
	}

	let nal_header = nal[0];
	// FU indicator keeps the original F and NRI bits (RFC 6184 §5.8).
	let f_nri = nal_header & 0xE0;
	let nal_type = nal_header & 0x1F;
	let body = &nal[1..];

	let max_fragment_payload = mtu - 12 /* RTP */ - 2 /* FU indicator + header */;
	let mut packets = Vec::new();
	let mut offset = 0;
	let total = body.len();

	while offset < total {
		let end = (offset + max_fragment_payload).min(total);
		let is_first = offset == 0;
		let is_last = end == total;

		let fu_indicator = f_nri | FU_A_TYPE;
		let mut fu_header = nal_type;
		if is_first {
			fu_header |= 0x80;
		}
		if is_last {
			fu_header |= 0x40;
		}

		let mut payload = Vec::with_capacity(2 + (end - offset));
		payload.push(fu_indicator);
		payload.push(fu_header);
		payload.extend_from_slice(&body[offset..end]);

		let seq = counters.next_seq();
		let marker = is_last && marker_on_last;
		packets.push(build_packet(
			H264_PAYLOAD_TYPE,
			seq,
			timestamp_90khz,
			counters.ssrc,
			marker,
			&payload,
		));
		offset = end;
	}
	packets
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn fu_a_fragments_join_to_the_nal() {
		const MTU: usize = 64;
		const FRAGMENT: usize = MTU - 14;
		for (body_len, count) in [(FRAGMENT + 1, 2), (2 * FRAGMENT, 2), (2 * FRAGMENT + 1, 3)] {
			// F=1 (a NAL a middlebox flagged as damaged), NRI=3, type 5.
			let nal: Vec<u8> = std::iter::once(0xE5)
				.chain((0..=255).cycle().take(body_len))
				.collect();
			let mut c = RtpCounters {
				ssrc: 1,
				seq: 65_535,
			};
			let pkts = packetize_fu_a(&nal, &mut c, 9000, true, MTU);
			assert_eq!(pkts.len(), count, "{body_len}");
			let mut joined = vec![(pkts[0][12] & 0xE0) | (pkts[0][13] & 0x1F)];
			for (i, p) in pkts.iter().enumerate() {
				let (first, last) = (i == 0, i + 1 == count);
				assert!(p.len() <= MTU, "{body_len}, {i}");
				assert_eq!(p[1] & 0x80 != 0, last, "marker: {body_len}, {i}");
				let seq = 65_535u16.wrapping_add(i as u16);
				assert_eq!(p[2..4], seq.to_be_bytes(), "{body_len}, {i}");
				assert_eq!(p[12], 0xE0 | FU_A_TYPE, "{body_len}, {i}");
				let start_end = u8::from(first) << 7 | u8::from(last) << 6;
				assert_eq!(p[13], start_end | 5, "{body_len}, {i}");
				joined.extend_from_slice(&p[14..]);
			}
			assert_eq!(joined, nal, "{body_len}");
		}
	}

	#[test]
	fn single_nal_produces_one_packet() {
		let nal = &[0x41, 0xaa, 0xbb];
		for (marker, byte1) in [(true, 0x80 | H264_PAYLOAD_TYPE), (false, H264_PAYLOAD_TYPE)] {
			let mut c = RtpCounters {
				ssrc: 0x1234,
				seq: 100,
			};
			let pkt = packetize_single(nal, &mut c, 9000, marker);
			assert_eq!(pkt[1], byte1, "marker: {marker}");
			assert_eq!(&pkt[12..], nal, "marker: {marker}");
			assert_eq!(c.seq, 101, "marker: {marker}");
		}
	}
}
