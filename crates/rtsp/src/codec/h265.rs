//! No aggregation packets (AP, type 48): parameter sets travel in the SDP, and an AP made go2rtc's
//! frame.jpeg transcoder exit with status 183.

use crate::rtp::{RtpCounters, build_packet};

pub const H265_PAYLOAD_TYPE: u8 = 96;
pub const H265_CLOCK_HZ: u32 = 90_000;

const FU_TYPE: u8 = 49;

pub fn packetize_single(
	nal: &[u8],
	counters: &mut RtpCounters,
	timestamp_90khz: u32,
	marker: bool,
) -> Vec<u8> {
	let seq = counters.next_seq();
	build_packet(
		H265_PAYLOAD_TYPE,
		seq,
		timestamp_90khz,
		counters.ssrc,
		marker,
		nal,
	)
}

/// RFC 7798 §4.4.3. `marker_on_last` says that this NAL ends the access unit.
pub fn packetize_fu(
	nal: &[u8],
	counters: &mut RtpCounters,
	timestamp_90khz: u32,
	marker_on_last: bool,
	mtu: usize,
) -> Vec<Vec<u8>> {
	assert!(nal.len() >= 2, "H.265 NAL must have 2-byte header");
	if mtu <= 15 {
		tracing::error!(
			"packetize_fu: mtu={mtu} too small for RTP+NAL+FU headers (need >15); emitting nothing"
		);
		return Vec::new();
	}

	let orig_type = (nal[0] >> 1) & 0x3F;
	// Only the type changes: F, layer and temporal id stay.
	let fu_payload_header_byte0 = (nal[0] & 0x81) | (FU_TYPE << 1);
	let fu_payload_header_byte1 = nal[1];

	let body = &nal[2..];
	let max_fragment_payload = mtu - 12 /* RTP */ - 2 /* NAL header */ - 1 /* FU header */;
	let mut packets = Vec::new();
	let mut offset = 0;
	let total = body.len();

	while offset < total {
		let end = (offset + max_fragment_payload).min(total);
		let is_first = offset == 0;
		let is_last = end == total;

		let mut fu_header = orig_type;
		if is_first {
			fu_header |= 0x80;
		}
		if is_last {
			fu_header |= 0x40;
		}

		let mut payload = Vec::with_capacity(3 + (end - offset));
		payload.push(fu_payload_header_byte0);
		payload.push(fu_payload_header_byte1);
		payload.push(fu_header);
		payload.extend_from_slice(&body[offset..end]);

		let seq = counters.next_seq();
		let marker = is_last && marker_on_last;
		packets.push(build_packet(
			H265_PAYLOAD_TYPE,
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
	fn fu_fragments_join_to_the_nal() {
		const MTU: usize = 64;
		const FRAGMENT: usize = MTU - 15;
		for (body_len, count) in [(FRAGMENT + 1, 2), (2 * FRAGMENT, 2), (2 * FRAGMENT + 1, 3)] {
			// F=1, IDR_W_RADL, layer 33, temporal id 1.
			let nal: Vec<u8> = [0xA7, 0x0A]
				.into_iter()
				.chain((0..=255).cycle().take(body_len))
				.collect();
			let mut c = RtpCounters {
				ssrc: 1,
				seq: 65_535,
			};
			let pkts = packetize_fu(&nal, &mut c, 9000, true, MTU);
			assert_eq!(pkts.len(), count, "{body_len}");
			let mut joined = vec![
				(pkts[0][12] & 0x81) | (pkts[0][14] & 0x3F) << 1,
				pkts[0][13],
			];
			for (i, p) in pkts.iter().enumerate() {
				let (first, last) = (i == 0, i + 1 == count);
				assert!(p.len() <= MTU, "{body_len}, {i}");
				assert_eq!(p[1] & 0x80 != 0, last, "marker: {body_len}, {i}");
				let seq = 65_535u16.wrapping_add(i as u16);
				assert_eq!(p[2..4], seq.to_be_bytes(), "{body_len}, {i}");
				assert_eq!(p[12..14], [0x81 | FU_TYPE << 1, 0x0A], "{body_len}, {i}");
				let start_end = u8::from(first) << 7 | u8::from(last) << 6;
				assert_eq!(p[14], start_end | 19, "{body_len}, {i}");
				joined.extend_from_slice(&p[15..]);
			}
			assert_eq!(joined, nal, "{body_len}");
		}
	}

	#[test]
	fn single_nal_packet() {
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let nal = &[0x26, 0x01, 0xaa, 0xbb]; // IDR
		let pkt = packetize_single(nal, &mut c, 0, true);
		assert_eq!(pkt[1], 0x80 | H265_PAYLOAD_TYPE);
		assert_eq!(&pkt[12..], nal);
	}
}
