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
	fn packetize_fu_emits_exact_count_at_mtu_boundary() {
		// 12 bytes of RTP header, 2 of NAL header and 1 of FU header.
		let mtu = 64usize;
		let max_payload = mtu - 15;
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let mut nal = vec![0x26u8, 0x01]; // 2-byte H.265 header
		nal.extend(vec![0xCC; max_payload * 3]);
		let pkts = packetize_fu(&nal, &mut c, 0, true, mtu);
		assert_eq!(pkts.len(), 3, "exactly three fragments at the boundary");
	}

	#[test]
	fn packetize_fu_sequence_numbers_are_monotonic() {
		let mut c = RtpCounters {
			ssrc: 1,
			seq: 50_000,
		};
		let mut nal = vec![0x26u8, 0x01];
		nal.extend(vec![0xCC; 5000]);
		let pkts = packetize_fu(&nal, &mut c, 0, true, 1400);
		assert!(pkts.len() >= 4);
		let seqs: Vec<u16> = pkts
			.iter()
			.map(|p| u16::from_be_bytes([p[2], p[3]]))
			.collect();
		for window in seqs.windows(2) {
			assert_eq!(window[1].wrapping_sub(window[0]), 1);
		}
	}

	#[test]
	fn packetize_fu_zero_body_emits_no_packets() {
		let mut c = RtpCounters { ssrc: 1, seq: 999 };
		let nal = &[0x26u8, 0x01]; // header only
		let pkts = packetize_fu(nal, &mut c, 0, true, 1400);
		assert!(pkts.is_empty());
		assert_eq!(c.seq, 999);
	}

	#[test]
	fn packetize_fu_with_too_small_mtu_emits_nothing() {
		let mut c = RtpCounters { ssrc: 1, seq: 50 };
		let nal = &[0x26, 0x01, 0xaa, 0xbb];
		let pkts = packetize_fu(nal, &mut c, 0, true, 15);
		assert!(pkts.is_empty());
		assert_eq!(c.seq, 50);
	}

	#[test]
	fn single_nal_packet() {
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let nal = &[0x26, 0x01, 0xaa, 0xbb]; // IDR
		let pkt = packetize_single(nal, &mut c, 0, true);
		assert_eq!(pkt[1], 0x80 | H265_PAYLOAD_TYPE);
		assert_eq!(&pkt[12..], nal);
	}

	#[test]
	fn fu_fragments_large_idr() {
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let mut nal = vec![0x26, 0x01]; // IDR_W_RADL, layer=0, tid=0, plus1=1
		nal.extend(vec![0xcc; 5000]);
		let pkts = packetize_fu(&nal, &mut c, 0, true, 1400);
		assert!(pkts.len() >= 4);
		// FU type in payload byte 0 (bits 1-6) is 49
		assert_eq!((pkts[0][12] >> 1) & 0x3F, FU_TYPE);
		// Start bit on first
		assert_eq!(pkts[0][14] & 0x80, 0x80);
		// End bit on last
		let last = pkts.len() - 1;
		assert_eq!(pkts[last][14] & 0x40, 0x40);
		// Marker bit only on last
		assert_eq!(pkts[0][1] & 0x80, 0);
		assert_eq!(pkts[last][1] & 0x80, 0x80);
	}

	#[test]
	fn fu_middle_fragment_has_neither_start_nor_end() {
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let mut nal = vec![0x26, 0x01];
		nal.extend(vec![0xcc; 5000]);
		let pkts = packetize_fu(&nal, &mut c, 0, false, 1400);
		assert!(pkts.len() >= 3, "expected at least 3 fragments");
		for pkt in &pkts[1..pkts.len() - 1] {
			assert_eq!(
				pkt[14] & 0x80,
				0,
				"middle fragment should not have Start bit"
			);
			assert_eq!(pkt[14] & 0x40, 0, "middle fragment should not have End bit");
		}
	}
}
