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
	fn fu_indicator_preserves_forbidden_and_nri_bits() {
		// F=1 (a NAL a middlebox flagged as damaged), NRI=3, type 5.
		let mut nal = vec![0xE5u8];
		nal.extend(vec![0xCC; 100]);
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let pkts = packetize_fu_a(&nal, &mut c, 0, true, 64);
		for p in &pkts {
			assert_eq!(p[12], 0xE0 | 28, "FU indicator");
			assert_eq!(p[13] & 0x1F, 5, "FU header type");
		}
	}

	#[test]
	fn packetize_fu_a_emits_exact_count_at_mtu_boundary() {
		// 12 bytes of RTP header and 2 of FU header.
		let mtu = 64usize;
		let max_payload = mtu - 14;
		let mut c = RtpCounters {
			ssrc: 0xAAAA,
			seq: 0,
		};
		let mut nal = vec![0x65u8]; // header
		nal.extend(vec![0xCC; max_payload * 2]);
		let pkts = packetize_fu_a(&nal, &mut c, 100, true, mtu);
		assert_eq!(pkts.len(), 2, "exactly two fragments at the boundary");
	}

	#[test]
	fn packetize_fu_a_sequence_numbers_are_monotonic() {
		let mut c = RtpCounters { ssrc: 1, seq: 1000 };
		let mut nal = vec![0x65u8];
		nal.extend(vec![0xDD; 5000]);
		let pkts = packetize_fu_a(&nal, &mut c, 0, true, 1400);
		assert!(pkts.len() >= 4);
		let seqs: Vec<u16> = pkts
			.iter()
			.map(|p| u16::from_be_bytes([p[2], p[3]]))
			.collect();
		for window in seqs.windows(2) {
			assert_eq!(
				window[1].wrapping_sub(window[0]),
				1,
				"seq jumped: {} -> {}",
				window[0],
				window[1]
			);
		}
	}

	#[test]
	fn packetize_fu_a_with_too_small_mtu_emits_nothing() {
		let mut c = RtpCounters {
			ssrc: 0x1234,
			seq: 100,
		};
		let nal = &[0x41, 0xaa, 0xbb, 0xcc];
		let pkts = packetize_fu_a(nal, &mut c, 9000, true, 14);
		assert!(pkts.is_empty());
		// A packet that is not sent must not use up a sequence number.
		assert_eq!(c.seq, 100);
	}

	#[test]
	fn single_nal_produces_one_packet_with_marker() {
		let mut c = RtpCounters {
			ssrc: 0x1234,
			seq: 100,
		};
		let nal = &[0x41, 0xaa, 0xbb];
		let pkt = packetize_single(nal, &mut c, 9000, true);
		assert_eq!(pkt.len(), 12 + 3);
		assert_eq!(pkt[1], 0x80 | H264_PAYLOAD_TYPE);
		assert_eq!(&pkt[12..], nal);
		assert_eq!(c.seq, 101);
	}

	#[test]
	fn single_nal_without_marker() {
		let mut c = RtpCounters {
			ssrc: 0x1234,
			seq: 100,
		};
		let pkt = packetize_single(&[0x41, 0xaa], &mut c, 9000, false);
		assert_eq!(pkt[1], H264_PAYLOAD_TYPE); // no marker bit
	}
}

#[cfg(test)]
mod fu_a_tests {
	use super::*;

	#[test]
	fn fu_a_two_fragments() {
		let mut c = RtpCounters {
			ssrc: 0x4242,
			seq: 0,
		};
		let mut nal = vec![0x65]; // NRI=3, type=5
		nal.extend(vec![0xaa; 2760]);
		let pkts = packetize_fu_a(&nal, &mut c, 9000, true, 1400);
		assert_eq!(pkts.len(), 2);

		assert_eq!(pkts[0][12] & 0xE0, 0x60, "NRI preserved");
		assert_eq!(pkts[0][12] & 0x1F, FU_A_TYPE);
		assert_eq!(pkts[0][13] & 0x80, 0x80, "Start bit");
		assert_eq!(pkts[0][13] & 0x40, 0, "End clear");
		assert_eq!(pkts[0][13] & 0x1F, 5, "NAL type preserved");
		assert_eq!(pkts[0][1] & 0x80, 0, "no marker on first");

		assert_eq!(pkts[1][13] & 0x80, 0, "Start clear on last");
		assert_eq!(pkts[1][13] & 0x40, 0x40, "End bit");
		assert_eq!(pkts[1][1] & 0x80, 0x80, "marker on last");
	}

	#[test]
	fn fu_a_three_fragments_middle_has_neither_bit() {
		let mut c = RtpCounters { ssrc: 1, seq: 0 };
		let mut nal = vec![0x65];
		nal.extend(vec![0xcc; 5000]);
		let pkts = packetize_fu_a(&nal, &mut c, 9000, false, 1400);
		assert_eq!(pkts.len(), 4);
		assert_eq!(pkts[1][13] & 0xC0, 0);
		assert_eq!(pkts[2][13] & 0xC0, 0);
	}
}
