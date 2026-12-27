use rtp_types::RtpPacketBuilder;

pub fn build_packet(
	payload_type: u8,
	sequence_number: u16,
	timestamp: u32,
	ssrc: u32,
	marker: bool,
	payload: &[u8],
) -> Vec<u8> {
	let builder = RtpPacketBuilder::new()
		.payload_type(payload_type)
		.sequence_number(sequence_number)
		.timestamp(timestamp)
		.ssrc(ssrc)
		.marker_bit(marker)
		.payload(payload);
	let size = builder.calculate_size().expect("valid RTP packet size");
	let mut buf = vec![0u8; size];
	builder
		.write_into(&mut buf)
		.expect("buffer sized correctly");
	buf
}

pub struct RtpCounters {
	pub(crate) ssrc: u32,
	pub seq: u16,
}

impl RtpCounters {
	pub fn random() -> Self {
		Self {
			ssrc: rand::random(),
			seq: rand::random(),
		}
	}

	pub fn fixed(ssrc: u32, seq: u16) -> Self {
		Self { ssrc, seq }
	}

	pub fn next_seq(&mut self) -> u16 {
		let s = self.seq;
		self.seq = self.seq.wrapping_add(1);
		s
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn builds_parseable_rtp_packet() {
		let pkt = build_packet(96, 1234, 90000, 0xdeadbeef, true, &[0xaa, 0xbb, 0xcc]);
		assert_eq!(pkt.len(), 15);
		// Version 2, no padding, no extension, no CC
		assert_eq!(pkt[0], 0x80);
		assert_eq!(pkt[1], 0x80 | 96);
		assert_eq!(u16::from_be_bytes([pkt[2], pkt[3]]), 1234);
		assert_eq!(u32::from_be_bytes([pkt[4], pkt[5], pkt[6], pkt[7]]), 90000);
		assert_eq!(
			u32::from_be_bytes([pkt[8], pkt[9], pkt[10], pkt[11]]),
			0xdeadbeef
		);
		assert_eq!(&pkt[12..], &[0xaa, 0xbb, 0xcc]);
	}

	#[test]
	fn counters_wrap_correctly() {
		let mut c = RtpCounters {
			ssrc: 0,
			seq: 65534,
		};
		assert_eq!(c.next_seq(), 65534);
		assert_eq!(c.next_seq(), 65535);
		assert_eq!(c.next_seq(), 0);
		assert_eq!(c.next_seq(), 1);
	}

	#[test]
	fn random_counters_produce_distinct_values() {
		let a = RtpCounters::random();
		let b = RtpCounters::random();
		assert!(a.ssrc != b.ssrc || a.seq != b.seq);
	}

	#[test]
	fn build_packet_without_marker_and_empty_payload() {
		let pkt = build_packet(0, 0, 0, 0, false, &[]);
		assert_eq!(pkt.len(), 12);
		assert_eq!(pkt[1], 0);
	}
}
