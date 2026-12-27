use crate::codec::{DEFAULT_MTU, VideoCodec, h264, h265};
use crate::provider::{AudioPayload, Frame};
use crate::rtp::RtpCounters;

/// `counters` must be the counters of the frame's own track.
pub fn dispatch(frame: &Frame, counters: &mut RtpCounters) -> Vec<Vec<u8>> {
	match frame {
		Frame::Video {
			codec,
			nals,
			pts_90khz,
			access_unit_end,
			..
		} => packetize_video(*codec, nals, *pts_90khz, *access_unit_end, counters),
		Frame::Audio { payload, pts } => dispatch_audio(payload, *pts, counters),
	}
}

/// The marker bit goes on the last packet when `access_unit_end` is set (RFC 3550 §5.1). Without it
/// ffmpeg never passes the frame on.
pub(crate) fn packetize_video<N: AsRef<[u8]>>(
	codec: VideoCodec,
	nals: &[N],
	pts_90khz: u32,
	access_unit_end: bool,
	counters: &mut RtpCounters,
) -> Vec<Vec<u8>> {
	let mut packets = Vec::new();
	let last_index = nals.len().saturating_sub(1);
	for (i, nal) in nals.iter().enumerate() {
		let marker = access_unit_end && i == last_index;
		let nal = nal.as_ref();
		let fits = nal.len() + 12 <= DEFAULT_MTU;
		match (codec, fits) {
			(VideoCodec::H264, true) => {
				packets.push(h264::packetize_single(nal, counters, pts_90khz, marker));
			}
			(VideoCodec::H264, false) => packets.extend(h264::packetize_fu_a(
				nal,
				counters,
				pts_90khz,
				marker,
				DEFAULT_MTU,
			)),
			(VideoCodec::H265, true) => {
				packets.push(h265::packetize_single(nal, counters, pts_90khz, marker));
			}
			(VideoCodec::H265, false) => packets.extend(h265::packetize_fu(
				nal,
				counters,
				pts_90khz,
				marker,
				DEFAULT_MTU,
			)),
		}
	}
	packets
}

fn dispatch_audio(payload: &AudioPayload, pts: u32, counters: &mut RtpCounters) -> Vec<Vec<u8>> {
	use crate::codec::aac::{AAC_PAYLOAD_TYPE, build_au_hbr_payload};
	use crate::codec::g711::G711_PAYLOAD_TYPE;
	use crate::rtp::build_packet;

	match payload {
		AudioPayload::Aac { au_data, .. } => {
			let body = build_au_hbr_payload(au_data);
			let seq = counters.next_seq();
			vec![build_packet(
				AAC_PAYLOAD_TYPE,
				seq,
				pts,
				counters.ssrc,
				true,
				&body,
			)]
		}
		AudioPayload::G711Ulaw { samples } => {
			// For PCM the marker means the start of a talkspurt (RFC 3551 §4.1), and this stream
			// has no silence. For AAC it means the end of an access unit (RFC 3640 §3.2.1).
			let seq = counters.next_seq();
			vec![build_packet(
				G711_PAYLOAD_TYPE,
				seq,
				pts,
				counters.ssrc,
				false,
				samples,
			)]
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bytes::Bytes;

	#[test]
	fn dispatch_h264_single_nal_produces_one_packet() {
		let mut counters = RtpCounters { ssrc: 1, seq: 0 };
		let frame = Frame::Video {
			codec: VideoCodec::H264,
			nals: vec![Bytes::from_static(&[0x67, 0x42, 0x00, 0x1F])],
			pts_90khz: 9000,
			keyframe: true,
			access_unit_end: true,
		};
		let packets = dispatch(&frame, &mut counters);
		assert_eq!(packets.len(), 1);
		assert_eq!(packets[0][1] & 0x80, 0x80);
	}

	#[test]
	fn dispatch_h264_large_nal_produces_fu_a_fragments() {
		let mut counters = RtpCounters { ssrc: 1, seq: 0 };
		let mut big = vec![0x41];
		big.extend(vec![0xAA; 3000]);
		let frame = Frame::Video {
			codec: VideoCodec::H264,
			nals: vec![Bytes::from(big)],
			pts_90khz: 9000,
			keyframe: false,
			access_unit_end: true,
		};
		let packets = dispatch(&frame, &mut counters);
		assert!(packets.len() >= 2);
		assert_eq!(packets.last().unwrap()[1] & 0x80, 0x80);
		assert_eq!(packets[0][1] & 0x80, 0);
	}

	#[test]
	fn dispatch_g711_produces_one_packet_with_static_pt0() {
		let mut counters = RtpCounters { ssrc: 2, seq: 0 };
		let frame = Frame::Audio {
			payload: AudioPayload::G711Ulaw {
				samples: Bytes::from_static(&[0xFF; 160]),
			},
			pts: 1600,
		};
		let packets = dispatch(&frame, &mut counters);
		assert_eq!(packets.len(), 1);
		// PT 0 (PCMU), marker clear.
		assert_eq!(packets[0][1], 0);
	}

	#[test]
	fn dispatch_aac_wraps_au_in_hbr_payload() {
		let mut counters = RtpCounters { ssrc: 2, seq: 0 };
		let frame = Frame::Audio {
			payload: AudioPayload::Aac {
				au_data: Bytes::from_static(&[0xAA; 50]),
				sample_rate: 48_000,
				channels: 2,
			},
			pts: 48_000,
		};
		let packets = dispatch(&frame, &mut counters);
		assert_eq!(packets.len(), 1);
		// AU-headers-length: 16 bits.
		assert_eq!(packets[0][12..14], [0x00, 0x10]);
	}

	#[test]
	fn dispatch_video_without_access_unit_end_omits_marker() {
		let mut counters = RtpCounters { ssrc: 1, seq: 0 };
		let frame = Frame::Video {
			codec: VideoCodec::H264,
			nals: vec![Bytes::from_static(&[0x41, 0xAA, 0xBB])],
			pts_90khz: 9000,
			keyframe: false,
			access_unit_end: false,
		};
		let packets = dispatch(&frame, &mut counters);
		assert_eq!(packets.len(), 1);
		assert_eq!(packets[0][1] & 0x80, 0, "marker must be clear");
	}

	#[test]
	fn dispatch_h265_large_nal_fragments_via_fu() {
		let mut nal = vec![0x26, 0x01]; // IDR_W_RADL header
		nal.extend(std::iter::repeat_n(0xAB, DEFAULT_MTU * 2));
		let mut counters = RtpCounters { ssrc: 3, seq: 0 };
		let frame = Frame::Video {
			codec: VideoCodec::H265,
			nals: vec![Bytes::from(nal)],
			pts_90khz: 9000,
			keyframe: true,
			access_unit_end: true,
		};
		let packets = dispatch(&frame, &mut counters);
		assert!(
			packets.len() >= 2,
			"large H.265 NAL must fragment, got {}",
			packets.len()
		);
		let last = packets.last().unwrap();
		assert_eq!(last[1] & 0x80, 0x80, "final FU packet carries the marker");
		assert_eq!(
			packets[0][1] & 0x80,
			0,
			"intermediate FU packets clear the marker"
		);
	}
}
