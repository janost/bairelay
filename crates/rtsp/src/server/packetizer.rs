use bytes::Bytes;

use crate::codec::{VideoCodec, packetize_nal};
use crate::provider::{AudioPayload, Frame};
use crate::rtp::RtpCounters;

/// `counters` must be the counters of the frame's own track.
pub fn dispatch(frame: &Frame, counters: &mut RtpCounters) -> Vec<Vec<u8>> {
	match frame {
		Frame::Video {
			codec,
			nals,
			pts_90khz,
			..
		} => packetize_video(*codec, nals, *pts_90khz, counters),
		Frame::Audio { payload, pts } => dispatch_audio(payload, *pts, counters),
	}
}

/// The marker bit goes on the last packet (RFC 3550 §5.1). Without it ffmpeg never passes the frame
/// on.
pub(crate) fn packetize_video(
	codec: VideoCodec,
	nals: &[Bytes],
	pts_90khz: u32,
	counters: &mut RtpCounters,
) -> Vec<Vec<u8>> {
	nals.iter()
		.enumerate()
		.flat_map(|(i, nal)| {
			let marker = i + 1 == nals.len();
			packetize_nal(codec, nal, counters, pts_90khz, marker)
		})
		.collect()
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
				&[&body],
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
				&[samples],
			)]
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::codec::DEFAULT_MTU;

	#[test]
	fn only_the_last_packet_of_an_access_unit_has_the_marker() {
		for (codec, header) in [
			(VideoCodec::H264, &[0x65][..]),
			(VideoCodec::H265, &[0x26, 0x01]),
		] {
			let small = Bytes::from([header, &[0xAA; 10]].concat());
			let large = Bytes::from([header, &[0xAA; DEFAULT_MTU]].concat());
			for nals in [[small.clone(), large.clone()], [large, small]] {
				let case = format!("{codec:?}, first: {} bytes", nals[0].len());
				let frame = Frame::Video {
					codec,
					nals: nals.to_vec(),
					pts_90khz: 9000,
					keyframe: true,
				};
				let packets = dispatch(&frame, &mut RtpCounters::new(1, 0));
				let markers: Vec<bool> = packets.iter().map(|p| p[1] & 0x80 != 0).collect();
				assert_eq!(markers, [false, false, true], "{case}");
			}
		}
	}

	#[test]
	fn dispatch_g711_produces_one_packet_with_static_pt0() {
		let mut counters = RtpCounters::new(2, 0);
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
		let mut counters = RtpCounters::new(2, 0);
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
		assert_eq!(packets[0][1], 0x80 | 97, "marker and payload type");
		// AU-headers-length: 16 bits.
		assert_eq!(packets[0][12..14], [0x00, 0x10]);
	}
}
