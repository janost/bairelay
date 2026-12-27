pub(crate) mod codex;
mod de;
/// Structure model for BCMedia
pub mod model;
mod ser;

#[cfg(test)]
mod roundtrip_tests {
	use super::model::*;
	use bytes::BytesMut;

	fn roundtrip(input: &BcMedia) -> BcMedia {
		let bytes = input.serialize(Vec::<u8>::new()).expect("serialize");
		let mut buf = BytesMut::from(bytes.as_slice());
		let out = BcMedia::deserialize(&mut buf).expect("deserialize");
		assert!(
			buf.is_empty(),
			"buffer not fully consumed after deserialize; {} bytes remain",
			buf.len()
		);
		out
	}

	#[test]
	fn frames_round_trip() {
		let data = |len| (0..len).collect::<Vec<u8>>();
		let info = BcMediaInfo {
			video_width: 2560,
			video_height: 1440,
			fps: 30,
			start_year: 121,
			start_month: 8,
			start_day: 4,
			start_hour: 23,
			start_min: 24,
			start_seconds: 52,
			end_year: 122,
			end_month: 9,
			end_day: 5,
			end_hour: 22,
			end_min: 25,
			end_seconds: 53,
		};
		for frame in [
			BcMedia::Iframe(BcMediaIframe {
				video_type: VideoType::H265,
				microseconds: 100_000,
				time: Some(1_700_000_000),
				data: data(37),
			}),
			BcMedia::Iframe(BcMediaIframe {
				video_type: VideoType::H264,
				microseconds: 42,
				time: None,
				data: data(16),
			}),
			BcMedia::Pframe(BcMediaPframe {
				video_type: VideoType::H265,
				microseconds: 200_000,
				data: data(51),
			}),
			BcMedia::Pframe(BcMediaPframe {
				video_type: VideoType::H264,
				microseconds: 12_345,
				data: data(40),
			}),
			BcMedia::Aac(BcMediaAac { data: data(4) }),
			BcMedia::InfoV1(info.clone()),
			BcMedia::InfoV2(info),
		] {
			assert_eq!(roundtrip(&frame), frame);
		}
	}

	/// The talk path sends our ADPCM frames to the camera, so the bytes must match a capture.
	#[test]
	fn adpcm_serialize_matches_camera_capture_and_roundtrips() {
		let sample = include_bytes!("samples/adpcm_0.raw");
		let mut buf = BytesMut::from(&sample[..]);
		let first = BcMedia::deserialize(&mut buf).expect("deserialize");
		let consumed = sample.len() - buf.len();
		let bytes = first.serialize(Vec::<u8>::new()).expect("serialize");
		assert_eq!(bytes.len(), consumed, "padding must match the camera");
		// Bytes 10..12 are `half_block_size`: cameras differ here, and the parser ignores it.
		assert_eq!(&bytes[..10], &sample[..10]);
		assert_eq!(&bytes[12..], &sample[12..consumed]);

		// 516 = the default talk block; 8 / 12 / 16 cover the pad cases.
		for len in [8usize, 12, 16, 244, 516] {
			let data: Vec<u8> = (0..len as u8).collect();
			let frame = BcMedia::Adpcm(BcMediaAdpcm { data });
			assert_eq!(roundtrip(&frame), frame, "len {len}");
		}
	}

	#[test]
	fn deserialize_adpcm_non_zero_pad_branch() {
		// payload_size = 8 + 4 = 12, so 4 bytes of padding.
		const DATA_LEN: usize = 8;
		let payload_size: u16 = (DATA_LEN as u16) + 4;
		let pad = match (payload_size as u32) % 8 {
			0 => 0,
			n => 8 - n,
		} as usize;
		assert!(pad > 0, "test should exercise the non-zero pad branch");
		let half_block: u16 = ((DATA_LEN as u16) - 4) / 2;

		let mut wire = Vec::with_capacity(4 + 8 + DATA_LEN + pad);
		wire.extend_from_slice(&0x62773130u32.to_le_bytes());
		wire.extend_from_slice(&payload_size.to_le_bytes());
		wire.extend_from_slice(&payload_size.to_le_bytes());
		wire.extend_from_slice(&0x0100u16.to_le_bytes());
		wire.extend_from_slice(&half_block.to_le_bytes());
		wire.extend_from_slice(&[0u8; DATA_LEN]);
		wire.extend_from_slice(&vec![0u8; pad]);

		let mut buf = BytesMut::from(wire.as_slice());
		match BcMedia::deserialize(&mut buf).expect("deserialize") {
			BcMedia::Adpcm(out) => {
				assert_eq!(out.data.len(), DATA_LEN);
				assert!(buf.is_empty());
			}
			other => panic!("expected Adpcm, got {other:?}"),
		}
	}
}
