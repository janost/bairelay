use super::model::*;
use crate::Error;
use bytes::BufMut;

impl BcMedia {
	/// Writes one frame, with its padding, and returns the buffer
	pub fn serialize<B: BufMut>(&self, mut buf: B) -> Result<B, Error> {
		match self {
			BcMedia::InfoV1(info) => {
				buf.put_u32_le(MAGIC_HEADER_BCMEDIA_INFO_V1);
				buf.put_u32_le(32);
				buf.put_u32_le(info.video_width);
				buf.put_u32_le(info.video_height);
				buf.put_u8(0); // unknown. Known values 00/01
				buf.put_u8(info.fps);
				buf.put_u8(info.start_year);
				buf.put_u8(info.start_month);
				buf.put_u8(info.start_day);
				buf.put_u8(info.start_hour);
				buf.put_u8(info.start_min);
				buf.put_u8(info.start_seconds);
				buf.put_u8(info.end_year);
				buf.put_u8(info.end_month);
				buf.put_u8(info.end_day);
				buf.put_u8(info.end_hour);
				buf.put_u8(info.end_min);
				buf.put_u8(info.end_seconds);
				buf.put_u16_le(0);
			}
			BcMedia::InfoV2(info) => {
				buf.put_u32_le(MAGIC_HEADER_BCMEDIA_INFO_V2);
				buf.put_u32_le(32);
				buf.put_u32_le(info.video_width);
				buf.put_u32_le(info.video_height);
				buf.put_u8(0); // unknown. Known values 00/01
				buf.put_u8(info.fps);
				buf.put_u8(info.start_year);
				buf.put_u8(info.start_month);
				buf.put_u8(info.start_day);
				buf.put_u8(info.start_hour);
				buf.put_u8(info.start_min);
				buf.put_u8(info.start_seconds);
				buf.put_u8(info.end_year);
				buf.put_u8(info.end_month);
				buf.put_u8(info.end_day);
				buf.put_u8(info.end_hour);
				buf.put_u8(info.end_min);
				buf.put_u8(info.end_seconds);
				buf.put_u16_le(0);
			}
			BcMedia::Iframe(frame) => {
				buf.put_u32_le(MAGIC_HEADER_BCMEDIA_IFRAME);
				put_codec(&mut buf, frame.video_type);
				buf.put_u32_le(frame.data.len() as u32);
				buf.put_u32_le(if frame.time.is_some() { 8 } else { 0 });
				buf.put_u32_le(frame.microseconds);
				buf.put_u32_le(0); // unknown. Known values 1-00/23/5A 2-00 3-00 4-00
				if let Some(time) = frame.time {
					buf.put_u32_le(time);
					buf.put_u32_le(0); // unknown. Known values 1-00/06/29 2-00/01 3-00/C3 4-00
				}
				buf.put_slice(&frame.data);
				buf.put_bytes(0, padding(frame.data.len() as u32) as usize);
			}
			BcMedia::Pframe(frame) => {
				buf.put_u32_le(MAGIC_HEADER_BCMEDIA_PFRAME);
				put_codec(&mut buf, frame.video_type);
				buf.put_u32_le(frame.data.len() as u32);
				buf.put_u32_le(0); // no additional header
				buf.put_u32_le(frame.microseconds);
				buf.put_u32_le(0); // unknown. Known values 1-00/23/5A 2-00 3-00 4-00
				buf.put_slice(&frame.data);
				buf.put_bytes(0, padding(frame.data.len() as u32) as usize);
			}
			BcMedia::Aac(audio) => {
				buf.put_u32_le(MAGIC_HEADER_BCMEDIA_AAC);
				buf.put_u16_le(audio.data.len() as u16);
				buf.put_u16_le(audio.data.len() as u16);
				buf.put_slice(&audio.data);
				buf.put_bytes(0, padding(audio.data.len() as u32) as usize);
			}
			BcMedia::Adpcm(audio) => {
				// The sizes and the padding also count the 4 byte sub-header (`samples/adpcm_0.raw`).
				let size = audio.data.len() as u32 + 4;
				buf.put_u32_le(MAGIC_HEADER_BCMEDIA_ADPCM);
				buf.put_u16_le(size as u16);
				buf.put_u16_le(size as u16);
				buf.put_u16_le(MAGIC_HEADER_BCMEDIA_ADPCM_DATA);
				buf.put_u16_le(((audio.data.len() - 4) / 2) as u16); // Block size without the header halved
				buf.put_slice(&audio.data);
				buf.put_bytes(0, padding(size) as usize);
			}
		}
		Ok(buf)
	}
}

fn put_codec(buf: &mut impl BufMut, codec: VideoType) {
	buf.put_slice(match codec {
		VideoType::H264 => b"H264",
		VideoType::H265 => b"H265",
	});
}
