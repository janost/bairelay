use super::model::*;
use crate::Error;
use bytes::{Buf, BytesMut};
use nom::{
	Err, Parser,
	bytes::streaming::take,
	combinator::*,
	error::{ContextError, ErrorKind, ParseError, context},
	number::streaming::*,
};

type IResult<I, O, E = nom_language::error::VerboseError<I>> = Result<(I, O), nom::Err<E>>;

/// For `match` arms that the `verify` before them already excludes.
fn make_dispatch_error<I, E>(input: I, ctx: &'static str) -> nom::Err<E>
where
	I: Copy,
	E: ContextError<I> + ParseError<I>,
{
	Err::Failure(E::add_context(
		input,
		ctx,
		E::from_error_kind(input, ErrorKind::Switch),
	))
}

const PAD_SIZE: u32 = 8;

/// A 4K I-frame is a few MiB. Without the caps, a corrupt size field lets the read buffer grow
/// toward 4 GiB.
const MAX_FRAME_PAYLOAD: u32 = 16 * 1024 * 1024;
const MAX_ADDITIONAL_HEADER: u32 = 1024;

fn frame_sizes(buf: &[u8]) -> IResult<&[u8], (u32, u32)> {
	let (buf, payload_size) = context(
		"Video payload size exceeds cap",
		verify(le_u32, |&n| n <= MAX_FRAME_PAYLOAD),
	)
	.parse(buf)?;
	let (buf, additional_header_size) = context(
		"Video additional header size exceeds cap",
		verify(le_u32, |&n| n <= MAX_ADDITIONAL_HEADER),
	)
	.parse(buf)?;
	Ok((buf, (payload_size, additional_header_size)))
}

impl BcMedia {
	/// Parses one frame and advances `buf` past it and its padding. `Error::NomIncomplete` means that
	/// more bytes are needed; every error leaves `buf` unchanged.
	pub fn deserialize(buf: &mut BytesMut) -> Result<BcMedia, Error> {
		let (result, len) = match consumed(bcmedia).parse(buf) {
			Ok((_, (parsed_buff, result))) => Ok((result, parsed_buff.len())),
			Err(e) => Err(e),
		}?;
		buf.advance(len);
		Ok(result)
	}
}

/// Whether `x` (read little-endian) opens a [`BcMedia`] frame.
pub(super) fn is_bcmedia_magic(x: u32) -> bool {
	matches!(
		x,
		MAGIC_HEADER_BCMEDIA_INFO_V1
			| MAGIC_HEADER_BCMEDIA_INFO_V2
			| MAGIC_HEADER_BCMEDIA_IFRAME..=MAGIC_HEADER_BCMEDIA_IFRAME_LAST
			| MAGIC_HEADER_BCMEDIA_PFRAME..=MAGIC_HEADER_BCMEDIA_PFRAME_LAST
			| MAGIC_HEADER_BCMEDIA_AAC
			| MAGIC_HEADER_BCMEDIA_ADPCM
	)
}

fn bcmedia(buf: &[u8]) -> IResult<&[u8], BcMedia> {
	let (buf, magic) = context(
		"Failed to match any known bcmedia",
		verify(le_u32, |x| is_bcmedia_magic(*x)),
	)
	.parse(buf)?;

	match magic {
		MAGIC_HEADER_BCMEDIA_INFO_V1 => {
			let (buf, payload) = bcmedia_info_v1(buf)?;
			Ok((buf, BcMedia::InfoV1(payload)))
		}
		MAGIC_HEADER_BCMEDIA_INFO_V2 => {
			let (buf, payload) = bcmedia_info_v2(buf)?;
			Ok((buf, BcMedia::InfoV2(payload)))
		}
		MAGIC_HEADER_BCMEDIA_IFRAME..=MAGIC_HEADER_BCMEDIA_IFRAME_LAST => {
			let (buf, payload) = bcmedia_iframe(buf)?;
			Ok((buf, BcMedia::Iframe(payload)))
		}
		MAGIC_HEADER_BCMEDIA_PFRAME..=MAGIC_HEADER_BCMEDIA_PFRAME_LAST => {
			let (buf, payload) = bcmedia_pframe(buf)?;
			Ok((buf, BcMedia::Pframe(payload)))
		}
		MAGIC_HEADER_BCMEDIA_AAC => {
			let (buf, payload) = bcmedia_aac(buf)?;
			Ok((buf, BcMedia::Aac(payload)))
		}
		MAGIC_HEADER_BCMEDIA_ADPCM => {
			let (buf, payload) = bcmedia_adpcm(buf)?;
			Ok((buf, BcMedia::Adpcm(payload)))
		}
		_ => Err(make_dispatch_error(
			buf,
			"BcMedia magic dispatch mismatch (verify and match diverged)",
		)),
	}
}

fn bcmedia_info_v1(buf: &[u8]) -> IResult<&[u8], BcMediaInfoV1> {
	let (buf, _header_size) = context(
		"Header size mismatch in BCMedia InfoV1",
		verify(le_u32, |x| *x == 32),
	)
	.parse(buf)?;
	let (buf, video_width) = le_u32(buf)?;
	let (buf, video_height) = le_u32(buf)?;
	let (buf, _unknown) = le_u8(buf)?;
	let (buf, fps) = le_u8(buf)?;
	let (buf, start_year) = le_u8(buf)?;
	let (buf, start_month) = le_u8(buf)?;
	let (buf, start_day) = le_u8(buf)?;
	let (buf, start_hour) = le_u8(buf)?;
	let (buf, start_min) = le_u8(buf)?;
	let (buf, start_seconds) = le_u8(buf)?;
	let (buf, end_year) = le_u8(buf)?;
	let (buf, end_month) = le_u8(buf)?;
	let (buf, end_day) = le_u8(buf)?;
	let (buf, end_hour) = le_u8(buf)?;
	let (buf, end_min) = le_u8(buf)?;
	let (buf, end_seconds) = le_u8(buf)?;
	let (buf, _unknown_b) = le_u16(buf)?;

	Ok((
		buf,
		BcMediaInfoV1 {
			video_width,
			video_height,
			fps,
			start_year,
			start_month,
			start_day,
			start_hour,
			start_min,
			start_seconds,
			end_year,
			end_month,
			end_day,
			end_hour,
			end_min,
			end_seconds,
		},
	))
}

fn bcmedia_info_v2(buf: &[u8]) -> IResult<&[u8], BcMediaInfoV2> {
	let (buf, _header_size) = context(
		"Failed to match headersize in BCMedia Info V2",
		verify(le_u32, |x| *x == 32),
	)
	.parse(buf)?;
	let (buf, video_width) = le_u32(buf)?;
	let (buf, video_height) = le_u32(buf)?;
	let (buf, _unknown) = le_u8(buf)?;
	let (buf, fps) = le_u8(buf)?;
	let (buf, start_year) = le_u8(buf)?;
	let (buf, start_month) = le_u8(buf)?;
	let (buf, start_day) = le_u8(buf)?;
	let (buf, start_hour) = le_u8(buf)?;
	let (buf, start_min) = le_u8(buf)?;
	let (buf, start_seconds) = le_u8(buf)?;
	let (buf, end_year) = le_u8(buf)?;
	let (buf, end_month) = le_u8(buf)?;
	let (buf, end_day) = le_u8(buf)?;
	let (buf, end_hour) = le_u8(buf)?;
	let (buf, end_min) = le_u8(buf)?;
	let (buf, end_seconds) = le_u8(buf)?;
	let (buf, _unknown_b) = le_u16(buf)?;

	Ok((
		buf,
		BcMediaInfoV2 {
			video_width,
			video_height,
			fps,
			start_year,
			start_month,
			start_day,
			start_hour,
			start_min,
			start_seconds,
			end_year,
			end_month,
			end_day,
			end_hour,
			end_min,
			end_seconds,
		},
	))
}

fn take4(buf: &[u8]) -> IResult<&[u8], &str> {
	map_res(nom::bytes::streaming::take(4usize), |r| {
		std::str::from_utf8(r)
	})
	.parse(buf)
}

fn bcmedia_iframe(buf: &[u8]) -> IResult<&[u8], BcMediaIframe> {
	let (buf, video_type_str) = context(
		"Video Type is unrecognised in IFrame",
		verify(take4, |x| matches!(x, "H264" | "H265")),
	)
	.parse(buf)?;
	let (buf, (payload_size, additional_header_size)) = frame_sizes(buf)?;
	let (buf, microseconds) = le_u32(buf)?;
	let (buf, _unknown_b) = le_u32(buf)?;
	let (buf, time) = if additional_header_size >= 4 {
		let (buf, time_value) = le_u32(buf)?;
		(buf, Some(time_value))
	} else {
		(buf, None)
	};
	let (buf, _unknown_remained) = if additional_header_size > 4 {
		let remainder = additional_header_size - 4;
		let (buf, unknown_remained) = take(remainder).parse(buf)?;
		(buf, Some(unknown_remained))
	} else {
		(buf, None)
	};

	let (buf, data_slice) = take(payload_size).parse(buf)?;
	let pad_size = match payload_size % PAD_SIZE {
		0 => 0,
		n => PAD_SIZE - n,
	};
	let (buf, _padding) = take(pad_size).parse(buf)?;
	debug_assert_eq!(payload_size as usize, data_slice.len());

	let video_type = match video_type_str {
		"H264" => VideoType::H264,
		"H265" => VideoType::H265,
		_ => {
			return Err(make_dispatch_error(
				buf,
				"BcMedia video_type_str mismatch (verify and match diverged)",
			));
		}
	};

	Ok((
		buf,
		BcMediaIframe {
			video_type,
			microseconds,
			time,
			data: data_slice.to_vec(),
		},
	))
}

fn bcmedia_pframe(buf: &[u8]) -> IResult<&[u8], BcMediaPframe> {
	let (buf, video_type_str) = context(
		"Video Type is unrecognised in PFrame",
		verify(take4, |x| matches!(x, "H264" | "H265")),
	)
	.parse(buf)?;
	let (buf, (payload_size, additional_header_size)) = frame_sizes(buf)?;
	let (buf, microseconds) = le_u32(buf)?;
	let (buf, _unknown_b) = le_u32(buf)?;
	let (buf, _additional_header) = take(additional_header_size).parse(buf)?;
	let (buf, data_slice) = take(payload_size).parse(buf)?;
	let pad_size = match payload_size % PAD_SIZE {
		0 => 0,
		n => PAD_SIZE - n,
	};
	let (buf, _padding) = take(pad_size).parse(buf)?;
	debug_assert_eq!(payload_size as usize, data_slice.len());

	let video_type = match video_type_str {
		"H264" => VideoType::H264,
		"H265" => VideoType::H265,
		_ => {
			return Err(make_dispatch_error(
				buf,
				"BcMedia video_type_str mismatch (verify and match diverged)",
			));
		}
	};

	Ok((
		buf,
		BcMediaPframe {
			video_type,
			microseconds,
			data: data_slice.to_vec(),
		},
	))
}

fn bcmedia_aac(buf: &[u8]) -> IResult<&[u8], BcMediaAac> {
	let (buf, payload_size) = le_u16(buf)?;
	// The size is sent twice; a mismatch means we are not on a frame.
	let (buf, _payload_size_b) = context(
		"AAC payload sizes disagree",
		verify(le_u16, |&n| n == payload_size),
	)
	.parse(buf)?;
	let (buf, data_slice) = take(payload_size).parse(buf)?;
	let pad_size = match payload_size as u32 % PAD_SIZE {
		0 => 0,
		n => PAD_SIZE - n,
	};
	let (buf, _padding) = take(pad_size).parse(buf)?;

	Ok((
		buf,
		BcMediaAac {
			data: data_slice.to_vec(),
		},
	))
}

fn bcmedia_adpcm(buf: &[u8]) -> IResult<&[u8], BcMediaAdpcm> {
	const SUB_HEADER_SIZE: u16 = 4;

	// `payload_size` counts the 4 byte sub-header: less would underflow the subtraction below.
	let (buf, payload_size) = context(
		"ADPCM payload_size shorter than sub-header",
		verify(le_u16, |&n| n >= SUB_HEADER_SIZE),
	)
	.parse(buf)?;
	let (buf, _payload_size_b) = le_u16(buf)?;
	let (buf, _magic) = context(
		"ADPCM data magic value is invalid",
		verify(le_u16, |x| *x == MAGIC_HEADER_BCMEDIA_ADPCM_DATA),
	)
	.parse(buf)?;
	// 2 on some cameras; on others half the block size without its header.
	let (buf, _half_block_size) = le_u16(buf)?;
	let block_size = payload_size - SUB_HEADER_SIZE;
	let (buf, data_slice) = take(block_size).parse(buf)?;
	let pad_size = match payload_size as u32 % PAD_SIZE {
		0 => 0,
		n => PAD_SIZE - n,
	};
	let (buf, _padding) = take(pad_size).parse(buf)?;

	Ok((
		buf,
		BcMediaAdpcm {
			data: data_slice.to_vec(),
		},
	))
}

#[cfg(test)]
pub(crate) mod tests {
	use super::Error;
	use crate::bcmedia::model::*;
	use bytes::BytesMut;

	macro_rules! samples {
		($($file:literal),* $(,)?) => {
			[$(include_bytes!(concat!("samples/", $file, ".raw")).as_ref()),*].concat()
		};
	}

	/// Kind, codec, time stamps and length of the data
	fn summary(frame: BcMedia) -> String {
		match frame {
			BcMedia::Iframe(i) => {
				let (codec, us, time) = (i.video_type, i.microseconds, i.time);
				format!("I {codec:?} {us} {time:?} {}", i.data.len())
			}
			BcMedia::Pframe(p) => {
				format!("P {:?} {} {}", p.video_type, p.microseconds, p.data.len())
			}
			BcMedia::Aac(a) => format!("AAC {}", a.data.len()),
			BcMedia::Adpcm(a) => format!("ADPCM {}", a.data.len()),
			other => panic!("{other:?}"),
		}
	}

	#[test]
	fn camera_captures_decode() {
		for (name, capture, frames) in [
			(
				"swann",
				samples![
					"video_stream_swan_00",
					"video_stream_swan_01",
					"video_stream_swan_02",
					"video_stream_swan_03",
					"video_stream_swan_04",
					"video_stream_swan_05",
					"video_stream_swan_06",
					"video_stream_swan_07",
					"video_stream_swan_08",
					"video_stream_swan_09",
				],
				&[
					"I H264 3557705112 Some(1628085232) 192881",
					"P H264 3557767112 45108",
					"ADPCM 244",
					"ADPCM 244",
					"P H264 3557830112 49978",
				][..],
			),
			(
				"argus2 I-frame",
				samples![
					"argus2_iframe_0",
					"argus2_iframe_1",
					"argus2_iframe_2",
					"argus2_iframe_3",
					"argus2_iframe_4",
				],
				&["I H265 2855770136 Some(1638390602) 196063"],
			),
			(
				"argus2 P-frame and AAC",
				samples![
					"argus2_pframe_0",
					"argus2_pframe_1",
					"argus2_pframe_2",
					"argus2_pframe_3",
					"argus2_pframe_4",
					"argus2_pframe_5",
					"argus2_pframe_6",
					"argus2_pframe_7",
					"argus2_pframe_8",
					"argus2_pframe_9",
					"argus2_pframe_10",
					"argus2_pframe_11",
					"argus2_pframe_12",
					"argus2_pframe_13",
					"argus2_pframe_14",
					"argus2_pframe_15",
					"argus2_pframe_16",
					"argus2_pframe_17",
				],
				&["P H265 5493358 16927", "AAC 519"],
			),
			(
				"I-frame",
				samples!["iframe_0", "iframe_1", "iframe_2", "iframe_3", "iframe_4"],
				&["I H264 3557705112 Some(1628085232) 192881"],
			),
			(
				"P-frame",
				samples!["pframe_0", "pframe_1"],
				&["P H264 3557767112 45108"],
			),
			("ADPCM", samples!["adpcm_0"], &["ADPCM 244"; 2]),
		] {
			let mut buf = BytesMut::from(&capture[..]);
			let mut got = vec![];
			while !buf.is_empty() {
				let frame = BcMedia::deserialize(&mut buf);
				got.push(summary(frame.unwrap_or_else(|e| panic!("{name}: {e}"))));
			}
			assert_eq!(got, frames, "{name}");
		}
	}

	#[test]
	fn a_bad_frame_is_an_error_and_a_short_one_incomplete() {
		let mut adpcm = MAGIC_HEADER_BCMEDIA_ADPCM.to_le_bytes().to_vec();
		// A payload size of 3, less than the sub-header of 4.
		adpcm.extend_from_slice(&[3, 0, 0, 0]);
		adpcm.extend_from_slice(&MAGIC_HEADER_BCMEDIA_ADPCM_DATA.to_le_bytes());
		adpcm.extend_from_slice(&[0, 0]);
		for (name, bytes, incomplete) in [
			("empty", vec![], true),
			("cut I-frame", samples!["iframe_0"][..500].to_vec(), true),
			("bad magic", 0xdeadbeefu32.to_le_bytes().to_vec(), false),
			("ADPCM below its sub-header", adpcm, false),
		] {
			let result = BcMedia::deserialize(&mut BytesMut::from(&bytes[..]));
			let ok = match &result {
				Err(Error::NomIncomplete(_)) => incomplete,
				Err(Error::NomError(_)) => !incomplete,
				_ => false,
			};
			assert!(ok, "{name}: {result:?}");
		}
	}

	#[test]
	fn test_info_v1() {
		let sample = include_bytes!("samples/info_v1.raw");

		let mut buf = BytesMut::from(&sample[..]);

		let e = BcMedia::deserialize(&mut buf);
		assert!(matches!(
			e,
			Ok(BcMedia::InfoV1(BcMediaInfoV1 {
				video_width: 2560,
				video_height: 1440,
				fps: 30,
				start_year: 121,
				start_month: 8,
				start_day: 4,
				start_hour: 23,
				start_min: 23,
				start_seconds: 52,
				end_year: 121,
				end_month: 8,
				end_day: 4,
				end_hour: 23,
				end_min: 23,
				end_seconds: 52,
			}))
		));
	}

	use proptest::prelude::*;

	/// A frame whose size fits its data; `skew` makes it announce more.
	pub(crate) fn frame() -> impl Strategy<Value = Vec<u8>> {
		use proptest::collection::vec;
		use proptest::sample::select;

		(
			select(vec![
				MAGIC_HEADER_BCMEDIA_INFO_V1,
				MAGIC_HEADER_BCMEDIA_INFO_V2,
				MAGIC_HEADER_BCMEDIA_IFRAME,
				MAGIC_HEADER_BCMEDIA_PFRAME,
				MAGIC_HEADER_BCMEDIA_AAC,
				MAGIC_HEADER_BCMEDIA_ADPCM,
			]),
			select(vec![b"H264", b"H265"]),
			0..20u32,
			prop_oneof![vec(any::<u8>(), 0..4), vec(any::<u8>(), 0..64)],
			prop_oneof![3 => Just(0), 1 => 0..200u16],
		)
			.prop_map(|(magic, codec, extra, data, skew)| {
				let size = data.len() as u16 + skew;
				let mut bytes = magic.to_le_bytes().to_vec();
				match magic {
					MAGIC_HEADER_BCMEDIA_INFO_V1 | MAGIC_HEADER_BCMEDIA_INFO_V2 => {
						bytes.extend_from_slice(&32u32.to_le_bytes());
					}
					MAGIC_HEADER_BCMEDIA_IFRAME | MAGIC_HEADER_BCMEDIA_PFRAME => {
						bytes.extend_from_slice(codec);
						bytes.extend_from_slice(&u32::from(size).to_le_bytes());
						bytes.extend_from_slice(&extra.to_le_bytes());
						bytes.resize(bytes.len() + 8 + extra as usize, 0);
					}
					_ => {
						bytes.extend_from_slice(&size.to_le_bytes());
						bytes.extend_from_slice(&size.to_le_bytes());
					}
				}
				if magic == MAGIC_HEADER_BCMEDIA_ADPCM {
					bytes.extend_from_slice(&MAGIC_HEADER_BCMEDIA_ADPCM_DATA.to_le_bytes());
					bytes.extend_from_slice(&[0; 2]);
				}
				bytes.extend_from_slice(&data);
				bytes.resize(bytes.len() + 64, 0); // the padding and the next frame
				bytes
			})
	}

	proptest! {
		#[test]
		fn deserialize_never_panics_on_a_complete_frame(bytes in frame()) {
			let _ = BcMedia::deserialize(&mut BytesMut::from(&bytes[..]));
		}
	}

	fn video_header(magic: u32, payload: u32, additional_header: u32) -> BytesMut {
		let mut buf = Vec::new();
		buf.extend_from_slice(&magic.to_le_bytes());
		buf.extend_from_slice(b"H264");
		buf.extend_from_slice(&payload.to_le_bytes());
		buf.extend_from_slice(&additional_header.to_le_bytes());
		buf.extend_from_slice(&[0u8; 8]); // microseconds, unknown
		BytesMut::from(&buf[..])
	}

	#[test]
	// Incomplete would make the codec buffer toward 4 GiB.
	fn video_size_fields_above_cap_rejected() {
		for magic in [MAGIC_HEADER_BCMEDIA_IFRAME, MAGIC_HEADER_BCMEDIA_PFRAME] {
			for (payload, header) in [(u32::MAX, 0), (0, u32::MAX)] {
				let result = BcMedia::deserialize(&mut video_header(magic, payload, header));
				assert!(
					matches!(result, Err(Error::NomError(_))),
					"{magic:x} {payload} {header}: {result:?}"
				);
			}
		}
		// At the cap the header is fine and only the body is missing.
		let result = BcMedia::deserialize(&mut video_header(
			MAGIC_HEADER_BCMEDIA_IFRAME,
			16 * 1024 * 1024,
			0,
		));
		assert!(matches!(result, Err(Error::NomIncomplete(_))), "{result:?}");
	}

	#[test]
	fn aac_payload_sizes_must_agree() {
		let mut buf = Vec::new();
		buf.extend_from_slice(&MAGIC_HEADER_BCMEDIA_AAC.to_le_bytes());
		buf.extend_from_slice(&8u16.to_le_bytes());
		buf.extend_from_slice(&9u16.to_le_bytes());
		buf.extend_from_slice(&[0u8; 8]);
		let result = BcMedia::deserialize(&mut BytesMut::from(&buf[..]));
		assert!(matches!(result, Err(Error::NomError(_))), "{result:?}");
	}
}
