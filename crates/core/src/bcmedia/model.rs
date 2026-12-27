/// Video streams encapsulate a stream of BcMedia
#[derive(Debug, Clone, PartialEq)]
pub enum BcMedia {
	/// Holds info on the stream
	InfoV1(BcMediaInfoV1),
	/// Holds info on the stream
	InfoV2(BcMediaInfoV2),
	/// Holds an IFrame either H264 or H265
	Iframe(BcMediaIframe),
	/// Holds a PFrame either H264 or H265
	Pframe(BcMediaPframe),
	/// Holds AAC audio
	Aac(BcMediaAac),
	/// Holds ADPCM audio
	Adpcm(BcMediaAdpcm),
}

/// The zero bytes that fill up the data of a frame to a multiple of 8
pub(super) fn padding(len: u32) -> u32 {
	len.next_multiple_of(8) - len
}

pub(super) const MAGIC_HEADER_BCMEDIA_INFO_V1: u32 = 0x31303031;

/// First message of a stream; describes the data that follows
#[derive(Debug, Clone, PartialEq)]
pub struct BcMediaInfoV1 {
	/// Width of the video
	pub video_width: u32,
	/// Height of the video
	pub video_height: u32,
	/// Frames per second. On older cameras this seems to be an index of the FPS on a lookup table
	pub fps: u8,
	/// Start year of the stream
	pub start_year: u8,
	/// Start month of the stream
	pub start_month: u8,
	/// Start day of the stream
	pub start_day: u8,
	/// Start hour of the stream
	pub start_hour: u8,
	/// Start minute of the stream
	pub start_min: u8,
	/// Start seconds of the stream
	pub start_seconds: u8,
	/// End year of the video probably only useful for the recorded files on the SD card
	pub end_year: u8,
	/// End month of the video probably only useful for the recorded files on the SD card
	pub end_month: u8,
	/// End day of the video probably only useful for the recorded files on the SD card
	pub end_day: u8,
	/// End hour of the video probably only useful for the recorded files on the SD card
	pub end_hour: u8,
	/// End min of the video probably only useful for the recorded files on the SD card
	pub end_min: u8,
	/// End seconds of the video probably only useful for the recorded files on the SD card
	pub end_seconds: u8,
}
pub(super) const MAGIC_HEADER_BCMEDIA_INFO_V2: u32 = 0x32303031;

/// First message of a stream; describes the data that follows
#[derive(Debug, Clone, PartialEq)]
pub struct BcMediaInfoV2 {
	/// Width of the video
	pub video_width: u32,
	/// Height of the video
	pub video_height: u32,
	/// Frames per second. On older cameras this seems to be an index of the FPS on a lookup table
	pub fps: u8,
	/// Start year of the stream
	pub start_year: u8,
	/// Start month of the stream
	pub start_month: u8,
	/// Start day of the stream
	pub start_day: u8,
	/// Start hour of the stream
	pub start_hour: u8,
	/// Start minute of the stream
	pub start_min: u8,
	/// Start seconds of the stream
	pub start_seconds: u8,
	/// End year of the video probably only useful for the recorded files on the SD card
	pub end_year: u8,
	/// End month of the video probably only useful for the recorded files on the SD card
	pub end_month: u8,
	/// End day of the video probably only useful for the recorded files on the SD card
	pub end_day: u8,
	/// End hour of the video probably only useful for the recorded files on the SD card
	pub end_hour: u8,
	/// End min of the video probably only useful for the recorded files on the SD card
	pub end_min: u8,
	/// End seconds of the video probably only useful for the recorded files on the SD card
	pub end_seconds: u8,
}

// IFrame magics include the channel number in them
pub(super) const MAGIC_HEADER_BCMEDIA_IFRAME: u32 = 0x63643030;
pub(super) const MAGIC_HEADER_BCMEDIA_IFRAME_LAST: u32 = 0x63643039;

/// Video Types for I/PFrame
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum VideoType {
	/// H264 video data
	H264,
	/// H265 video data
	H265,
}

/// This is a BcMedia video IFrame.
#[derive(Clone, PartialEq)]
pub struct BcMediaIframe {
	/// "H264", or "H265"
	pub video_type: VideoType,
	// unknown: u32, // NVR channel count? Known values 1-00/08 2-00 3-00 4-00
	/// Timestamp in microseconds
	pub microseconds: u32,
	// unknown: u32, // Known values 1-00/23/5A 2-00 3-00 4-00
	/// POSIX time (seconds since 00:00:00 Jan 1 1970)
	pub time: Option<u32>,
	//unknown: u32, // Known values 1-00/06/29 2-00/01 3-00/C3 4-00
	/// Raw IFrame data
	pub data: Vec<u8>,
}

impl std::fmt::Debug for BcMediaIframe {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		fmt_frame(f, "Iframe", self.video_type, self.microseconds, &self.data)
	}
}

/// Prints the length of the data, which can be MiBs.
fn fmt_frame(
	f: &mut std::fmt::Formatter<'_>,
	name: &str,
	video_type: VideoType,
	microseconds: u32,
	data: &[u8],
) -> std::fmt::Result {
	f.debug_struct(name)
		.field("video_type", &video_type)
		.field("microseconds", &microseconds)
		.field("len", &data.len())
		.finish()
}

// PFrame magics include the channel number in them
pub(super) const MAGIC_HEADER_BCMEDIA_PFRAME: u32 = 0x63643130;
pub(super) const MAGIC_HEADER_BCMEDIA_PFRAME_LAST: u32 = 0x63643139;

/// This is a BcMedia video PFrame.
#[derive(Clone, PartialEq)]
pub struct BcMediaPframe {
	/// "H264", or "H265"
	pub video_type: VideoType,
	// unknown: u32, // NVR channel count? Known values 1-00/08 2-00 3-00 4-00
	/// Timestamp in microseconds
	pub microseconds: u32,
	// unknown: u32, // Known values 1-00/23/5A 2-00 3-00 4-00
	/// Raw PFrame data
	pub data: Vec<u8>,
}

impl std::fmt::Debug for BcMediaPframe {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		fmt_frame(f, "Pframe", self.video_type, self.microseconds, &self.data)
	}
}

pub(super) const MAGIC_HEADER_BCMEDIA_AAC: u32 = 0x62773530;

/// This contains BcMedia audio data in AAC format
#[derive(Debug, Clone, PartialEq)]
pub struct BcMediaAac {
	/// Raw AAC data
	pub data: Vec<u8>,
}

pub(super) const MAGIC_HEADER_BCMEDIA_ADPCM: u32 = 0x62773130;

pub(super) const MAGIC_HEADER_BCMEDIA_ADPCM_DATA: u16 = 0x0100;

/// This contains BcMedia audio data in ADPCM format
#[derive(Debug, Clone, PartialEq)]
pub struct BcMediaAdpcm {
	/// DVI-4: 4 bytes of predictor state, then one block of samples
	pub data: Vec<u8>,
}

#[cfg(test)]
mod tests {
	use super::*;

	fn iframe_with_data(data: Vec<u8>) -> BcMediaIframe {
		BcMediaIframe {
			video_type: VideoType::H264,
			microseconds: 42,
			time: Some(1),
			data,
		}
	}

	fn pframe_with_data(data: Vec<u8>) -> BcMediaPframe {
		BcMediaPframe {
			video_type: VideoType::H265,
			microseconds: 7,
			data,
		}
	}

	#[test]
	fn debug_prints_the_length_of_a_short_frame() {
		for frame in [
			BcMedia::Iframe(iframe_with_data(vec![1; 3])),
			BcMedia::Pframe(pframe_with_data(vec![1; 3])),
		] {
			let s = format!("{frame:?}");
			assert!(s.contains("len: 3"), "{s}");
		}
	}
}
