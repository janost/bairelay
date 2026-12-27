pub mod aac;
pub mod g711;
pub mod h264;
pub mod h265;
pub mod nal;

/// Largest RTP packet, header included.
pub const DEFAULT_MTU: usize = 1400;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoCodec {
	H264,
	H265,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioCodec {
	Aac,
	G711Ulaw,
}
