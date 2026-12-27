//! What sound a stream has, remembered for the next one: a DESCRIBE need not wait for the first audio
//! packet then.

use std::time::Duration;

use bairelay_rtsp::sdp::AudioParams;

/// An Argus sends audio in bursts up to 2 s apart.
pub(crate) const AUDIO_WAIT: Duration = Duration::from_secs(3);

/// A stream that starts with so much video and no audio has none. Longer than [`AUDIO_WAIT`], because
/// an Argus sends its video ahead of time.
pub(crate) const VIDEO_WITHOUT_AUDIO: Duration = Duration::from_secs(4);

/// One per camera and stream kind: audio can be missing from one of the streams. Each stream corrects
/// it.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum AudioPresence {
	#[default]
	Unknown,
	Present(AudioParams),
	Absent,
}

impl AudioPresence {
	pub fn params(&self) -> Option<AudioParams> {
		match self {
			AudioPresence::Present(audio) => Some(audio.clone()),
			AudioPresence::Unknown | AudioPresence::Absent => None,
		}
	}
}
