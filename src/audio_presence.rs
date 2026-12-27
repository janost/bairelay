//! Whether a camera sends audio, so that a subscribe knows if a wait for the audio SDP can help.

use std::time::Duration;

/// An Argus sends audio in bursts up to 2 s apart.
pub(crate) const AUDIO_WAIT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioPresence {
	/// Nothing known yet.
	Unknown,
	/// Set by every audio packet and never taken back: audio may pause, or be missing from one of
	/// the streams.
	Present,
	/// None came at the startup wake. A subscribe then does not wait for audio.
	Absent,
}
