//! Whether a camera sends audio, so that a subscribe knows if it must wait for the audio SDP.

use bairelay_rtsp::codec::AudioCodec;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioPresence {
	/// Nothing known yet: a subscribe waits a short extra time for audio.
	Unknown,
	/// A subscribe waits for the audio SDP as well as the video.
	Present { codec: AudioCodec },
	/// None came in the startup window: a subscribe does not wait for audio.
	Absent,
}

impl AudioPresence {
	/// `Present` stays: audio may pause, and Reolink firmware does not change the codec mid-run.
	pub fn observed(self, codec: AudioCodec) -> Self {
		match self {
			AudioPresence::Unknown | AudioPresence::Absent => AudioPresence::Present { codec },
			AudioPresence::Present { .. } => self,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn unknown_observed_becomes_present() {
		let p = AudioPresence::Unknown.observed(AudioCodec::Aac);
		assert_eq!(
			p,
			AudioPresence::Present {
				codec: AudioCodec::Aac
			}
		);
	}

	#[test]
	fn absent_observed_upgrades_to_present() {
		let p = AudioPresence::Absent.observed(AudioCodec::G711Ulaw);
		assert_eq!(
			p,
			AudioPresence::Present {
				codec: AudioCodec::G711Ulaw
			},
		);
	}

	#[test]
	fn present_is_sticky_on_further_observations() {
		let start = AudioPresence::Present {
			codec: AudioCodec::Aac,
		};
		let after = start.observed(AudioCodec::G711Ulaw);
		assert_eq!(after, start, "first-observation wins");
	}
}
