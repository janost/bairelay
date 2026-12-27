use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PreviewState {
	Live,
	Connecting,
	/// Disconnected on purpose, after the grace period.
	Sleeping,
}

impl PreviewState {
	pub fn caption(&self) -> Option<&'static str> {
		match self {
			PreviewState::Live => None,
			PreviewState::Connecting => Some("CONNECTING"),
			PreviewState::Sleeping => Some("SLEEPING"),
		}
	}
}
