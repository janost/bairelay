#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AiObject {
	Person,
	Vehicle,
	Animal,
	Face,
	Package,
}

impl AiObject {
	pub const ALL: [AiObject; 5] = [
		AiObject::Person,
		AiObject::Vehicle,
		AiObject::Animal,
		AiObject::Face,
		AiObject::Package,
	];

	/// Part of topics and Home Assistant unique ids, so a change breaks existing entities.
	pub fn topic_name(self) -> &'static str {
		match self {
			AiObject::Person => "person",
			AiObject::Vehicle => "vehicle",
			AiObject::Animal => "animal",
			AiObject::Face => "face",
			AiObject::Package => "package",
		}
	}

	pub fn display_name(self) -> &'static str {
		match self {
			AiObject::Person => "Person",
			AiObject::Vehicle => "Vehicle",
			AiObject::Animal => "Animal",
			AiObject::Face => "Face",
			AiObject::Package => "Package",
		}
	}

	pub fn icon(self) -> &'static str {
		match self {
			AiObject::Person => "mdi:account",
			AiObject::Vehicle => "mdi:car",
			AiObject::Animal => "mdi:paw",
			AiObject::Face => "mdi:face-recognition",
			AiObject::Package => "mdi:package-variant-closed",
		}
	}

	pub fn device_class(self) -> &'static str {
		match self {
			AiObject::Package => "presence",
			_ => "motion",
		}
	}

	pub fn is_doorbell_only(self) -> bool {
		matches!(self, AiObject::Face | AiObject::Package)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn topic_names_match_spec() {
		let names: Vec<_> = AiObject::ALL.iter().map(|o| o.topic_name()).collect();
		assert_eq!(names, ["person", "vehicle", "animal", "face", "package"]);
	}

	#[test]
	fn only_face_and_package_are_doorbell_only() {
		let only: Vec<_> = AiObject::ALL
			.into_iter()
			.filter(|o| o.is_doorbell_only())
			.collect();
		assert_eq!(only, [AiObject::Face, AiObject::Package]);
	}
}
