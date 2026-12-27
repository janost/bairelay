use crate::Error;
use serde::de::{DeserializeOwned, Deserializer, MapAccess, Visitor};
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};
use std::fmt;

const TEXT: &str = "$text";

/// A settings block as the camera sent it. A SET replaces the whole block on the camera, so we change
/// single elements in it and send back all others, also those that we do not know.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Settings {
	text: String,
	/// In the order of the camera; the name of an attribute starts with `@`
	children: Vec<(String, Settings)>,
}

impl Settings {
	/// The text of the element `name`
	pub(crate) fn text(&self, name: &str) -> Option<&str> {
		let (_, child) = self.children.iter().find(|(n, _)| n == name)?;
		Some(&child.text)
	}

	/// Changes the text of the element `name`, or adds the element at the end
	pub(crate) fn set(&mut self, name: &str, text: impl ToString) {
		let known = self.children.iter().position(|(n, _)| n == name);
		let at = known.unwrap_or_else(|| {
			self.children.push((name.to_string(), Settings::default()));
			self.children.len() - 1
		});
		self.children[at].1.text = text.to_string();
	}

	pub(crate) fn remove(&mut self, name: &str) {
		self.children.retain(|(n, _)| n != name);
	}

	/// Reads the elements that `T` has
	pub(crate) fn read<T: DeserializeOwned>(&self) -> Result<T, Error> {
		let xml = quick_xml::se::to_string_with_root("settings", self);
		xml.ok()
			.and_then(|xml| quick_xml::de::from_str(&xml).ok())
			.ok_or_else(|| {
				// Without the parse error: it quotes the value.
				log::warn!("Unable to read the settings {self:?} of the camera");
				Error::Other("a setting of the camera has an unexpected value")
			})
	}
}

/// Names only: a block that we do not know in full can hold a secret.
impl fmt::Debug for Settings {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_set()
			.entries(self.children.iter().map(|(name, _)| name))
			.finish()
	}
}

impl<'de> Deserialize<'de> for Settings {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		struct Element;

		impl<'de> Visitor<'de> for Element {
			type Value = Settings;

			fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
				f.write_str("an XML element")
			}

			// The value of an attribute
			fn visit_str<E>(self, text: &str) -> Result<Settings, E> {
				Ok(Settings {
					text: text.to_string(),
					children: Vec::new(),
				})
			}

			fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Settings, A::Error> {
				let mut element = Settings::default();
				while let Some(name) = map.next_key::<String>()? {
					if name == TEXT {
						element.text = map.next_value()?;
					} else {
						element.children.push((name, map.next_value()?));
					}
				}
				Ok(element)
			}
		}

		deserializer.deserialize_any(Element)
	}
}

impl Serialize for Settings {
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		if self.children.is_empty() {
			return serializer.serialize_str(&self.text);
		}
		let mut map = serializer.serialize_map(None)?;
		for (name, child) in &self.children {
			map.serialize_entry(name, child)?;
		}
		if !self.text.is_empty() {
			map.serialize_entry(TEXT, &self.text)?;
		}
		map.end()
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc::xml::HttpPort;

	#[test]
	fn a_change_leaves_the_rest_of_the_block_alone() {
		let xml = concat!(
			r#"<LedState version="1.1" note="&lt;1&gt;"><state min="1">auto</state><empty/>"#,
			r#"<name> A &amp; B </name><list><item id="1"><x>1</x></item><item/></list>"#,
			"<state>second</state></LedState>"
		);
		let mut block: Settings = quick_xml::de::from_str(xml).unwrap();
		let write =
			|block: &Settings| quick_xml::se::to_string_with_root("LedState", block).unwrap();
		assert_eq!(write(&block), xml);

		block.set("state", "open");
		block.remove("empty");
		block.set("new", 5);
		let want = xml
			.replace("auto", "open")
			.replace("<empty/>", "")
			.replace("</LedState>", "<new>5</new></LedState>");
		assert_eq!(write(&block), want);
	}

	#[test]
	fn debug_and_a_failed_read_hide_the_values() {
		let xml = "<HttpPort><httpPort>hunter2</httpPort><ap><psk>hunter2</psk></ap></HttpPort>";
		let block: Settings = quick_xml::de::from_str(xml).unwrap();
		assert_eq!(format!("{block:?}"), r#"{"httpPort", "ap"}"#);
		let (read, logs) = crate::test_logs::capture(|| block.read::<HttpPort>());
		assert!(read.is_err());
		assert!(
			logs.contains("httpPort") && !logs.contains("hunter2"),
			"{logs}"
		);
	}
}
