//! A Baichuan message is a 20 or 24 byte header, an optional `<Extension>` XML and a payload:
//! XML, or bcmedia bytes for video and talk.

/// Contains the structure of the messages such as headers and payloads
pub mod model;

/// Contains code related to the deserialisation of the bc packets
pub mod de;
/// `Contains code related to the serialisation of the bc packets
pub mod ser;
/// Contains the structs for the know xmls of payloads and extension
pub mod xml;

/// Contains the encryption protocols
pub mod crypto;

pub(crate) mod codex;

#[cfg(test)]
mod model_tests;
#[cfg(test)]
mod xml_tests;
