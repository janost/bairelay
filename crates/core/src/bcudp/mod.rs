//! The UDP transport: discovery packets set up the connection, data packets carry a stream of Bc
//! bytes (one Bc packet can span several), acks list what arrived.

pub(crate) mod codex;
mod crc;
/// Functions to deserialize udp packets
pub mod de;
/// Contains the model describing the top level structures
pub mod model;
/// Functions to serialize udp packets
pub mod ser;
/// Contains the udp related xml payloads
pub mod xml;
mod xml_crypto;

#[cfg(test)]
mod model_tests;
