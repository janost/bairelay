use super::xml::*;

/// Top level udp packet
#[derive(Debug, PartialEq, Eq, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum BcUdp {
	/// Packet from the negotiate stage when connection info is exchanged
	Discovery(UdpDiscovery),
	/// Packet to acknowledge receipt of a data packet
	Ack(UdpAck),
	/// Packet containing the data (or part of the data) of a Bc packet
	Data(UdpData),
}

impl BcUdp {
	/// Gets a connection ID for any kind packet
	pub fn get_connection_id(&self) -> i32 {
		match self {
			Self::Discovery(_) => 0,
			Self::Ack(data) => data.connection_id,
			Self::Data(data) => data.connection_id,
		}
	}
}

/// Magic for the UDP Discovery packet
pub const MAGIC_HEADER_UDP_NEGO: u32 = 0x2a87cf3a;

/// The Discovery packet is sent and received to init a connection
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct UdpDiscovery {
	// Not kept: the magic, the payload size, 4 bytes that are always `01000000`, and the checksum.
	/// The transmission id is unique to a message and used as an encryption key
	pub tid: u32,
	/// The payload
	pub payload: UdpXml,
}

/// Magic for the UDP Ack packet
pub const MAGIC_HEADER_UDP_ACK: u32 = 0x2a87cf20;

/// Acknowledges [`UdpData`]; without it the camera sends the packet again
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct UdpAck {
	/// `cid` when received from the camera, `did` when sent to it. Signed, because Reolink's register
	/// server returns the same id as an i32 in its XML.
	pub connection_id: i32,
	/// 0 in a normal ack, -1 when no packet was received yet
	pub group_id: u32,
	/// The last packet up to which nothing is missing
	pub packet_id: u32,
	/// Bytes received in about the last second. The camera takes it as its bandwidth estimate, so a
	/// value that is too low throttles the stream.
	pub recv_bytes_per_sec: u32,
	/// One byte per packet after `packet_id`: 1 for received, 0 for missing
	pub payload: Vec<u8>,
}

impl UdpAck {
	/// The ack to send before any packet has arrived; it also sets `group_id`
	pub fn empty(connection_id: i32) -> Self {
		Self {
			connection_id,
			group_id: 0xffffffff,
			packet_id: 0xffffffff,
			recv_bytes_per_sec: 0x0,
			payload: vec![],
		}
	}
}

/// Magic for the UDP Data packet
pub const MAGIC_HEADER_UDP_DATA: u32 = 0x2a87cf10;

/// Contains the data of a [`crate::bc::model::Bc`] packet
#[derive(PartialEq, Eq, Clone)]
pub struct UdpData {
	/// `cid` when received from the camera, `did` when sent to it; see [`UdpAck::connection_id`]
	pub connection_id: i32,
	// Unknown 4 bytes always 0
	/// The ID of the data packet
	pub packet_id: u32,
	// Unknown 4 bytes always 0
	// 4 Byte payload size
	/// The payload
	pub payload: Vec<u8>,
}

impl std::fmt::Debug for UdpData {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_map()
			.entry(&"connection_id", &self.connection_id)
			.entry(&"packet_id", &self.packet_id)
			.entry(&"payload_len", &self.payload.len())
			.finish()
	}
}

#[cfg(test)]
mod model_unit_tests {
	use super::*;

	#[test]
	fn udp_data_debug_redacts_payload() {
		let d = UdpData {
			connection_id: 7,
			packet_id: 99,
			payload: vec![0xde, 0xad, 0xbe, 0xef, 0x01, 0x02],
		};
		let s = format!("{:?}", d);
		assert!(s.contains("connection_id"));
		assert!(s.contains("packet_id"));
		assert!(s.contains("payload_len"));
		assert!(s.contains('6'), "payload_len=6 should appear");
		assert!(!s.contains("de"), "raw payload bytes should not appear");
	}
}
