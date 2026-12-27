use bairelay_neolink_core::bcudp::{
	model::{BcUdp, UdpDiscovery},
	xml::UdpXml,
};
use bytes::BytesMut;
use std::net::SocketAddr;
use tokio::net::UdpSocket;
use tracing::{debug, warn};

use crate::WakeServerError;

pub fn decode_discovery(buf: &[u8]) -> Result<(u32, UdpXml), WakeServerError> {
	let mut bm = BytesMut::from(buf);
	let pkt = BcUdp::deserialize(&mut bm)?;
	match pkt {
		BcUdp::Discovery(UdpDiscovery { tid, payload }) => Ok((tid, payload)),
		BcUdp::Ack(_) => Err(WakeServerError::UnexpectedPacketKind { kind: "Ack" }),
		BcUdp::Data(_) => Err(WakeServerError::UnexpectedPacketKind { kind: "Data" }),
	}
}

pub fn encode_discovery(tid: u32, payload: UdpXml) -> Result<Vec<u8>, WakeServerError> {
	let pkt = BcUdp::Discovery(UdpDiscovery { tid, payload });
	let buf = Vec::<u8>::new();
	let buf = pkt.serialize(buf)?;
	Ok(buf)
}

/// Without `known_uid` any host can ask, and a warning would be one per packet.
pub(crate) async fn send_reply(
	sock: &UdpSocket,
	dst: SocketAddr,
	tid: u32,
	payload: UdpXml,
	name: &'static str,
	known_uid: bool,
) {
	let bytes = match encode_discovery(tid, payload) {
		Ok(bytes) => bytes,
		Err(e) => return warn!(%dst, error = %e, "encode {name}"),
	};
	match sock.send_to(&bytes, dst).await {
		Ok(_) => debug!(%dst, "{name} ->"),
		Err(e) if !known_uid => debug!(%dst, error = %e, "send {name}"),
		Err(e) => warn!(%dst, error = %e, "send {name}"),
	}
}

pub fn random_sid() -> u32 {
	rand::random()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn decode_rejects_the_other_packet_kinds() {
		use bairelay_neolink_core::bcudp::model::{UdpAck, UdpData};
		let data = UdpData {
			connection_id: 7,
			packet_id: 1,
			payload: vec![0xab, 0xcd],
		};
		for (packet, name) in [
			(BcUdp::Ack(UdpAck::empty(7)), "Ack"),
			(BcUdp::Data(data), "Data"),
		] {
			let bytes = packet.serialize(Vec::new()).unwrap();
			let result = decode_discovery(&bytes);
			assert!(
				matches!(result, Err(WakeServerError::UnexpectedPacketKind { kind }) if kind == name),
				"{name}: {result:?}"
			);
		}
	}
}
