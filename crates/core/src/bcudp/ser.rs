use super::{crc::calc_crc, model::*, xml_crypto::encrypt};
use crate::Error;
use bytes::BufMut;

impl BcUdp {
	/// Appends this packet to `buf` and returns it
	pub fn serialize(&self, mut buf: Vec<u8>) -> Result<Vec<u8>, Error> {
		match self {
			BcUdp::Discovery(packet) => {
				let xml = packet.payload.serialize(vec![]);
				let xml = xml.map_err(|e| Error::Encode(format!("UDP XML: {e}")))?;
				let payload = encrypt(packet.tid, &xml);
				buf.put_u32_le(MAGIC_HEADER_UDP_NEGO);
				buf.put_u32_le(payload.len() as u32);
				buf.put_u32_le(1);
				buf.put_u32_le(packet.tid);
				buf.put_u32_le(calc_crc(&payload));
				buf.put_slice(&payload);
			}
			BcUdp::Ack(packet) => {
				buf.put_u32_le(MAGIC_HEADER_UDP_ACK);
				buf.put_i32_le(packet.connection_id);
				buf.put_u32_le(0);
				buf.put_u32_le(packet.group_id);
				buf.put_u32_le(packet.packet_id);
				buf.put_u32_le(packet.recv_bytes_per_sec);
				buf.put_u32_le(packet.payload.len() as u32);
				buf.put_slice(&packet.payload);
			}
			BcUdp::Data(packet) => {
				buf.put_u32_le(MAGIC_HEADER_UDP_DATA);
				buf.put_i32_le(packet.connection_id);
				buf.put_u32_le(0);
				buf.put_u32_le(packet.packet_id);
				buf.put_u32_le(packet.payload.len() as u32);
				buf.put_slice(&packet.payload);
			}
		}
		Ok(buf)
	}
}

#[cfg(test)]
mod tests {
	use crate::bcudp::model::*;
	use bytes::BytesMut;

	fn init() {
		crate::test_logs::init();
	}

	#[test]
	fn test_ack() {
		init();

		let sample = include_bytes!("samples/udp_ack.bin");

		let msg = BcUdp::deserialize(&mut BytesMut::from(&sample[..])).unwrap();
		let ser_buf = msg.serialize(vec![]).unwrap();
		let msg2 = BcUdp::deserialize(&mut BytesMut::from(ser_buf.as_slice())).unwrap();
		assert_eq!(msg, msg2);
		assert_eq!(&sample[..], ser_buf.as_slice());
	}

	#[test]
	fn test_data() {
		init();

		let sample = include_bytes!("samples/udp_data.bin");

		let msg = BcUdp::deserialize(&mut BytesMut::from(&sample[..])).unwrap();
		let ser_buf = msg.serialize(vec![]).unwrap();
		let msg2 = BcUdp::deserialize(&mut BytesMut::from(ser_buf.as_slice())).unwrap();
		assert_eq!(msg, msg2);
		assert_eq!(&sample[..], ser_buf.as_slice());
	}
}
