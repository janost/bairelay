use super::{crc::calc_crc, model::*, xml_crypto::encrypt};
use crate::Error;
use cookie_factory::SerializeFn;
use cookie_factory::bytes::*;
use cookie_factory::sequence::tuple;
use cookie_factory::{combinator::*, r#gen};
use log::error;
use std::io::Write;

impl BcUdp {
	/// Serialize this BcUdp packet to `buf`, returning the writer.
	pub fn serialize<W: Write>(&self, buf: W) -> Result<W, Error> {
		let (buf, _) = match &self {
			BcUdp::Discovery(payload) => {
				// Serialized here because the cookie-factory closures below cannot return a `quick_xml` error.
				let xml_bytes = payload.payload.serialize(vec![]).map_err(|e| {
					error!("UdpXml payload serialize failed: {e}");
					cookie_factory::GenError::CustomError(4)
				})?;
				let xml_payload = encrypt(payload.tid, &xml_bytes);
				r#gen(bcudp_disc(payload, &xml_payload), buf)?
			}
			BcUdp::Ack(payload) => r#gen(bcudp_ack(payload), buf)?,
			BcUdp::Data(payload) => r#gen(bcudp_data(payload), buf)?,
		};

		Ok(buf)
	}
}

fn bcudp_disc<'a, W: 'a + Write>(
	payload: &'a UdpDiscovery,
	xml_payload: &'a [u8],
) -> impl SerializeFn<W> + 'a {
	let checksum = calc_crc(xml_payload);
	tuple((
		le_u32(MAGIC_HEADER_UDP_NEGO),
		le_u32(xml_payload.len() as u32),
		le_u32(1),
		le_u32(payload.tid),
		le_u32(checksum),
		slice(xml_payload),
	))
}

fn bcudp_ack<'a, W: 'a + Write>(payload: &'a UdpAck) -> impl SerializeFn<W> + 'a {
	tuple((
		le_u32(MAGIC_HEADER_UDP_ACK),
		le_i32(payload.connection_id),
		le_u32(0),
		le_u32(payload.group_id),
		le_u32(payload.packet_id),
		le_u32(payload.recv_bytes_per_sec),
		le_u32(payload.payload.len() as u32),
		slice(&payload.payload),
	))
}

fn bcudp_data<'a, W: 'a + Write>(payload: &'a UdpData) -> impl SerializeFn<W> + 'a {
	tuple((
		le_u32(MAGIC_HEADER_UDP_DATA),
		le_i32(payload.connection_id),
		le_u32(0),
		le_u32(payload.packet_id),
		le_u32(payload.payload.len() as u32),
		slice(&payload.payload),
	))
}

#[cfg(test)]
mod tests {
	use crate::bcudp::model::*;
	use bytes::BytesMut;

	fn init() {
		crate::test_logs::init();
	}

	#[test]
	fn test_nego_disconnect() {
		init();

		let sample = include_bytes!("samples/udp_negotiate_disc.bin");

		let msg = BcUdp::deserialize(&mut BytesMut::from(&sample[..])).unwrap();
		let ser_buf: Vec<u8> = msg.serialize(vec![]).unwrap();
		let msg2 = BcUdp::deserialize(&mut BytesMut::from(ser_buf.as_slice())).unwrap();
		assert_eq!(msg, msg2);
		// The bytes differ from the sample: the camera formats its XML with other whitespace.
	}

	#[test]
	fn test_nego_cam_transmission() {
		init();

		let sample = include_bytes!("samples/udp_negotiate_camt.bin");

		let msg = BcUdp::deserialize(&mut BytesMut::from(&sample[..])).unwrap();
		let ser_buf = msg.serialize(vec![]).unwrap();
		let msg2 = BcUdp::deserialize(&mut BytesMut::from(ser_buf.as_slice())).unwrap();
		assert_eq!(msg, msg2);
	}

	#[test]
	fn test_nego_client_transmission() {
		init();

		let sample = include_bytes!("samples/udp_negotiate_clientt.bin");

		let msg = BcUdp::deserialize(&mut BytesMut::from(&sample[..])).unwrap();
		let ser_buf = msg.serialize(vec![]).unwrap();
		let msg2 = BcUdp::deserialize(&mut BytesMut::from(ser_buf.as_slice())).unwrap();
		assert_eq!(msg, msg2);
	}

	#[test]
	fn test_nego_cfm() {
		init();

		let sample = include_bytes!("samples/udp_negotiate_camcfm.bin");

		let msg = BcUdp::deserialize(&mut BytesMut::from(&sample[..])).unwrap();
		let ser_buf = msg.serialize(vec![]).unwrap();
		let msg2 = BcUdp::deserialize(&mut BytesMut::from(ser_buf.as_slice())).unwrap();
		assert_eq!(msg, msg2);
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
