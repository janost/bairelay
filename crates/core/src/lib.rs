#![warn(unused_crate_dependencies)]
#![warn(missing_docs)]
#![cfg_attr(test, allow(clippy::disallowed_methods))]
//! Client library for Reolink cameras; start at [`bc_protocol::BcCamera`].

pub mod bc;
/// Contains high level interfaces for the camera
pub mod bc_protocol;
/// Contains low level structures and formats for the media substream
pub mod bcmedia;
pub mod bcudp;
pub mod cloud;
pub mod ha_webhook;
pub mod redact;

pub use bc_protocol::Error;

pub(crate) use bc_protocol::{Credentials, Result};

pub(crate) type NomErrorType<'a> = nom_language::error::VerboseError<&'a [u8]>;

#[cfg(test)]
mod test_logs;

#[cfg(test)]
mod xml_corpus_tests;

/// Public shims over the `pub(crate)` parsers for the out-of-tree fuzz harness.
#[cfg(feature = "fuzz-api")]
pub mod fuzz_api {
	use bytes::BytesMut;

	/// Drive `Bc::deserialize` without encryption.
	pub fn parse_bc(input: &[u8]) -> Result<crate::bc::model::Bc, crate::Error> {
		let ctx = crate::bc::model::BcContext::new_with_encryption(
			crate::bc::crypto::EncryptionProtocol::Unencrypted,
		);
		let mut buf = BytesMut::from(input);
		crate::bc::model::Bc::deserialize(&ctx, &mut buf)
	}

	/// Drive `BcXml::try_parse`.
	pub fn parse_bc_xml(input: &[u8]) -> Result<crate::bc::xml::BcXml, quick_xml::de::DeError> {
		crate::bc::xml::BcXml::try_parse(input)
	}

	pub use crate::bc_protocol::connection::udpsource::{REORDER_CAP, UdpFlowState};
	pub use crate::bcudp::model::{UdpAck, UdpData};
	pub use crate::ha_webhook::{
		HttpRequestError, MAX_BODY_BYTES, MAX_HEADER_BYTES, WebhookEvent, alarm_events_from_xml,
		parse_http_request, parse_webhook_body,
	};

	/// Drive `UdpFlowState` with operations decoded from `data` and check its bounds.
	/// Input is cut to 8 KiB: `sent` is unbounded without acks and would run out of memory.
	pub fn flow_state_drive_arbitrary(data: &[u8]) {
		let data = &data[..data.len().min(8 * 1024)];
		let mut s = UdpFlowState::new(0xABCD, 0x1234);
		let mut now = tokio::time::Instant::now();
		let mut p = 0;
		while p < data.len() {
			let tag = data[p];
			p += 1;
			now += std::time::Duration::from_millis(u64::from(tag >> 2) * 16);
			match tag % 4 {
				0 => {
					if data.len() - p < 5 {
						break;
					}
					let packet_id =
						u32::from_le_bytes([data[p], data[p + 1], data[p + 2], data[p + 3]]);
					let payload_len = data[p + 4] as usize;
					p += 5;
					let _ = s.handle_data(
						UdpData {
							connection_id: 0xABCD,
							packet_id,
							payload: vec![tag; payload_len.min(64)],
						},
						now,
					);
				}
				1 => {
					if data.len() - p < 5 {
						break;
					}
					let pkt = u32::from_le_bytes([data[p], data[p + 1], data[p + 2], data[p + 3]]);
					let plen = data[p + 4] as usize;
					p += 5;
					let payload_len = plen.min(data.len().saturating_sub(p));
					let payload: Vec<u8> = data[p..p + payload_len].to_vec();
					p += payload_len;
					s.handle_ack(UdpAck {
						connection_id: 0x1234,
						packet_id: pkt,
						group_id: 0,
						recv_bytes_per_sec: 0,
						payload,
					});
				}
				2 => {
					if data.len() - p < 1 {
						break;
					}
					let n = data[p] as usize;
					p += 1;
					let take = n.min(data.len().saturating_sub(p)).min(4096);
					let _ = s.enqueue_send(&data[p..p + take]);
					p += take;
				}
				_ => {
					let _ = s.drain_contiguous(now);
					let _ = s.build_send_ack();
				}
			}
			assert!(s.received_len() <= REORDER_CAP);
		}
	}
}

/// Offline decoder for BcUdp sessions captured with tcpdump, used by
/// `tests/scripts/decode-bc-pcap`.
#[cfg(feature = "pcap-decode-api")]
pub mod pcap_decode_api {
	use bytes::BytesMut;
	use std::collections::BTreeMap;

	use crate::bc::crypto::EncryptionProtocol;
	use crate::bc::model::{Bc, BcBody, BcContext, BcMeta, ModernMsg};
	use crate::bc::xml::{BcPayloads, BcXml, Encryption};
	use crate::bcudp::model::BcUdp;

	pub use crate::Error;
	pub use crate::bc::model::{Bc as BcMessage, BcMeta as BcMessageMeta};
	pub use crate::bc::xml::BcXml as DecodedXml;
	pub use crate::bc_protocol::Credentials;
	pub use crate::bcudp::model::{UdpAck, UdpData, UdpDiscovery};

	/// Source of a UDP datagram in a captured session.
	#[derive(Debug, Clone, Copy, PartialEq, Eq)]
	pub enum Direction {
		/// Client to camera (operator software → camera).
		ClientToCamera,
		/// Camera to client (camera → operator software).
		CameraToClient,
	}

	struct DirState {
		next_packet_id: Option<u32>,
		pending: BTreeMap<u32, Vec<u8>>,
		bc_buf: BytesMut,
	}

	impl DirState {
		fn new() -> Self {
			Self {
				next_packet_id: None,
				pending: BTreeMap::new(),
				bc_buf: BytesMut::new(),
			}
		}

		fn feed(&mut self, data: UdpData) {
			let id = data.packet_id;
			// A capture can start mid-session, and cameras do not always start at 0.
			let next = *self.next_packet_id.get_or_insert(id);
			if id < next {
				return; // late duplicate / retransmit, ignore
			}
			self.pending.insert(id, data.payload);
			while let Some(payload) = self.pending.remove(&self.next_packet_id.unwrap()) {
				self.bc_buf.extend_from_slice(&payload);
				let cur = self.next_packet_id.unwrap();
				self.next_packet_id = Some(cur.wrapping_add(1));
			}
		}
	}

	/// One captured BcUdp session; both directions share the encryption state.
	pub struct Session {
		ctx: BcContext,
		c2d: DirState,
		d2c: DirState,
	}

	/// One decoded Bc message.
	#[derive(Debug)]
	pub struct DecodedMessage {
		/// Direction the message travelled.
		pub direction: Direction,
		/// The decoded Bc message (header + decrypted XML / binary body).
		pub bc: BcMessage,
		/// `FullAes` only: a binary payload decrypted on the guess that it is ciphertext. Control
		/// replies encrypt it without an `<encryptLen>` marker, video chunks leave it plain.
		pub manually_decrypted_binary: Option<Vec<u8>>,
	}

	impl Session {
		/// A session decoder with the camera's credentials, from which the AES key is derived.
		pub fn new(creds: Credentials) -> Self {
			let mut ctx = BcContext::new(creds);
			// Trace prints of the raw XML are the only view of fields that `BcXml` drops on parse.
			ctx.debug_on();
			Self {
				ctx,
				c2d: DirState::new(),
				d2c: DirState::new(),
			}
		}

		/// Feed one captured UDP datagram. `on_msg` runs once per message before the next is
		/// decoded, so a caller that captures the `log::trace!` output can match it to the message.
		pub fn feed_datagram<F>(
			&mut self,
			direction: Direction,
			datagram: &[u8],
			on_msg: F,
		) -> Result<(), Error>
		where
			F: FnMut(DecodedMessage),
		{
			let mut buf = BytesMut::from(datagram);
			let bcudp = match BcUdp::deserialize(&mut buf) {
				Ok(b) => b,
				Err(Error::NomIncomplete(_)) => return Ok(()),
				Err(e) => return Err(e),
			};

			match bcudp {
				BcUdp::Data(data) => {
					match direction {
						Direction::ClientToCamera => self.c2d.feed(data),
						Direction::CameraToClient => self.d2c.feed(data),
					}
					return self.drain(direction, on_msg);
				}
				BcUdp::Discovery(_) | BcUdp::Ack(_) => {}
			}
			Ok(())
		}

		/// Repeats the login negotiation and the binary mode bookkeeping of `BcCodex`.
		fn drain<F>(&mut self, direction: Direction, mut on_msg: F) -> Result<(), Error>
		where
			F: FnMut(DecodedMessage),
		{
			let dir_state = match direction {
				Direction::ClientToCamera => &mut self.c2d,
				Direction::CameraToClient => &mut self.d2c,
			};
			loop {
				match Bc::deserialize(&self.ctx, &mut dir_state.bc_buf) {
					Ok(bc) => {
						if let Bc {
							meta:
								BcMeta {
									msg_id: 1,
									response_code,
									..
								},
							body:
								BcBody::ModernMsg(ModernMsg {
									payload:
										Some(BcPayloads::BcXml(BcXml {
											encryption: Some(Encryption { ref nonce, .. }),
											..
										})),
									..
								}),
						} = bc
							&& response_code >> 8 == 0xdd
						{
							let kind = (response_code & 0xff) as u8;
							let new_proto = match kind {
								0x00 => EncryptionProtocol::Unencrypted,
								0x01 => EncryptionProtocol::BCEncrypt,
								0x02 => {
									EncryptionProtocol::aes(self.ctx.credentials.make_aeskey(nonce))
								}
								0x12 => EncryptionProtocol::full_aes(
									self.ctx.credentials.make_aeskey(nonce),
								),
								other => {
									return Err(Error::UnknownEncryption(other as usize));
								}
							};
							self.ctx.set_encrypted(new_proto);
						}

						if let BcBody::ModernMsg(ModernMsg {
							extension:
								Some(crate::bc::xml::Extension {
									binary_data: Some(on_off),
									..
								}),
							..
						}) = bc.body
						{
							if on_off == 0 {
								self.ctx.binary_off(bc.meta.msg_id, bc.meta.msg_num);
							} else {
								self.ctx.binary_on(bc.meta.msg_id, bc.meta.msg_num);
							}
						}

						let manually_decrypted_binary =
							match (&self.ctx.encryption_protocol, &bc.body) {
								(
									EncryptionProtocol::FullAes(_),
									BcBody::ModernMsg(ModernMsg {
										payload: Some(BcPayloads::Binary(bytes)),
										..
									}),
								) => Some(
									self.ctx
										.encryption_protocol
										.decrypt(bc.meta.channel_id as u32, bytes.as_slice()),
								),
								_ => None,
							};
						on_msg(DecodedMessage {
							direction,
							bc,
							manually_decrypted_binary,
						});
					}
					Err(Error::NomIncomplete(_)) => break,
					Err(e) => return Err(e),
				}
			}
			Ok(())
		}

		/// Feed raw TCP payload bytes of one direction: over TCP, Bc frames have no BcUdp wrapper.
		pub fn feed_tcp_payload<F>(
			&mut self,
			direction: Direction,
			payload: &[u8],
			on_msg: F,
		) -> Result<(), Error>
		where
			F: FnMut(DecodedMessage),
		{
			match direction {
				Direction::ClientToCamera => self.c2d.bc_buf.extend_from_slice(payload),
				Direction::CameraToClient => self.d2c.bc_buf.extend_from_slice(payload),
			}
			self.drain(direction, on_msg)
		}
	}
}
