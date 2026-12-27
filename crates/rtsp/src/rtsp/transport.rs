use thiserror::Error;

use super::strip_prefix_ignore_case;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportSpec {
	TcpInterleaved {
		channel_rtp: u8,
		channel_rtcp: u8,
	},
	UdpUnicast {
		client_rtp_port: u16,
		client_rtcp_port: u16,
	},
}

#[derive(Debug, Error)]
pub enum TransportError {
	#[error("unsupported transport: {0}")]
	Unsupported(String),
	#[error("malformed transport header: {0}")]
	Malformed(String),
}

/// Takes the first offer of the list that we support.
pub fn parse(value: &str, is_tls: bool) -> Result<TransportSpec, TransportError> {
	let mut quoted = false;
	value
		.split(|c| {
			quoted ^= c == '"';
			c == ',' && !quoted
		})
		.map(|offer| parse_offer(offer, is_tls))
		.reduce(Result::or)
		.expect("split yields at least one part")
}

fn parse_offer(offer: &str, is_tls: bool) -> Result<TransportSpec, TransportError> {
	let mut parts = offer.split(';').map(str::trim);
	let profile = parts.next().unwrap_or_default();
	let is_tcp = profile.eq_ignore_ascii_case("RTP/AVP/TCP");
	let is_udp =
		profile.eq_ignore_ascii_case("RTP/AVP") || profile.eq_ignore_ascii_case("RTP/AVP/UDP");
	if !is_tcp && !is_udp {
		return Err(TransportError::Unsupported(profile.to_string()));
	}
	// The packets would leave the TLS connection in clear text. Players try TCP after a 461.
	if is_udp && is_tls {
		return Err(TransportError::Unsupported("UDP on the TLS port".into()));
	}

	let mut interleaved: Option<(u8, u8)> = None;
	let mut client_port: Option<(u16, u16)> = None;

	for part in parts {
		if part.eq_ignore_ascii_case("multicast") {
			return Err(TransportError::Unsupported("multicast".into()));
		} else if let Some(rest) = strip_prefix_ignore_case(part, "interleaved=") {
			interleaved = Some(parse_range_u8(rest)?);
		} else if let Some(rest) = strip_prefix_ignore_case(part, "client_port=") {
			client_port = Some(parse_range_u16(rest)?);
		}
		// ignore ssrc, mode, etc.
	}

	if is_tcp {
		let (channel_rtp, channel_rtcp) = interleaved
			.ok_or_else(|| TransportError::Malformed("TCP without interleaved".into()))?;
		return Ok(TransportSpec::TcpInterleaved {
			channel_rtp,
			channel_rtcp,
		});
	}
	let (client_rtp_port, client_rtcp_port) =
		client_port.ok_or_else(|| TransportError::Malformed("UDP without client_port".into()))?;
	Ok(TransportSpec::UdpUnicast {
		client_rtp_port,
		client_rtcp_port,
	})
}

/// ffmpeg and other strict clients rely on the `ssrc` (RFC 2326 §12.39).
pub fn build_tcp_response(channel_rtp: u8, channel_rtcp: u8, ssrc: u32) -> String {
	format!("RTP/AVP/TCP;unicast;interleaved={channel_rtp}-{channel_rtcp};ssrc={ssrc:08X}")
}

pub fn build_udp_response(
	client_rtp: u16,
	client_rtcp: u16,
	server_rtp: u16,
	server_rtcp: u16,
	ssrc: u32,
) -> String {
	format!(
		"RTP/AVP;unicast;client_port={client_rtp}-{client_rtcp};\
		 server_port={server_rtp}-{server_rtcp};ssrc={ssrc:08X}"
	)
}

fn parse_range_u8(s: &str) -> Result<(u8, u8), TransportError> {
	let (a, b) = s
		.split_once('-')
		.ok_or_else(|| TransportError::Malformed(format!("not a range: {s}")))?;
	let a: u8 = a
		.trim()
		.parse()
		.map_err(|e| TransportError::Malformed(format!("bad u8: {e}")))?;
	let b: u8 = b
		.trim()
		.parse()
		.map_err(|e| TransportError::Malformed(format!("bad u8: {e}")))?;
	Ok((a, b))
}

fn parse_range_u16(s: &str) -> Result<(u16, u16), TransportError> {
	let (a, b) = s
		.split_once('-')
		.ok_or_else(|| TransportError::Malformed(format!("not a range: {s}")))?;
	let a: u16 = a
		.trim()
		.parse()
		.map_err(|e| TransportError::Malformed(format!("bad u16: {e}")))?;
	let b: u16 = b
		.trim()
		.parse()
		.map_err(|e| TransportError::Malformed(format!("bad u16: {e}")))?;
	Ok((a, b))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn parses_supported_transports() {
		let tcp = |channel_rtp, channel_rtcp| TransportSpec::TcpInterleaved {
			channel_rtp,
			channel_rtcp,
		};
		let udp = TransportSpec::UdpUnicast {
			client_rtp_port: 5000,
			client_rtcp_port: 5001,
		};
		let udp_or_tcp =
			"RTP/AVP;unicast;client_port=5000-5001,RTP/AVP/TCP;unicast;interleaved=0-1";
		for (header, is_tls, spec) in [
			("RTP/AVP/TCP;unicast;interleaved=0-1", false, tcp(0, 1)),
			(
				"RTP/AVP/TCP;unicast;interleaved=2-3;ssrc=ABCDEF",
				false,
				tcp(2, 3),
			),
			(
				"RTP/AVP/TCP;unicast;mode=\"PLAY,RECORD\";interleaved=0-1",
				false,
				tcp(0, 1),
			),
			("RTP/AVP;unicast;client_port=5000-5001", false, udp.clone()),
			(
				"RTP/AVP/UDP;unicast;client_port=5000-5001",
				false,
				udp.clone(),
			),
			// The example of RFC 2326 §12.39 with our port numbers.
			(
				"RTP/AVP;multicast;ttl=127;mode=\"PLAY\", RTP/AVP;unicast;client_port=5000-5001;mode=\"PLAY\"",
				false,
				udp.clone(),
			),
			(udp_or_tcp, false, udp),
			(udp_or_tcp, true, tcp(0, 1)),
		] {
			assert_eq!(parse(header, is_tls).unwrap(), spec, "{header}");
		}
	}

	#[test]
	fn rejects_unsupported_transports() {
		for header in [
			"SRTP/AVP;unicast;client_port=5000-5001",
			"RTP/AVP;multicast;client_port=5000-5001",
			"RTP/AVP/TCP;unicast",
			"RTP/AVP;unicast",
		] {
			assert!(parse(header, false).is_err(), "{header}");
		}
	}

	#[test]
	fn builds_response_formats() {
		assert_eq!(
			build_tcp_response(0, 1, 0xDEADBEEF),
			"RTP/AVP/TCP;unicast;interleaved=0-1;ssrc=DEADBEEF"
		);
		assert_eq!(
			build_udp_response(5000, 5001, 40000, 40001, 0x01020304),
			"RTP/AVP;unicast;client_port=5000-5001;\
			 server_port=40000-40001;ssrc=01020304"
		);
	}
}
