use bytes::BytesMut;

use super::crc::calc_crc;
use super::model::*;
use super::xml::*;

fn roundtrip(msg: &BcUdp) {
	let bytes = msg.serialize(Vec::<u8>::new()).expect("serialize");
	let mut buf = BytesMut::from(bytes.as_slice());
	let decoded = BcUdp::deserialize(&mut buf).expect("deserialize roundtripped BcUdp");
	assert_eq!(*msg, decoded, "round-trip mismatch");
	assert!(
		buf.is_empty(),
		"buffer not fully consumed, {} bytes remain",
		buf.len()
	);
}

fn ip_port(ip: &str, port: u16) -> IpPort {
	IpPort {
		ip: ip.into(),
		port,
	}
}

#[derive(PartialEq)]
enum Way {
	/// We send exactly this
	Sent,
	/// We only read it
	Read,
}
use Way::{Read, Sent};

/// (direction, where the XML comes from, the XML, the message)
type Row = (Way, &'static str, &'static str, UdpXml);

/// The tags are the protocol: the other side ignores a message with a wrong one. So the XML must not
/// come from our own writer; a row without another source says so.
#[test]
fn udp_messages_match_the_captured_xml() {
	let camera = || ip_port("192.168.1.100", 57933);
	let camera_outside = || ip_port("203.0.113.45", 57933);
	let server = |port| ip_port("198.51.100.10", port);
	let rows: &[Row] = &[
		(
			Sent,
			"tests/scripts/cloud-login-verify.py, with false for its 0",
			"<P2P><C2D_C><uid>9527000XXXXXXXXX</uid><cli><port>3000</port></cli><cid>82000</cid>
			<mtu>1350</mtu><debug>false</debug><p>MAC</p><lver>3</lver></C2D_C></P2P>",
			UdpXml::C2dC(C2dC {
				uid: "9527000XXXXXXXXX".into(),
				cli: ClientList { port: 3000 },
				cid: 82000,
				mtu: 1350,
				debug: false,
				os: "MAC".into(),
				lver: 3,
			}),
		),
		(
			Sent,
			"the row above without lver, which only sigV3 needs",
			"<P2P><C2D_C><uid>9527000XXXXXXXXX</uid><cli><port>3000</port></cli><cid>82000</cid>
			<mtu>1350</mtu><debug>false</debug><p>MAC</p></C2D_C></P2P>",
			UdpXml::C2dC(C2dC {
				uid: "9527000XXXXXXXXX".into(),
				cli: ClientList { port: 3000 },
				cid: 82000,
				mtu: 1350,
				debug: false,
				os: "MAC".into(),
				lver: 0,
			}),
		),
		(
			Read,
			"capture of an Argus 3",
			"<P2P>
			<D2C_C_R>
			<timer>
			<def>3000</def>
			<hb>20000</hb>
			<hbt>60000</hbt>
			</timer>
			<rsp>0</rsp>
			<cid>-376737975</cid>
			<did>49</did>
			</D2C_C_R>
			</P2P>",
			UdpXml::D2cCr(D2cCr {
				rsp: 0,
				cid: -376737975,
				did: 49,
				pl: None,
				nc: None,
			}),
		),
		(
			Read,
			"tests/scripts/cloud-login-verify.py reads nc and pl",
			"<P2P><D2C_C_R><rsp>0</rsp><cid>49374</cid><did>49</did><nc>-1700607721</nc>
			<pl>V=1;C=1,P2=v3,P6=1000;</pl></D2C_C_R></P2P>",
			UdpXml::D2cCr(D2cCr {
				rsp: 0,
				cid: 49374,
				did: 49,
				pl: Some("V=1;C=1,P2=v3,P6=1000;".into()),
				nc: Some(-1700607721),
			}),
		),
		(
			Read,
			"capture",
			"<P2P>
			<D2C_T>
			<sid>495151439</sid>
			<conn>map</conn>
			<cid>254000</cid>
			<did>735</did>
			</D2C_T>
			</P2P>",
			UdpXml::D2cT(D2cT {
				sid: 495151439,
				conn: "map".into(),
				cid: 254000,
				did: 735,
			}),
		),
		(
			Sent,
			"capture",
			"<P2P>
			<C2D_A>
			<sid>495151439</sid>
			<conn>map</conn>
			<cid>254000</cid>
			<did>735</did>
			<mtu>1350</mtu>
			</C2D_A>
			</P2P>",
			UdpXml::C2dA(C2dA {
				sid: 495151439,
				conn: "map".into(),
				cid: 254000,
				did: 735,
				mtu: 1350,
			}),
		),
		(
			Read,
			"capture",
			"<P2P>
			<D2C_CFM>
			<sid>495151439</sid>
			<conn>map</conn>
			<rsp>0</rsp>
			<cid>254000</cid>
			<did>735</did>
			<time_r>55607</time_r>
			</D2C_CFM>
			</P2P>",
			UdpXml::D2cCfm(D2cCfm {
				sid: 495151439,
				conn: "map".into(),
				rsp: 0,
				cid: 254000,
				did: 735,
			}),
		),
		(
			Sent,
			"capture",
			"<P2P>
			<C2R_CFM>
			<sid>495151439</sid>
			<conn>map</conn>
			<rsp>0</rsp>
			<cid>254000</cid>
			<did>735</did>
			</C2R_CFM>
			</P2P>",
			UdpXml::C2rCfm(C2rCfm {
				sid: 495151439,
				conn: "map".into(),
				rsp: 0,
				cid: 254000,
				did: 735,
			}),
		),
		(
			Sent,
			"capture",
			"<P2P>
			<C2D_T>
			<sid>526020041</sid>
			<conn>relay</conn>
			<cid>38000</cid>
			<mtu>1350</mtu>
			</C2D_T>
			</P2P>",
			UdpXml::C2dT(C2dT {
				sid: 526020041,
				conn: "relay".into(),
				cid: 38000,
				mtu: 1350,
			}),
		),
		(
			Sent,
			"samples/udp_negotiate_disc.bin",
			"<P2P>
			<C2D_DISC>
			<cid>82000</cid>
			<did>80</did>
			</C2D_DISC>
			</P2P>",
			UdpXml::C2dDisc(C2dDisc {
				cid: 82000,
				did: 80,
			}),
		),
		(
			Sent,
			"no capture: it keeps the sessions with real cameras alive",
			"<P2P><C2D_HB><cid>82000</cid><did>80</did></C2D_HB></P2P>",
			UdpXml::C2dHb(C2dHb {
				cid: 82000,
				did: 80,
			}),
		),
		(
			Read,
			"no capture",
			"<P2P><D2C_HB><cid>82000</cid><did>80</did></D2C_HB></P2P>",
			UdpXml::D2cHb(D2cHb {
				cid: 82000,
				did: 80,
			}),
		),
		(
			Read,
			"no capture",
			"<P2P><D2C_DISC><cid>82000</cid><did>80</did></D2C_DISC></P2P>",
			UdpXml::D2cDisc(D2cDisc {
				cid: 82000,
				did: 80,
			}),
		),
		(
			Read,
			"no capture",
			"<P2P><R2C_DISC><sid>495151439</sid></R2C_DISC></P2P>",
			UdpXml::R2cDisc(R2cDisc { sid: 495151439 }),
		),
		(
			Sent,
			"capture",
			"<P2P>
			<C2M_Q>
			<uid>9527000XXXXXXXXX</uid>
			<p>MAC</p>
			</C2M_Q>
			</P2P>",
			UdpXml::C2mQ(C2mQ {
				uid: "9527000XXXXXXXXX".into(),
				os: "MAC".into(),
			}),
		),
		(
			Read,
			"capture of Reolink's server",
			"<P2P><M2C_Q_R><reg><ip>198.51.100.10</ip><port>58200</port></reg>
			<relay><ip>198.51.100.10</ip><port>58100</port></relay>
			<log><ip>198.51.100.10</ip><port>57850</port></log>
			<t><ip>198.51.100.10</ip><port>9996</port></t><timer/><retry/><mtu>1350</mtu>
			<debug>251658240</debug><ac>-1700607721</ac><rsp>0</rsp></M2C_Q_R></P2P>",
			UdpXml::M2cQr(M2cQr {
				reg: Some(server(58200)),
				relay: Some(server(58100)),
				log: Some(server(57850)),
				t: Some(server(9996)),
			}),
		),
		(
			Sent,
			"docs/cloud-interception.md I.5 step 3",
			"<P2P><M2C_Q_R><reg><ip>198.51.100.10</ip><port>58200</port></reg>
			<relay><ip>198.51.100.10</ip><port>58201</port></relay>
			<log><ip>198.51.100.10</ip><port>58202</port></log>
			<t><ip>198.51.100.10</ip><port>58203</port></t></M2C_Q_R></P2P>",
			UdpXml::M2cQr(M2cQr {
				reg: Some(server(58200)),
				relay: Some(server(58201)),
				log: Some(server(58202)),
				t: Some(server(58203)),
			}),
		),
		(
			Sent,
			"the capture below, with false for its debug",
			"<P2P><C2R_C><uid>9527000XXXXXXXXX</uid><cli><ip>192.0.2.10</ip><port>12254</port></cli>
			<relay><ip>198.51.100.10</ip><port>58100</port></relay><cid>254000</cid>
			<debug>false</debug><family>4</family><p>MAC</p><r>3</r></C2R_C></P2P>",
			c2r_c(),
		),
		(
			Read,
			"capture",
			"<P2P>
			<C2R_C>
			<uid>9527000XXXXXXXXX</uid>
			<cli>
			<ip>192.0.2.10</ip>
			<port>12254</port>
			</cli>
			<relay>
			<ip>198.51.100.10</ip>
			<port>58100</port>
			</relay>
			<cid>254000</cid>
			<debug>251658240</debug>
			<family>4</family>
			<p>MAC</p>
			<r>3</r>
			</C2R_C>
			</P2P>",
			c2r_c(),
		),
		(
			Read,
			"capture of Reolink's server",
			"<P2P><R2C_C_R><dmap><ip>203.0.113.45</ip><port>57933</port></dmap>
			<dev><ip>192.168.1.100</ip><port>57933</port></dev>
			<relay><ip>198.51.100.10</ip><port>51134</port></relay>
			<relayt><ip>198.51.100.10</ip><port>9997</port></relayt><nat>NULL</nat>
			<sid>495151439</sid><rsp>0</rsp><ac>495151439</ac></R2C_C_R></P2P>",
			UdpXml::R2cCr(R2cCr {
				dev: Some(camera()),
				dmap: Some(camera_outside()),
				relay: Some(server(51134)),
				relayt: Some(server(9997)),
				nat: "NULL".into(),
				sid: Some(495151439),
				rsp: 0,
				ac: 495151439,
			}),
		),
		(
			Sent,
			"docs/cloud-interception.md I.5 step 6",
			"<P2P><R2C_C_R><dev><ip>192.168.1.100</ip><port>57933</port></dev>
			<dmap><ip>203.0.113.45</ip><port>57933</port></dmap>
			<relay><ip>198.51.100.10</ip><port>58200</port></relay><nat>NULL</nat>
			<sid>495151439</sid><rsp>0</rsp><ac>0</ac></R2C_C_R></P2P>",
			UdpXml::R2cCr(R2cCr {
				dev: Some(camera()),
				dmap: Some(camera_outside()),
				relay: Some(server(58200)),
				relayt: None,
				nat: "NULL".into(),
				sid: Some(495151439),
				rsp: 0,
				ac: 0,
			}),
		),
		(
			Read,
			"capture of Reolink's server",
			"<P2P><R2C_T><dev><ip>192.168.1.100</ip><port>57933</port></dev><dmap>
			<ip>203.0.113.45</ip><port>57933</port></dmap><sid>495151439</sid><cid>254000</cid>
			<rsp>0</rsp></R2C_T></P2P>",
			UdpXml::R2cT(R2cT {
				dmap: Some(camera_outside()),
				dev: Some(camera()),
				cid: 254000,
				sid: 495151439,
			}),
		),
		(
			Read,
			"docs/cloud-interception.md I.4 step 2",
			"<P2P><D2M_Q><uid>9527000XXXXXXXXX0123</uid><r>2</r></D2M_Q></P2P>",
			UdpXml::D2mQ(D2mQ {
				uid: "9527000XXXXXXXXX0123".into(),
				revision: Some(2),
			}),
		),
		(
			// Cameras ignore a reply with another order or shape, and ask again every 20 s.
			Sent,
			"docs/cloud-interception.md I.4 step 3",
			"<P2P><M2D_Q_R><reg><ip>198.51.100.10</ip><port>58200</port></reg>
			<log><ip>198.51.100.10</ip><port>57850</port></log><timer/><retry/><rsp>0</rsp>
			<token>1</token><ac>2</ac></M2D_Q_R></P2P>",
			UdpXml::M2dQr(M2dQr {
				reg: server(58200),
				log: server(57850),
				timer: EmptyTag::default(),
				retry: EmptyTag::default(),
				rsp: 0,
				token: 1,
				ac: 2,
			}),
		),
		(
			Read,
			"docs/cloud-interception.md I.4 step 4",
			"<P2P><D2R_R><uid>9527000XXXXXXXXX0123</uid><token>1</token><r>2</r></D2R_R></P2P>",
			UdpXml::D2rR(D2rR {
				uid: "9527000XXXXXXXXX0123".into(),
				token: 1,
			}),
		),
		(
			Sent,
			"docs/cloud-interception.md I.4 step 5",
			"<P2P><R2D_R_R><rsp>-4</rsp><ac>2</ac></R2D_R_R></P2P>",
			UdpXml::R2dRr(R2dRr { rsp: -4, ac: 2 }),
		),
		(
			Read,
			"docs/cloud-interception.md I.4 step 6",
			"<P2P><D2R_HB><uid>9527000XXXXXXXXX0123</uid><dev><ip>10.0.0.91</ip><port>10177</port>
			</dev><needrsp>1</needrsp><token>1770434238</token></D2R_HB></P2P>",
			UdpXml::D2rHb(D2rHb {
				uid: "9527000XXXXXXXXX0123".into(),
				needrsp: Some(1),
				token: 1770434238,
			}),
		),
		(
			Sent,
			"docs/cloud-interception.md I.4 step 7",
			"<P2P><R2D_HB_R><rsp>0</rsp><time_t>1772993748</time_t><timer><hb>20000</hb></timer>
			</R2D_HB_R></P2P>",
			UdpXml::R2dHbr(R2dHbr {
				rsp: 0,
				time_t: 1772993748,
				timer: HbTimer { hb: 20000 },
			}),
		),
		(
			Sent,
			"docs/cloud-interception.md I.5 step 5",
			"<P2P><R2D_C><cli><ip>10.0.0.170</ip><port>10739</port></cli>
			<cmap><ip>203.0.113.45</ip><port>10740</port></cmap>
			<relay><ip>198.51.100.10</ip><port>58200</port></relay><sid>95196080</sid>
			<cid>330001</cid></R2D_C></P2P>",
			UdpXml::R2dC(R2dC {
				cli: ip_port("10.0.0.170", 10739),
				cmap: ip_port("203.0.113.45", 10740),
				relay: server(58200),
				sid: 95196080,
				cid: 330001,
			}),
		),
		(
			Sent,
			"docs/cloud-interception.md I.5 step 7, in the order that we write",
			"<P2P><R2C_T><dmap><ip>203.0.113.45</ip><port>57933</port></dmap>
			<dev><ip>192.168.1.100</ip><port>57933</port></dev><cid>254000</cid>
			<sid>495151439</sid></R2C_T></P2P>",
			UdpXml::R2cT(R2cT {
				dmap: Some(camera_outside()),
				dev: Some(camera()),
				cid: 254000,
				sid: 495151439,
			}),
		),
		(
			Read,
			"docs/cloud-interception.md I.5 step 8",
			"<P2P><D2R_C_R><sid>95196080</sid><dev><ip>10.0.0.91</ip><port>10177</port></dev>
			<rsp>0</rsp></D2R_C_R></P2P>",
			UdpXml::D2rCr(D2rCr {
				sid: 95196080,
				rsp: 0,
			}),
		),
		(
			Read,
			"capture, with fewer statistics",
			"<P2P><D2R_DISC><sid>95196080</sid><time><query>0</query><setup>0</setup><conn>7493</conn>
			</time><conn>local</conn><rsp>0</rsp><did>743</did><send><spd>0</spd><cnt>0</cnt></send>
			<recv><spd>0</spd><cnt>0</cnt></recv></D2R_DISC></P2P>",
			UdpXml::D2rDisc(D2rDisc { sid: 95196080 }),
		),
		(
			Sent,
			"docs/cloud-interception.md I.5, below the steps",
			"<P2P><R2D_DC_R><sid>95196080</sid><rsp>0</rsp></R2D_DC_R></P2P>",
			UdpXml::R2dDcr(R2dDcr {
				sid: 95196080,
				rsp: 0,
			}),
		),
	];
	for (way, source, xml, message) in rows {
		let read =
			UdpXml::try_parse(xml.as_bytes()).unwrap_or_else(|e| panic!("{source}: {e}\n{xml}"));
		assert_eq!(read, *message, "{source}");
		if *way == Sent {
			let written = String::from_utf8(message.serialize(vec![]).unwrap()).unwrap();
			let without_whitespace: String = xml.split_whitespace().collect();
			assert_eq!(written, without_whitespace, "{source}");
		}
	}
}

fn c2r_c() -> UdpXml {
	UdpXml::C2rC(C2rC {
		uid: "9527000XXXXXXXXX".into(),
		cli: ip_port("192.0.2.10", 12254),
		relay: ip_port("198.51.100.10", 58100),
		cid: 254000,
		debug: false,
		family: 4,
		os: "MAC".into(),
		revision: Some(3),
	})
}

/// From a capture of a real P2P server, with documentation addresses in place of the public ones.
#[test]
fn discovery_decodes_real_pcap_r2d_c() {
	#[rustfmt::skip]
	let raw: &[u8] = &[
		0x3a, 0xcf, 0x87, 0x2a, 0x14, 0x01, 0x00, 0x00,
		0x01, 0x00, 0x00, 0x00, 0xeb, 0x3f, 0x61, 0x02,
		0x7b, 0x0d, 0xf4, 0xa6,
		0x0a, 0x2c, 0xbc, 0x71, 0x46, 0x83, 0x9f, 0x6e,
		0x72, 0x31, 0x3b, 0x04, 0x79, 0xc0, 0xbe, 0xed,
		0x28, 0x66, 0xc9, 0xf8, 0xfd, 0x06, 0x11, 0x9a,
		0xb1, 0x10, 0xe5, 0xbd, 0xbe, 0x2b, 0x7a, 0x2b,
		0x01, 0x4c, 0xb2, 0x0e, 0x11, 0xcf, 0xf3, 0x60,
		0x46, 0x01, 0x0a, 0x4e, 0x7b, 0x92, 0xe2, 0xb3,
		0x25, 0x63, 0x9c, 0xa7, 0xb3, 0x58, 0x5a, 0xdc,
		0xa1, 0x1d, 0xfc, 0xe6, 0xfc, 0x7a, 0x6a, 0x26,
		0x55, 0x11, 0xef, 0x51, 0x46, 0x83, 0xa4, 0x2c,
		0x08, 0x5f, 0x41, 0x02, 0x6b, 0x96, 0xe3, 0xaa,
		0x27, 0x6a, 0x90, 0xa6, 0xf2, 0x0b, 0x07, 0xc1,
		0xef, 0x1f, 0xef, 0xf5, 0xff, 0x61, 0x20, 0x24,
		0x07, 0x4c, 0xb9, 0x12, 0x41, 0x83, 0xe2, 0x2c,
		0x59, 0x1c, 0x0c, 0x04, 0x79, 0x8c, 0xb1, 0xe9,
		0x77, 0x2a, 0x9e, 0xb4, 0xb1, 0x52, 0x44, 0xc9,
		0xe6, 0x1f, 0xef, 0xec, 0xe0, 0x2d, 0x65, 0x23,
		0x0e, 0x52, 0xbb, 0x10, 0x56, 0x8e, 0xfd, 0x6c,
		0x18, 0x5f, 0x48, 0x06, 0x6a, 0xca, 0xa2, 0xba,
		0x2a, 0x2a, 0xcf, 0xfa, 0xb7, 0x09, 0x1d, 0x9c,
		0xab, 0x19, 0xe4, 0xb9, 0xbf, 0x63, 0x3b, 0x68,
		0x42, 0x42, 0xb2, 0x0e, 0x0a, 0xda, 0xa1, 0x3d,
		0x4f, 0x50, 0x44, 0x49, 0x2c, 0xc7, 0xec, 0xbd,
		0x23, 0x6b, 0x99, 0xbe, 0xf3, 0x0f, 0x18, 0x94,
		0xb0, 0x52, 0xba, 0xe1, 0xae, 0x2f, 0x37, 0x73,
		0x52, 0x42, 0xbd, 0x12, 0x48, 0x8f, 0xfd, 0x6d,
		0x0a, 0x41, 0x1b, 0x53, 0x21, 0x9d, 0xee, 0xe0,
		0x73, 0x38, 0xd5, 0xef, 0xfd, 0x05, 0x1d, 0x99,
		0xa9, 0x14, 0xeb, 0xb7, 0xa4, 0x23, 0x68, 0x35,
		0x52, 0x19, 0xec, 0x54, 0x1f, 0x81, 0xf1, 0x32,
		0x57, 0x1a, 0x46, 0x74, 0x10, 0xef, 0x9e, 0xb8,
		0x39, 0x34, 0xc1, 0xfc, 0xfd, 0x0b, 0x49, 0xcb,
		0xa1, 0x18, 0xe6, 0xb4, 0xa9, 0x25, 0x64, 0x22,
		0x06, 0x40, 0xa1, 0x40, 0x1b, 0x81, 0xf1, 0x73,
		0x64, 0x5c, 0x3c, 0x65, 0x06, 0x9d, 0xee, 0xab,
		0x46, 0x68, 0xf0, 0xb6,
	];
	let mut buf = bytes::BytesMut::from(raw);
	let pkt = BcUdp::deserialize(&mut buf).expect("decode real pcap packet");
	match pkt {
		BcUdp::Discovery(disc) => {
			assert_eq!(disc.tid, 0x02613feb);
			match disc.payload {
				UdpXml::R2dC(c) => {
					assert_eq!(c.sid, 95196080);
					assert_eq!(c.cid, 330001);
					assert!(!c.cli.ip.is_empty());
					assert_eq!(c.cli.port, 10739);
				}
				other => panic!("expected R2dC, got {other:?}"),
			}
		}
		other => panic!("expected Discovery, got {other:?}"),
	}
}

#[test]
fn bcudp_ack_empty_roundtrip() {
	roundtrip(&BcUdp::Ack(UdpAck::empty(82000)));
}

#[test]
fn bcudp_ack_with_payload_roundtrip() {
	roundtrip(&BcUdp::Ack(UdpAck {
		connection_id: 82000,
		group_id: 0,
		packet_id: 2439,
		recv_bytes_per_sec: 54785,
		payload: vec![0x00, 0x01, 0x01, 0x01, 0x01],
	}));
}

#[test]
fn bcudp_data_roundtrip_preserves_payload() {
	let payload = (0u8..=255).cycle().take(1000).collect::<Vec<u8>>();
	roundtrip(&BcUdp::Data(UdpData {
		connection_id: 82000,
		packet_id: 2439,
		payload: payload.clone(),
	}));
}

#[test]
fn bcudp_data_empty_payload_roundtrip() {
	roundtrip(&BcUdp::Data(UdpData {
		connection_id: 82000,
		packet_id: 0,
		payload: vec![],
	}));
}

#[test]
fn bcudp_bad_magic_rejected() {
	let bytes = 0xdeadbeefu32.to_le_bytes().to_vec();
	let mut buf = BytesMut::from(bytes.as_slice());
	let result = BcUdp::deserialize(&mut buf);
	match result {
		Err(_) => {}
		Ok(f) => panic!("expected Err for bad magic, got Ok({f:?})"),
	}
}

#[test]
fn bcudp_empty_buffer_rejected() {
	let mut buf = BytesMut::new();
	let result = BcUdp::deserialize(&mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for empty buf, got {other:?}"),
	}
}

#[test]
fn bcudp_short_header_rejected() {
	let mut buf = BytesMut::from(&[0x3a, 0xcf, 0x87][..]);
	let result = BcUdp::deserialize(&mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for short header, got {other:?}"),
	}
}

#[test]
fn bcudp_short_ack_body_rejected() {
	let mut buf = BytesMut::new();
	buf.extend_from_slice(&MAGIC_HEADER_UDP_ACK.to_le_bytes());
	buf.extend_from_slice(&[0u8; 8]);
	let result = BcUdp::deserialize(&mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for short ack body, got {other:?}"),
	}
}

#[test]
fn bcudp_short_data_body_rejected() {
	let mut buf = BytesMut::new();
	buf.extend_from_slice(&MAGIC_HEADER_UDP_DATA.to_le_bytes());
	buf.extend_from_slice(&[0u8; 4]);
	let result = BcUdp::deserialize(&mut buf);
	match result {
		Err(crate::Error::NomIncomplete(_)) => {}
		other => panic!("expected NomIncomplete for short data body, got {other:?}"),
	}
}

#[test]
fn bcudp_crc_is_stable_for_same_input() {
	assert_eq!(calc_crc(b""), calc_crc(b""));
	assert_eq!(calc_crc(b"hello world"), calc_crc(b"hello world"));
}

#[test]
fn bcudp_crc_differs_for_different_input() {
	let a = calc_crc(b"hello");
	let b = calc_crc(b"hellp");
	assert_ne!(a, b, "crc must distinguish single-byte flips");
}

#[test]
fn bcudp_crc_empty_input_is_zero() {
	assert_eq!(calc_crc(b""), 0);
}
