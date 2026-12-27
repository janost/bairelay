use std::net::IpAddr;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::codec::aac::AAC_PAYLOAD_TYPE;
use crate::codec::g711::G711_PAYLOAD_TYPE;
use crate::codec::{AudioCodec, VIDEO_PAYLOAD_TYPE, VideoCodec};

#[derive(Clone)]
pub struct SdpParams {
	pub session_name: String,
	pub video: Option<VideoParams>,
	pub audio: Option<AudioParams>,
}

#[derive(Clone)]
pub struct VideoParams {
	pub codec: VideoCodec,
	/// Without start code, like `pps` and `vps`.
	pub sps: Vec<u8>,
	pub pps: Vec<u8>,
	/// H.265 only.
	pub vps: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AudioParams {
	pub codec: AudioCodec,
	pub sample_rate: u32,
	pub channels: u8,
	/// AudioSpecificConfig, AAC only.
	pub asc_hex: Option<String>,
}

/// Track IDs count from 0 in the order video, audio. `session_id` is not the RTSP session ID.
pub fn build(params: &SdpParams, server_ip: IpAddr, session_id: u64) -> String {
	let addrtype = if server_ip.is_ipv6() { "IP6" } else { "IP4" };
	let mut s = String::new();
	s.push_str("v=0\r\n");
	s.push_str(&format!("o=- {session_id} 1 IN {addrtype} {server_ip}\r\n"));
	s.push_str(&format!("s={}\r\n", params.session_name));
	s.push_str(&format!("c=IN {addrtype} {server_ip}\r\n"));
	s.push_str("t=0 0\r\n");
	s.push_str("a=control:*\r\n");
	s.push_str("a=range:npt=now-\r\n");

	let mut track_id = 0;

	if let Some(v) = &params.video {
		append_video(&mut s, v, track_id);
		track_id += 1;
	}
	if let Some(a) = &params.audio {
		// mpeg4-generic requires `config=`; an AAC track without an
		// AudioSpecificConfig would be undecodable, so leave it out.
		if a.codec != AudioCodec::Aac || a.asc_hex.is_some() {
			append_audio(&mut s, a, track_id);
		}
	}

	s
}

fn append_video(s: &mut String, v: &VideoParams, track_id: u32) {
	const PT: u8 = VIDEO_PAYLOAD_TYPE;
	s.push_str(&format!("m=video 0 RTP/AVP {PT}\r\n"));
	match v.codec {
		VideoCodec::H264 => {
			s.push_str(&format!("a=rtpmap:{PT} H264/90000\r\n"));
			let sps_b64 = BASE64.encode(&v.sps);
			let pps_b64 = BASE64.encode(&v.pps);
			// The SPS comes from the camera and can be too short.
			let profile = match v.sps[..] {
				[_, a, b, c, ..] => format!("{a:02x}{b:02x}{c:02x}"),
				_ => "000000".to_string(),
			};
			s.push_str(&format!(
				"a=fmtp:{PT} packetization-mode=1;profile-level-id={profile};sprop-parameter-sets={sps_b64},{pps_b64}\r\n"
			));
		}
		VideoCodec::H265 => {
			s.push_str(&format!("a=rtpmap:{PT} H265/90000\r\n"));
			let sps_b64 = BASE64.encode(&v.sps);
			let pps_b64 = BASE64.encode(&v.pps);
			let vps_b64 = v.vps.as_ref().map(|b| BASE64.encode(b)).unwrap_or_default();
			s.push_str(&format!(
				"a=fmtp:{PT} sprop-vps={vps_b64};sprop-sps={sps_b64};sprop-pps={pps_b64}\r\n"
			));
		}
	}
	s.push_str(&format!("a=control:trackID={}\r\n", track_id));
}

fn append_audio(s: &mut String, a: &AudioParams, track_id: u32) {
	let pt = match a.codec {
		AudioCodec::Aac => AAC_PAYLOAD_TYPE,
		AudioCodec::G711Ulaw => G711_PAYLOAD_TYPE,
	};
	s.push_str(&format!("m=audio 0 RTP/AVP {pt}\r\n"));
	match a.codec {
		AudioCodec::Aac => {
			s.push_str(&format!(
				"a=rtpmap:{pt} mpeg4-generic/{}/{}\r\n",
				a.sample_rate, a.channels
			));
			let asc = a.asc_hex.as_deref().unwrap_or_default();
			s.push_str(&format!(
				"a=fmtp:{pt} streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3;config={asc}\r\n"
			));
		}
		AudioCodec::G711Ulaw => {
			// Optional for the static payload type 0.
			s.push_str(&format!("a=rtpmap:{pt} PCMU/8000\r\n"));
		}
	}
	s.push_str(&format!("a=control:trackID={}\r\n", track_id));
}

#[cfg(test)]
mod tests {
	use super::*;
	use sdp_types::Session;

	fn sample_video_h264() -> VideoParams {
		VideoParams {
			codec: VideoCodec::H264,
			sps: vec![0x67, 0x42, 0x00, 0x1f],
			pps: vec![0x68, 0xce, 0x38, 0x80],
			vps: None,
		}
	}

	fn sample_audio_aac() -> AudioParams {
		AudioParams {
			codec: AudioCodec::Aac,
			sample_rate: 16000,
			channels: 1,
			asc_hex: Some("1408".into()),
		}
	}

	fn sample_audio_g711() -> AudioParams {
		AudioParams {
			codec: AudioCodec::G711Ulaw,
			sample_rate: 8000,
			channels: 1,
			asc_hex: None,
		}
	}

	fn build_for(ip: &str, video: VideoParams, audio: Option<AudioParams>) -> String {
		let params = SdpParams {
			session_name: "cam1".into(),
			video: Some(video),
			audio,
		};
		build(&params, ip.parse().unwrap(), 7)
	}

	#[test]
	fn h264_and_aac_sdp_text() {
		let sdp = build_for("192.168.1.5", sample_video_h264(), Some(sample_audio_aac()));
		let expected = [
			"v=0",
			"o=- 7 1 IN IP4 192.168.1.5",
			"s=cam1",
			"c=IN IP4 192.168.1.5",
			"t=0 0",
			"a=control:*",
			"a=range:npt=now-",
			"m=video 0 RTP/AVP 96",
			"a=rtpmap:96 H264/90000",
			"a=fmtp:96 packetization-mode=1;profile-level-id=42001f;sprop-parameter-sets=Z0IAHw==,aM44gA==",
			"a=control:trackID=0",
			"m=audio 0 RTP/AVP 97",
			"a=rtpmap:97 mpeg4-generic/16000/1",
			"a=fmtp:97 streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3;config=1408",
			"a=control:trackID=1",
			"",
		];
		assert_eq!(sdp, expected.join("\r\n"));
		let s = Session::parse(sdp.as_bytes()).expect("valid SDP");
		assert_eq!(s.medias.len(), 2);
	}

	#[test]
	fn a_short_sps_gives_a_zero_profile() {
		for sps in [vec![], vec![0x67, 0x42, 0x00]] {
			let video = VideoParams {
				sps,
				..sample_video_h264()
			};
			let sdp = build_for("127.0.0.1", video, None);
			assert!(sdp.contains(";profile-level-id=000000;"), "{sdp}");
		}
	}

	#[test]
	fn g711_sdp_uses_static_payload_type_0() {
		let sdp = build_for("127.0.0.1", sample_video_h264(), Some(sample_audio_g711()));
		assert!(sdp.contains("m=audio 0 RTP/AVP 0\r\n"), "{sdp}");
		assert!(sdp.contains("a=rtpmap:0 PCMU/8000\r\n"), "{sdp}");
	}

	#[test]
	fn h265_sdp_includes_vps_sps_pps() {
		let video = VideoParams {
			codec: VideoCodec::H265,
			vps: Some(vec![0x40, 0x01]),
			sps: vec![0x42, 0x01],
			pps: vec![0x44, 0x01],
		};
		let sdp = build_for("127.0.0.1", video, None);
		assert!(sdp.contains("a=rtpmap:96 H265/90000\r\n"), "{sdp}");
		let fmtp = "a=fmtp:96 sprop-vps=QAE=;sprop-sps=QgE=;sprop-pps=RAE=\r\n";
		assert!(sdp.contains(fmtp), "{sdp}");
	}

	#[test]
	fn ipv6_server_ip_uses_ip6_addrtype() {
		let sdp = build_for("fd00::5", sample_video_h264(), None);
		assert!(sdp.contains("o=- 7 1 IN IP6 fd00::5\r\n"), "{sdp}");
		assert!(sdp.contains("c=IN IP6 fd00::5\r\n"), "{sdp}");
		Session::parse(sdp.as_bytes()).expect("valid SDP");
	}

	#[test]
	fn aac_without_config_is_omitted() {
		let audio = AudioParams {
			asc_hex: None,
			..sample_audio_aac()
		};
		let sdp = build_for("127.0.0.1", sample_video_h264(), Some(audio));
		assert!(!sdp.contains("m=audio"), "{sdp}");
	}
}
