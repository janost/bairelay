pub const G711_PAYLOAD_TYPE: u8 = 0;

const BIAS: i16 = 0x84;
const CLIP: i16 = 32635;

pub fn encode_sample(pcm: i16) -> u8 {
	let mut sample = pcm;
	let sign = if sample < 0 {
		sample = -sample.max(-CLIP);
		0x80u8
	} else {
		sample = sample.min(CLIP);
		0x00u8
	};
	let biased = sample.saturating_add(BIAS);
	let exponent = log2_exp(biased as u16);
	let mantissa = ((biased >> (exponent + 3)) & 0x0F) as u8;
	let ulaw = sign | (exponent << 4) | mantissa;
	!ulaw
}

fn log2_exp(biased: u16) -> u8 {
	let mut exp = 7u8;
	let mut val = biased;
	while exp > 0 && val & 0x4000 == 0 {
		val <<= 1;
		exp -= 1;
	}
	exp
}

pub fn encode(pcm: &[i16]) -> Vec<u8> {
	pcm.iter().map(|&s| encode_sample(s)).collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	fn decode_sample(ulaw: u8) -> i16 {
		let u = !ulaw;
		let sign = u & 0x80;
		let exponent = (u >> 4) & 0x07;
		let mantissa = u & 0x0F;
		let magnitude =
			((mantissa as i32) << (exponent + 3)) + (BIAS as i32) * (1 << exponent) - BIAS as i32;
		let s = magnitude.clamp(i16::MIN as i32, i16::MAX as i32) as i16;
		if sign != 0 { -s } else { s }
	}

	#[test]
	fn full_scale_round_trips() {
		for pcm in [32000, -32000] {
			let decoded = decode_sample(encode_sample(pcm));
			assert!((decoded - pcm).abs() < 800, "{pcm} became {decoded}");
		}
	}

	#[test]
	fn known_ulaw_zero_is_0xff() {
		assert_eq!(encode_sample(0), 0xFF);
	}

	#[test]
	fn encode_matches_decode_for_all_ulaw_bytes() {
		// 0x7F (+0) and 0xFF (-0) both decode to 0, which encodes to 0xFF.
		for ulaw in 0u8..=255 {
			let pcm = decode_sample(ulaw);
			let reenc = encode_sample(pcm);
			if ulaw == 0x7F {
				assert_eq!(reenc, 0xFF, "±0 collision: 0x7F should fold to 0xFF");
				continue;
			}
			assert_eq!(reenc, ulaw, "ulaw {:#x} → pcm {} → {:#x}", ulaw, pcm, reenc);
		}
	}
}
