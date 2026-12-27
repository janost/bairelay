/// Averages sample pairs. This is no real low-pass: sound above 4 kHz aliases into the result,
/// which is good enough for speech. An odd last sample is dropped.
pub fn decimate_16_to_8(pcm_16k: &[i16]) -> Vec<i16> {
	let (pairs, _odd) = pcm_16k.as_chunks::<2>();
	pairs
		.iter()
		.map(|&[a, b]| {
			let avg = (a as i32 + b as i32 + 1) >> 1;
			avg as i16
		})
		.collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn output_length_is_half_of_input() {
		let input = vec![100i16; 320];
		let output = decimate_16_to_8(&input);
		assert_eq!(output.len(), 160);
	}

	#[test]
	fn constant_signal_preserved() {
		let input = vec![1000i16; 100];
		let output = decimate_16_to_8(&input);
		for &s in &output {
			assert_eq!(s, 1000);
		}
	}

	#[test]
	fn averages_adjacent_samples() {
		let input = &[1000i16, 3000, -1000, 5000];
		let output = decimate_16_to_8(input);
		assert_eq!(output, vec![2000, 2000]);
	}

	#[test]
	fn odd_length_drops_trailing_sample() {
		let input = &[1000i16, 3000, 500];
		let output = decimate_16_to_8(input);
		assert_eq!(output, vec![2000]);
	}

	#[test]
	fn rounds_half_up_symmetrically_around_zero() {
		let input = &[1i16, 2, -1, -2];
		let output = decimate_16_to_8(input);
		assert_eq!(output, vec![2, -1]);
	}
}
