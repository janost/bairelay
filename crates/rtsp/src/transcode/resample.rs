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
	fn averages_sample_pairs() {
		for (case, input, output) in [
			(
				"average",
				&[1000i16, 3000, -1000, 5000][..],
				&[2000i16, 2000][..],
			),
			("odd length", &[1000, 3000, 500], &[2000]),
			("half rounds up", &[1, 2, -1, -2], &[2, -1]),
			("sum beyond i16", &[i16::MAX, i16::MAX], &[i16::MAX]),
		] {
			assert_eq!(decimate_16_to_8(input), output, "{case}");
		}
	}
}
