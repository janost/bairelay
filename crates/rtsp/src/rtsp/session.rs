pub fn random_hex_id() -> String {
	let bytes: [u8; 16] = rand::random();
	bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn ids_are_distinct_32_hex_chars() {
		let ids: std::collections::HashSet<_> = (0..100).map(|_| random_hex_id()).collect();
		assert_eq!(ids.len(), 100);
		for id in ids {
			assert_eq!(id.len(), 32, "{id}");
			assert!(id.chars().all(|c| c.is_ascii_hexdigit()), "{id}");
		}
	}
}
