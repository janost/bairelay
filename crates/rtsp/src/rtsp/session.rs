pub fn random_hex_id() -> String {
	let bytes: [u8; 16] = rand::random();
	bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn id_is_32_hex_chars() {
		let id = random_hex_id();
		assert_eq!(id.len(), 32);
		assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
	}

	#[test]
	fn ids_are_distinct() {
		let ids: std::collections::HashSet<_> = (0..100).map(|_| random_hex_id()).collect();
		assert_eq!(ids.len(), 100);
	}
}
