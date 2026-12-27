// Finds keys that were renamed or removed. A new key that the sample lacks goes unnoticed.
#[test]
fn sample_config_parses_and_validates() {
	let path = concat!(env!("CARGO_MANIFEST_DIR"), "/sample_config.toml");
	let src = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {}", path, e));
	let cfg =
		bairelay::config::parse_config(&src).unwrap_or_else(|e| panic!("parse {}: {}", path, e));
	bairelay::config::validate_config(&cfg).unwrap_or_else(|e| panic!("validate {}: {}", path, e));
	assert!(
		cfg.cameras.len() >= 2,
		"sample should keep ≥2 uncommented camera blocks; got {}",
		cfg.cameras.len(),
	);
}
