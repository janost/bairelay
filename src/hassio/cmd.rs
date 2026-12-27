use std::path::Path;

use crate::config::validate_config;
use crate::hassio::{merge, options};
use crate::oneshot::cloud_authorise::write_private;

pub fn run(
	options_json: &Path,
	overlay: Option<&Path>,
	mqtt_service: Option<&Path>,
	output: Option<&Path>,
) -> anyhow::Result<()> {
	let opts_src = std::fs::read_to_string(options_json)
		.map_err(|e| anyhow::anyhow!("read options.json at {}: {e}", options_json.display()))?;
	let opts: options::HassioOptions =
		serde_json::from_str(&opts_src).map_err(|e| anyhow::anyhow!("parse options.json: {e}"))?;

	let service_src = match mqtt_service {
		Some(p) => std::fs::read_to_string(p)
			.map_err(|e| anyhow::anyhow!("read MQTT service at {}: {e}", p.display()))?,
		None => String::new(),
	};
	let service = if service_src.is_empty() {
		options::MqttServiceFlags::default()
	} else {
		// Without the text of the error, which can quote the password.
		serde_json::from_str(&service_src)
			.map_err(|e| anyhow::anyhow!("parse MQTT service: column {}", e.column()))?
	};

	let base = options::build_base_config(&opts, &service);
	let overlay = overlay.filter(|p| p.exists());
	let overlay_src = match overlay {
		Some(p) => std::fs::read_to_string(p)
			.map_err(|e| anyhow::anyhow!("read overlay at {}: {e}", p.display()))?,
		None => String::new(),
	};
	let (table, config) = merge::merge(base, &overlay_src)
		.map_err(|e| anyhow::anyhow!("parse {}: {e}", overlay.unwrap_or(options_json).display()))?;
	validate_config(&config).map_err(|e| anyhow::anyhow!("merged config invalid: {e}"))?;

	let rendered = toml::to_string_pretty(&table)
		.map_err(|e| anyhow::anyhow!("serialise merged config: {e}"))?;
	match output {
		Some(p) => write_private(p, rendered.as_bytes())
			.map_err(|e| anyhow::anyhow!("write {}: {e}", p.display()))?,
		None => print!("{rendered}"),
	}
	Ok(())
}
