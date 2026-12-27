use bairelay::cli::Cli;
use bairelay::hassio::merge::merge;
use bairelay::hassio::options::{MqttServiceFlags, build_base_config};
use bairelay_mqtt::parse_control_message;
use clap::Parser;
use std::{collections::BTreeSet, fs, path::Path};

/// File, line and text of each fenced block in `lang` that the operator docs hold.
fn blocks(lang: &str) -> Vec<(String, String)> {
	let root = Path::new(env!("CARGO_MANIFEST_DIR"));
	let docs = fs::read_dir(root.join("docs"))
		.unwrap()
		.map(|e| e.unwrap().path());
	let files = docs.chain([root.join("README.md"), root.join("hassio/bairelay/DOCS.md")]);
	let mut out = Vec::new();
	for file in files.filter(|f| f.extension().is_some_and(|e| e == "md")) {
		let text = fs::read_to_string(&file).unwrap();
		let mut block: Option<(String, String)> = None;
		for (i, line) in text.lines().enumerate() {
			match &mut block {
				Some(b) if line.trim() == "```" => {
					out.push((b.0.clone(), b.1.clone()));
					block = None;
				}
				Some(b) => b.1 += &format!("{}\n", line.trim()),
				None if line.trim() == format!("```{lang}") => {
					block = Some((format!("{}:{}", file.display(), i + 1), String::new()))
				}
				None => {}
			}
		}
	}
	out
}

/// The text as the add-on's config.toml, so that a fragment may leave out what the form gives.
fn parse_overlay(text: &str) -> Result<(), String> {
	let form = serde_json::from_str("{}").unwrap();
	let service = MqttServiceFlags {
		host: Some("core-mosquitto".into()),
		..Default::default()
	};
	merge(build_base_config(&form, &service), text).map(drop)
}

#[test]
fn config_examples_parse() {
	let mut bad: Vec<_> = blocks("toml")
		.into_iter()
		.filter_map(|(at, text)| Some(format!("{at}: {}", parse_overlay(&text).err()?)))
		.collect();
	let template = include_str!("../../hassio/bairelay/rootfs/usr/share/bairelay/template.toml");
	let example = |l: &str| {
		let l = l.strip_prefix('#')?.trim_start();
		let key = l
			.split_once(" = ")
			.is_some_and(|(k, _)| !k.trim().contains(' '));
		(key || l.starts_with(['[', ']', '"'])).then(|| l.to_string())
	};
	let on: Vec<_> = template
		.lines()
		.map(|l| example(l).unwrap_or_default())
		.collect();
	if let Err(e) = parse_overlay(&on.join("\n")) {
		bad.push(format!("template.toml: {e}"));
	}
	assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn command_examples_parse() {
	let mut bad = Vec::new();
	for (at, text) in blocks("bash").into_iter().chain(blocks("sh")) {
		for line in text
			.lines()
			.filter(|l| l.starts_with("bairelay ") && !l.contains(['<', '|', '$', '\\']))
		{
			let command = line.split(" #").next().unwrap();
			// Text between quotes is one argument.
			let args = command
				.split('"')
				.enumerate()
				.flat_map(|(i, part)| match i % 2 {
					0 => part.split_whitespace().collect(),
					_ => vec![part],
				});
			if let Err(e) = Cli::try_parse_from(args)
				&& e.use_stderr()
			{
				bad.push(format!(
					"{at}: {command}: {}",
					e.to_string().lines().next().unwrap()
				));
			}
		}
	}
	assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn mqtt_topics_are_all_listed_and_take_the_listed_payloads() {
	let source = include_str!("../../crates/mqtt/src/topics.rs");
	let in_code = source.split('"').skip(1).step_by(2);
	let in_code = in_code.filter(|text| text.starts_with("{prefix}/"));
	let in_code: BTreeSet<_> = in_code
		.map(|text| {
			text.replace("{prefix}", "<topic_prefix>")
				.replace("{cam}", "<camera>")
				.replace("{}", "<object>")
		})
		.collect();

	let doc = include_str!("../../docs/architecture.md");
	let (_, section) = doc.split_once("\n### MQTT topics\n").unwrap();
	let (section, _) = section.split_once("\n### ").unwrap();
	let mut listed = BTreeSet::new();
	for row in section.lines().filter(|line| line.starts_with("| `")) {
		let cells: Vec<_> = row.split('|').map(str::trim).collect();
		let mut topic = cells[1].trim_matches('`').to_string();
		if !topic.starts_with('<') {
			topic.insert_str(0, "<topic_prefix>/<camera>/");
		}
		if topic.contains("/control/") || topic.contains("/query/") {
			let topic = topic
				.replace("<topic_prefix>", "p")
				.replace("<camera>", "cam");
			for payload in cells[2].split('`').skip(1).step_by(2) {
				let cmd = parse_control_message("p", &topic, payload.as_bytes());
				assert!(matches!(cmd, Ok(Some(_))), "{topic} {payload}: {cmd:?}");
			}
		}
		assert!(listed.insert(topic), "listed twice: {row}");
	}
	assert_eq!(listed, in_code);
}
