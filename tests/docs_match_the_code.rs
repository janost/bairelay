use bairelay::cli::Cli;
use bairelay::hassio::merge::merge;
use bairelay::hassio::options::{MqttServiceFlags, build_base_config};
use clap::Parser;
use std::{fs, path::Path};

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
	let template = include_str!("../hassio/bairelay/rootfs/usr/share/bairelay/template.toml");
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
