//! Rules about the source text that rustc and clippy cannot check.

use regex::Regex;
use std::{collections::HashMap, fs, path::Path};

/// Path and lines of every `.rs` file in the repository.
fn sources() -> Vec<(String, Vec<String>)> {
	fn walk(dir: &Path, out: &mut Vec<(String, Vec<String>)>) {
		for entry in fs::read_dir(dir).unwrap() {
			let path = entry.unwrap().path();
			if path.is_dir() && !path.ends_with("target") {
				walk(&path, out);
			} else if path.extension().is_some_and(|e| e == "rs") {
				let text = fs::read_to_string(&path).unwrap();
				let name = path.strip_prefix(env!("CARGO_MANIFEST_DIR")).unwrap();
				out.push((
					name.display().to_string(),
					text.lines().map(String::from).collect(),
				));
			}
		}
	}
	let mut out = Vec::new();
	for dir in ["src", "crates", "tests", "fuzz"] {
		walk(&Path::new(env!("CARGO_MANIFEST_DIR")).join(dir), &mut out);
	}
	out
}

fn code(line: &str) -> &str {
	if line.trim_start().starts_with("//") {
		""
	} else {
		line.split(" // ").next().unwrap()
	}
}

/// The lines above the test module; none for files that only tests use.
fn production<'a>(path: &str, lines: &'a [String]) -> &'a [String] {
	let file = path.rsplit('/').next().unwrap();
	let test_only = path.starts_with("tests/")
		|| path.starts_with("crates/") && path.contains("/tests/")
		|| ["test_support.rs", "mock.rs", "fake_camera.rs"].contains(&file)
		|| file.ends_with("_tests.rs");
	if test_only {
		return &[];
	}
	let test_mod = |w: &[String]| {
		w[0].starts_with("#[cfg(")
			&& w[0].contains("test")
			&& w[1].contains("mod ")
			&& w[1].ends_with('{')
	};
	&lines[..lines.windows(2).position(test_mod).unwrap_or(lines.len())]
}

fn report(rule: &str, hits: &[String]) {
	assert!(
		hits.is_empty(),
		"{rule} ({} places):\n{}",
		hits.len(),
		hits.join("\n")
	);
}

#[test]
fn comments_are_short_and_cite_no_line_task_or_commit() {
	// clap prints its doc comments as the help text.
	let help = "src/cli.rs";
	let cites = Regex::new(
		r"(^|\s)//.*(\b(Task|Phase)[- ]?\d|\b[Ll]ines? \d|\w\.rs:\d|\bcommit [0-9a-f]{7}|\b[Pp]re-fix\b|[Ss]pec §)",
	)
	.unwrap();
	let (mut long, mut citing) = (Vec::new(), Vec::new());
	for (path, lines) in sources() {
		let mut block = 0;
		for (i, line) in lines.iter().enumerate() {
			block = if line.trim_start().starts_with("//") {
				block + 1
			} else {
				0
			};
			if block == 3 && path != help {
				long.push(format!("{path}:{}", i - 1));
			}
			if cites.is_match(line) {
				citing.push(format!("{path}:{}", i + 1));
			}
		}
	}
	report(
		"name the function or state the rule; lines, tasks and commits belong in git",
		&citing,
	);
	report(
		"a comment has at most two lines; the rest belongs in docs/",
		&long,
	);
}

#[test]
fn every_test_checks_something() {
	let check = Regex::new(r"assert|panic|expect|unwrap|matches!|unreachable!|\?;").unwrap();
	let is_test = Regex::new(r"#\[(tokio::)?test\b").unwrap();
	let func = Regex::new(r"^(\s*)(?:pub(?:\(\w+\))? )?(?:async )?fn (\w+)").unwrap();
	let mut hits = Vec::new();
	for (path, lines) in sources() {
		// rustfmt puts the closing brace of an item at the indentation of the item.
		let mut funcs = Vec::new();
		for (i, line) in lines.iter().enumerate() {
			let Some(f) = func.captures(line) else {
				continue;
			};
			let end = format!("{}}}", &f[1]);
			let body = lines[i..]
				.iter()
				.take_while(|l| **l != end)
				.map(|l| code(l))
				.collect::<Vec<_>>()
				.join("\n");
			let attributes = lines[..i]
				.iter()
				.rev()
				.take_while(|l| l.trim_start().starts_with("#["));
			let attributes = attributes.cloned().collect::<String>();
			funcs.push((
				i + 1,
				f[2].to_string(),
				format!("{attributes}{body}"),
				is_test.is_match(&attributes),
			));
		}
		let test_start = production(&path, &lines).len();
		let helpers: Vec<_> = funcs
			.iter()
			.filter(|f| f.0 > test_start && !f.3 && check.is_match(&f.2))
			.map(|f| format!("{}(", f.1))
			.collect();
		for (line, name, body, is_test) in &funcs {
			if *is_test && !check.is_match(body) && !helpers.iter().any(|h| body.contains(h)) {
				hits.push(format!("{path}:{line} {name}"));
			}
		}
	}
	report("a test without a check cannot fail", &hits);
}

/// `query/pir` and `query/battery` publish these whole, so only serde names some of their fields.
const PUBLISHED: [&str; 6] = [
	"RfAlarmCfg",
	"TimeBlockList",
	"TimeBlock",
	"AlarmHandle",
	"AlarmHandleItem",
	"BatteryInfo",
];

/// All crates are `pub` throughout, so rustc is silent when the last caller goes. A name that occurs
/// twice, such as `run`, is not found.
#[test]
fn every_public_name_is_used_in_production() {
	let public = Regex::new(
		r"^\s*pub (?:(?:async |const |unsafe )*(?:fn|const|static|struct|enum|trait|type) (\w+)|(\w+): )",
	)
	.unwrap();
	let sources = sources();
	let mut uses = HashMap::new();
	for (path, lines) in &sources {
		for w in production(path, lines)
			.iter()
			.flat_map(|l| code(l).split(|c: char| !c.is_alphanumeric() && c != '_'))
		{
			*uses.entry(w).or_insert(0) += 1;
		}
	}
	let mut hits = Vec::new();
	for (path, lines) in &sources {
		let lines = production(path, lines);
		let mut owner = "";
		for (i, line) in lines.iter().enumerate() {
			let Some(p) = public.captures(line) else {
				continue;
			};
			let name = p.get(1).or(p.get(2)).unwrap().as_str();
			owner = p.get(1).map_or(owner, |item| item.as_str());
			let published = p.get(2).is_some() && PUBLISHED.contains(&owner);
			let gated = lines[..i]
				.iter()
				.rev()
				.take_while(|l| l.trim_start().starts_with(['#', '/']))
				.any(|l| l.contains("cfg(") && l.contains("test"));
			if uses[name] == 1 && !gated && !published {
				hits.push(format!("{path}:{} {name}", i + 1));
			}
		}
	}
	report(
		"no production code uses it: delete it, or put it under #[cfg(test)] when only tests need it; \
		 a struct that is published whole goes into PUBLISHED",
		&hits,
	);
}
