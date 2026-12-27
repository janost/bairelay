use serde::Serialize;

#[derive(Debug, Clone, Copy)]
pub enum Mode {
	Human,
	Json,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
	Reboot,
	Snapshot {
		bytes: usize,
		path: Option<String>,
		/// `jpeg`, or `h264` / `h265` for `--use-stream-raw`.
		format: String,
	},
	Battery {
		percent: u32,
		/// An integer, because an `f32` in volts printed `3.941000061035156` in JSON.
		voltage_mv: u32,
		charge_status: String,
		low_power: bool,
		#[serde(skip_serializing_if = "Option::is_none")]
		temperature_c: Option<i32>,
		#[serde(skip_serializing_if = "Option::is_none")]
		adapter_status: Option<String>,
	},
	Floodlight {
		state: bool,
	},
	Presets {
		presets: Vec<Preset>,
	},
	/// RFC 3339 with the local offset.
	SetTime {
		time: String,
	},
	Version {
		model: String,
		firmware: String,
		hardware: String,
		build_day: String,
	},
	Siren,
	/// `config_source` is `config`, `camera` or `defaults`.
	Talk {
		config_source: String,
		sample_rate: u16,
		blocks: usize,
		duration_ms: u64,
	},
	Pir {
		enable: bool,
		sensitivity: Option<u8>,
	},
	StatusLight {
		state: bool,
	},
	/// Without support, `code` is the camera's error code, or `None` after an empty reply.
	Webhook {
		supported: bool,
		#[serde(skip_serializing_if = "Option::is_none")]
		code: Option<u16>,
		enable: Option<bool>,
		url: Option<String>,
		verify_cert: Option<bool>,
	},
	PtzMoveTo {
		preset_id: u8,
	},
	PtzAssign {
		preset_id: u8,
		name: String,
	},
	PtzControl {
		direction: String,
		amount: u32,
		speed: Option<u32>,
	},
	PtzZoom {
		amount: f32,
	},
	Service {
		service: String,
		port: u32,
		enabled: Option<bool>,
	},
	ServiceList {
		services: Vec<ServiceEntry>,
	},
	UsersList {
		users: Vec<UserInfo>,
	},
	UserChanged {
		name: String,
		action: UserChange,
	},
	Abilities {
		username: String,
		/// Serialised again by us, not the camera's own bytes.
		xml: String,
		/// `kind` is `rw` or `ro`.
		entries: Vec<AbilityEntry>,
	},
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum UserChange {
	Added,
	PasswordChanged,
	Deleted,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct AbilityEntry {
	pub module: String,
	pub name: String,
	pub kind: String,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct Preset {
	pub id: u8,
	pub name: Option<String>,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct UserInfo {
	pub name: String,
	pub level: u8,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct ServiceEntry {
	pub name: String,
	pub port: u32,
	pub enabled: Option<bool>,
}

pub fn format_success(mode: Mode, outcome: &Outcome) -> (String, String) {
	match mode {
		Mode::Human => {
			let (stdout, stderr) = format_human(outcome);
			(printable(stdout), printable(stderr))
		}
		Mode::Json => (format_json_success(outcome), String::new()),
	}
}

/// The lines for stdout and for stderr, with the text of the camera as it is.
fn format_human(outcome: &Outcome) -> (Vec<String>, Vec<String>) {
	let answer = |line: String| (vec![line], vec![]);
	let done = |line: String| (vec![], vec![line]);
	match outcome {
		Outcome::Reboot => done("ok (reboot sent)".into()),
		Outcome::Siren => done("ok (siren triggered)".into()),
		Outcome::Talk {
			config_source,
			sample_rate,
			blocks,
			duration_ms,
		} => done(format!(
			"ok (talk: played {:.1} s, {blocks} ADPCM blocks at {sample_rate} Hz, TalkConfig from {config_source})",
			*duration_ms as f64 / 1000.0
		)),
		Outcome::Snapshot {
			bytes,
			path,
			format,
		} => done(match path {
			Some(p) => format!("ok (wrote {} bytes of {} to {})", bytes, format, p),
			None => format!("ok ({} bytes of {})", bytes, format),
		}),
		// On stdout after a set too: the state is the confirmation.
		Outcome::Floodlight { state } => {
			answer(format!("Floodlight: {}", if *state { "on" } else { "off" }))
		}
		Outcome::SetTime { time } => done(format!("ok (set camera clock to {})", time)),
		Outcome::Battery {
			percent,
			voltage_mv,
			charge_status,
			low_power,
			temperature_c,
			adapter_status,
		} => answer(format!(
			"Battery: {}% ({:.2} V, {}charge={}, {}low_power={})",
			percent,
			*voltage_mv as f32 / 1000.0,
			temperature_c.map_or(String::new(), |t| format!("{t} °C, ")),
			charge_status,
			adapter_status
				.as_ref()
				.map_or(String::new(), |a| format!("adapter={a}, ")),
			low_power
		)),
		Outcome::Presets { presets } => {
			let mut out = vec!["id  name".to_string()];
			for p in presets {
				out.push(format!(
					"{:<3} {}",
					p.id,
					p.name.as_deref().unwrap_or("(unnamed)")
				));
			}
			(out, vec![])
		}
		Outcome::Version {
			model,
			firmware,
			hardware,
			build_day,
		} => (
			vec![
				format!("model={model}"),
				format!("firmware={firmware}"),
				format!("hardware={hardware}"),
				format!("build={build_day}"),
			],
			vec![],
		),
		Outcome::Pir {
			enable,
			sensitivity,
		} => {
			let state = if *enable { "on" } else { "off" };
			answer(match sensitivity {
				Some(v) => format!("PIR: {state} (sensitivity {v})"),
				None => format!("PIR: {state}"),
			})
		}
		Outcome::StatusLight { state } => answer(format!(
			"Status light: {}",
			if *state { "on" } else { "off" }
		)),
		Outcome::Webhook {
			supported: false,
			code,
			..
		} => answer(match code {
			Some(code) => format!("Webhook: unsupported (camera replied {code})"),
			None => "Webhook: unsupported".into(),
		}),
		Outcome::Webhook {
			enable,
			url,
			verify_cert,
			..
		} => {
			let on_off = |v: &Option<bool>| match v {
				Some(true) => "on",
				_ => "off",
			};
			let url = match url.as_deref() {
				Some(u) if !u.is_empty() => shorten(u, URL_DISPLAY_MAX),
				_ => "(empty)".to_string(),
			};
			(
				vec![
					"Webhook: supported".into(),
					format!("  enable: {}", on_off(enable)),
					format!("  url: {url}"),
					format!("  verify_cert: {}", on_off(verify_cert)),
				],
				vec![],
			)
		}
		Outcome::PtzMoveTo { preset_id } => done(format!("ok (moved to preset {})", preset_id)),
		Outcome::PtzAssign { preset_id, name } => {
			done(format!("ok (saved preset {} as '{}')", preset_id, name))
		}
		Outcome::PtzControl {
			direction,
			amount,
			speed,
		} => done(match speed {
			Some(s) => format!("ok ({} by {} at speed {})", direction, amount, s),
			None => format!("ok ({} by {})", direction, amount),
		}),
		Outcome::PtzZoom { amount } => done(format!("ok (zoomed to {:.2})", amount)),
		Outcome::Service {
			service,
			port,
			enabled,
		} => {
			let enabled_str = match enabled {
				Some(true) => "enabled",
				Some(false) => "disabled",
				None => "(unknown)",
			};
			answer(format!("{}: port {} ({})", service, port, enabled_str))
		}
		Outcome::ServiceList { services } => {
			let mut out = vec!["service    port   state".to_string()];
			for s in services {
				let enabled_str = match s.enabled {
					Some(true) => "enabled",
					Some(false) => "disabled",
					None => "(unknown)",
				};
				let port = match s.port {
					0 => "-".to_string(),
					port => port.to_string(),
				};
				out.push(format!("{:<10} {:<6} {}", s.name, port, enabled_str));
			}
			(out, vec![])
		}
		Outcome::UsersList { users } => {
			let mut out = vec!["name                 level".to_string()];
			for u in users {
				let level_str = match u.level {
					0 => "user",
					1 => "admin",
					_ => "?",
				};
				out.push(format!("{:<20} {}", u.name, level_str));
			}
			(out, vec![])
		}
		Outcome::UserChanged { name, action } => {
			let change = match action {
				UserChange::Added => format!("added user '{name}'"),
				// Some cameras do not answer the change, and none sends a password back.
				UserChange::PasswordChanged => {
					format!("password sent for user '{name}'; log in with it to check")
				}
				UserChange::Deleted => format!("deleted user '{name}'"),
			};
			done(format!("ok ({change})"))
		}
		Outcome::Abilities {
			username,
			xml,
			entries,
		} => {
			let mut out = vec![
				format!("user: {username}"),
				format!("abilities ({}):", entries.len()),
				"module       name                      kind".into(),
			];
			for e in entries {
				out.push(format!("{:<12} {:<25} {}", e.module, e.name, e.kind));
			}
			out.extend([String::new(), "xml:".into(), xml.clone()]);
			(out, vec![])
		}
	}
}

const URL_DISPLAY_MAX: usize = 512;

/// One line for each element: a line break inside it is escaped too, or a camera could add lines of
/// its own.
fn printable(lines: impl IntoIterator<Item = impl AsRef<str>>) -> String {
	lines
		.into_iter()
		.map(|line| sanitize_display(line.as_ref()) + "\n")
		.collect()
}

/// Camera text must not inject terminal escape sequences.
pub fn sanitize_display(s: &str) -> String {
	s.chars()
		.map(|c| {
			if c.is_control() {
				c.escape_default().to_string()
			} else {
				c.to_string()
			}
		})
		.collect()
}

fn shorten(s: &str, max: usize) -> String {
	let mut out: String = s.chars().take(max).collect();
	if s.chars().nth(max).is_some() {
		out.push('…');
	}
	out
}

fn format_json_success(outcome: &Outcome) -> String {
	let mut v = serde_json::to_value(outcome).expect("result must serialize");
	if let serde_json::Value::Object(ref mut m) = v {
		// #[serde(tag = "kind")] makes every variant serialize to an object; strip + insert are safe.
		m.remove("kind");
		m.insert("ok".into(), serde_json::Value::Bool(true));
	}
	json_text(&v)
}

/// serde_json escapes U+0000 to U+001F only, and some terminals obey U+0080 to U+009F too.
fn json_text(value: &serde_json::Value) -> String {
	let text = serde_json::to_string_pretty(value).expect("value must serialize") + "\n";
	text.chars()
		.map(|c| match c {
			'\u{7f}'..='\u{9f}' => format!("\\u{:04x}", u32::from(c)),
			_ => c.to_string(),
		})
		.collect()
}

pub fn format_failure(mode: Mode, err: &anyhow::Error, kind: &str) -> String {
	match mode {
		// Split, because some config errors have several lines.
		Mode::Human => printable(format!("error: {err:#}").lines()),
		Mode::Json => json_text(&serde_json::json!({
			"ok": false,
			"kind": kind,
			"error": format!("{:#}", err),
		})),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use serde_json::json;

	fn webhook(enable: bool, url: &str, verify_cert: bool) -> Outcome {
		Outcome::Webhook {
			supported: true,
			code: None,
			enable: Some(enable),
			url: Some(url.into()),
			verify_cert: Some(verify_cert),
		}
	}

	fn webhook_unsupported(code: Option<u16>) -> Outcome {
		Outcome::Webhook {
			supported: false,
			code,
			enable: None,
			url: None,
			verify_cert: None,
		}
	}

	fn battery(temperature_c: Option<i32>, adapter_status: Option<&str>) -> Outcome {
		Outcome::Battery {
			percent: 87,
			voltage_mv: 3940,
			charge_status: "none".into(),
			low_power: false,
			temperature_c,
			adapter_status: adapter_status.map(Into::into),
		}
	}

	fn presets() -> Outcome {
		Outcome::Presets {
			presets: vec![
				Preset {
					id: 0,
					name: Some("home".into()),
				},
				Preset { id: 1, name: None },
			],
		}
	}

	fn abilities() -> Outcome {
		let entry = |module: &str, name: &str, kind: &str| AbilityEntry {
			module: module.into(),
			name: name.into(),
			kind: kind.into(),
		};
		Outcome::Abilities {
			username: "admin".into(),
			xml: "<abilityInfo/>".into(),
			entries: vec![
				entry("system", "reboot", "rw"),
				entry("ptz", "two_way_audio", "ro"),
			],
		}
	}

	#[test]
	fn human_output_puts_answers_on_stdout() {
		let service = |enabled| Outcome::Service {
			service: "http".into(),
			port: 80,
			enabled,
		};
		let entry = |name: &str, port, enabled| ServiceEntry {
			name: name.into(),
			port,
			enabled,
		};
		let user = |name: &str, level| UserInfo {
			name: name.into(),
			level,
		};
		for (outcome, text) in [
			(
				battery(Some(11), Some("solarPanel")),
				"Battery: 87% (3.94 V, 11 °C, charge=none, adapter=solarPanel, low_power=false)\n",
			),
			(
				battery(None, None),
				"Battery: 87% (3.94 V, charge=none, low_power=false)\n",
			),
			(Outcome::Floodlight { state: true }, "Floodlight: on\n"),
			(Outcome::Floodlight { state: false }, "Floodlight: off\n"),
			(Outcome::StatusLight { state: true }, "Status light: on\n"),
			(Outcome::StatusLight { state: false }, "Status light: off\n"),
			(
				Outcome::Pir {
					enable: true,
					sensitivity: Some(50),
				},
				"PIR: on (sensitivity 50)\n",
			),
			(
				Outcome::Pir {
					enable: false,
					sensitivity: None,
				},
				"PIR: off\n",
			),
			(presets(), "id  name\n0   home\n1   (unnamed)\n"),
			(
				Outcome::Version {
					model: "Argus 3 Pro".into(),
					firmware: "v3.1.0.1234_23112233".into(),
					hardware: "IPC_523SD8MP".into(),
					build_day: "build 23112233".into(),
				},
				"model=Argus 3 Pro\nfirmware=v3.1.0.1234_23112233\nhardware=IPC_523SD8MP\nbuild=build 23112233\n",
			),
			(
				Outcome::Version {
					model: "\u{1b}[2J\u{9b}2J".into(),
					firmware: "v3\nhardware=x".into(),
					hardware: "a\rb".into(),
					build_day: "\u{7}".into(),
				},
				"model=\\u{1b}[2J\\u{9b}2J\nfirmware=v3\\nhardware=x\nhardware=a\\rb\nbuild=\\u{7}\n",
			),
			(service(Some(true)), "http: port 80 (enabled)\n"),
			(service(Some(false)), "http: port 80 (disabled)\n"),
			(service(None), "http: port 80 ((unknown))\n"),
			(
				Outcome::ServiceList {
					services: vec![
						entry("http", 80, Some(true)),
						entry("https", 443, Some(false)),
						entry("rtsp", 0, None),
					],
				},
				"service    port   state\n\
				 http       80     enabled\n\
				 https      443    disabled\n\
				 rtsp       -      (unknown)\n",
			),
			(
				Outcome::UsersList {
					users: vec![user("admin", 1), user("viewer", 0), user("weird", 42)],
				},
				"name                 level\n\
				 admin                admin\n\
				 viewer               user\n\
				 weird                ?\n",
			),
			(
				abilities(),
				"user: admin\nabilities (2):\n\
				 module       name                      kind\n\
				 system       reboot                    rw\n\
				 ptz          two_way_audio             ro\n\
				 \nxml:\n<abilityInfo/>\n",
			),
			(
				webhook(true, "http://192.0.2.10/h", false),
				"Webhook: supported\n  enable: on\n  url: http://192.0.2.10/h\n  verify_cert: off\n",
			),
			(
				webhook(false, "", true),
				"Webhook: supported\n  enable: off\n  url: (empty)\n  verify_cert: on\n",
			),
			(
				webhook(true, "http://x/\u{1b}[31m", false),
				"Webhook: supported\n  enable: on\n  url: http://x/\\u{1b}[31m\n  verify_cert: off\n",
			),
			(webhook_unsupported(None), "Webhook: unsupported\n"),
			(
				webhook_unsupported(Some(404)),
				"Webhook: unsupported (camera replied 404)\n",
			),
		] {
			let (stdout, stderr) = format_success(Mode::Human, &outcome);
			assert_eq!(stdout, text, "{outcome:?}");
			assert_eq!(stderr, "", "{outcome:?}");
		}
	}

	#[test]
	fn human_output_puts_confirmations_on_stderr() {
		let snapshot = |path: Option<&str>| Outcome::Snapshot {
			bytes: 12345,
			path: path.map(Into::into),
			format: "jpeg".into(),
		};
		let user = |action| Outcome::UserChanged {
			name: "bob".into(),
			action,
		};
		let control = |speed| Outcome::PtzControl {
			direction: "up".into(),
			amount: 3,
			speed,
		};
		for (outcome, text) in [
			(Outcome::Reboot, "ok (reboot sent)\n"),
			(Outcome::Siren, "ok (siren triggered)\n"),
			(snapshot(None), "ok (12345 bytes of jpeg)\n"),
			(
				snapshot(Some("/tmp/x.jpg")),
				"ok (wrote 12345 bytes of jpeg to /tmp/x.jpg)\n",
			),
			(
				Outcome::PtzMoveTo { preset_id: 4 },
				"ok (moved to preset 4)\n",
			),
			(
				Outcome::PtzAssign {
					preset_id: 2,
					name: "deck".into(),
				},
				"ok (saved preset 2 as 'deck')\n",
			),
			(control(Some(5)), "ok (up by 3 at speed 5)\n"),
			(control(None), "ok (up by 3)\n"),
			(Outcome::PtzZoom { amount: 2.5 }, "ok (zoomed to 2.50)\n"),
			(
				Outcome::SetTime {
					time: "2026-04-24T19:43:17+02:00".into(),
				},
				"ok (set camera clock to 2026-04-24T19:43:17+02:00)\n",
			),
			(user(UserChange::Added), "ok (added user 'bob')\n"),
			(
				user(UserChange::PasswordChanged),
				"ok (password sent for user 'bob'; log in with it to check)\n",
			),
			(user(UserChange::Deleted), "ok (deleted user 'bob')\n"),
		] {
			let (stdout, stderr) = format_success(Mode::Human, &outcome);
			assert_eq!(stderr, text, "{outcome:?}");
			assert_eq!(stdout, "", "{outcome:?}");
		}
	}

	#[test]
	fn json_output_is_one_object_and_a_newline_on_stdout() {
		for (outcome, want) in [
			(Outcome::Reboot, json!({ "ok": true })),
			(
				battery(Some(-3), Some("none")),
				json!({
					"ok": true,
					"percent": 87,
					"voltage_mv": 3940,
					"charge_status": "none",
					"low_power": false,
					"temperature_c": -3,
					"adapter_status": "none",
				}),
			),
			(
				battery(None, None),
				json!({
					"ok": true,
					"percent": 87,
					"voltage_mv": 3940,
					"charge_status": "none",
					"low_power": false,
				}),
			),
			(
				presets(),
				json!({
					"ok": true,
					"presets": [{ "id": 0, "name": "home" }, { "id": 1, "name": null }],
				}),
			),
			(
				abilities(),
				json!({
					"ok": true,
					"username": "admin",
					"xml": "<abilityInfo/>",
					"entries": [
						{ "module": "system", "name": "reboot", "kind": "rw" },
						{ "module": "ptz", "name": "two_way_audio", "kind": "ro" },
					],
				}),
			),
			(
				webhook(true, "http://192.0.2.10/h", false),
				json!({
					"ok": true,
					"supported": true,
					"enable": true,
					"url": "http://192.0.2.10/h",
					"verify_cert": false,
				}),
			),
			(
				Outcome::UserChanged {
					name: "bob \u{7f}\u{9b}2J".into(),
					action: UserChange::PasswordChanged,
				},
				json!({ "ok": true, "name": "bob \u{7f}\u{9b}2J", "action": "password_changed" }),
			),
			(
				webhook_unsupported(None),
				json!({
					"ok": true,
					"supported": false,
					"enable": null,
					"url": null,
					"verify_cert": null,
				}),
			),
			(
				webhook_unsupported(Some(404)),
				json!({
					"ok": true,
					"supported": false,
					"code": 404,
					"enable": null,
					"url": null,
					"verify_cert": null,
				}),
			),
		] {
			let (stdout, stderr) = format_success(Mode::Json, &outcome);
			let got: serde_json::Value = serde_json::from_str(&stdout).unwrap();
			assert_eq!(got, want);
			assert!(stdout.ends_with("}\n"), "{stdout:?}");
			assert!(!stdout.contains(['\u{7f}', '\u{9b}']), "{stdout:?}");
			assert_eq!(stderr, "", "{want}");
		}
	}

	#[test]
	fn human_webhook_long_url_is_truncated_with_ellipsis() {
		let long = webhook(true, &"a".repeat(URL_DISPLAY_MAX + 10), false);
		let (out, _) = format_success(Mode::Human, &long);
		let line = out.lines().find(|l| l.contains("url:")).unwrap();
		assert_eq!(
			line.trim(),
			format!("url: {}…", "a".repeat(URL_DISPLAY_MAX))
		);
	}

	#[test]
	fn sanitize_display_escapes_controls_only() {
		assert_eq!(sanitize_display("ok é\n\t\u{7f}"), "ok é\\n\\t\\u{7f}");
	}
}
