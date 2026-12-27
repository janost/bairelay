use std::collections::HashSet;

use bairelay_mqtt::control::{
	BadPayload, ControlCommand, IrMode, PtzDirection, parse_control_message,
};
use bairelay_mqtt::topics::subscribe_topics;

#[test]
fn parses_every_command() {
	let camera = || "cam1".to_string();
	let on_off = |payload: &'static str, state| {
		[
			(
				"control/floodlight",
				payload,
				ControlCommand::Floodlight {
					camera: camera(),
					state,
				},
			),
			(
				"control/floodlight_tasks",
				payload,
				ControlCommand::FloodlightTasks {
					camera: camera(),
					state,
				},
			),
			(
				"control/led",
				payload,
				ControlCommand::Led {
					camera: camera(),
					state,
				},
			),
			(
				"control/pir",
				payload,
				ControlCommand::Pir {
					camera: camera(),
					state,
				},
			),
			(
				"control/siren",
				payload,
				ControlCommand::Siren {
					camera: camera(),
					state,
				},
			),
		]
	};
	let ir = |payload, mode| {
		let camera = camera();
		("control/ir", payload, ControlCommand::Ir { camera, mode })
	};
	let ptz = |payload, direction, amount| {
		let cmd = ControlCommand::Ptz {
			camera: camera(),
			direction,
			amount,
		};
		("control/ptz", payload, cmd)
	};
	let preset_id = |payload, preset_id| {
		let cmd = ControlCommand::PtzPreset {
			camera: camera(),
			preset_id,
		};
		("control/ptz/preset", payload, cmd)
	};
	let preset_name = |name: &'static str| {
		let cmd = ControlCommand::PtzPresetByName {
			camera: camera(),
			name: name.to_string(),
		};
		("control/ptz/preset", name, cmd)
	};
	let zoom = |payload, level| {
		let camera = camera();
		(
			"control/zoom",
			payload,
			ControlCommand::Zoom { camera, level },
		)
	};
	let wakeup = |payload, minutes| {
		let cmd = ControlCommand::Wakeup {
			camera: camera(),
			minutes,
		};
		("control/wakeup", payload, cmd)
	};
	let reboot = |payload| {
		let camera = camera();
		("control/reboot", payload, ControlCommand::Reboot { camera })
	};

	let mut rows: Vec<(&str, &str, ControlCommand)> = Vec::new();
	for payload in ["on", "true", "1", "ON", " on\n"] {
		rows.extend(on_off(payload, true));
	}
	for payload in ["off", "false", "0"] {
		rows.extend(on_off(payload, false));
	}
	rows.extend([
		ir("on", IrMode::On),
		ir("off", IrMode::Off),
		ir("auto", IrMode::Auto),
		ptz("up", PtzDirection::Up, 32.0),
		ptz("down", PtzDirection::Down, 32.0),
		ptz("left 64", PtzDirection::Left, 64.0),
		ptz("right 0", PtzDirection::Right, 0.0),
		preset_id("0", 0),
		preset_id("255", 255),
		preset_name("256"),
		preset_name("Sky"),
		(
			"control/ptz/assign",
			"7 Living Room",
			ControlCommand::PtzAssign {
				camera: camera(),
				preset_id: 7,
				name: "Living Room".to_string(),
			},
		),
		zoom("0", 0.0),
		zoom("0.5", 0.5),
		zoom("2", 2.0),
		wakeup("1", 1),
		wakeup("1440", 1440),
		reboot(""),
		reboot("  "),
		reboot("PRESS"),
		(
			"control/talk",
			" /srv/chime.wav\n",
			ControlCommand::Talk {
				camera: camera(),
				path: "/srv/chime.wav".to_string(),
			},
		),
		(
			"query/battery",
			"",
			ControlCommand::QueryBattery { camera: camera() },
		),
		(
			"query/preview",
			"",
			ControlCommand::QueryPreview { camera: camera() },
		),
		(
			"query/pir",
			"",
			ControlCommand::QueryPir { camera: camera() },
		),
		(
			"query/ptz/preset",
			"",
			ControlCommand::QueryPtzPreset { camera: camera() },
		),
	]);

	for prefix in ["bairelay", "neolink"] {
		let mut tested = HashSet::new();
		for (leaf, payload, want) in &rows {
			let topic = format!("{prefix}/cam1/{leaf}");
			let cmd = parse_control_message(prefix, &topic, payload.as_bytes());
			assert_eq!(cmd, Ok(Some(want.clone())), "{topic} {payload:?}");
			assert_eq!(want.camera_name(), "cam1");
			assert_eq!(want.control_topic(prefix), topic);
			tested.insert(topic);
		}
		assert_eq!(tested, HashSet::from_iter(subscribe_topics(prefix, "cam1")));
	}
}

#[test]
fn rejects_bad_payloads() {
	let rows: [(&str, &[&[u8]]); 12] = [
		("floodlight", &[b"  ", b"toggle", b"\xff"]),
		("floodlight_tasks", &[b"{\"key\":\"val\"}"]),
		("led", &[b" \t "]),
		("pir", &[b"maybe"]),
		("siren", &[b"stop"]),
		("ir", &[b"blink"]),
		(
			"ptz",
			&[
				b"  ",
				b"stop",
				"üp".as_bytes(),
				b"up -5",
				b"up nan",
				b"up inf",
				b"up far",
			],
		),
		("ptz/preset", &[b"  "]),
		("ptz/assign", &[b"7", b"7 ", b"999 name"]),
		("zoom", &[b"-1", b"abc", b"nan", b"inf"]),
		("wakeup", &[b"0", b"1441", b"not_a_number", b"99999999999"]),
		("talk", &[b"chime.wav", b"/a\0.wav"]),
	];
	for (leaf, payloads) in rows {
		let topic = format!("neolink/cam1/control/{leaf}");
		let parse = |payload| parse_control_message("neolink", &topic, payload);
		assert_eq!(parse(b""), Ok(None), "{topic}: an empty payload clears it");
		for payload in payloads {
			let shown = payload.escape_ascii();
			assert_eq!(parse(payload), Err(BadPayload), "{topic} {shown}");
		}
	}
}

/// The dispatcher replies on the topic of the command, so a reply that parses would run it again.
#[test]
fn reply_tokens_never_parse() {
	for topic in subscribe_topics("neolink", "cam1") {
		for token in ["OK", "ok", "Ok", "FAIL", "fail", "Fail"] {
			let cmd = parse_control_message("neolink", &topic, token.as_bytes());
			assert_eq!(cmd, Ok(None), "{topic} {token}");
		}
	}
}

#[test]
fn rejects_bad_topics() {
	for topic in [
		"neolink/cam1",
		"other/cam1/control/reboot",
		"neolinkx/cam1/control/reboot",
		"neolink/cam1/status/reboot",
		"neolink/cam1/control/unknown",
		"neolink/cam1/control/ptz/unknown",
		"neolink/cam1/control/ptz/preset/extra",
		"neolink/cam1/query/unknown",
		"neolink/cam1/query/ptz/unknown",
	] {
		assert_eq!(
			parse_control_message("neolink", topic, b"1"),
			Ok(None),
			"{topic}"
		);
	}
}

#[test]
fn rejects_bad_camera_names() {
	for camera in ["", "..", "+", "#", "cam\x001", "café", "中文", "frontдвер"] {
		let topic = format!("neolink/{camera}/control/reboot");
		assert_eq!(
			parse_control_message("neolink", &topic, b"1"),
			Ok(None),
			"{camera:?}"
		);
	}
}
