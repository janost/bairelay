//! Turns `{prefix}/{cam}/control/*` and `query/*` messages into a [`ControlCommand`].

use std::str;

#[derive(Debug, Clone, PartialEq)]
pub enum PtzDirection {
	Up,
	Down,
	Left,
	Right,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IrMode {
	On,
	Off,
	Auto,
}

impl IrMode {
	/// One of the strings `control/ir` accepts and HA's `select` lists as options.
	pub fn as_payload(self) -> &'static str {
		match self {
			IrMode::On => "on",
			IrMode::Off => "off",
			IrMode::Auto => "auto",
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum ControlCommand {
	Floodlight {
		camera: String,
		state: bool,
	},
	FloodlightTasks {
		camera: String,
		state: bool,
	},
	Led {
		camera: String,
		state: bool,
	},
	Ir {
		camera: String,
		mode: IrMode,
	},
	Pir {
		camera: String,
		state: bool,
	},
	Reboot {
		camera: String,
	},
	Ptz {
		camera: String,
		direction: PtzDirection,
		amount: f32,
	},
	PtzPreset {
		camera: String,
		preset_id: u8,
	},
	/// HA's preset `select` sends the option label, not the id.
	PtzPresetByName {
		camera: String,
		name: String,
	},
	PtzAssign {
		camera: String,
		preset_id: u8,
		name: String,
	},
	Zoom {
		camera: String,
		level: f32,
	},
	Siren {
		camera: String,
		state: bool,
	},
	Wakeup {
		camera: String,
		minutes: u32,
	},
	/// `path` is absolute, on the bairelay host.
	Talk {
		camera: String,
		path: String,
	},
	QueryBattery {
		camera: String,
	},
	QueryPreview {
		camera: String,
	},
	QueryPir {
		camera: String,
	},
	QueryPtzPreset {
		camera: String,
	},
}

impl ControlCommand {
	/// The topic the command came in on, which is also where the `OK`/`FAIL` reply goes.
	pub fn control_topic(&self, prefix: &str) -> String {
		let cam = self.camera_name();
		match self {
			ControlCommand::Floodlight { .. } => format!("{prefix}/{cam}/control/floodlight"),
			ControlCommand::FloodlightTasks { .. } => {
				format!("{prefix}/{cam}/control/floodlight_tasks")
			}
			ControlCommand::Led { .. } => format!("{prefix}/{cam}/control/led"),
			ControlCommand::Ir { .. } => format!("{prefix}/{cam}/control/ir"),
			ControlCommand::Pir { .. } => format!("{prefix}/{cam}/control/pir"),
			ControlCommand::Reboot { .. } => format!("{prefix}/{cam}/control/reboot"),
			ControlCommand::Ptz { .. } => format!("{prefix}/{cam}/control/ptz"),
			ControlCommand::PtzPreset { .. } => format!("{prefix}/{cam}/control/ptz/preset"),
			ControlCommand::PtzPresetByName { .. } => format!("{prefix}/{cam}/control/ptz/preset"),
			ControlCommand::PtzAssign { .. } => format!("{prefix}/{cam}/control/ptz/assign"),
			ControlCommand::Zoom { .. } => format!("{prefix}/{cam}/control/zoom"),
			ControlCommand::Siren { .. } => format!("{prefix}/{cam}/control/siren"),
			ControlCommand::Wakeup { .. } => format!("{prefix}/{cam}/control/wakeup"),
			ControlCommand::Talk { .. } => format!("{prefix}/{cam}/control/talk"),
			ControlCommand::QueryBattery { .. } => format!("{prefix}/{cam}/query/battery"),
			ControlCommand::QueryPreview { .. } => format!("{prefix}/{cam}/query/preview"),
			ControlCommand::QueryPir { .. } => format!("{prefix}/{cam}/query/pir"),
			ControlCommand::QueryPtzPreset { .. } => format!("{prefix}/{cam}/query/ptz/preset"),
		}
	}

	pub fn camera_name(&self) -> &str {
		match self {
			ControlCommand::Floodlight { camera, .. } => camera,
			ControlCommand::FloodlightTasks { camera, .. } => camera,
			ControlCommand::Led { camera, .. } => camera,
			ControlCommand::Ir { camera, .. } => camera,
			ControlCommand::Pir { camera, .. } => camera,
			ControlCommand::Reboot { camera, .. } => camera,
			ControlCommand::Ptz { camera, .. } => camera,
			ControlCommand::PtzPreset { camera, .. } => camera,
			ControlCommand::PtzPresetByName { camera, .. } => camera,
			ControlCommand::PtzAssign { camera, .. } => camera,
			ControlCommand::Zoom { camera, .. } => camera,
			ControlCommand::Siren { camera, .. } => camera,
			ControlCommand::Wakeup { camera, .. } => camera,
			ControlCommand::Talk { camera, .. } => camera,
			ControlCommand::QueryBattery { camera } => camera,
			ControlCommand::QueryPreview { camera } => camera,
			ControlCommand::QueryPir { camera } => camera,
			ControlCommand::QueryPtzPreset { camera } => camera,
		}
	}
}

/// The command topic does not take this payload.
#[derive(Debug, PartialEq)]
pub struct BadPayload;

/// `Ok(None)` for a topic that is no command, for our own `OK`/`FAIL` reply, and for an empty payload
/// that the command does not take: the empty one clears a retained message.
pub fn parse_control_message(
	prefix: &str,
	topic: &str,
	payload: &[u8],
) -> Result<Option<ControlCommand>, BadPayload> {
	let parts: Vec<&str> = topic.split('/').collect();

	// {prefix}/{cam}/{control|query}/{action}[/{sub}]
	if parts.len() < 3 || parts[0] != prefix {
		return Ok(None);
	}

	let camera = parts[1].to_string();

	if camera.is_empty()
		|| !camera
			.chars()
			.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
	{
		return Ok(None);
	}

	let payload_str = str::from_utf8(payload).map_err(|_| BadPayload)?;
	let payload_trimmed = payload_str.trim();

	// Our reply goes out on the topic of the command: read as a command, it would loop.
	if is_reserved_reply_token(payload_trimmed) {
		return Ok(None);
	}

	let parsed = if parts.len() == 5 && parts[2] == "control" && parts[3] == "ptz" {
		parse_control_ptz_sub(camera, parts[4], payload_trimmed)
	} else if parts.len() == 5 && parts[2] == "query" && parts[3] == "ptz" {
		Ok(parse_query_ptz_sub(camera, parts[4]))
	} else if parts.len() == 4 && parts[2] == "control" {
		parse_control_action(camera, parts[3], payload_trimmed)
	} else if parts.len() == 4 && parts[2] == "query" {
		Ok(parse_query_action(camera, parts[3]))
	} else {
		Ok(None)
	};
	if payload.is_empty() {
		return parsed.or(Ok(None));
	}
	parsed
}

fn is_reserved_reply_token(payload: &str) -> bool {
	payload.eq_ignore_ascii_case("OK") || payload.eq_ignore_ascii_case("FAIL")
}

fn parse_on_off(payload: &str) -> Result<bool, BadPayload> {
	match payload.to_lowercase().as_str() {
		"on" | "true" | "1" => Ok(true),
		"off" | "false" | "0" => Ok(false),
		_ => Err(BadPayload),
	}
}

fn parse_ir_mode(payload: &str) -> Result<IrMode, BadPayload> {
	match payload.to_lowercase().as_str() {
		"on" | "true" | "1" => Ok(IrMode::On),
		"off" | "false" | "0" => Ok(IrMode::Off),
		"auto" => Ok(IrMode::Auto),
		_ => Err(BadPayload),
	}
}

fn parse_ptz_direction(s: &str) -> Result<PtzDirection, BadPayload> {
	match s.to_lowercase().as_str() {
		"up" => Ok(PtzDirection::Up),
		"down" => Ok(PtzDirection::Down),
		"left" => Ok(PtzDirection::Left),
		"right" => Ok(PtzDirection::Right),
		_ => Err(BadPayload),
	}
}

fn parse_amount(payload: &str) -> Result<f32, BadPayload> {
	match payload.parse::<f32>() {
		Ok(amount) if amount.is_finite() && amount >= 0.0 => Ok(amount),
		_ => Err(BadPayload),
	}
}

fn parse_control_action(
	camera: String,
	action: &str,
	payload: &str,
) -> Result<Option<ControlCommand>, BadPayload> {
	let cmd = match action {
		"floodlight" => ControlCommand::Floodlight {
			camera,
			state: parse_on_off(payload)?,
		},
		"floodlight_tasks" => ControlCommand::FloodlightTasks {
			camera,
			state: parse_on_off(payload)?,
		},
		"led" => ControlCommand::Led {
			camera,
			state: parse_on_off(payload)?,
		},
		"ir" => ControlCommand::Ir {
			camera,
			mode: parse_ir_mode(payload)?,
		},
		"pir" => ControlCommand::Pir {
			camera,
			state: parse_on_off(payload)?,
		},
		"reboot" => ControlCommand::Reboot { camera },
		"ptz" => {
			// Payload format: "{direction}" or "{direction} {amount}"
			let mut parts = payload.split_whitespace();
			ControlCommand::Ptz {
				camera,
				direction: parse_ptz_direction(parts.next().unwrap_or_default())?,
				amount: parts.next().map_or(Ok(32.0), parse_amount)?,
			}
		}
		"zoom" => ControlCommand::Zoom {
			camera,
			level: parse_amount(payload)?,
		},
		"siren" => ControlCommand::Siren {
			camera,
			state: parse_on_off(payload)?,
		},
		// A relative path would resolve against the service's working directory.
		"talk" if payload.starts_with('/') && !payload.contains('\0') => ControlCommand::Talk {
			camera,
			path: payload.to_string(),
		},
		"talk" => return Err(BadPayload),
		"wakeup" => match payload.parse() {
			Ok(minutes @ 1..=1440) => ControlCommand::Wakeup { camera, minutes },
			_ => return Err(BadPayload),
		},
		_ => return Ok(None),
	};
	Ok(Some(cmd))
}

fn parse_query_action(camera: String, action: &str) -> Option<ControlCommand> {
	match action {
		"battery" => Some(ControlCommand::QueryBattery { camera }),
		"preview" => Some(ControlCommand::QueryPreview { camera }),
		"pir" => Some(ControlCommand::QueryPir { camera }),
		_ => None,
	}
}

fn parse_control_ptz_sub(
	camera: String,
	sub: &str,
	payload: &str,
) -> Result<Option<ControlCommand>, BadPayload> {
	let cmd = match sub {
		"preset" => {
			if payload.is_empty() {
				return Err(BadPayload);
			}
			// A number is a preset id (neolink's form). HA's `select` sends the option label.
			match payload.parse::<u8>() {
				Ok(preset_id) => ControlCommand::PtzPreset { camera, preset_id },
				Err(_) => ControlCommand::PtzPresetByName {
					camera,
					name: payload.to_string(),
				},
			}
		}
		"assign" => {
			// Payload format: "{id} {name}" (space-separated)
			let (id, name) = payload.split_once(' ').ok_or(BadPayload)?;
			ControlCommand::PtzAssign {
				camera,
				preset_id: id.parse().map_err(|_| BadPayload)?,
				name: name.trim().to_string(),
			}
		}
		_ => return Ok(None),
	};
	Ok(Some(cmd))
}

fn parse_query_ptz_sub(camera: String, sub: &str) -> Option<ControlCommand> {
	(sub == "preset").then_some(ControlCommand::QueryPtzPreset { camera })
}
