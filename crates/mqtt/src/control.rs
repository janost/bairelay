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
		state: bool,
	},
	FloodlightTasks {
		state: bool,
	},
	Led {
		state: bool,
	},
	Ir {
		mode: IrMode,
	},
	Pir {
		state: bool,
	},
	Reboot,
	Ptz {
		direction: PtzDirection,
		amount: f32,
	},
	/// `preset` is a name, which HA's `select` sends, or an id as in neolink.
	PtzPreset {
		preset: String,
	},
	PtzAssign {
		preset_id: u8,
		name: String,
	},
	Zoom {
		level: f32,
	},
	Siren {
		state: bool,
	},
	Wakeup {
		minutes: u32,
	},
	/// `path` is absolute, on the bairelay host.
	Talk {
		path: String,
	},
	QueryBattery,
	QueryPreview,
	QueryPir,
	QueryPtzPreset,
}

/// The command topic does not take this payload.
#[derive(Debug, PartialEq)]
pub struct BadPayload;

/// The camera's name and the command. `Ok(None)` for a topic that is no command, for our own
/// `OK`/`FAIL` reply, and for an empty payload that the command does not take: the empty one clears a
/// retained message.
pub fn parse_control_message<'a>(
	prefix: &str,
	topic: &'a str,
	payload: &[u8],
) -> Result<Option<(&'a str, ControlCommand)>, BadPayload> {
	let parts: Vec<&str> = topic.split('/').collect();

	// {prefix}/{cam}/{control|query}/{action}[/{sub}]
	if parts.len() < 3 || parts[0] != prefix {
		return Ok(None);
	}

	let camera = parts[1];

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
		parse_control_ptz_sub(parts[4], payload_trimmed)
	} else if parts.len() == 5 && parts[2] == "query" && parts[3] == "ptz" {
		Ok(parse_query_ptz_sub(parts[4]))
	} else if parts.len() == 4 && parts[2] == "control" {
		parse_control_action(parts[3], payload_trimmed)
	} else if parts.len() == 4 && parts[2] == "query" {
		Ok(parse_query_action(parts[3]))
	} else {
		Ok(None)
	};
	let cmd = match parsed {
		Err(BadPayload) if payload.is_empty() => None,
		parsed => parsed?,
	};
	Ok(cmd.map(|cmd| (camera, cmd)))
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

fn parse_control_action(action: &str, payload: &str) -> Result<Option<ControlCommand>, BadPayload> {
	let cmd = match action {
		"floodlight" => ControlCommand::Floodlight {
			state: parse_on_off(payload)?,
		},
		"floodlight_tasks" => ControlCommand::FloodlightTasks {
			state: parse_on_off(payload)?,
		},
		"led" => ControlCommand::Led {
			state: parse_on_off(payload)?,
		},
		"ir" => ControlCommand::Ir {
			mode: parse_ir_mode(payload)?,
		},
		"pir" => ControlCommand::Pir {
			state: parse_on_off(payload)?,
		},
		"reboot" => ControlCommand::Reboot,
		"ptz" => {
			// Payload format: "{direction}" or "{direction} {amount}"
			let mut parts = payload.split_whitespace();
			ControlCommand::Ptz {
				direction: parse_ptz_direction(parts.next().unwrap_or_default())?,
				amount: parts.next().map_or(Ok(32.0), parse_amount)?,
			}
		}
		"zoom" => ControlCommand::Zoom {
			level: parse_amount(payload)?,
		},
		"siren" => ControlCommand::Siren {
			state: parse_on_off(payload)?,
		},
		// A relative path would resolve against the service's working directory.
		"talk" if payload.starts_with('/') && !payload.contains('\0') => ControlCommand::Talk {
			path: payload.to_string(),
		},
		"talk" => return Err(BadPayload),
		"wakeup" => match payload.parse() {
			Ok(minutes @ 1..=1440) => ControlCommand::Wakeup { minutes },
			_ => return Err(BadPayload),
		},
		_ => return Ok(None),
	};
	Ok(Some(cmd))
}

fn parse_query_action(action: &str) -> Option<ControlCommand> {
	match action {
		"battery" => Some(ControlCommand::QueryBattery),
		"preview" => Some(ControlCommand::QueryPreview),
		"pir" => Some(ControlCommand::QueryPir),
		_ => None,
	}
}

fn parse_control_ptz_sub(sub: &str, payload: &str) -> Result<Option<ControlCommand>, BadPayload> {
	let cmd = match sub {
		"preset" if payload.is_empty() => return Err(BadPayload),
		"preset" => ControlCommand::PtzPreset {
			preset: payload.to_string(),
		},
		"assign" => {
			// Payload format: "{id} {name}" (space-separated)
			let (id, name) = payload.split_once(' ').ok_or(BadPayload)?;
			ControlCommand::PtzAssign {
				preset_id: id.parse().map_err(|_| BadPayload)?,
				name: name.trim().to_string(),
			}
		}
		_ => return Ok(None),
	};
	Ok(Some(cmd))
}

fn parse_query_ptz_sub(sub: &str) -> Option<ControlCommand> {
	(sub == "preset").then_some(ControlCommand::QueryPtzPreset)
}
