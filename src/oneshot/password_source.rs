//! A password in argv shows in `ps` and in the shell history, so it can be left out and is then read
//! from the terminal or from stdin.

use anyhow::{Context, Result};
use std::io::IsTerminal;

use crate::oneshot::errors::UsageError;

pub const PROMPT_ADD: &str = "New user password: ";
pub const PROMPT_PASSWORD: &str = "New password: ";

pub fn resolve(provided: Option<String>, prompt: &str) -> Result<String> {
	if let Some(p) = provided {
		if p.is_empty() {
			return Err(UsageError::new("password must not be empty").into());
		}
		return Ok(p);
	}
	let raw = if std::io::stdin().is_terminal() {
		rpassword::prompt_password(prompt).context("read password from terminal")?
	} else {
		let mut line = String::new();
		std::io::stdin()
			.read_line(&mut line)
			.context("read password from stdin")?;
		line
	};
	finalize_read_password(&raw)
}

/// Called before connecting: the prompt must not run against the operation timeout of a session.
pub fn resolve_command(cmd: &mut crate::cli::Command) -> Result<()> {
	use crate::cli::{Command, UserAction};
	let (password, prompt) = match cmd {
		Command::Users {
			action: Some(UserAction::Add { password, .. }),
			..
		} => (password, PROMPT_ADD),
		Command::Users {
			action: Some(UserAction::Password { password, .. }),
			..
		} => (password, PROMPT_PASSWORD),
		_ => return Ok(()),
	};
	*password = Some(resolve(password.take(), prompt)?);
	Ok(())
}

pub(crate) fn finalize_read_password(raw: &str) -> Result<String> {
	let trimmed = raw.trim_end_matches(['\r', '\n']).to_string();
	if trimmed.is_empty() {
		return Err(UsageError::new("password must not be empty").into());
	}
	Ok(trimmed)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn provided_some_passes_through() {
		assert_eq!(
			resolve(Some("hunter2".into()), "ignored").unwrap(),
			"hunter2"
		);
	}

	#[test]
	fn provided_some_empty_rejected_as_usage() {
		let err = resolve(Some(String::new()), "ignored").unwrap_err();
		let chain: Vec<_> = err.chain().collect();
		assert!(
			chain.iter().any(|c| c.is::<UsageError>()),
			"empty positional should classify as usage error"
		);
	}

	#[test]
	fn resolve_command_validates_a_provided_password_and_skips_other_commands() {
		use crate::cli::{Command, OneShotArgs, UserAction};
		let users = |action| Command::Users {
			common: OneShotArgs {
				camera: "cam".into(),
			},
			action: Some(action),
		};
		let mut set = users(UserAction::Password {
			name: "bob".into(),
			password: Some("pw".into()),
		});
		resolve_command(&mut set).unwrap();
		assert!(matches!(
			set,
			Command::Users {
				action: Some(UserAction::Password { password: Some(ref p), .. }),
				..
			} if p == "pw"
		));
		let mut empty = users(UserAction::Password {
			name: "bob".into(),
			password: Some(String::new()),
		});
		assert!(resolve_command(&mut empty).is_err());
		resolve_command(&mut users(UserAction::List)).unwrap();
		resolve_command(&mut Command::CheckConfig).unwrap();
	}

	#[test]
	fn finalize_strips_trailing_crlf_and_returns_value() {
		assert_eq!(finalize_read_password("hunter2\n").unwrap(), "hunter2");
		assert_eq!(finalize_read_password("hunter2\r\n").unwrap(), "hunter2");
		assert_eq!(finalize_read_password("hunter2").unwrap(), "hunter2");
	}

	#[test]
	fn finalize_keeps_internal_whitespace() {
		assert_eq!(finalize_read_password("hun ter2\n").unwrap(), "hun ter2");
	}

	#[test]
	fn finalize_empty_after_trim_classifies_as_usage_error() {
		for input in ["", "\n", "\r\n", "\r"] {
			let err = finalize_read_password(input).unwrap_err();
			let chain: Vec<_> = err.chain().collect();
			assert!(
				chain.iter().any(|c| c.is::<UsageError>()),
				"empty stdin input ({input:?}) should classify as usage error"
			);
		}
	}
}
