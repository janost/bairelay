//! A password in argv shows in `ps` and in the shell history, so it can be left out and is then read
//! from the terminal or from stdin.

use anyhow::{Context, Result};
use std::io::{ErrorKind, IsTerminal};
use tokio_util::sync::CancellationToken;

use crate::oneshot::errors::{InterruptedError, UsageError};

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
		match rpassword::prompt_password(prompt) {
			// Ctrl+C, which rpassword reads as a character.
			Err(e) if e.kind() == ErrorKind::Interrupted => {
				return Err(InterruptedError::new().into());
			}
			read => read.context("read password from terminal")?,
		}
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
pub async fn resolve_command(
	cmd: &mut crate::cli::Command,
	cancel: &CancellationToken,
) -> Result<()> {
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
	let provided = password.take();
	#[cfg(unix)]
	let terminal = rustix::termios::tcgetattr(std::io::stdin());
	// On a thread of its own, because a signal does not end the read.
	let read = tokio::task::spawn_blocking(move || resolve(provided, prompt));
	if let Some(read) = cancel.run_until_cancelled(read).await {
		*password = Some(read??);
		return Ok(());
	}
	// That thread still waits for input, so rpassword does not turn the echo on again.
	#[cfg(unix)]
	if let Ok(terminal) = terminal {
		use rustix::termios::{OptionalActions, tcsetattr};
		let _ = tcsetattr(std::io::stdin(), OptionalActions::Now, &terminal);
	}
	Err(InterruptedError::new().into())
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

	#[tokio::test]
	async fn resolve_command_validates_a_provided_password_and_skips_other_commands() {
		use crate::cli::{Command, OneShotArgs, UserAction};
		let users = |action| Command::Users {
			common: OneShotArgs {
				camera: "cam".into(),
			},
			action: Some(action),
		};
		let cancel = CancellationToken::new();
		let mut set = users(UserAction::Password {
			name: "bob".into(),
			password: Some("pw".into()),
		});
		resolve_command(&mut set, &cancel).await.unwrap();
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
		assert!(resolve_command(&mut empty, &cancel).await.is_err());
		resolve_command(&mut users(UserAction::List), &cancel)
			.await
			.unwrap();
		resolve_command(&mut Command::CheckConfig, &cancel)
			.await
			.unwrap();
	}

	#[test]
	fn finalize_strips_trailing_crlf_and_returns_value() {
		for (raw, want) in [
			("hunter2\n", "hunter2"),
			("hunter2\r\n", "hunter2"),
			("hunter2", "hunter2"),
			(" hun ter2 \n", " hun ter2 "),
		] {
			assert_eq!(finalize_read_password(raw).unwrap(), want, "{raw:?}");
		}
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
