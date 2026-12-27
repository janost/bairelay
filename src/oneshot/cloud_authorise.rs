//! Reolink answers `8208 mfa_required` to a host it does not know. This stores the tokens that
//! the connect path uses until they lapse.

use crate::config::{CLOUD_AUTH_FILE, Config};
use crate::oneshot::classify::{
	EXIT_CONFIG, EXIT_CONNECTION, EXIT_OK, EXIT_UNEXPECTED, EXIT_USAGE,
};
use crate::oneshot::output::sanitize_display;
use bairelay_neolink_core::cloud::{self, CloudAuth};
use std::io::Write;
use std::path::Path;

pub const METHODS: &[&str] = &["email", "totp", "backup_code"];

pub fn write_auth(path: &Path, auth: &CloudAuth) -> std::io::Result<()> {
	let json = serde_json::to_string_pretty(auth).map_err(std::io::Error::other)?;
	write_private(path, json.as_bytes())
}

/// For credentials: a new file is created `0600`, an old one narrowed to it before the write.
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
	let mut options = std::fs::OpenOptions::new();
	options.write(true).create(true).truncate(true);
	#[cfg(unix)]
	std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
	let mut file = options.open(path)?;
	#[cfg(unix)]
	{
		// `mode` only applies on create.
		use std::os::unix::fs::PermissionsExt;
		file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
	}
	file.write_all(bytes)
}

fn prompt(label: &str) -> String {
	print!("{label}");
	let _ = std::io::stdout().flush();
	let mut line = String::new();
	let _ = std::io::stdin().read_line(&mut line);
	line.trim().to_string()
}

pub async fn run(config_path: &Path, config: &Config, method: &str) -> i32 {
	if !METHODS.contains(&method) {
		eprintln!("cloud-authorise: unknown --method '{method}' (use one of {METHODS:?})");
		return EXIT_USAGE;
	}
	let (account, password) = match (
		config.cloud_account.as_deref(),
		config.cloud_password.as_deref(),
	) {
		(Some(a), Some(p)) if !a.is_empty() && !p.is_empty() => (a, p),
		_ => {
			eprintln!("cloud-authorise: set cloud_account and cloud_password in the config first");
			return EXIT_CONFIG;
		}
	};

	// The prompt comes after the code request, since `email` mails the code.
	let auth = match cloud::mfa_bootstrap(account, password, method, |m| {
		match m {
			"email" => println!("A verification code was emailed to {account}."),
			"totp" => println!("Open your authenticator app for the current code."),
			_ => println!("Use one of your saved backup codes."),
		}
		prompt("Enter the code: ")
	})
	.await
	{
		Ok(a) => a,
		Err(e) => {
			eprintln!("cloud-authorise: {}", sanitize_display(&e.to_string()));
			return EXIT_CONNECTION;
		}
	};
	let path = config_path.with_file_name(CLOUD_AUTH_FILE);
	if let Err(e) = write_auth(&path, &auth) {
		eprintln!("cloud-authorise: could not write {}: {e}", path.display());
		return EXIT_UNEXPECTED;
	}
	let now = time::OffsetDateTime::now_utc().unix_timestamp();
	let days = ((auth.expiry_unix_s - now) / 86_400).max(0);
	println!(
		"Authorised. Credential stored at {} (valid ~{days} days). Restart \
		 bairelay; cloud cameras on this host then connect without prompting.",
		path.display()
	);
	EXIT_OK
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn write_auth_round_trips_and_is_owner_only() {
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join(CLOUD_AUTH_FILE);
		let auth = CloudAuth {
			account: "you@example.com".into(),
			mfa_trust_token: Some("TRUST".into()),
			refresh_token: Some("REFRESH".into()),
			expiry_unix_s: 4_102_444_800,
		};
		write_auth(&path, &auth).unwrap();
		let back: CloudAuth = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
		assert_eq!(back.mfa_trust_token.as_deref(), Some("TRUST"));
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt;
			let mode = std::fs::metadata(&path).unwrap().permissions().mode();
			assert_eq!(mode & 0o777, 0o600, "trust-token file must be owner-only");
		}
	}

	#[cfg(unix)]
	#[test]
	fn write_auth_narrows_an_existing_readable_file() {
		use std::os::unix::fs::PermissionsExt;
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join(CLOUD_AUTH_FILE);
		std::fs::write(&path, "old").unwrap();
		std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
		let auth = CloudAuth {
			account: "you@example.com".into(),
			mfa_trust_token: Some("TRUST".into()),
			refresh_token: None,
			expiry_unix_s: 4_102_444_800,
		};
		write_auth(&path, &auth).unwrap();
		let mode = std::fs::metadata(&path).unwrap().permissions().mode();
		assert_eq!(mode & 0o777, 0o600);
		assert!(std::fs::read_to_string(&path).unwrap().contains("TRUST"));
	}

	#[tokio::test]
	async fn run_rejects_unknown_method_without_network() {
		let cfg = Config::default();
		let code = run(
			Path::new("/nonexistent/config.toml"),
			&cfg,
			"carrier-pigeon",
		)
		.await;
		assert_eq!(code, EXIT_USAGE);
	}

	#[tokio::test]
	async fn run_rejects_missing_account_without_network() {
		let cfg = Config::default();
		let code = run(Path::new("/nonexistent/config.toml"), &cfg, "email").await;
		assert_eq!(code, EXIT_CONFIG);
	}
}
