use std::future::Future;
use tokio::signal::unix::{Signal, SignalKind, signal};

pub(super) fn requested() -> impl Future<Output = &'static str> + Send + 'static {
	// `signal()` replaces the default kill action at once.
	let int = listen(SignalKind::interrupt(), "SIGINT");
	let term = listen(SignalKind::terminate(), "SIGTERM");
	async move {
		tokio::select! {
			_ = recv(int) => "SIGINT",
			_ = recv(term) => "SIGTERM",
		}
	}
}

fn listen(kind: SignalKind, name: &str) -> Option<Signal> {
	signal(kind)
		.inspect_err(|e| tracing::warn!(signal = name, error = %e, "cannot listen for signal"))
		.ok()
}

/// Never resolves for `None`: a failed registration must not look like a shutdown request.
async fn recv(signal: Option<Signal>) {
	match signal {
		Some(mut s) => {
			s.recv().await;
		}
		None => std::future::pending::<()>().await,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::time::Duration;

	/// `requested()` installs the handler before the signal is sent, so the test binary survives.
	#[tokio::test]
	async fn sigterm_resolves_shutdown_request() {
		let shutdown = requested();
		let status = std::process::Command::new("kill")
			.args(["-TERM", &std::process::id().to_string()])
			.status()
			.expect("run kill");
		assert!(status.success());
		let signal = tokio::time::timeout(Duration::from_secs(2), shutdown)
			.await
			.expect("SIGTERM must resolve the shutdown future");
		assert_eq!(signal, "SIGTERM");
	}
}
