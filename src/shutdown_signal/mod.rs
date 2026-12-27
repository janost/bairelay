//! systemd, Docker and the add-on's s6 stop services with SIGTERM, whose default action would kill the
//! process before the cameras are logged out.

#[cfg(not(unix))]
mod other;
#[cfg(unix)]
mod unix;

#[cfg(not(unix))]
use other as platform;
#[cfg(unix)]
use unix as platform;

use std::future::Future;

/// On Unix the handlers are installed by the call, not on first poll: an early SIGTERM must not hit
/// the default action. Call inside a Tokio runtime.
pub fn requested() -> impl Future<Output = &'static str> + Send + 'static {
	platform::requested()
}

/// Tokio never uninstalls its handlers: without this, a second signal during a stuck teardown would
/// be swallowed.
pub fn force_exit_on_next(exit_code: i32) {
	let next = requested();
	tokio::spawn(async move {
		let signal = next.await;
		tracing::warn!(signal, "second shutdown signal; exiting immediately");
		std::process::exit(exit_code);
	});
}
