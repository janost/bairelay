use std::time::Duration;

use tokio::time::Instant;

use crate::wake_lock::WakeLockCounter;

pub struct GracePeriod {
	wake_lock: WakeLockCounter,
	duration: Duration,
}

impl GracePeriod {
	pub fn new(wake_lock: WakeLockCounter, duration: Duration) -> Self {
		Self {
			wake_lock,
			duration,
		}
	}

	/// Returns once the wake lock was idle for `duration` in one stretch; even an acquire+release
	/// inside a sleep restarts it. A lock never acquired counts as idle from the call.
	pub async fn run(self) {
		let started = Instant::now();
		loop {
			// A release between the check and the await is not lost: it leaves a permit.
			let released = self.wake_lock.notify_future();
			if !self.wake_lock.is_idle() {
				released.await;
				continue;
			}
			let idle_from = match self.wake_lock.idle_since() {
				Some(at) => at,
				None if self.wake_lock.is_idle() => started,
				None => continue, // acquired just now
			};
			let deadline = idle_from + self.duration;
			if Instant::now() >= deadline {
				return; // Grace period expired — caller should disconnect
			}
			tokio::time::sleep_until(deadline).await;
		}
	}
}
