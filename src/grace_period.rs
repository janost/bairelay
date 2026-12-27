use std::time::Duration;

use tokio::time::{Instant, timeout_at};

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
	/// in between restarts it. A lock never acquired counts as idle from the call.
	pub async fn run(self) {
		let started = Instant::now();
		let mut lock = self.wake_lock.subscribe();
		loop {
			let state = *lock.borrow_and_update();
			if state.count > 0 {
				// Cannot fail: `self` holds a sender.
				let _ = lock.changed().await;
				continue;
			}
			let deadline = state.idle_since.unwrap_or(started) + self.duration;
			if timeout_at(deadline, lock.changed()).await.is_err() {
				return;
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::time::{sleep, timeout};

	#[tokio::test(start_paused = true)]
	async fn grace_period_runs_from_the_last_release() {
		let grace = Duration::from_secs(10);
		let limit = Duration::from_secs(60);
		let start = Instant::now();
		let never_acquired = GracePeriod::new(WakeLockCounter::new(), grace);
		timeout(limit, never_acquired.run()).await.expect("fires");
		assert_eq!(start.elapsed(), grace, "never acquired");

		let wl = WakeLockCounter::new();
		let held = wl.acquire();
		let run = tokio::spawn(GracePeriod::new(wl.clone(), grace).run());
		sleep(Duration::from_secs(3600)).await;
		assert!(!run.is_finished(), "held");
		drop(held);
		let released = Instant::now();
		sleep(Duration::from_secs(4)).await;
		drop(wl.acquire());
		timeout(limit, run).await.expect("fires").unwrap();
		assert_eq!(
			released.elapsed(),
			Duration::from_secs(4) + grace,
			"the countdown restarts"
		);
	}
}
