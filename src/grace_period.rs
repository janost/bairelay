use tokio::time::timeout_at;

use crate::wake_lock::WakeLockCounter;

pub struct GracePeriod {
	wake_lock: WakeLockCounter,
}

impl GracePeriod {
	pub fn new(wake_lock: WakeLockCounter) -> Self {
		Self { wake_lock }
	}

	/// Returns once the wake lock is free and its deadline has passed.
	pub async fn run(self) {
		let mut lock = self.wake_lock.subscribe();
		loop {
			let state = *lock.borrow_and_update();
			let Some(deadline) = state.idle_deadline() else {
				// Cannot fail: `self` holds a sender.
				let _ = lock.changed().await;
				continue;
			};
			if timeout_at(deadline, lock.changed()).await.is_err() {
				return;
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::wake_lock::Linger;
	use std::time::Duration;
	use tokio::time::{Instant, sleep, timeout};

	#[tokio::test(start_paused = true)]
	async fn grace_period_ends_at_the_deadline_of_a_free_lock() {
		let secs = Duration::from_secs;
		let wl = WakeLockCounter::new(secs(10));
		let held = wl.acquire(Linger::Viewer);
		let run = tokio::spawn(GracePeriod::new(wl.clone()).run());
		sleep(secs(3600)).await;
		assert!(!run.is_finished(), "held");
		drop(held);
		let released = Instant::now();
		sleep(secs(1)).await;
		drop(wl.acquire(Linger::Event));
		sleep(secs(8)).await;
		assert!(!run.is_finished(), "the viewer's time counts on");
		drop(wl.acquire(Linger::Event));
		timeout(secs(60), run).await.expect("fires").unwrap();
		assert_eq!(released.elapsed(), secs(14));
	}
}
