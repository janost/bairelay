use tokio::sync::watch;
use tokio::time::Instant;

#[derive(Clone, Copy, Default)]
pub(crate) struct WakeLockState {
	pub(crate) count: usize,
	/// Last 1→0 transition; `None` while the lock is held or was never acquired.
	pub(crate) idle_since: Option<Instant>,
}

#[derive(Clone, Default)]
pub struct WakeLockCounter {
	state: watch::Sender<WakeLockState>,
}

pub struct WakeLockGuard {
	state: watch::Sender<WakeLockState>,
}

impl WakeLockCounter {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn acquire(&self) -> WakeLockGuard {
		self.state.send_modify(|state| {
			state.count += 1;
			state.idle_since = None;
		});
		WakeLockGuard {
			state: self.state.clone(),
		}
	}

	pub fn count(&self) -> usize {
		self.state.borrow().count
	}

	pub fn is_idle(&self) -> bool {
		self.count() == 0
	}

	/// `None` while the lock is held or was never acquired.
	pub fn idle_since(&self) -> Option<Instant> {
		self.state.borrow().idle_since
	}

	pub(crate) fn subscribe(&self) -> watch::Receiver<WakeLockState> {
		self.state.subscribe()
	}

	pub async fn wait_for_acquire(&self) {
		// Cannot fail: `self` holds a sender.
		let _ = self.subscribe().wait_for(|state| state.count > 0).await;
	}
}

impl Drop for WakeLockGuard {
	fn drop(&mut self) {
		self.state.send_modify(|state| {
			state.count -= 1;
			if state.count == 0 {
				state.idle_since = Some(Instant::now());
			}
		});
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::time::Duration;
	use tokio::time::{sleep, timeout};

	#[tokio::test(start_paused = true)]
	async fn count_and_idle_since_follow_the_guards() {
		let wl = WakeLockCounter::new();
		assert_eq!((wl.count(), wl.idle_since()), (0, None), "never acquired");
		let (a, b) = (wl.acquire(), wl.acquire());
		drop(a);
		assert_eq!((wl.count(), wl.idle_since()), (1, None), "one guard left");
		drop(b);
		let released = Instant::now();
		assert_eq!((wl.count(), wl.idle_since()), (0, Some(released)));
		sleep(Duration::from_secs(10)).await;
		let c = wl.acquire();
		assert_eq!(wl.idle_since(), None, "held again");
		drop(c);
		assert_eq!(wl.idle_since(), Some(released + Duration::from_secs(10)));
	}

	#[tokio::test(start_paused = true)]
	async fn wait_for_acquire_returns_only_while_the_lock_is_held() {
		let wl = WakeLockCounter::new();
		drop(wl.acquire());
		assert!(
			timeout(Duration::from_secs(3600), wl.wait_for_acquire())
				.await
				.is_err(),
			"a released lock must not wake a parked camera"
		);

		let start = Instant::now();
		let (woken, _held) = tokio::join!(
			timeout(Duration::from_secs(60), wl.wait_for_acquire()),
			async {
				sleep(Duration::from_secs(5)).await;
				wl.acquire()
			}
		);
		woken.expect("woken");
		assert_eq!(start.elapsed(), Duration::from_secs(5), "parked waiter");
		timeout(Duration::from_secs(1), wl.wait_for_acquire())
			.await
			.expect("already held");
	}
}
