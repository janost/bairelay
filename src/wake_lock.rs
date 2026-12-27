use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

/// How long the camera stays up after a use, but never longer than after a viewer.
#[derive(Debug, Clone, Copy)]
pub enum Linger {
	/// A player often reconnects.
	Viewer,
	/// A second command often follows, and a wake costs more than some seconds.
	Command,
	/// Has held the lock for some time already.
	Event,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct WakeLockState {
	count: usize,
	/// The latest one of all released guards.
	deadline: Option<Instant>,
}

impl WakeLockState {
	pub(crate) fn idle_deadline(&self) -> Option<Instant> {
		self.deadline.filter(|_| self.count == 0)
	}
}

#[derive(Clone)]
pub struct WakeLockCounter {
	state: watch::Sender<WakeLockState>,
	viewer_linger: Duration,
}

pub struct WakeLockGuard {
	state: watch::Sender<WakeLockState>,
	linger: Duration,
}

impl WakeLockCounter {
	pub fn new(viewer_linger: Duration) -> Self {
		Self {
			state: watch::Sender::default(),
			viewer_linger,
		}
	}

	pub fn acquire(&self, linger: Linger) -> WakeLockGuard {
		self.state.send_modify(|state| state.count += 1);
		let linger = match linger {
			Linger::Viewer => Duration::MAX,
			Linger::Command => Duration::from_secs(15),
			Linger::Event => Duration::from_secs(5),
		};
		WakeLockGuard {
			state: self.state.clone(),
			linger: linger.min(self.viewer_linger),
		}
	}

	pub fn count(&self) -> usize {
		self.state.borrow().count
	}

	pub fn is_idle(&self) -> bool {
		self.count() == 0
	}

	/// When the camera may sleep. `None` while the lock is held or was never acquired.
	pub fn idle_deadline(&self) -> Option<Instant> {
		self.state.borrow().idle_deadline()
	}

	pub(crate) fn subscribe(&self) -> watch::Receiver<WakeLockState> {
		self.state.subscribe()
	}

	pub async fn wait_for_acquire(&self) {
		// Cannot fail: `self` holds a sender.
		let _ = self.subscribe().wait_for(|state| state.count > 0).await;
	}

	pub async fn wait_for_idle(&self) {
		// Cannot fail: `self` holds a sender.
		let _ = self.subscribe().wait_for(|state| state.count == 0).await;
	}
}

impl Drop for WakeLockGuard {
	fn drop(&mut self) {
		self.state.send_modify(|state| {
			state.count -= 1;
			state.deadline = state.deadline.max(Some(Instant::now() + self.linger));
		});
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::time::{sleep, timeout};

	#[tokio::test(start_paused = true)]
	async fn the_deadline_is_the_latest_of_all_uses() {
		use Linger::{Command, Event, Viewer};
		let secs = Duration::from_secs;
		for (configured, uses, deadline) in [
			(45, &[(Viewer, 0)][..], 45),
			(45, &[(Command, 0)], 15),
			(45, &[(Event, 0)], 5),
			(45, &[(Viewer, 0), (Event, 20)], 45),
			(45, &[(Viewer, 0), (Command, 40)], 55),
			(10, &[(Command, 0)], 10),
			(3, &[(Event, 0)], 3),
		] {
			let row = format!("{configured} s, {uses:?}");
			let wl = WakeLockCounter::new(secs(configured));
			assert_eq!(wl.idle_deadline(), None, "{row}: never acquired");
			let start = Instant::now();
			for &(linger, released) in uses {
				let (guard, other) = (wl.acquire(linger), wl.acquire(linger));
				tokio::time::sleep_until(start + secs(released)).await;
				drop(other);
				assert_eq!((wl.count(), wl.idle_deadline()), (1, None), "{row}: held");
				drop(guard);
			}
			assert_eq!(wl.count(), 0, "{row}");
			assert_eq!(wl.idle_deadline(), Some(start + secs(deadline)), "{row}");
		}
	}

	#[tokio::test(start_paused = true)]
	async fn wait_for_acquire_returns_only_while_the_lock_is_held() {
		let wl = WakeLockCounter::new(Duration::from_secs(45));
		drop(wl.acquire(Linger::Viewer));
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
				wl.acquire(Linger::Viewer)
			}
		);
		woken.expect("woken");
		assert_eq!(start.elapsed(), Duration::from_secs(5), "parked waiter");
		timeout(Duration::from_secs(1), wl.wait_for_acquire())
			.await
			.expect("already held");
	}
}
