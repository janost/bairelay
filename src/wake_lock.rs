use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::time::Instant;

struct WakeLockInner {
	count: AtomicUsize,
	notify_release: Notify,
	notify_acquire: Notify,
	/// Last 1→0 transition; `None` while the lock is held or was never acquired.
	last_release_at: Mutex<Option<Instant>>,
}

#[derive(Clone)]
pub struct WakeLockCounter {
	inner: Arc<WakeLockInner>,
}

pub struct WakeLockGuard {
	inner: Arc<WakeLockInner>,
}

impl WakeLockCounter {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(WakeLockInner {
				count: AtomicUsize::new(0),
				notify_release: Notify::new(),
				notify_acquire: Notify::new(),
				last_release_at: Mutex::new(None),
			}),
		}
	}

	pub fn acquire(&self) -> WakeLockGuard {
		let prev = self.inner.count.fetch_add(1, Ordering::AcqRel);
		if prev == 0 {
			if let Ok(mut last) = self.inner.last_release_at.lock() {
				*last = None;
			}
			// Stores a permit for a run loop that does not wait yet; `notify_waiters` would lose the
			// edge and leave the camera parked.
			self.inner.notify_acquire.notify_one();
		}
		WakeLockGuard {
			inner: Arc::clone(&self.inner),
		}
	}

	pub fn count(&self) -> usize {
		self.inner.count.load(Ordering::Acquire)
	}

	pub fn is_idle(&self) -> bool {
		self.count() == 0
	}

	/// `None` while the lock is held or was never acquired.
	pub fn idle_since(&self) -> Option<Instant> {
		// An acquire raises the count before it clears the timestamp.
		if !self.is_idle() {
			return None;
		}
		self.inner.last_release_at.lock().ok().and_then(|g| *g)
	}

	pub async fn notified(&self) {
		self.inner.notify_release.notified().await;
	}

	/// Completes on the last release, also on one before the await: `notify_one` stores a permit.
	pub fn notify_future(&self) -> tokio::sync::futures::Notified<'_> {
		self.inner.notify_release.notified()
	}

	/// Parks again on a permit left by an earlier session: it would connect a camera that nobody holds.
	pub async fn wait_for_acquire(&self) {
		loop {
			let notified = self.inner.notify_acquire.notified();
			if !self.is_idle() {
				return;
			}
			notified.await;
			if !self.is_idle() {
				return;
			}
		}
	}
}

impl Default for WakeLockCounter {
	fn default() -> Self {
		Self::new()
	}
}

impl Drop for WakeLockGuard {
	fn drop(&mut self) {
		let prev = self.inner.count.fetch_sub(1, Ordering::AcqRel);
		if prev == 1 {
			// Stamp before the notify: the woken grace timer reads the timestamp.
			if let Ok(mut last) = self.inner.last_release_at.lock() {
				*last = Some(Instant::now());
			}
			// Stores a permit, so a grace timer that does not wait yet still sees this release.
			self.inner.notify_release.notify_one();
		}
	}
}
