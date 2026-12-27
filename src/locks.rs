//! Lock guards that are taken even when poisoned: the values behind these locks stay valid after a
//! panic, and `expect` would spread one panic to every other holder.

use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

pub(crate) trait MutexPoisonRecover<T> {
	fn lock_recover(&self) -> MutexGuard<'_, T>;
}

impl<T> MutexPoisonRecover<T> for Mutex<T> {
	fn lock_recover(&self) -> MutexGuard<'_, T> {
		self.lock().unwrap_or_else(|e| e.into_inner())
	}
}

pub(crate) trait RwLockPoisonRecover<T> {
	fn read_recover(&self) -> RwLockReadGuard<'_, T>;
	fn write_recover(&self) -> RwLockWriteGuard<'_, T>;
}

impl<T> RwLockPoisonRecover<T> for RwLock<T> {
	fn read_recover(&self) -> RwLockReadGuard<'_, T> {
		self.read().unwrap_or_else(|e| e.into_inner())
	}
	fn write_recover(&self) -> RwLockWriteGuard<'_, T> {
		self.write().unwrap_or_else(|e| e.into_inner())
	}
}
