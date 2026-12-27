//! The MQTT event loop is no service here: camera teardown still publishes, so MQTT must outlive the
//! others and has its own token.

use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct Service {
	name: String,
	handle: JoinHandle<()>,
}

/// Dropping it does not cancel the token: call [`Supervisor::shutdown`].
pub struct Supervisor {
	cancel: CancellationToken,
	services: Vec<Service>,
}

impl Supervisor {
	pub fn new(cancel: CancellationToken) -> Self {
		Self {
			cancel,
			services: Vec::new(),
		}
	}

	pub fn spawn<F, Fut>(&mut self, name: impl Into<String>, body: F)
	where
		F: FnOnce(CancellationToken) -> Fut + Send + 'static,
		Fut: std::future::Future<Output = ()> + Send + 'static,
	{
		let name = name.into();
		let cancel = self.cancel.clone();
		let handle = tokio::spawn(async move {
			body(cancel).await;
		});
		tracing::debug!(service = %name, "service spawned");
		self.services.push(Service { name, handle });
	}

	#[cfg(test)]
	pub(crate) fn len(&self) -> usize {
		self.services.len()
	}

	#[cfg(test)]
	pub(crate) fn is_empty(&self) -> bool {
		self.services.is_empty()
	}

	/// All services share one `budget`; one still running at the deadline is abandoned.
	pub async fn shutdown(mut self, budget: Duration) {
		self.cancel.cancel();
		let deadline = tokio::time::Instant::now() + budget;
		for Service { name, handle } in self.services.drain(..) {
			match tokio::time::timeout_at(deadline, handle).await {
				Ok(Ok(())) => tracing::debug!(service = %name, "service exited cleanly"),
				Ok(Err(e)) => tracing::warn!(service = %name, error = %e, "service panicked"),
				Err(_) => tracing::warn!(
					service = %name,
					budget_secs = budget.as_secs_f64(),
					"service shutdown timed out; abandoning"
				),
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};

	#[tokio::test]
	async fn spawn_increments_len_and_runs_body() {
		let counter = Arc::new(AtomicUsize::new(0));
		let mut sup = Supervisor::new(CancellationToken::new());
		let c = Arc::clone(&counter);
		sup.spawn("worker", move |_cancel| async move {
			c.fetch_add(1, Ordering::SeqCst);
		});
		assert_eq!(sup.len(), 1);
		sup.shutdown(Duration::from_secs(1)).await;
		assert_eq!(counter.load(Ordering::SeqCst), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn shutdown_cancels_long_running_service() {
		let mut sup = Supervisor::new(CancellationToken::new());
		sup.spawn("idler", move |cancel| async move {
			cancel.cancelled().await;
		});
		let start = tokio::time::Instant::now();
		sup.shutdown(Duration::from_secs(1)).await;
		assert_eq!(start.elapsed(), Duration::ZERO);
	}

	#[tokio::test(start_paused = true)]
	async fn shutdown_times_out_on_wedged_service() {
		let mut sup = Supervisor::new(CancellationToken::new());
		sup.spawn("wedged", move |_cancel| async move {
			tokio::time::sleep(Duration::from_secs(86_400)).await;
		});
		let start = tokio::time::Instant::now();
		sup.shutdown(Duration::from_millis(50)).await;
		let elapsed = start.elapsed();
		assert!(
			elapsed < Duration::from_secs(1),
			"shutdown must not block past the timeout, took {elapsed:?}"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn wedged_services_share_one_shutdown_budget() {
		let mut sup = Supervisor::new(CancellationToken::new());
		for name in ["a", "b", "c"] {
			sup.spawn(name, move |_cancel| async move {
				tokio::time::sleep(Duration::from_secs(86_400)).await;
			});
		}
		let start = tokio::time::Instant::now();
		sup.shutdown(Duration::from_secs(2)).await;
		assert_eq!(start.elapsed(), Duration::from_secs(2));
	}

	#[tokio::test]
	async fn empty_supervisor_shuts_down_immediately() {
		let sup = Supervisor::new(CancellationToken::new());
		assert!(sup.is_empty());
		sup.shutdown(Duration::from_secs(1)).await;
	}

	#[tokio::test]
	async fn shutdown_logs_panicking_service_via_join_error() {
		let mut sup = Supervisor::new(CancellationToken::new());
		sup.spawn("panicker", move |_cancel| async move {
			panic!("intentional");
		});
		sup.shutdown(Duration::from_secs(1)).await;
	}
}
