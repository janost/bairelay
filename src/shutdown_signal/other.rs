use std::future::Future;

pub(super) fn requested() -> impl Future<Output = &'static str> + Send + 'static {
	async {
		// Never resolve: a failed registration must not look like a shutdown request.
		if let Err(e) = tokio::signal::ctrl_c().await {
			tracing::warn!(error = %e, "cannot listen for Ctrl+C");
			std::future::pending::<()>().await;
		}
		"Ctrl+C"
	}
}
