#![cfg_attr(test, allow(clippy::disallowed_methods))]

pub mod audio_presence;
pub mod bc_opts;
pub mod bcmedia_dump;
pub mod camera;
pub mod camera_provider;
pub mod camera_tasks;
pub mod capabilities;
pub mod cli;
pub mod cli_convert;
pub mod config;
pub mod grace_period;
pub mod hassio;
pub mod local_time;
mod locks;
pub mod log_fields;
pub mod mqtt_dispatch;
pub mod mqtt_loop;
pub mod oneshot;
pub mod orchestrator;
pub mod power;
pub mod preview_overlay;
pub mod preview_state;
pub mod ptz;
pub mod push_listener;
pub mod run_support;
pub mod shutdown_signal;
pub mod startup_wake;
pub mod status_cache;
pub mod stream_source;
pub mod supervisor;
pub mod talk;
pub mod tls_load;
pub mod wake_events;
pub mod wake_lock;
pub mod watchdog;
pub mod webhook_listener;

#[cfg(test)]
mod replay_tests;

/// The nightly workflow sets `BAIRELAY_VERSION` to a version that names the commit.
pub const VERSION: &str = match option_env!("BAIRELAY_VERSION") {
	Some(version) => version,
	None => env!("CARGO_PKG_VERSION"),
};

#[cfg(test)]
pub(crate) mod test_logs {
	use std::sync::{Arc, Mutex};

	struct LogSink(Arc<Mutex<Vec<u8>>>);

	impl std::io::Write for LogSink {
		fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
			self.0.lock().unwrap().extend_from_slice(bytes);
			Ok(bytes.len())
		}

		fn flush(&mut self) -> std::io::Result<()> {
			Ok(())
		}
	}

	pub(crate) struct Captured {
		buf: Arc<Mutex<Vec<u8>>>,
		_guard: tracing::subscriber::DefaultGuard,
	}

	impl Captured {
		pub(crate) fn text(&self) -> String {
			String::from_utf8_lossy(&self.buf.lock().unwrap()).into_owned()
		}
	}

	/// Sees only this thread: use a current-thread runtime.
	pub(crate) fn capture_at(level: tracing::Level) -> Captured {
		// Without a global subscriber, a log call that another thread reaches first stays off.
		static GLOBAL: std::sync::Once = std::sync::Once::new();
		GLOBAL.call_once(|| {
			tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
		});
		let buf = Arc::new(Mutex::new(Vec::new()));
		let sink = Arc::clone(&buf);
		let subscriber = tracing_subscriber::fmt()
			.fmt_fields(crate::log_fields::EscapedFields)
			.with_ansi(false)
			.without_time()
			.with_max_level(level)
			.with_writer(move || LogSink(Arc::clone(&sink)))
			.finish();
		Captured {
			buf,
			_guard: tracing::subscriber::set_default(subscriber),
		}
	}

	#[test]
	fn captures_a_line_that_another_thread_logged_first() {
		fn line() {
			tracing::warn!("one callsite");
		}
		let logs = capture_at(tracing::Level::WARN);
		std::thread::spawn(line).join().unwrap();
		line();
		assert!(logs.text().contains("one callsite"));
	}
}

#[cfg(test)]
pub(crate) mod test_values {
	use bairelay_neolink_core::bc::xml::LedState;

	pub(crate) fn fake_jpeg(width: u32, height: u32) -> bytes::Bytes {
		let img = image::RgbImage::from_pixel(width, height, image::Rgb([127, 127, 127]));
		let mut out = std::io::Cursor::new(Vec::new());
		img.write_to(&mut out, image::ImageFormat::Jpeg).unwrap();
		out.into_inner().into()
	}

	/// What the mock client records for a `publish_preview` of `picture`.
	pub(crate) async fn preview_rows(picture: &[u8]) -> Vec<(Vec<u8>, bool)> {
		let (mqtt, mock) = bairelay_mqtt::test_support::mock_client();
		let publisher = bairelay_mqtt::StatusPublisher::new(&mqtt, "bairelay", "cam");
		publisher.publish_preview(picture).await.unwrap();
		mock.on("bairelay/cam/status/preview")
	}

	pub(crate) fn led_state(ir: &str, light: &str) -> LedState {
		LedState {
			state: ir.into(),
			light_state: light.into(),
		}
	}
}
