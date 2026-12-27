//! `--dump-bcmedia <dir>`: appends every `BcMedia` packet to a file per stream. An error is logged
//! once and never disturbs the live stream.

use std::fs::{self, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use bairelay_neolink_core::bcmedia::model::BcMedia;
use bairelay_rtsp::url::StreamKind as RtspStreamKind;

#[derive(Debug, Clone)]
pub struct BcMediaDumpConfig {
	pub root: PathBuf,
}

impl BcMediaDumpConfig {
	pub fn new<P: Into<PathBuf>>(root: P) -> Self {
		Self { root: root.into() }
	}

	pub fn bcmedia_path(&self, camera: &str, kind: RtspStreamKind) -> PathBuf {
		debug_assert!(
			is_safe_camera_name(camera),
			"camera name failed alphabet check: {camera:?}"
		);
		self.root.join(format!("{camera}-{kind}.bcmedia"))
	}
}

/// The name becomes part of a path. `config::validate_camera_name` has already checked it.
fn is_safe_camera_name(s: &str) -> bool {
	!s.is_empty()
		&& s.chars()
			.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub struct FrameDumper {
	writer: Box<dyn Write + Send>,
	camera: String,
	kind: RtspStreamKind,
	/// Reused for every frame.
	scratch: Vec<u8>,
	logged_serialize_err: bool,
	logged_io_err: bool,
}

impl FrameDumper {
	pub fn create(
		config: &BcMediaDumpConfig,
		camera: &str,
		kind: RtspStreamKind,
	) -> io::Result<Self> {
		fs::create_dir_all(&config.root)?;

		let file = OpenOptions::new()
			.create(true)
			.append(true)
			.open(config.bcmedia_path(camera, kind))?;

		Ok(Self {
			writer: Box::new(BufWriter::new(file)),
			camera: camera.to_string(),
			kind,
			scratch: Vec::new(),
			logged_serialize_err: false,
			logged_io_err: false,
		})
	}

	#[cfg(test)]
	#[doc(hidden)]
	pub(crate) fn from_parts(
		camera: &str,
		kind: RtspStreamKind,
		writer: Box<dyn Write + Send>,
	) -> Self {
		Self {
			writer,
			camera: camera.to_string(),
			kind,
			scratch: Vec::new(),
			logged_serialize_err: false,
			logged_io_err: false,
		}
	}

	pub fn write_frame(&mut self, frame: &BcMedia) {
		match dump_frame(&mut self.writer, frame, &mut self.scratch) {
			Ok(()) => {}
			Err(DumpError::Serialize(e)) => {
				if !self.logged_serialize_err {
					tracing::warn!(
						camera = %self.camera,
						stream = ?self.kind,
						error = %e,
						"BcMedia serialize failed during capture; subsequent failures suppressed"
					);
					self.logged_serialize_err = true;
				}
			}
			Err(DumpError::Io(e)) => {
				if !self.logged_io_err {
					tracing::warn!(
						camera = %self.camera,
						stream = ?self.kind,
						error = %e,
						"BcMedia capture IO failed; subsequent failures suppressed"
					);
					self.logged_io_err = true;
				}
			}
		}
	}

	pub fn flush(&mut self) {
		if let Err(e) = self.writer.flush() {
			tracing::warn!(
				camera = %self.camera,
				stream = ?self.kind,
				error = %e,
				"flushing BcMedia capture on teardown failed"
			);
		}
	}
}

#[derive(Debug)]
pub(crate) enum DumpError {
	Serialize(bairelay_neolink_core::Error),
	Io(io::Error),
}

pub(crate) fn dump_frame<W: Write>(
	writer: &mut W,
	frame: &BcMedia,
	scratch: &mut Vec<u8>,
) -> Result<(), DumpError> {
	scratch.clear();
	frame
		.serialize(&mut *scratch)
		.map_err(DumpError::Serialize)?;
	writer.write_all(scratch).map_err(DumpError::Io)?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bcmedia::model::{BcMediaIframe, BcMediaPframe, VideoType};
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};

	fn sample_iframe() -> BcMedia {
		BcMedia::Iframe(BcMediaIframe {
			video_type: VideoType::H265,
			microseconds: 100_000,
			time: Some(1_700_000_000),
			data: (0..40u8).collect(),
		})
	}

	fn sample_pframe() -> BcMedia {
		BcMedia::Pframe(BcMediaPframe {
			video_type: VideoType::H265,
			microseconds: 133_333,
			data: (0..56u8).collect(),
		})
	}

	#[test]
	fn frame_dumper_create_fails_on_unwritable_path() {
		let tmp = tempfile::tempdir().expect("tempdir");
		let blocker = tmp.path().join("blocker");
		std::fs::write(&blocker, b"not a directory").expect("write blocker");
		let config = BcMediaDumpConfig::new(blocker);
		let result = FrameDumper::create(&config, "cam", RtspStreamKind::Main);
		assert!(result.is_err(), "expected error, got {:?}", result.is_ok());
	}

	struct FailingWriter {
		calls: Arc<AtomicUsize>,
	}

	impl Write for FailingWriter {
		fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
			self.calls.fetch_add(1, Ordering::Relaxed);
			Err(io::Error::from(io::ErrorKind::BrokenPipe))
		}

		fn flush(&mut self) -> io::Result<()> {
			Ok(())
		}
	}

	#[test]
	fn frame_dumper_keeps_writing_after_an_io_error_and_logs_it_once() {
		let logs = crate::test_logs::capture_at(tracing::Level::WARN);
		let calls = Arc::new(AtomicUsize::new(0));
		let writer = FailingWriter {
			calls: calls.clone(),
		};
		let mut dumper = FrameDumper::from_parts("cam", RtspStreamKind::Main, Box::new(writer));
		for _ in 0..3 {
			dumper.write_frame(&sample_iframe());
		}
		assert_eq!(calls.load(Ordering::Relaxed), 3);
		assert_eq!(logs.text().matches("capture IO failed").count(), 1);
	}

	#[test]
	fn a_restart_appends_to_the_packets_as_the_camera_sent_them() {
		let tmp = tempfile::tempdir().expect("tempdir");
		let cfg = BcMediaDumpConfig::new(tmp.path());
		let mut expected = vec![];
		for _ in 0..2 {
			let mut dumper = FrameDumper::create(&cfg, "cam-c", RtspStreamKind::Extern).unwrap();
			for frame in [sample_iframe(), sample_pframe()] {
				dumper.write_frame(&frame);
				expected = frame.serialize(expected).unwrap();
			}
		}
		let dumped = std::fs::read(tmp.path().join("cam-c-extern.bcmedia")).unwrap();
		assert_eq!(dumped, expected);
	}
}
