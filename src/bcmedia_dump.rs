//! `--dump-bcmedia <dir>`: appends every `BcMedia` packet to a file per stream, for the fixture
//! replay. An error is logged once and never disturbs the live stream.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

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

	pub fn meta_path(&self, camera: &str, kind: RtspStreamKind) -> PathBuf {
		debug_assert!(
			is_safe_camera_name(camera),
			"camera name failed alphabet check: {camera:?}"
		);
		self.root.join(format!("{camera}-{kind}.meta.json"))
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

		// The sidecar first: if it fails, the capture file is untouched.
		let meta_path = config.meta_path(camera, kind);
		write_meta_sidecar(&meta_path, camera, kind)?;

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

pub(crate) fn write_meta_sidecar(
	path: &Path,
	camera: &str,
	kind: RtspStreamKind,
) -> io::Result<()> {
	if let Some(parent) = path.parent() {
		fs::create_dir_all(parent)?;
	}
	let json = serde_json::json!({
		"camera": camera,
		"stream_kind": kind.to_string(),
		"capture_started_at": format_utc_iso8601(SystemTime::now()),
		"bairelay_version": crate::VERSION,
	});
	let mut file = File::create(path)?;
	file.write_all(serde_json::to_string_pretty(&json)?.as_bytes())?;
	file.write_all(b"\n")?;
	Ok(())
}

/// RFC 3339 in whole seconds; empty if the year is outside 0..=9999.
pub(crate) fn format_utc_iso8601(now: SystemTime) -> String {
	let utc = time::OffsetDateTime::from(now);
	utc.replace_nanosecond(0)
		.unwrap_or(utc)
		.format(&time::format_description::well_known::Rfc3339)
		.unwrap_or_default()
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bcmedia::model::{BcMediaIframe, BcMediaPframe, VideoType};
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::time::UNIX_EPOCH;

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
	fn dump_frame_appends_each_packet_as_the_camera_sent_it() {
		let (mut dumped, mut expected, mut scratch) = (Vec::new(), Vec::new(), Vec::new());
		for frame in [sample_iframe(), sample_pframe()] {
			dump_frame(&mut dumped, &frame, &mut scratch).expect("serialize ok");
			expected = frame.serialize(expected).expect("serialize ok");
		}
		assert_eq!(dumped, expected);
	}

	#[test]
	fn meta_sidecar_roundtrips_via_serde_json() {
		let tmp = tempfile::tempdir().expect("tempdir");
		let path = tmp.path().join("cam-main.meta.json");
		write_meta_sidecar(&path, "living-room", RtspStreamKind::Main).expect("write meta");

		let contents = std::fs::read_to_string(&path).expect("read meta");
		let parsed: serde_json::Value = serde_json::from_str(&contents).expect("parse meta");

		assert_eq!(parsed["camera"].as_str(), Some("living-room"));
		assert_eq!(parsed["stream_kind"].as_str(), Some("main"));
		assert_eq!(parsed["bairelay_version"].as_str(), Some(crate::VERSION));

		let captured = parsed["capture_started_at"]
			.as_str()
			.expect("capture_started_at is a string");
		assert_eq!(captured.len(), 20);
		assert!(captured.ends_with('Z'));
		assert_eq!(&captured[4..5], "-");
		assert_eq!(&captured[7..8], "-");
		assert_eq!(&captured[10..11], "T");
		assert_eq!(&captured[13..14], ":");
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
	fn frame_dumper_create_writes_meta_sidecar_and_opens_file() {
		let tmp = tempfile::tempdir().expect("tempdir");
		let cfg = BcMediaDumpConfig::new(tmp.path());
		let dumper = FrameDumper::create(&cfg, "cam-c", RtspStreamKind::Extern)
			.expect("create succeeds on empty dir");
		let meta = tmp.path().join("cam-c-extern.meta.json");
		assert!(meta.exists(), "meta sidecar missing");
		let bcmedia = tmp.path().join("cam-c-extern.bcmedia");
		assert!(bcmedia.exists(), "bcmedia file not opened");
		drop(dumper);
	}

	#[test]
	fn format_utc_iso8601_pre_epoch_does_not_panic() {
		let pre = UNIX_EPOCH - std::time::Duration::from_secs(86_400);
		let s = format_utc_iso8601(pre);
		assert_eq!(s.len(), 20);
		assert!(s.ends_with('Z'));
	}

	#[test]
	fn format_utc_iso8601_known_value() {
		let ts = UNIX_EPOCH + std::time::Duration::from_secs(1_704_067_200);
		assert_eq!(format_utc_iso8601(ts), "2024-01-01T00:00:00Z");

		let ts = UNIX_EPOCH + std::time::Duration::from_secs(1_713_529_845);
		assert_eq!(format_utc_iso8601(ts), "2024-04-19T12:30:45Z");
		let ts = ts + std::time::Duration::from_millis(500);
		assert_eq!(format_utc_iso8601(ts), "2024-04-19T12:30:45Z");
	}
}
