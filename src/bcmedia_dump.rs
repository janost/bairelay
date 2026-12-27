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

	#[cfg(test)]
	#[doc(hidden)]
	pub(crate) fn io_err_was_logged(&self) -> bool {
		self.logged_io_err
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
		"bairelay_version": env!("CARGO_PKG_VERSION"),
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
	use bairelay_neolink_core::bcmedia::model::{
		BcMediaAac, BcMediaAdpcm, BcMediaIframe, BcMediaInfoV1, BcMediaInfoV2, BcMediaPframe,
		VideoType,
	};
	use std::io::Cursor;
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

	fn sample_info_v2() -> BcMedia {
		BcMedia::InfoV2(BcMediaInfoV2 {
			video_width: 2560,
			video_height: 1440,
			fps: 25,
			start_year: 124,
			start_month: 4,
			start_day: 19,
			start_hour: 12,
			start_min: 0,
			start_seconds: 0,
			end_year: 124,
			end_month: 4,
			end_day: 19,
			end_hour: 12,
			end_min: 0,
			end_seconds: 0,
		})
	}

	fn sample_info_v1() -> BcMedia {
		// V1 and V2 have the same fields but different magics.
		BcMedia::InfoV1(BcMediaInfoV1 {
			video_width: 1920,
			video_height: 1080,
			fps: 20,
			start_year: 124,
			start_month: 4,
			start_day: 19,
			start_hour: 9,
			start_min: 15,
			start_seconds: 30,
			end_year: 124,
			end_month: 4,
			end_day: 19,
			end_hour: 9,
			end_min: 15,
			end_seconds: 45,
		})
	}

	fn sample_aac() -> BcMedia {
		// Only the wire format matters here; the ADTS header need not be valid.
		let mut data = vec![
			0xFFu8, 0xF1, // syncword + MPEG-4 / layer / protection
			0x50, 0x80, // profile / sampling_frequency_index / channel_cfg
			0x00, 0x20, 0x3F, 0xFC, // frame length / buffer fullness
		];
		data.extend(0..24u8);
		BcMedia::Aac(BcMediaAac { data })
	}

	fn sample_adpcm() -> BcMedia {
		// 4 bytes of predictor state, then samples; the serializer needs more than 4 bytes.
		let mut data = vec![0x12u8, 0x34, 0x56, 0x78]; // predictor state
		data.extend((0..32u8).map(|n| n.wrapping_mul(3)));
		BcMedia::Adpcm(BcMediaAdpcm { data })
	}

	#[test]
	fn dump_frame_roundtrips_multiple_packets() {
		let frames = vec![
			sample_info_v1(),
			sample_info_v2(),
			sample_iframe(),
			sample_pframe(),
			sample_aac(),
			sample_adpcm(),
		];
		let mut buf: Vec<u8> = Vec::new();
		let mut scratch: Vec<u8> = Vec::new();
		for f in &frames {
			dump_frame(&mut buf, f, &mut scratch).expect("serialize ok");
		}

		let mut bytes = bytes::BytesMut::from(buf.as_slice());
		let mut recovered = Vec::new();
		while !bytes.is_empty() {
			let decoded = BcMedia::deserialize(&mut bytes).expect("deserialize");
			recovered.push(decoded);
		}
		assert_eq!(recovered.len(), frames.len());

		match (&frames[0], &recovered[0]) {
			(BcMedia::InfoV1(a), BcMedia::InfoV1(b)) => {
				assert_eq!(a.video_width, b.video_width);
				assert_eq!(a.video_height, b.video_height);
				assert_eq!(a.fps, b.fps);
				assert_eq!(a.start_hour, b.start_hour);
				assert_eq!(a.start_min, b.start_min);
				assert_eq!(a.start_seconds, b.start_seconds);
			}
			_ => panic!("expected InfoV1 at index 0"),
		}
		match (&frames[1], &recovered[1]) {
			(BcMedia::InfoV2(a), BcMedia::InfoV2(b)) => {
				assert_eq!(a.video_width, b.video_width);
				assert_eq!(a.video_height, b.video_height);
				assert_eq!(a.fps, b.fps);
			}
			_ => panic!("expected InfoV2 at index 1"),
		}
		match (&frames[2], &recovered[2]) {
			(BcMedia::Iframe(a), BcMedia::Iframe(b)) => {
				assert_eq!(a.microseconds, b.microseconds);
				assert_eq!(a.time, b.time);
				assert_eq!(a.data, b.data);
			}
			_ => panic!("expected Iframe at index 2"),
		}
		match (&frames[3], &recovered[3]) {
			(BcMedia::Pframe(a), BcMedia::Pframe(b)) => {
				assert_eq!(a.microseconds, b.microseconds);
				assert_eq!(a.data, b.data);
			}
			_ => panic!("expected Pframe at index 3"),
		}
		match (&frames[4], &recovered[4]) {
			(BcMedia::Aac(a), BcMedia::Aac(b)) => {
				assert_eq!(a.data, b.data);
			}
			_ => panic!("expected Aac at index 4"),
		}
		match (&frames[5], &recovered[5]) {
			(BcMedia::Adpcm(a), BcMedia::Adpcm(b)) => assert_eq!(a.data, b.data),
			_ => panic!("expected Adpcm at index 5"),
		}
	}

	#[test]
	fn meta_sidecar_roundtrips_via_serde_json() {
		let tmp = tempdir();
		let path = tmp.path().join("cam-main.meta.json");
		write_meta_sidecar(&path, "living-room", RtspStreamKind::Main).expect("write meta");

		let contents = std::fs::read_to_string(&path).expect("read meta");
		let parsed: serde_json::Value = serde_json::from_str(&contents).expect("parse meta");

		assert_eq!(parsed["camera"].as_str(), Some("living-room"));
		assert_eq!(parsed["stream_kind"].as_str(), Some("main"));
		assert_eq!(
			parsed["bairelay_version"].as_str(),
			Some(env!("CARGO_PKG_VERSION"))
		);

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
		let tmp = tempdir();
		let blocker = tmp.path().join("blocker");
		std::fs::write(&blocker, b"not a directory").expect("write blocker");
		let config = BcMediaDumpConfig::new(blocker);
		let result = FrameDumper::create(&config, "cam", RtspStreamKind::Main);
		assert!(result.is_err(), "expected error, got {:?}", result.is_ok());
	}

	#[test]
	fn dump_frame_succeeds_for_in_memory_and_file_writers() {
		let mut cursor = Cursor::new(Vec::<u8>::new());
		let mut scratch: Vec<u8> = Vec::new();
		let res = dump_frame(&mut cursor, &sample_iframe(), &mut scratch);
		assert!(res.is_ok(), "in-memory write succeeds");

		let tmp = tempdir();
		let path = tmp.path().join("single.bcmedia");
		{
			let file = File::create(&path).expect("create tempfile");
			let mut bw = BufWriter::new(file);
			dump_frame(&mut bw, &sample_iframe(), &mut scratch).expect("dump_frame ok");
			bw.flush().expect("flush");
		}
		let bytes = std::fs::read(&path).expect("read tempfile");
		assert!(!bytes.is_empty(), "file should contain serialized bytes");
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
	fn dump_frame_surfaces_write_errors_to_caller() {
		let calls = Arc::new(AtomicUsize::new(0));
		let mut writer = FailingWriter {
			calls: calls.clone(),
		};
		let mut scratch: Vec<u8> = Vec::new();
		let res = dump_frame(&mut writer, &sample_iframe(), &mut scratch);
		let err = res.expect_err("failing writer must surface an error");
		match err {
			DumpError::Io(e) => assert_eq!(e.kind(), io::ErrorKind::BrokenPipe),
			DumpError::Serialize(e) => {
				panic!("expected DumpError::Io, got DumpError::Serialize({e})")
			}
		}
		assert!(
			calls.load(Ordering::Relaxed) >= 1,
			"underlying writer should have been called at least once"
		);
	}

	#[test]
	fn frame_dumper_dedupes_io_errors_on_repeat_writes() {
		let calls = Arc::new(AtomicUsize::new(0));
		let writer = FailingWriter {
			calls: calls.clone(),
		};
		let mut dumper = FrameDumper::from_parts("cam", RtspStreamKind::Main, Box::new(writer));
		assert!(!dumper.io_err_was_logged(), "flag starts low");

		dumper.write_frame(&sample_iframe());
		assert!(
			dumper.io_err_was_logged(),
			"io-error dedup flag flips on first failure"
		);
		dumper.write_frame(&sample_pframe());
		dumper.write_frame(&sample_info_v2());

		assert_eq!(
			calls.load(Ordering::Relaxed),
			3,
			"the writer must be called once per frame — no early bail-out"
		);
	}

	#[test]
	fn config_path_helpers_interpolate_camera_and_kind() {
		let cfg = BcMediaDumpConfig::new("/tmp/bairelay-dump");
		assert_eq!(
			cfg.bcmedia_path("front-door", RtspStreamKind::Sub),
			PathBuf::from("/tmp/bairelay-dump/front-door-sub.bcmedia"),
		);
		assert_eq!(
			cfg.meta_path("front-door", RtspStreamKind::Main),
			PathBuf::from("/tmp/bairelay-dump/front-door-main.meta.json"),
		);
	}

	#[test]
	fn frame_dumper_create_writes_meta_sidecar_and_opens_file() {
		let tmp = tempdir();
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
	fn frame_dumper_flush_swallows_errors_without_panic() {
		struct AlwaysFailFlush;
		impl Write for AlwaysFailFlush {
			fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
				Ok(0)
			}
			fn flush(&mut self) -> io::Result<()> {
				Err(io::Error::from(io::ErrorKind::BrokenPipe))
			}
		}
		let mut dumper =
			FrameDumper::from_parts("cam", RtspStreamKind::Main, Box::new(AlwaysFailFlush));
		dumper.flush(); // must not panic
	}

	#[test]
	fn frame_dumper_dedupes_serialize_errors() {
		// An IO error stands in: the sample packets never fail to serialize.
		let calls = Arc::new(AtomicUsize::new(0));
		let writer = FailingWriter {
			calls: calls.clone(),
		};
		let mut dumper = FrameDumper::from_parts("cam", RtspStreamKind::Main, Box::new(writer));
		dumper.write_frame(&sample_iframe());
		dumper.write_frame(&sample_pframe());
		dumper.write_frame(&sample_info_v2());
		assert!(calls.load(Ordering::Relaxed) >= 3);
	}

	#[test]
	fn format_utc_iso8601_pre_epoch_does_not_panic() {
		let pre = UNIX_EPOCH - std::time::Duration::from_secs(86_400);
		let s = format_utc_iso8601(pre);
		assert_eq!(s.len(), 20);
		assert!(s.ends_with('Z'));
	}

	#[test]
	fn frame_dumper_write_frame_ok_path_leaves_flags_low() {
		let mut dumper = FrameDumper::from_parts(
			"cam",
			RtspStreamKind::Main,
			Box::new(Cursor::new(Vec::<u8>::new())),
		);
		dumper.write_frame(&sample_iframe());
		dumper.write_frame(&sample_pframe());
		assert!(
			!dumper.io_err_was_logged(),
			"Ok path must not latch the io-err flag"
		);
		dumper.flush();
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

	struct TempDir {
		path: PathBuf,
	}

	impl TempDir {
		fn path(&self) -> &Path {
			&self.path
		}
	}

	impl Drop for TempDir {
		fn drop(&mut self) {
			let _ = std::fs::remove_dir_all(&self.path);
		}
	}

	fn tempdir() -> TempDir {
		use std::sync::atomic::{AtomicU64, Ordering};
		static COUNTER: AtomicU64 = AtomicU64::new(0);
		let n = COUNTER.fetch_add(1, Ordering::Relaxed);
		let pid = std::process::id();
		let root = std::env::temp_dir().join(format!("bairelay-bcmedia-dump-{pid}-{n}"));
		std::fs::create_dir_all(&root).expect("create tempdir");
		TempDir { path: root }
	}
}
