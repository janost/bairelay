use std::io::Write;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{BcCamera, CameraDriver, StreamKind, VideoStream};
use bairelay_neolink_core::bcmedia::model::{BcMedia, VideoType};

use super::output::Outcome;

// As in neolink's `image --use-stream`.
const FIRST_IFRAME_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn via_snap(cam: &dyn CameraDriver, output_path: Option<&Path>) -> Result<Outcome> {
	let jpeg = cam.get_snapshot().await.context("get_snapshot failed")?;
	let (bytes, path) = write_payload(&jpeg, output_path, "JPEG")?;
	Ok(Outcome::Snapshot {
		bytes,
		path,
		format: "jpeg".into(),
	})
}

pub async fn via_stream(cam: &BcCamera, output_path: Option<&Path>) -> Result<Outcome> {
	let mut stream = cam
		.start_video(StreamKind::Main, 100)
		.await
		.context("start_video failed")?;
	let result = drain_first_iframe(&mut stream, FIRST_IFRAME_TIMEOUT).await;
	let _ = cam.stop_video(StreamKind::Main).await;
	finish_stream_capture(result, output_path)
}

pub(crate) fn finish_stream_capture(
	drain_result: Result<bairelay_neolink_core::bcmedia::model::BcMediaIframe>,
	output_path: Option<&Path>,
) -> Result<Outcome> {
	let iframe = drain_result?;
	let format = iframe_format_label(&iframe);
	let (bytes, path) = write_payload(&iframe.data, output_path, format)?;
	Ok(Outcome::Snapshot {
		bytes,
		path,
		format: format.into(),
	})
}

/// The caller sends `stop_video`, also after an error.
pub(crate) async fn drain_first_iframe(
	stream: &mut dyn VideoStream,
	window: Duration,
) -> Result<bairelay_neolink_core::bcmedia::model::BcMediaIframe> {
	let deadline = tokio::time::Instant::now() + window;
	loop {
		let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
		if remaining.is_zero() {
			anyhow::bail!("no I-frame received within {}s", window.as_secs());
		}
		match tokio::time::timeout(remaining, stream.get_data()).await {
			Ok(Ok(Ok(BcMedia::Iframe(i)))) => return Ok(i),
			Ok(Ok(Err(e))) => return Err(e).context("stream read error"),
			Ok(Err(e)) => return Err(e).context("stream receive error"),
			Ok(Ok(Ok(_))) | Err(_) => {}
		}
	}
}

pub(crate) fn iframe_format_label(
	i: &bairelay_neolink_core::bcmedia::model::BcMediaIframe,
) -> &'static str {
	match i.video_type {
		VideoType::H264 => "h264",
		VideoType::H265 => "h265",
	}
}

fn write_payload(
	data: &[u8],
	output_path: Option<&Path>,
	label: &str,
) -> Result<(usize, Option<String>)> {
	write_payload_to(&mut std::io::stdout(), data, output_path, label)
}

pub(crate) fn write_payload_to<W: Write>(
	sink: &mut W,
	data: &[u8],
	output_path: Option<&Path>,
	label: &str,
) -> Result<(usize, Option<String>)> {
	let bytes = data.len();
	let path = match output_path {
		Some(p) => {
			write_file(p, data).with_context(|| format!("failed to write {}", p.display()))?;
			Some(p.display().to_string())
		}
		None => {
			sink.write_all(data)
				.with_context(|| format!("failed to write {} to stdout", label))?;
			None
		}
	};
	Ok((bytes, path))
}

fn write_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
	use std::io::ErrorKind::{
		InvalidInput, PermissionDenied, ReadOnlyFilesystem, ResourceBusy, Unsupported,
	};
	// A new file in its place would break a link, a pipe or a device.
	let old = path.symlink_metadata().ok().filter(|old| old.is_file());
	#[cfg(unix)]
	let old = old.filter(|old| std::os::unix::fs::MetadataExt::nlink(old) == 1);
	if let Some(old) = old {
		let done = replace_file(path, &old, data);
		match done.as_ref().map_err(std::io::Error::kind) {
			// The directory or a mount of this one file forbids a new file, or it cannot get the
			// rights of the old one: `InvalidInput` is an owner that this user namespace lacks.
			Err(
				PermissionDenied | ReadOnlyFilesystem | ResourceBusy | Unsupported | InvalidInput,
			) => {}
			_ => return done,
		}
	}
	std::fs::write(path, data)
}

/// The old file stays until the new one is complete, so that a full disk does not cost it.
fn replace_file(path: &Path, old: &std::fs::Metadata, data: &[u8]) -> std::io::Result<()> {
	let mut new = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(path))?;
	// The mode does not show the rights of an ACL, and a new file takes that of its directory.
	#[cfg(target_os = "linux")]
	for file in [path, new.path()] {
		if rustix::fs::getxattr(file, "system.posix_acl_access", &mut [0u8; 0]).is_ok() {
			return Err(std::io::ErrorKind::Unsupported.into());
		}
	}
	#[cfg(unix)]
	{
		use std::os::unix::fs::{MetadataExt, fchown};
		fchown(new.as_file(), Some(old.uid()), Some(old.gid()))?;
	}
	new.as_file().set_permissions(old.permissions())?;
	new.write_all(data)?;
	// NFS reports a full disk only here.
	new.as_file().sync_data()?;
	new.persist(path)?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};
	use bairelay_neolink_core::bcmedia::model::{BcMediaIframe, BcMediaPframe};

	struct MockVideoStream {
		steps: std::collections::VecDeque<MockStep>,
	}

	enum MockStep {
		Frame(BcMedia),
		InnerErr(Error),
		OuterErr(Error),
		Wait(Duration),
	}

	impl MockVideoStream {
		fn new(steps: Vec<MockStep>) -> Self {
			Self {
				steps: steps.into(),
			}
		}
	}

	#[async_trait::async_trait]
	impl VideoStream for MockVideoStream {
		async fn get_data(
			&mut self,
		) -> std::result::Result<std::result::Result<BcMedia, Error>, Error> {
			loop {
				match self.steps.pop_front() {
					Some(MockStep::Frame(f)) => return Ok(Ok(f)),
					Some(MockStep::InnerErr(e)) => return Ok(Err(e)),
					Some(MockStep::OuterErr(e)) => return Err(e),
					Some(MockStep::Wait(time)) => tokio::time::sleep(time).await,
					None => std::future::pending().await,
				}
			}
		}
		async fn shutdown(&mut self) -> std::result::Result<(), Error> {
			Ok(())
		}
	}

	fn ifr(vt: VideoType) -> BcMediaIframe {
		BcMediaIframe {
			video_type: vt,
			microseconds: 0,
			time: None,
			data: vec![0xAB, 0xCD],
		}
	}

	#[test]
	fn write_payload_to_sink_captures_bytes_when_no_path() {
		let mut sink: Vec<u8> = Vec::new();
		let (bytes, path) = write_payload_to(&mut sink, b"HELLO", None, "label").unwrap();
		assert_eq!(bytes, 5);
		assert!(path.is_none());
		assert_eq!(sink, b"HELLO");
	}

	/// Runs itself with a file size limit of 0, which stands in for a full disk.
	#[cfg(unix)]
	#[test]
	fn a_picture_that_does_not_fit_leaves_the_old_one() {
		const OLD_PICTURE: &str = "BAIRELAY_TEST_OLD_PICTURE";
		if let Some(path) = std::env::var_os(OLD_PICTURE) {
			write_payload(b"new", Some(Path::new(&path)), "JPEG").unwrap_err();
			return;
		}
		let dir = tempfile::tempdir().unwrap();
		let path = dir.path().join("old.jpg");
		std::fs::write(&path, "old").unwrap();
		let child = std::process::Command::new("sh")
			.args(["-c", "trap '' XFSZ; ulimit -f 0; exec \"$0\" \"$@\""])
			.arg(std::env::current_exe().unwrap())
			.args([
				"--exact",
				"oneshot::snapshot::tests::a_picture_that_does_not_fit_leaves_the_old_one",
			])
			.env(OLD_PICTURE, &path)
			.output()
			.unwrap();
		let out = String::from_utf8_lossy(&child.stdout);
		assert!(out.contains("1 passed"), "{out}");
		assert_eq!(std::fs::read(&path).unwrap(), b"old");
		assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
	}

	#[cfg(unix)]
	#[test]
	fn a_picture_over_an_old_one_keeps_rights_and_links() {
		use std::fs::Permissions;
		use std::os::unix::fs::{PermissionsExt, symlink};
		// Without the right to add a file to the directory the old one is written in place.
		for dir_mode in [0o755, 0o555] {
			let dir = tempfile::tempdir().unwrap();
			let in_dir = |name| dir.path().join(name);
			for name in ["old.jpg", "target.jpg", "twin.jpg"] {
				std::fs::write(in_dir(name), "old").unwrap();
				std::fs::set_permissions(in_dir(name), Permissions::from_mode(0o640)).unwrap();
			}
			symlink("target.jpg", in_dir("symlink.jpg")).unwrap();
			std::fs::hard_link(in_dir("twin.jpg"), in_dir("hard_link.jpg")).unwrap();

			std::fs::set_permissions(dir.path(), Permissions::from_mode(dir_mode)).unwrap();
			for name in ["old.jpg", "symlink.jpg", "hard_link.jpg"] {
				write_payload(b"new", Some(&in_dir(name)), "JPEG").unwrap();
			}
			std::fs::set_permissions(dir.path(), Permissions::from_mode(0o755)).unwrap();

			for name in ["old.jpg", "target.jpg", "twin.jpg"] {
				let row = format!("{name} in a directory with {dir_mode:o}");
				assert_eq!(std::fs::read(in_dir(name)).unwrap(), b"new", "{row}");
				let mode = in_dir(name).metadata().unwrap().permissions().mode();
				assert_eq!(mode & 0o777, 0o640, "{row}");
			}
			assert!(in_dir("symlink.jpg").is_symlink());
			assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 5);
		}
	}

	#[cfg(target_os = "linux")]
	#[test]
	fn a_picture_over_an_old_one_neither_loses_nor_gets_an_acl() {
		use rustix::fs::{XattrFlags, getxattr, setxattr};
		// user::rw- user:65534:r-- group::--- mask::r-- other::---
		let mut acl = 2u32.to_le_bytes().to_vec();
		for (tag, perm, id) in [
			(1u16, 6u16, u32::MAX),
			(2, 4, 65534),
			(4, 0, u32::MAX),
			(16, 4, u32::MAX),
			(32, 0, u32::MAX),
		] {
			acl.extend([tag.to_le_bytes(), perm.to_le_bytes()].concat());
			acl.extend(id.to_le_bytes());
		}
		for of_directory in [false, true] {
			let dir = tempfile::tempdir().unwrap();
			let path = dir.path().join("old.jpg");
			std::fs::write(&path, "old").unwrap();
			let (owner, name) = if of_directory {
				(dir.path(), "system.posix_acl_default")
			} else {
				(path.as_path(), "system.posix_acl_access")
			};
			setxattr(owner, name, &acl, XattrFlags::empty()).unwrap();

			write_payload(b"new", Some(&path), "JPEG").unwrap();
			assert_eq!(std::fs::read(&path).unwrap(), b"new");
			let has_acl = getxattr(&path, "system.posix_acl_access", &mut [0u8; 0]).is_ok();
			assert_eq!(has_acl, !of_directory, "{name}");
		}
	}

	#[test]
	fn finish_stream_capture_names_the_codec() {
		for (codec, name) in [(VideoType::H264, "h264"), (VideoType::H265, "h265")] {
			let tmp = tempfile::NamedTempFile::new().unwrap();
			assert_eq!(
				finish_stream_capture(Ok(ifr(codec)), Some(tmp.path())).unwrap(),
				Outcome::Snapshot {
					bytes: 2,
					path: Some(tmp.path().display().to_string()),
					format: name.into(),
				}
			);
		}
	}

	#[tokio::test(start_paused = true)]
	async fn snap_writes_to_file() {
		let tmp = tempfile::NamedTempFile::new().unwrap();
		let path = tmp.path().to_path_buf();
		let fake = FakeCameraBuilder::new()
			.with_snapshot(|| Ok(b"JPEG-bytes".to_vec()))
			.build();
		let outcome = via_snap(&*fake, Some(&path)).await.unwrap();
		let Outcome::Snapshot {
			bytes,
			path: out_path,
			format,
		} = outcome
		else {
			panic!("wrong variant");
		};
		assert_eq!(bytes, 10);
		assert_eq!(format, "jpeg");
		assert_eq!(
			out_path.as_deref(),
			Some(path.display().to_string().as_str())
		);
		let on_disk = std::fs::read(&path).unwrap();
		assert_eq!(on_disk, b"JPEG-bytes");
	}

	#[tokio::test]
	async fn drain_propagates_inner_error_as_read_error() {
		let mut stream = MockVideoStream::new(vec![MockStep::InnerErr(Error::Other("boom"))]);
		let err = drain_first_iframe(&mut stream, Duration::from_millis(500))
			.await
			.expect_err("should fail");
		assert!(format!("{:#}", err).contains("stream read error"));
	}

	#[tokio::test]
	async fn drain_propagates_outer_error_as_receive_error() {
		let mut stream = MockVideoStream::new(vec![MockStep::OuterErr(Error::DroppedSubscriber)]);
		let err = drain_first_iframe(&mut stream, Duration::from_millis(500))
			.await
			.expect_err("should fail");
		assert!(format!("{:#}", err).contains("stream receive error"));
	}

	#[tokio::test(start_paused = true)]
	async fn drain_ends_at_the_deadline_although_frames_arrive() {
		let pframe = || BcMediaPframe {
			video_type: VideoType::H264,
			microseconds: 0,
			data: vec![],
		};
		let steps = (0..9).flat_map(|_| {
			let wait = MockStep::Wait(Duration::from_secs(3));
			[wait, MockStep::Frame(BcMedia::Pframe(pframe()))]
		});
		let mut stream = MockVideoStream::new(steps.collect());
		let start = tokio::time::Instant::now();
		let err = drain_first_iframe(&mut stream, FIRST_IFRAME_TIMEOUT)
			.await
			.unwrap_err();
		assert!(
			format!("{err:#}").contains("no I-frame received within 10s"),
			"{err:#}"
		);
		assert_eq!(start.elapsed(), FIRST_IFRAME_TIMEOUT);
	}

	#[tokio::test]
	async fn via_stream_propagates_start_video_error() {
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		// An empty ability map means "unknown" and lets the call through.
		cam.test_set_ability("unrelated", false).await;
		let err = via_stream(&cam, None).await.expect_err("should fail");
		assert!(format!("{:#}", err).contains("start_video failed"));
	}

	#[tokio::test]
	async fn drain_skips_multiple_non_iframes_then_succeeds() {
		use bairelay_neolink_core::bcmedia::model::BcMediaAac;
		let mut stream = MockVideoStream::new(vec![
			MockStep::Frame(BcMedia::Aac(BcMediaAac {
				data: vec![0x01, 0x02],
			})),
			MockStep::Frame(BcMedia::Pframe(BcMediaPframe {
				video_type: VideoType::H264,
				microseconds: 0,
				data: vec![],
			})),
			MockStep::Frame(BcMedia::Iframe(ifr(VideoType::H264))),
		]);
		let got = drain_first_iframe(&mut stream, Duration::from_millis(500))
			.await
			.expect("ok");
		assert!(matches!(got.video_type, VideoType::H264));
	}
}
