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

/// A write empties the file first, so after a failed one, as on a full disk, the old picture goes back.
fn write_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
	// A read from a pipe or a device could wait for ever.
	let is_file = path.metadata().is_ok_and(|old| old.is_file());
	let old = is_file.then(|| std::fs::read(path).ok()).flatten();
	let written = std::fs::write(path, data);
	if let (Err(_), Some(old)) = (&written, old) {
		let _ = std::fs::write(path, old);
	}
	written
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

	/// Runs itself with a file size limit of one block, which stands in for a full disk.
	#[cfg(unix)]
	#[test]
	fn a_picture_that_does_not_fit_leaves_the_old_one() {
		const OLD_PICTURE: &str = "BAIRELAY_TEST_OLD_PICTURE";
		if let Some(path) = std::env::var_os(OLD_PICTURE) {
			write_payload(&[0; 4096], Some(Path::new(&path)), "JPEG").unwrap_err();
			return;
		}
		let old = tempfile::NamedTempFile::new().unwrap();
		std::fs::write(&old, "old").unwrap();
		let child = std::process::Command::new("sh")
			.args(["-c", "trap '' XFSZ; ulimit -f 1; exec \"$0\" \"$@\""])
			.arg(std::env::current_exe().unwrap())
			.args([
				"--exact",
				"oneshot::snapshot::tests::a_picture_that_does_not_fit_leaves_the_old_one",
			])
			.env(OLD_PICTURE, old.path())
			.output()
			.unwrap();
		let out = String::from_utf8_lossy(&child.stdout);
		assert!(out.contains("1 passed"), "{out}");
		assert_eq!(std::fs::read(&old).unwrap(), b"old");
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
