use std::io::Write;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{BcCamera, CameraDriver, StreamKind, VideoStream};
use bairelay_neolink_core::bcmedia::model::{BcMedia, VideoType};
use tokio_util::sync::CancellationToken;

use super::errors::UsageError;
use super::output::Outcome;
use crate::camera_tasks::snapshot_with_retry;

// As in neolink's `image --use-stream`.
const FIRST_IFRAME_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn run(
	cam: &BcCamera,
	output_path: Option<&Path>,
	mode_json: bool,
	use_stream: bool,
) -> Result<Outcome> {
	check_json_output(mode_json, output_path)?;
	if use_stream {
		capture_via_stream(cam, output_path).await
	} else {
		capture_via_snap(cam as &dyn CameraDriver, output_path).await
	}
}

/// The stream path needs a concrete [`BcCamera`], so `--use-stream-raw` goes through [`run`] instead.
pub async fn run_via_driver(
	cam: &dyn CameraDriver,
	output_path: Option<&Path>,
	mode_json: bool,
	use_stream: bool,
) -> Result<Outcome> {
	check_json_output(mode_json, output_path)?;
	if use_stream {
		anyhow::bail!(
			"snapshot --use-stream-raw requires a concrete BcCamera; not supported through CameraDriver"
		);
	}
	capture_via_snap(cam, output_path).await
}

/// The JSON status line would corrupt the image on stdout.
pub(crate) fn check_json_output(mode_json: bool, output_path: Option<&Path>) -> Result<()> {
	if mode_json && output_path.is_none() {
		return Err(UsageError::new(
			"snapshot --json requires --output <path> (can't mix JSON and bytes on stdout)",
		)
		.into());
	}
	Ok(())
}

pub(crate) async fn capture_via_snap(
	cam: &dyn CameraDriver,
	output_path: Option<&Path>,
) -> Result<Outcome> {
	let jpeg = snapshot_with_retry(cam, "oneshot", &CancellationToken::new())
		.await
		.context("cancelled")?
		.context("get_snapshot timed out")?
		.context("get_snapshot failed")?;
	let (bytes, path) = write_payload(&jpeg, output_path, "JPEG")?;
	Ok(Outcome::Snapshot {
		bytes,
		path,
		format: "jpeg".into(),
	})
}

async fn capture_via_stream(cam: &BcCamera, output_path: Option<&Path>) -> Result<Outcome> {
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
		let step = match tokio::time::timeout(remaining, stream.get_data()).await {
			Ok(inner) => classify_stream_step(Some(inner)),
			Err(_) => classify_stream_step(None),
		};
		match step {
			StreamStep::Got(i) => return Ok(i),
			StreamStep::Continue => continue,
			StreamStep::ReadError(e) => {
				return Err(anyhow::anyhow!(e)).context("stream read error");
			}
			StreamStep::ReceiveError(e) => {
				return Err(anyhow::anyhow!(e)).context("stream receive error");
			}
			StreamStep::TimedOut => {
				anyhow::bail!("no I-frame received within {}s", window.as_secs());
			}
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

pub(crate) enum StreamStep {
	Got(bairelay_neolink_core::bcmedia::model::BcMediaIframe),
	Continue,
	/// Parse error inside the stream.
	ReadError(bairelay_neolink_core::Error),
	/// The channel is closed or cancelled.
	ReceiveError(bairelay_neolink_core::Error),
	TimedOut,
}

pub(crate) fn classify_stream_step(
	inner: Option<
		std::result::Result<
			std::result::Result<BcMedia, bairelay_neolink_core::Error>,
			bairelay_neolink_core::Error,
		>,
	>,
) -> StreamStep {
	match inner {
		Some(Ok(Ok(BcMedia::Iframe(i)))) => StreamStep::Got(i),
		Some(Ok(Ok(_))) => StreamStep::Continue,
		Some(Ok(Err(e))) => StreamStep::ReadError(e),
		Some(Err(e)) => StreamStep::ReceiveError(e),
		None => StreamStep::TimedOut,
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
			std::fs::write(p, data).with_context(|| format!("failed to write {}", p.display()))?;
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

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc_protocol::{Error, FakeCameraBuilder};
	use bairelay_neolink_core::bcmedia::model::BcMediaIframe;

	struct MockVideoStream {
		steps: std::collections::VecDeque<MockStep>,
		shutdown_called: std::sync::Arc<std::sync::atomic::AtomicUsize>,
	}

	enum MockStep {
		Frame(BcMedia),
		InnerErr(Error),
		OuterErr(Error),
		Hang,
	}

	impl MockVideoStream {
		fn new(steps: Vec<MockStep>) -> Self {
			Self {
				steps: steps.into(),
				shutdown_called: Default::default(),
			}
		}
	}

	#[async_trait::async_trait]
	impl VideoStream for MockVideoStream {
		async fn get_data(
			&mut self,
		) -> std::result::Result<std::result::Result<BcMedia, Error>, Error> {
			match self.steps.pop_front() {
				Some(MockStep::Frame(f)) => Ok(Ok(f)),
				Some(MockStep::InnerErr(e)) => Ok(Err(e)),
				Some(MockStep::OuterErr(e)) => Err(e),
				Some(MockStep::Hang) | None => {
					std::future::pending::<()>().await;
					unreachable!()
				}
			}
		}
		async fn shutdown(&mut self) -> std::result::Result<(), Error> {
			self.shutdown_called
				.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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

	#[test]
	fn finish_stream_capture_h264_writes_format() {
		let tmp = tempfile::NamedTempFile::new().unwrap();
		let iframe = ifr(VideoType::H264);
		let outcome =
			finish_stream_capture(Ok(iframe), Some(tmp.path())).expect("stream finish ok");
		let Outcome::Snapshot { format, bytes, .. } = outcome else {
			panic!("wrong variant");
		};
		assert_eq!(format, "h264");
		assert_eq!(bytes, 2);
	}

	#[test]
	fn finish_stream_capture_h265_writes_format() {
		let tmp = tempfile::NamedTempFile::new().unwrap();
		let outcome = finish_stream_capture(Ok(ifr(VideoType::H265)), Some(tmp.path()))
			.expect("stream finish ok");
		let Outcome::Snapshot { format, .. } = outcome else {
			panic!("wrong variant");
		};
		assert_eq!(format, "h265");
	}

	#[tokio::test(start_paused = true)]
	async fn snap_waits_for_a_waking_camera_and_writes_to_file() {
		let tmp = tempfile::NamedTempFile::new().unwrap();
		let path = tmp.path().to_path_buf();
		let waking = std::sync::atomic::AtomicBool::new(true);
		let fake = FakeCameraBuilder::new()
			.with_snapshot(move || {
				if waking.swap(false, std::sync::atomic::Ordering::Relaxed) {
					return Err(Error::CameraServiceUnavailable { id: 109, code: 400 });
				}
				Ok(b"JPEG-bytes".to_vec())
			})
			.build();
		let outcome = capture_via_snap(&*fake, Some(&path)).await.unwrap();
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

	#[tokio::test]
	async fn drain_times_out_when_stream_hangs() {
		let mut stream = MockVideoStream::new(vec![MockStep::Hang]);
		let err = drain_first_iframe(&mut stream, Duration::from_millis(50))
			.await
			.expect_err("should time out");
		assert!(format!("{:#}", err).contains("no I-frame received"));
	}

	#[tokio::test]
	async fn drain_times_out_when_window_zero() {
		let mut stream =
			MockVideoStream::new(vec![MockStep::Frame(BcMedia::Iframe(ifr(VideoType::H264)))]);
		let err = drain_first_iframe(&mut stream, Duration::from_millis(0))
			.await
			.expect_err("should time out");
		assert!(format!("{:#}", err).contains("no I-frame received"));
	}

	#[tokio::test]
	async fn run_use_stream_propagates_start_video_error() {
		use bairelay_neolink_core::bc_protocol::connection::mock::MockConnection;
		let mock = MockConnection::new().build().await;
		let cam = BcCamera::from_mock_connection(mock).await;
		// An empty ability map means "unknown" and lets the call through.
		cam.test_set_ability("unrelated", false).await;
		let err = run(&cam, None, false, true).await.expect_err("should fail");
		assert!(format!("{:#}", err).contains("start_video failed"));
	}

	#[tokio::test]
	async fn drain_skips_multiple_non_iframes_then_succeeds() {
		use bairelay_neolink_core::bcmedia::model::{BcMediaAac, BcMediaPframe};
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
