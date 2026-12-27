use std::time::Duration;

use bairelay_rtsp::provider::Frame;
use tokio::sync::broadcast;

/// Waits until PLAY has started both send loops of every session. A frame sent before that is lost.
pub async fn send_loops_running(frames: &broadcast::Sender<Frame>, sessions: usize) {
	tokio::time::timeout(Duration::from_secs(5), async {
		while frames.receiver_count() != 2 * sessions {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("each playing session has one receiver per send loop");
}
