use anyhow::Result;
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::Outcome;
use super::runner::with_probes;
use crate::config::CameraConfig;
use crate::talk::{self, wav::MonoPcm};

pub async fn run(
	cam: &dyn CameraDriver,
	cam_cfg: &CameraConfig,
	clip: &MonoPcm,
	volume: f32,
) -> Result<Outcome> {
	let s = with_probes(cam, talk::play(cam, cam_cfg, clip, volume)).await?;
	Ok(Outcome::Talk {
		config_source: s.source.as_str().to_string(),
		sample_rate: s.sample_rate,
		blocks: s.blocks,
		duration_ms: s.duration.as_millis() as u64,
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{LinkType, TalkAbility};
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::time::Duration;

	#[tokio::test(start_paused = true)]
	async fn talk_plays_once_and_probes_the_camera_meanwhile() {
		let probes = Arc::new(AtomicUsize::new(0));
		let counter = Arc::clone(&probes);
		let fake = FakeCameraBuilder::new()
			.with_talk_ability(|| Ok(TalkAbility::default()))
			.with_talk_lasting(Duration::from_secs(16))
			.with_linktype(move || {
				counter.fetch_add(1, Ordering::Relaxed);
				Ok(LinkType::default())
			})
			.build();
		let cfg = crate::config::test_helpers::minimal_camera_config("door");
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 16000],
		};
		let out = run(&*fake, &cfg, &clip, 1.0).await.unwrap();
		assert_eq!(
			out,
			Outcome::Talk {
				config_source: "defaults".into(),
				sample_rate: 16000,
				blocks: 16,
				duration_ms: 1000,
			}
		);
		assert_eq!(fake.calls().talk.lock().unwrap().len(), 1);
		assert_eq!(probes.load(Ordering::Relaxed), 3, "every 5 s for 16 s");
	}
}
