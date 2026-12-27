use anyhow::{Context, Result};
use bairelay_neolink_core::bc_protocol::{CameraDriver, Direction};

use super::output::{Outcome, Preset};
use super::runner::with_probes;

pub async fn preset(cam: &dyn CameraDriver, preset_id: Option<u8>) -> Result<Outcome> {
	match preset_id {
		Some(id) => {
			cam.moveto_ptz_preset(id)
				.await
				.context("moveto_ptz_preset failed")?;
			Ok(Outcome::PtzMoveTo { preset_id: id })
		}
		None => {
			let ptz = cam
				.get_ptz_preset()
				.await
				.context("get_ptz_preset failed")?;
			let presets = ptz
				.preset_list
				.preset
				.into_iter()
				.map(|p| Preset {
					id: p.id,
					name: p.name,
				})
				.collect();
			Ok(Outcome::Presets { presets })
		}
	}
}

pub async fn assign(cam: &dyn CameraDriver, preset_id: u8, name: String) -> Result<Outcome> {
	cam.set_ptz_preset(preset_id, name.clone())
		.await
		.context("set_ptz_preset failed")?;
	Ok(Outcome::PtzAssign { preset_id, name })
}

pub async fn control(
	cam: &dyn CameraDriver,
	direction: Direction,
	amount: u32,
	speed: Option<u32>,
) -> Result<Outcome> {
	let wire_speed = speed.map_or(crate::ptz::DEFAULT_SPEED, |s| s as f32);
	let moved = crate::ptz::ptz_move(cam, direction, amount as f32, wire_speed);
	with_probes(cam, moved).await.context("PTZ move failed")?;
	Ok(Outcome::PtzControl {
		direction: direction_label(direction).into(),
		amount,
		speed,
	})
}

pub async fn zoom(cam: &dyn CameraDriver, amount: f32) -> Result<Outcome> {
	crate::ptz::zoom(cam, amount)
		.await
		.context("zoom_to failed")?;
	Ok(Outcome::PtzZoom { amount })
}

fn direction_label(dir: Direction) -> &'static str {
	match dir {
		Direction::Up => "up",
		Direction::Down => "down",
		Direction::Left => "left",
		Direction::Right => "right",
		Direction::Stop => "stop",
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{LinkType, Preset as XmlPreset, PresetList, PtzPreset};
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};

	#[tokio::test]
	async fn preset_move_to_logs_call_and_returns_moveto() {
		let fake = FakeCameraBuilder::new().build();
		let outcome = preset(&*fake, Some(3)).await.unwrap();
		assert_eq!(outcome, Outcome::PtzMoveTo { preset_id: 3 });
		assert_eq!(*fake.calls().moveto_ptz_preset.lock().unwrap(), vec![3]);
	}

	#[tokio::test]
	async fn preset_list_returns_presets() {
		let fake = FakeCameraBuilder::new()
			.with_ptz_preset(|| {
				Ok(PtzPreset {
					preset_list: PresetList {
						preset: vec![XmlPreset {
							id: 5,
							name: Some("deck".into()),
							..Default::default()
						}],
					},
					..Default::default()
				})
			})
			.build();
		let outcome = preset(&*fake, None).await.unwrap();
		let Outcome::Presets { presets } = outcome else {
			panic!("wrong variant");
		};
		assert_eq!(presets.len(), 1);
		assert_eq!(presets[0].id, 5);
		assert_eq!(presets[0].name.as_deref(), Some("deck"));
	}

	#[tokio::test]
	async fn assign_stores_preset_and_records_call() {
		let fake = FakeCameraBuilder::new().build();
		let outcome = assign(&*fake, 7, "porch".into()).await.unwrap();
		assert_eq!(
			outcome,
			Outcome::PtzAssign {
				preset_id: 7,
				name: "porch".into()
			}
		);
		assert_eq!(
			*fake.calls().set_ptz_preset.lock().unwrap(),
			vec![(7u8, "porch".to_string())]
		);
	}

	#[tokio::test(start_paused = true)]
	async fn control_moves_at_speed_then_stops_and_probes_meanwhile() {
		let probes = Arc::new(AtomicUsize::new(0));
		let counter = Arc::clone(&probes);
		let fake = FakeCameraBuilder::new()
			.with_linktype(move || {
				counter.fetch_add(1, Ordering::Relaxed);
				Ok(LinkType::default())
			})
			.build();
		let outcome = control(&*fake, Direction::Up, 45, Some(5)).await.unwrap();
		assert_eq!(
			outcome,
			Outcome::PtzControl {
				direction: "up".into(),
				amount: 45,
				speed: Some(5),
			}
		);
		assert_eq!(
			*fake.calls().send_ptz.lock().unwrap(),
			[(Direction::Up, 5.0), (Direction::Stop, 5.0)]
		);
		assert_eq!(probes.load(Ordering::Relaxed), 1, "every 5 s for 9 s");
	}

	#[tokio::test(start_paused = true)]
	async fn control_all_directions_label() {
		let fake = FakeCameraBuilder::new().build();
		for (dir, label) in [
			(Direction::Up, "up"),
			(Direction::Down, "down"),
			(Direction::Left, "left"),
			(Direction::Right, "right"),
			(Direction::Stop, "stop"),
		] {
			let outcome = control(&*fake, dir, 1, None).await.unwrap();
			let Outcome::PtzControl { direction, .. } = outcome else {
				panic!("wrong variant");
			};
			assert_eq!(direction, label);
		}
	}

	#[tokio::test]
	async fn zoom_scales_amount_to_u32_position() {
		let fake = FakeCameraBuilder::new().build();
		let outcome = zoom(&*fake, 1.5).await.unwrap();
		assert_eq!(outcome, Outcome::PtzZoom { amount: 1.5 });
		assert_eq!(*fake.calls().zoom_to.lock().unwrap(), vec![1500u32]);
	}

	#[tokio::test]
	async fn zoom_negative_clamps_to_zero() {
		let fake = FakeCameraBuilder::new().build();
		let _ = zoom(&*fake, -4.0).await.unwrap();
		assert_eq!(*fake.calls().zoom_to.lock().unwrap(), vec![0u32]);
	}
}
