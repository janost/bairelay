//! Ported from the neolink talk client, without GStreamer.

pub mod wav;

use std::time::Duration;

use anyhow::{Context, Result, bail};
use bairelay_neolink_core::bc::xml::{AudioConfig, TalkAbility, TalkConfig};
use bairelay_neolink_core::bc_protocol::{CameraDriver, Error as BcError};

use crate::config::{CameraConfig, TalkConfigOverride, validate_talk_config};
use bairelay_rtsp::transcode::adpcm;
use wav::MonoPcm;

/// As in neolink. `BcCamera::talk` cuts its input into blocks of the same size.
pub fn block_align_for(length_per_encoder: u16) -> usize {
	usize::from(length_per_encoder / 2) + adpcm::BLOCK_HEADER_LEN
}

/// Playback holds the camera awake: a long file by mistake must not drain the battery.
pub const MAX_CLIP: Duration = Duration::from_secs(60);

/// Time beyond the clip for the ability query, the handshake and the talk-stop.
pub const TALK_OP_MARGIN: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TalkConfigSource {
	ConfigOverride,
	CameraAbility,
	Defaults,
}

impl TalkConfigSource {
	pub fn as_str(self) -> &'static str {
		match self {
			TalkConfigSource::ConfigOverride => "config",
			TalkConfigSource::CameraAbility => "camera",
			TalkConfigSource::Defaults => "defaults",
		}
	}
}

/// The override, else the first entries of a valid `TalkAbility`, else the Reolink defaults. A failed
/// query is an empty `TalkAbility`; the caller sets `channel_id`.
pub fn resolve_talk_config(
	ability: &TalkAbility,
	override_cfg: Option<&TalkConfigOverride>,
) -> (TalkConfig, TalkConfigSource) {
	if let Some(o) = override_cfg {
		return (from_override(o), TalkConfigSource::ConfigOverride);
	}
	if let (Some(duplex), Some(mode), Some(ac)) = (
		ability.duplex_list.first().and_then(|l| l.duplex.first()),
		ability
			.audio_stream_mode_list
			.first()
			.and_then(|l| l.audio_stream_mode.first()),
		ability
			.audio_config_list
			.first()
			.and_then(|l| l.audio_config.first()),
	) {
		let as_table = TalkConfigOverride {
			duplex: duplex.clone(),
			audio_stream_mode: mode.clone(),
			audio_type: ac.audio_type.clone(),
			sample_rate: ac.sample_rate,
			sample_precision: ac.sample_precision,
			length_per_encoder: ac.length_per_encoder,
			sound_track: ac.sound_track.clone(),
		};
		// Camera input: an entry that would panic the encoder falls back to the defaults.
		match validate_talk_config(&as_table) {
			Ok(()) => {
				let cfg = TalkConfig {
					duplex: duplex.clone(),
					audio_stream_mode: mode.clone(),
					audio_config: ac.clone(),
					..Default::default()
				};
				return (cfg, TalkConfigSource::CameraAbility);
			}
			Err(e) => {
				tracing::warn!(error = %e, "talk: camera TalkAbility is unusable; using defaults");
			}
		}
	}
	(
		from_override(&TalkConfigOverride::default()),
		TalkConfigSource::Defaults,
	)
}

fn from_override(o: &TalkConfigOverride) -> TalkConfig {
	TalkConfig {
		duplex: o.duplex.clone(),
		audio_stream_mode: o.audio_stream_mode.clone(),
		audio_config: AudioConfig {
			priority: None,
			audio_type: o.audio_type.clone(),
			sample_rate: o.sample_rate,
			sample_precision: o.sample_precision,
			length_per_encoder: o.length_per_encoder,
			sound_track: o.sound_track.clone(),
		},
		..Default::default()
	}
}

pub const LOAD_TIMEOUT: Duration = Duration::from_secs(10);

/// Battery doorbells never answer this query.
pub const ABILITY_TIMEOUT: Duration = Duration::from_secs(5);

/// `Display` never includes the path.
#[derive(Debug, thiserror::Error)]
pub enum TalkError {
	#[error("MQTT talk is disabled; set talk_dir to enable it")]
	Disabled,
	#[error("WAV file not found or not accessible")]
	NotFound,
	#[error("not a regular file")]
	NotAFile,
	#[error("path is outside talk_dir")]
	OutsideTalkDir,
	#[error("cannot use WAV: {0:#}")]
	Decode(anyhow::Error),
	#[error("WAV load timed out after {} s", LOAD_TIMEOUT.as_secs())]
	LoadTimeout,
	#[error("talk already playing on this camera")]
	Busy,
	#[error("{0:#}")]
	Camera(anyhow::Error),
}

impl TalkError {
	/// Published as `error: <code>` on `status/talk`, so keep it stable.
	pub fn code(&self) -> &'static str {
		match self {
			TalkError::Disabled => "disabled",
			TalkError::NotFound => "not_found",
			TalkError::NotAFile => "not_a_file",
			TalkError::OutsideTalkDir => "outside_talk_dir",
			TalkError::Decode(_) => "decode",
			TalkError::LoadTimeout => "timeout",
			TalkError::Busy => "busy",
			TalkError::Camera(_) => "camera",
		}
	}
}

pub fn check_volume(volume: f32) -> Result<()> {
	if !volume.is_finite() || volume < 0.0 {
		bail!("volume must be a finite number >= 0, got {volume}");
	}
	Ok(())
}

/// Runs before the connect, so that a bad file never wakes the camera.
pub async fn load_clip(
	path: &std::path::Path,
	talk_dir: Option<&std::path::Path>,
) -> std::result::Result<MonoPcm, TalkError> {
	let path = path.to_path_buf();
	let talk_dir = talk_dir.map(|d| d.to_path_buf());
	let task = tokio::task::spawn_blocking(move || load_clip_blocking(&path, talk_dir.as_deref()));
	match tokio::time::timeout(LOAD_TIMEOUT, task).await {
		Ok(Ok(r)) => r,
		Ok(Err(join)) => Err(TalkError::Decode(anyhow::anyhow!(
			"load task failed: {join}"
		))),
		Err(_) => Err(TalkError::LoadTimeout),
	}
}

fn load_clip_blocking(
	path: &std::path::Path,
	talk_dir: Option<&std::path::Path>,
) -> std::result::Result<MonoPcm, TalkError> {
	let resolved;
	let path = match talk_dir {
		Some(dir) => {
			resolved = confine(path, dir)?;
			resolved.as_path()
		}
		None => path,
	};
	let clip = wav::read_wav_file(path)?;
	if clip.samples.is_empty() {
		return Err(TalkError::Decode(anyhow::anyhow!("no audio samples")));
	}
	let d = clip_duration(&clip);
	if d > MAX_CLIP {
		return Err(TalkError::Decode(anyhow::anyhow!(
			"clip is {:.0} s long; talk accepts at most {} s",
			d.as_secs_f64(),
			MAX_CLIP.as_secs()
		)));
	}
	Ok(clip)
}

/// Gives an MQTT client no way to probe files outside `talk_dir`: a symlink that leads out reports
/// `NotFound`, like a missing file.
fn confine(
	path: &std::path::Path,
	talk_dir: &std::path::Path,
) -> std::result::Result<std::path::PathBuf, TalkError> {
	let dir = std::fs::canonicalize(talk_dir).map_err(|_| TalkError::OutsideTalkDir)?;
	let has_parent = path
		.components()
		.any(|c| c == std::path::Component::ParentDir);
	if has_parent || !(path.starts_with(talk_dir) || path.starts_with(&dir)) {
		return Err(TalkError::OutsideTalkDir);
	}
	let resolved = std::fs::canonicalize(path).map_err(|_| TalkError::NotFound)?;
	if !resolved.starts_with(&dir) {
		return Err(TalkError::NotFound);
	}
	Ok(resolved)
}

pub fn clip_duration(clip: &MonoPcm) -> Duration {
	Duration::from_secs_f64(clip.samples.len() as f64 / f64::from(clip.sample_rate))
}

pub fn encode_for(clip: &MonoPcm, cfg: &TalkConfig, volume: f32) -> Result<Vec<u8>> {
	let ac = &cfg.audio_config;
	if ac.audio_type != "adpcm" {
		bail!(
			"talk audio type {:?} is not supported; only adpcm",
			ac.audio_type
		);
	}
	if ac.sample_rate == 0 || ac.length_per_encoder < 2 {
		bail!(
			"invalid talk parameters (sample_rate={}, length_per_encoder={})",
			ac.sample_rate,
			ac.length_per_encoder
		);
	}
	check_volume(volume)?;
	if ac.sound_track != "mono" {
		tracing::warn!(
			sound_track = %ac.sound_track,
			"talk: encoder produces mono; camera asked for another sound track"
		);
	}
	let target = u32::from(ac.sample_rate);
	if clip.sample_rate != target {
		tracing::info!(
			from = clip.sample_rate,
			to = target,
			"talk: resampling input (linear)"
		);
	}
	let mut pcm = wav::resample_linear(&clip.samples, clip.sample_rate, target);
	wav::apply_volume(&mut pcm, volume);
	Ok(adpcm::encode_dvi4(
		&pcm,
		block_align_for(ac.length_per_encoder),
	))
}

#[derive(Debug, Clone, PartialEq)]
pub struct TalkSummary {
	pub source: TalkConfigSource,
	pub sample_rate: u16,
	pub blocks: usize,
	pub duration: Duration,
}

/// `[cameras.talk_config]` skips the query and the ability check: battery doorbells never answer
/// message 10 and do not advertise `two_way_audio`.
pub async fn play(
	cam: &dyn CameraDriver,
	cam_cfg: &CameraConfig,
	clip: &MonoPcm,
	volume: f32,
) -> Result<TalkSummary> {
	let name = cam_cfg.name.as_str();
	let ability = if cam_cfg.talk_config.is_some() {
		TalkAbility::default()
	} else {
		if cam.ability_advertised("two_way_audio").await == Some(false) {
			// A bare core error keeps its own exit code.
			return Err(BcError::MissingAbility {
				name: "two_way_audio".to_string(),
				requested: "write".to_string(),
				actual: "none".to_string(),
			}
			.into());
		}
		match tokio::time::timeout(ABILITY_TIMEOUT, cam.talk_ability()).await {
			Ok(Ok(a)) => a,
			Ok(Err(e)) => {
				tracing::warn!(camera = %name, error = %e, "talk: TalkAbility query failed; using fallback config");
				TalkAbility::default()
			}
			Err(_) => {
				tracing::warn!(camera = %name, "talk: TalkAbility query timed out; using fallback config");
				TalkAbility::default()
			}
		}
	};
	let (mut cfg, source) = resolve_talk_config(&ability, cam_cfg.talk_config.as_ref());
	cfg.channel_id = cam_cfg.channel_id;
	let ac = &cfg.audio_config;
	tracing::info!(
		camera = %name,
		source = source.as_str(),
		duplex = %cfg.duplex,
		mode = %cfg.audio_stream_mode,
		audio_type = %ac.audio_type,
		sample_rate = ac.sample_rate,
		length_per_encoder = ac.length_per_encoder,
		"talk: TalkConfig resolved"
	);
	// CPU work, so off the async workers.
	let adpcm = {
		let (clip, cfg) = (clip.clone(), cfg.clone());
		tokio::task::spawn_blocking(move || encode_for(&clip, &cfg, volume))
			.await
			.context("talk encode task failed")??
	};
	let block_align = block_align_for(ac.length_per_encoder);
	let summary = TalkSummary {
		source,
		sample_rate: ac.sample_rate,
		blocks: adpcm.len() / block_align,
		duration: clip_duration(clip),
	};
	// `context` keeps the core error downcastable for the exit code.
	cam.talk(&adpcm, cfg).await.context("talk failed")?;
	Ok(summary)
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{AudioConfigList, AudioStreamModeList, DuplexList};
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	fn camera_ability() -> TalkAbility {
		TalkAbility {
			duplex_list: vec![DuplexList {
				duplex: vec!["HDX".into()],
			}],
			audio_stream_mode_list: vec![AudioStreamModeList {
				audio_stream_mode: vec!["mixAudioStream".into()],
			}],
			audio_config_list: vec![AudioConfigList {
				audio_config: vec![AudioConfig {
					priority: Some(0),
					audio_type: "adpcm".into(),
					sample_rate: 8000,
					sample_precision: 16,
					length_per_encoder: 512,
					sound_track: "mono".into(),
				}],
			}],
			..Default::default()
		}
	}

	fn defaults() -> TalkConfig {
		TalkConfig {
			duplex: "FDX".into(),
			audio_stream_mode: "followVideoStream".into(),
			audio_config: AudioConfig {
				priority: None,
				audio_type: "adpcm".into(),
				sample_rate: 16000,
				sample_precision: 16,
				length_per_encoder: 1024,
				sound_track: "mono".into(),
			},
			..Default::default()
		}
	}

	#[test]
	fn tier1_config_override_wins_over_camera_ability() {
		let o = TalkConfigOverride {
			duplex: "HDX".into(),
			sample_rate: 8000,
			length_per_encoder: 256,
			..Default::default()
		};
		let (cfg, src) = resolve_talk_config(&camera_ability(), Some(&o));
		assert_eq!(src, TalkConfigSource::ConfigOverride);
		assert_eq!(cfg.duplex, "HDX");
		assert_eq!(cfg.audio_stream_mode, "followVideoStream");
		assert_eq!(cfg.audio_config.sample_rate, 8000);
		assert_eq!(cfg.audio_config.length_per_encoder, 256);
		assert_eq!(cfg.audio_config.priority, None);
	}

	#[test]
	fn tier2_camera_ability_used_when_lists_present() {
		let (cfg, src) = resolve_talk_config(&camera_ability(), None);
		assert_eq!(src, TalkConfigSource::CameraAbility);
		assert_eq!(cfg.duplex, "HDX");
		assert_eq!(cfg.audio_stream_mode, "mixAudioStream");
		assert_eq!(cfg.audio_config.sample_rate, 8000);
		assert_eq!(cfg.audio_config.length_per_encoder, 512);
	}

	#[test]
	fn tier3_defaults_when_ability_empty_or_partial() {
		let (cfg, src) = resolve_talk_config(&TalkAbility::default(), None);
		assert_eq!(src, TalkConfigSource::Defaults);
		assert_eq!(cfg, defaults());
		// The shape of a doorbell's reply: one list is empty.
		let mut partial = camera_ability();
		partial.audio_config_list.clear();
		assert_eq!(resolve_talk_config(&partial, None).0, defaults());
	}

	#[test]
	fn tier2_invalid_camera_ability_falls_back_to_defaults() {
		for bad in [
			|a: &mut AudioConfig| a.audio_type = "aac".into(),
			|a: &mut AudioConfig| a.sample_rate = 0,
			|a: &mut AudioConfig| a.length_per_encoder = 0,
		] {
			let mut ability = camera_ability();
			bad(&mut ability.audio_config_list[0].audio_config[0]);
			let (cfg, src) = resolve_talk_config(&ability, None);
			assert_eq!(src, TalkConfigSource::Defaults);
			assert_eq!(cfg, defaults());
		}
	}

	#[test]
	fn empty_override_table_equals_defaults() {
		let o: TalkConfigOverride = toml::from_str("").unwrap();
		assert_eq!(
			resolve_talk_config(&TalkAbility::default(), Some(&o)).0,
			defaults()
		);
	}

	#[test]
	fn reolink_default_block_align() {
		assert_eq!(block_align_for(1024), 516);
	}

	#[test]
	fn encode_for_resamples_to_config_rate() {
		let clip = MonoPcm {
			sample_rate: 8000,
			samples: vec![100; 8000],
		};
		let out = encode_for(&clip, &defaults(), 1.0).unwrap();
		// 16000 samples at 1025 per 516-byte block → 16 blocks.
		assert_eq!(out.len(), 16 * 516);
	}

	#[test]
	fn encode_for_rejects_non_adpcm_and_bad_params() {
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 10],
		};
		let mut c = defaults();
		c.audio_config.audio_type = "aac".into();
		assert!(encode_for(&clip, &c, 1.0).is_err());
		let mut c = defaults();
		c.audio_config.length_per_encoder = 0;
		assert!(encode_for(&clip, &c, 1.0).is_err());
		assert!(encode_for(&clip, &defaults(), f32::NAN).is_err());
	}

	#[tokio::test]
	async fn play_falls_back_to_defaults_when_ability_query_fails() {
		let fake = FakeCameraBuilder::new()
			.with_talk_ability(|| Err(BcError::Other("no reply")))
			.build();
		let mut cfg = crate::config::test_helpers::minimal_camera_config("door");
		cfg.channel_id = 2;
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 2050],
		};
		let s = play(&*fake, &cfg, &clip, 1.0).await.unwrap();
		assert_eq!(s.source, TalkConfigSource::Defaults);
		assert_eq!(s.blocks, 2);
		let calls = fake.calls().talk.lock().unwrap();
		assert_eq!(calls.len(), 1);
		assert_eq!(calls[0].0.len(), 2 * 516);
		let mut want = defaults();
		want.channel_id = 2;
		assert_eq!(calls[0].1, want);
	}

	#[tokio::test(start_paused = true)]
	async fn play_times_out_unanswered_ability_query() {
		let fake = FakeCameraBuilder::new().with_talk_ability_pending().build();
		let cfg = crate::config::test_helpers::minimal_camera_config("door");
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 1025],
		};
		let t0 = tokio::time::Instant::now();
		let s = play(&*fake, &cfg, &clip, 1.0).await.unwrap();
		assert_eq!(t0.elapsed(), ABILITY_TIMEOUT);
		assert_eq!(s.source, TalkConfigSource::Defaults);
		assert_eq!(*fake.calls().talk_ability.lock().unwrap(), 1);
		assert_eq!(fake.calls().talk.lock().unwrap().len(), 1);
	}

	#[tokio::test(start_paused = true)]
	async fn play_with_override_skips_ability_query() {
		let fake = FakeCameraBuilder::new().with_talk_ability_pending().build();
		let mut cfg = crate::config::test_helpers::minimal_camera_config("door");
		cfg.talk_config = Some(TalkConfigOverride::default());
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 1025],
		};
		let t0 = tokio::time::Instant::now();
		play(&*fake, &cfg, &clip, 1.0).await.unwrap();
		assert_eq!(t0.elapsed(), Duration::ZERO);
		assert_eq!(*fake.calls().talk_ability.lock().unwrap(), 0);
	}

	#[tokio::test]
	async fn load_clip_enforces_talk_dir() {
		let root = tempfile::tempdir().unwrap();
		let allowed = root.path().join("allowed");
		std::fs::create_dir(&allowed).unwrap();
		let inside = allowed.join("a.wav");
		let outside = root.path().join("b.wav");
		let wav = wav::tests::make_wav(16000, 1, &[1, 2]);
		std::fs::write(&inside, &wav).unwrap();
		std::fs::write(&outside, &wav).unwrap();
		assert!(load_clip(&inside, Some(&allowed)).await.is_ok());
		// The same code whether the file exists or not.
		for p in [
			outside.clone(),
			root.path().join("missing.wav"),
			allowed.join("../b.wav"),
			allowed.join("../missing.wav"),
		] {
			let err = load_clip(&p, Some(&allowed)).await.unwrap_err();
			assert_eq!(err.code(), "outside_talk_dir", "{}", p.display());
		}
		let err = load_clip(&allowed.join("nope.wav"), Some(&allowed))
			.await
			.unwrap_err();
		assert_eq!(err.code(), "not_found");
		// `not_found` whether the target exists or not.
		#[cfg(unix)]
		{
			std::os::unix::fs::symlink(root.path(), allowed.join("up")).unwrap();
			for name in ["up/b.wav", "up/missing.wav"] {
				let err = load_clip(&allowed.join(name), Some(&allowed))
					.await
					.unwrap_err();
				assert_eq!(err.code(), "not_found", "{name}");
			}
		}
		assert!(load_clip(&outside, None).await.is_ok());
		let err = load_clip(root.path(), None).await.unwrap_err();
		assert_eq!(err.code(), "not_a_file");
		assert!(!format!("{err}").contains(root.path().to_str().unwrap()));
	}

	#[test]
	fn check_volume_rejects_nan_inf_negative() {
		assert!(check_volume(1.0).is_ok());
		assert!(check_volume(0.0).is_ok());
		for v in [f32::NAN, f32::INFINITY, -0.5] {
			assert!(check_volume(v).is_err(), "{v}");
		}
	}

	#[tokio::test]
	async fn play_with_override_skips_missing_ability_check() {
		let fake = FakeCameraBuilder::new().with_abilities(&[]).build();
		let mut cfg = crate::config::test_helpers::minimal_camera_config("door");
		cfg.talk_config = Some(TalkConfigOverride {
			sample_rate: 8000,
			..Default::default()
		});
		let clip = MonoPcm {
			sample_rate: 8000,
			samples: vec![0; 1025],
		};
		let s = play(&*fake, &cfg, &clip, 1.0).await.unwrap();
		assert_eq!(s.source, TalkConfigSource::ConfigOverride);
		let calls = fake.calls().talk.lock().unwrap();
		assert_eq!(calls.len(), 1);
		assert_eq!(calls[0].1.audio_config.sample_rate, 8000);
	}

	#[tokio::test]
	async fn play_without_override_keeps_missing_ability_gate() {
		let fake = FakeCameraBuilder::new().with_abilities(&[]).build();
		let cfg = crate::config::test_helpers::minimal_camera_config("door");
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 1025],
		};
		let err = play(&*fake, &cfg, &clip, 1.0).await.unwrap_err();
		assert!(matches!(
			err.downcast_ref::<BcError>(),
			Some(BcError::MissingAbility { .. })
		));
		assert_eq!(*fake.calls().talk_ability.lock().unwrap(), 0);
		assert!(fake.calls().talk.lock().unwrap().is_empty());
	}

	#[tokio::test]
	async fn play_surfaces_talk_error() {
		let fake = FakeCameraBuilder::new()
			.with_talk_ability(|| Ok(TalkAbility::default()))
			.with_talk_result(|| Err(BcError::Other("rejected")))
			.build();
		let cfg = crate::config::test_helpers::minimal_camera_config("door");
		let clip = MonoPcm {
			sample_rate: 16000,
			samples: vec![0; 10],
		};
		let err = play(&*fake, &cfg, &clip, 1.0).await.unwrap_err();
		assert!(format!("{err:#}").contains("talk failed"));
	}
}
