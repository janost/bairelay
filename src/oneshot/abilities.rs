use anyhow::{Context, Result};
use bairelay_neolink_core::bc::xml::AbilityInfo;
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::{AbilityEntry, Outcome};

pub async fn run(cam: &dyn CameraDriver) -> Result<Outcome> {
	let info = cam
		.get_abilityinfo()
		.await
		.context("camera abilityInfo query failed")?;
	let xml = serialise_xml(&info)?;
	let entries = info
		.abilities()
		.map(|(module, name, kind)| AbilityEntry {
			module: module.to_string(),
			name,
			kind: kind.to_string(),
		})
		.collect();
	Ok(Outcome::Abilities {
		username: info.username,
		xml,
		entries,
	})
}

fn serialise_xml(info: &AbilityInfo) -> Result<String> {
	quick_xml::se::to_string(info).context("re-serialise abilityInfo as XML")
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{AbilityInfoSubModule, AbilityInfoToken};
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	fn token(values: &[&str]) -> AbilityInfoToken {
		AbilityInfoToken {
			sub_module: vec![AbilityInfoSubModule {
				channel_id: Some(0),
				ability_value: values.join(", "),
			}],
		}
	}

	#[tokio::test]
	async fn run_collects_entries_and_xml_for_typical_response() {
		let fake = FakeCameraBuilder::new()
			.with_abilityinfo(|| {
				Ok(AbilityInfo {
					username: "admin".into(),
					system: Some(token(&["reboot_rw", "general_ro"])),
					network: Some(token(&["ping_rw"])),
					ptz: Some(token(&["two_way_audio_rw"])),
					..Default::default()
				})
			})
			.build();
		let out = run(&*fake).await.unwrap();
		let Outcome::Abilities {
			username,
			xml,
			entries,
		} = out
		else {
			panic!("wrong variant");
		};
		assert_eq!(username, "admin");
		assert!(xml.contains("admin"));
		assert!(xml.contains("reboot_rw"));
		assert_eq!(entries.len(), 4);
		assert!(
			entries
				.iter()
				.any(|e| e.module == "system" && e.name == "reboot" && e.kind == "rw")
		);
		assert!(
			entries
				.iter()
				.any(|e| e.module == "system" && e.name == "general" && e.kind == "ro")
		);
		assert!(
			entries
				.iter()
				.any(|e| e.module == "network" && e.name == "ping" && e.kind == "rw")
		);
		assert!(
			entries
				.iter()
				.any(|e| e.module == "ptz" && e.name == "two_way_audio" && e.kind == "rw")
		);
	}
}
