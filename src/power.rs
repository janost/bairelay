//! Battery models report `battery > 0` on their channel's `<Support>` item, mains models 0, WiFi ones
//! included (nodelink-js fixtures). Transport, device type and model name are no reliable signals.

use std::fmt;

use bairelay_neolink_core::bc::xml::Support;
use bairelay_neolink_core::bc_protocol::CameraDriver;

use crate::capabilities::channel_item;
use crate::config::Power;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evidence {
	SupportBattery(u32),
	/// No `battery` field, but a login ability name contains "battery".
	BatteryAbility,
	NoSupportItem(u8),
	NoBatteryField(u8),
	SupportFailed,
}

impl Evidence {
	/// An unknown result, e.g. a failed request, never erases a known one.
	pub fn fold(self, earlier: Power) -> Power {
		match self.power() {
			Power::Unknown => earlier,
			power => power,
		}
	}

	/// The value of the `battery` field, where the camera sent one.
	pub fn support_battery(self) -> Option<u32> {
		match self {
			Evidence::SupportBattery(n) => Some(n),
			_ => None,
		}
	}

	pub fn power(self) -> Power {
		match self {
			Evidence::SupportBattery(0) => Power::Mains,
			Evidence::SupportBattery(_) | Evidence::BatteryAbility => Power::Battery,
			Evidence::NoSupportItem(_) | Evidence::NoBatteryField(_) | Evidence::SupportFailed => {
				Power::Unknown
			}
		}
	}
}

impl fmt::Display for Evidence {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Evidence::SupportBattery(n) => write!(f, "Support battery={n}"),
			Evidence::BatteryAbility => f.write_str("battery ability advertised"),
			Evidence::NoSupportItem(ch) => write!(f, "no Support item for channel {ch}"),
			Evidence::NoBatteryField(ch) => {
				write!(f, "Support item for channel {ch} has no battery field")
			}
			Evidence::SupportFailed => f.write_str("Support request failed"),
		}
	}
}

/// `support` is `None` when the request failed. The ability fallback is nodelink-js's `/battery/i`.
pub async fn detect(driver: &dyn CameraDriver, support: Option<&Support>, channel: u8) -> Evidence {
	let Some(support) = support else {
		return Evidence::SupportFailed;
	};
	let item = channel_item(support, channel);
	if let Some(n) = item.and_then(|item| item.battery) {
		return Evidence::SupportBattery(n);
	}
	if driver.ability_name_contains("battery").await == Some(true) {
		return Evidence::BatteryAbility;
	}
	if item.is_some() {
		Evidence::NoBatteryField(channel)
	} else {
		Evidence::NoSupportItem(channel)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::SupportItem;
	use bairelay_neolink_core::bc_protocol::FakeCameraBuilder;

	fn support(items: Vec<SupportItem>) -> Support {
		Support {
			items,
			..Default::default()
		}
	}

	fn item(chn_id: u32, battery: Option<u32>) -> SupportItem {
		SupportItem {
			chn_id,
			battery,
			..Default::default()
		}
	}

	#[tokio::test]
	async fn detect_maps_support_battery_and_ability_fallback() {
		let plain = FakeCameraBuilder::new().build();
		let battery_ability = FakeCameraBuilder::new()
			.with_abilities(&["batteryInfo", "ledState"])
			.build();
		let no_battery_ability = FakeCameraBuilder::new()
			.with_abilities(&["ledState"])
			.build();

		let s = support(vec![item(0, Some(0)), item(1, Some(2))]);
		assert_eq!(
			detect(&*plain, Some(&s), 0).await,
			Evidence::SupportBattery(0)
		);
		assert_eq!(detect(&*plain, Some(&s), 0).await.power(), Power::Mains);
		assert_eq!(detect(&*plain, Some(&s), 1).await.power(), Power::Battery);
		assert_eq!(
			detect(&*battery_ability, Some(&s), 0).await.power(),
			Power::Mains
		);

		let no_field = support(vec![item(0, None)]);
		assert_eq!(
			detect(&*battery_ability, Some(&no_field), 0).await,
			Evidence::BatteryAbility
		);
		assert_eq!(
			detect(&*no_battery_ability, Some(&no_field), 0).await,
			Evidence::NoBatteryField(0)
		);
		assert_eq!(
			detect(&*plain, Some(&no_field), 3).await,
			Evidence::NoSupportItem(3)
		);
		assert_eq!(detect(&*plain, None, 0).await, Evidence::SupportFailed);
		assert_eq!(Evidence::NoSupportItem(3).power(), Power::Unknown);
	}

	#[test]
	fn fold_keeps_a_known_result_over_unknown() {
		let mains = Evidence::SupportBattery(0);
		assert_eq!(mains.fold(Power::Unknown), Power::Mains);
		assert_eq!(Evidence::SupportFailed.fold(Power::Mains), Power::Mains);
		assert_eq!(Evidence::SupportFailed.fold(Power::Unknown), Power::Unknown);
		assert_eq!(
			Evidence::SupportBattery(2).fold(Power::Mains),
			Power::Battery
		);
	}
}
