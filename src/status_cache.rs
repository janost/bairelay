//! Re-emitted on every broker reconnect: a broker without persistence loses the retained states, and
//! event-driven topics (motion, floodlight) would stay unknown until the next event.

use crate::locks::RwLockPoisonRecover as _;
use crate::preview_state::PreviewState;
use bairelay_mqtt::control::IrMode;
use bairelay_neolink_core::bc_protocol::AiObjects;
use bytes::Bytes;
use std::sync::RwLock;
use std::time::Duration;

/// The webhook, a forwarded alarm and the session can each report the same button push.
pub const DOORBELL_PRESS_DEDUPE_WINDOW: Duration = Duration::from_secs(10);

/// A sleeping camera opens its push connection and POSTs its webhook for the same wake.
pub const WAKE_DEDUPE_WINDOW: Duration = DOORBELL_PRESS_DEDUPE_WINDOW;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeSource {
	Push,
	Webhook,
}

/// What `status/preview` holds.
#[derive(Debug)]
pub struct SentPreview {
	/// As the camera sent it.
	pub jpeg: Bytes,
	pub state: PreviewState,
	/// With the caption drawn on it.
	pub payload: Bytes,
}

/// What a command can write while a task reads it.
#[derive(Debug, Clone, Copy)]
pub enum Setting {
	FloodlightTasks,
	Pir,
	Ir,
	Led,
	Presets,
}

#[derive(Debug, Default)]
pub struct StatusCache {
	battery_level: RwLock<Option<u8>>,
	motion: RwLock<Option<bool>>,
	floodlight: RwLock<Option<bool>>,
	floodlight_tasks: RwLock<Option<bool>>,
	pir: RwLock<Option<bool>>,
	ir: RwLock<Option<IrMode>>,
	led: RwLock<Option<bool>>,
	/// When a command last wrote each [`Setting`].
	written: [tokio::sync::Mutex<Option<tokio::time::Instant>>; 5],
	/// Of the last move or save: the camera never tells it. Empty after a pan, and when a new list
	/// does not have it there.
	ptz_preset: RwLock<Option<String>>,
	ai_objects: RwLock<Option<AiObjects>>,
	ai_publish: tokio::sync::Mutex<()>,
	preview: tokio::sync::Mutex<Option<SentPreview>>,
	last_doorbell_press: RwLock<Option<tokio::time::Instant>>,
	last_wake: RwLock<Option<(WakeSource, tokio::time::Instant)>>,
}

impl StatusCache {
	pub fn set_battery_level(&self, level: u8) {
		*self.battery_level.write_recover() = Some(level);
	}
	pub fn battery_level(&self) -> Option<u8> {
		*self.battery_level.read_recover()
	}
	pub fn clear_battery_level(&self) {
		*self.battery_level.write_recover() = None;
	}

	pub fn set_motion(&self, detected: bool) {
		*self.motion.write_recover() = Some(detected);
	}
	pub fn motion(&self) -> Option<bool> {
		*self.motion.read_recover()
	}

	pub fn set_floodlight(&self, on: bool) {
		*self.floodlight.write_recover() = Some(on);
	}
	pub fn floodlight(&self) -> Option<bool> {
		*self.floodlight.read_recover()
	}

	pub fn set_floodlight_tasks(&self, enabled: bool) {
		*self.floodlight_tasks.write_recover() = Some(enabled);
	}
	pub fn floodlight_tasks(&self) -> Option<bool> {
		*self.floodlight_tasks.read_recover()
	}

	pub fn set_pir(&self, enabled: bool) {
		*self.pir.write_recover() = Some(enabled);
	}
	pub fn pir(&self) -> Option<bool> {
		*self.pir.read_recover()
	}

	pub fn set_ir(&self, mode: IrMode) {
		*self.ir.write_recover() = Some(mode);
	}
	pub fn ir(&self) -> Option<IrMode> {
		*self.ir.read_recover()
	}
	pub fn clear_ir(&self) {
		*self.ir.write_recover() = None;
	}

	pub fn set_led(&self, on: bool) {
		*self.led.write_recover() = Some(on);
	}
	pub fn led(&self) -> Option<bool> {
		*self.led.read_recover()
	}
	pub fn clear_led(&self) {
		*self.led.write_recover() = None;
	}

	/// Held over the publish of a value that a command has written.
	pub async fn lock_written(&self, what: Setting) -> impl Drop {
		let mut written = self.written[what as usize].lock().await;
		*written = Some(tokio::time::Instant::now());
		written
	}
	/// Held over the publish of a value that was asked for at `asked`. `None` when a command has
	/// written it since: the answer can be from before that.
	pub async fn lock_read(&self, what: Setting, asked: tokio::time::Instant) -> Option<impl Drop> {
		let written = self.written[what as usize].lock().await;
		(*written < Some(asked)).then_some(written)
	}

	pub fn set_ptz_preset(&self, name: &str) {
		*self.ptz_preset.write_recover() = Some(name.to_string());
	}
	pub fn ptz_preset(&self) -> Option<String> {
		self.ptz_preset.read_recover().clone()
	}

	pub fn set_ai_objects(&self, objects: AiObjects) {
		*self.ai_objects.write_recover() = Some(objects);
	}
	pub fn ai_objects(&self) -> Option<AiObjects> {
		*self.ai_objects.read_recover()
	}
	pub fn clear_ai_objects(&self) {
		*self.ai_objects.write_recover() = None;
	}
	/// Held while motion or the AI objects are read or changed and published, so that a replay never
	/// emits a stale state. Never await it on the MQTT event-loop task: holders wait for its drain.
	pub async fn lock_ai_publish(&self) -> tokio::sync::MutexGuard<'_, ()> {
		self.ai_publish.lock().await
	}

	/// Held over the publish, so that the reconnect replay never puts an older picture over a newer
	/// one. Never await it on the MQTT event-loop task either.
	pub async fn lock_preview(&self) -> tokio::sync::MutexGuard<'_, Option<SentPreview>> {
		self.preview.lock().await
	}

	/// `false` when a press was claimed less than [`DOORBELL_PRESS_DEDUPE_WINDOW`] before `now`.
	pub fn claim_doorbell_press(&self, now: tokio::time::Instant) -> bool {
		let mut last = self.last_doorbell_press.write_recover();
		if last.is_some_and(|t| within(t, now, DOORBELL_PRESS_DEDUPE_WINDOW)) {
			return false;
		}
		*last = Some(now);
		true
	}

	pub fn doorbell_pressed_within(&self, window: Duration, now: tokio::time::Instant) -> bool {
		self.last_doorbell_press
			.read_recover()
			.is_some_and(|t| within(t, now, window))
	}

	/// `false` when the other source claimed one within the window. Wakes of one source are not folded,
	/// so a later push edge still extends the hold and owns the fallback `off`.
	pub fn claim_wake(&self, source: WakeSource, now: tokio::time::Instant) -> bool {
		let mut last = self.last_wake.write_recover();
		if last.is_some_and(|(s, t)| s != source && within(t, now, WAKE_DEDUPE_WINDOW)) {
			return false;
		}
		*last = Some((source, now));
		true
	}
}

fn within(last: tokio::time::Instant, now: tokio::time::Instant, window: Duration) -> bool {
	now.saturating_duration_since(last) < window
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn doorbell_press_claims_dedupe_inside_the_window() {
		let c = StatusCache::default();
		let t0 = tokio::time::Instant::now();
		assert!(c.claim_doorbell_press(t0));
		assert!(!c.claim_doorbell_press(t0));
		assert!(!c.claim_doorbell_press(t0 + Duration::from_secs(9)));
		let t1 = t0 + DOORBELL_PRESS_DEDUPE_WINDOW;
		assert!(c.claim_doorbell_press(t1), "the window ends");
		assert!(
			!c.claim_doorbell_press(t1 + Duration::from_secs(1)),
			"anchored at t1"
		);
	}

	#[test]
	fn doorbell_pressed_within_reads_the_last_claim() {
		let c = StatusCache::default();
		let t0 = tokio::time::Instant::now();
		let window = Duration::from_secs(30);
		assert!(!c.doorbell_pressed_within(window, t0), "no press yet");
		assert!(c.claim_doorbell_press(t0));
		assert!(c.doorbell_pressed_within(window, t0));
		assert!(c.doorbell_pressed_within(window, t0 + Duration::from_secs(29)));
		assert!(!c.doorbell_pressed_within(window, t0 + window));
	}

	#[test]
	fn wake_claims_fold_the_other_source_inside_the_window() {
		use WakeSource::{Push, Webhook};
		let c = StatusCache::default();
		let t0 = tokio::time::Instant::now();
		let at = |s| t0 + Duration::from_secs(s);
		assert!(c.claim_wake(Push, t0));
		assert!(!c.claim_wake(Webhook, at(3)), "the same wake");
		assert!(c.claim_wake(Push, at(5)), "one source is never folded");
		assert!(!c.claim_wake(Webhook, at(14)), "anchored at the later push");
		assert!(c.claim_wake(Webhook, at(15)), "the window ends");
		assert!(!c.claim_wake(Push, at(15)), "and works both ways");
		assert!(c.claim_wake(Webhook, at(16)));
		assert!(c.claim_wake(Push, at(26)));
	}
}
