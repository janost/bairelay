//! A `CameraDriver` for tests, driven by the closures that a test sets.

use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;
use tokio::sync::mpsc::Receiver;

use crate::bc::xml::{
	AbilityInfo, BatteryInfo, FloodlightStatusList, HaCfg, LedState, LinkType, PtzPreset,
	RfAlarmCfg, Support, TalkAbility, TalkConfig, UserList, VersionInfo,
};

use super::camera_driver::CameraDriver;
use super::{
	BcCameraOpt, Direction, Error, LightState, MotionData, Result, Service, ServicePort,
	SessionPath, retry_while_waking,
};

type BoxFn<T> = Box<dyn Fn() -> Result<T> + Send + Sync>;
type CheckTcpFn = Box<dyn Fn(&BcCameraOpt) -> Result<()> + Send + Sync>;

/// What a method answers
#[derive(Default)]
enum Script<T> {
	#[default]
	Unset,
	Reply(BoxFn<T>),
	/// Never returns
	Pending,
}

impl<T> Script<T> {
	fn reply(f: impl Fn() -> Result<T> + Send + Sync + 'static) -> Self {
		Self::Reply(Box::new(f))
	}

	async fn run(&self, method: &str) -> Result<T> {
		match self {
			Self::Reply(f) => f(),
			Self::Pending => std::future::pending().await,
			Self::Unset => panic!("FakeCamera: {method} not configured for this test"),
		}
	}
}

impl Script<()> {
	/// For a method that succeeds when it is unset
	async fn run_or_ok(&self) -> Result<()> {
		match self {
			Self::Unset => Ok(()),
			script => script.run("").await,
		}
	}
}

/// The arguments of [`CameraDriver::set_service_port`].
pub type ServiceChange = (Service, Option<bool>, Option<u32>);

/// The calls that change something on the camera, for assertions.
#[derive(Default)]
pub struct FakeCalls {
	/// Count of `reboot` invocations.
	pub reboot: Mutex<u32>,
	/// Count of `siren` invocations.
	pub siren: Mutex<u32>,
	/// Each `pir_set(state)` call appended as `state`.
	pub pir_set: Mutex<Vec<bool>>,
	/// Each `floodlight_tasks_enable(state)` call appended as `state`.
	pub floodlight_tasks_enable: Mutex<Vec<bool>>,
	/// Each `set_floodlight_manual(state, duration)` call appended.
	pub set_floodlight_manual: Mutex<Vec<(bool, u16)>>,
	/// Each `send_ptz(direction, amount)` call appended.
	pub send_ptz: Mutex<Vec<(Direction, f32)>>,
	/// Each `set_ptz_preset(id, name)` call appended.
	pub set_ptz_preset: Mutex<Vec<(u8, String)>>,
	/// Each `moveto_ptz_preset(id)` call appended.
	pub moveto_ptz_preset: Mutex<Vec<u8>>,
	/// Each `zoom_to(pos)` call appended.
	pub zoom_to: Mutex<Vec<u32>>,
	/// Each `led_light_set(state)` call appended.
	pub led_light_set: Mutex<Vec<bool>>,
	/// Each `irled_light_set(state)` call appended.
	pub irled_light_set: Mutex<Vec<LightState>>,
	/// Each `set_time(ts)` call appended.
	pub set_time: Mutex<Vec<OffsetDateTime>>,
	/// Each `add_user(name, password, level)` call appended.
	pub add_user: Mutex<Vec<(String, String, u8)>>,
	/// Each `modify_user(name, password)` call appended.
	pub modify_user: Mutex<Vec<(String, String)>>,
	/// Each `delete_user(name)` call appended.
	pub delete_user: Mutex<Vec<String>>,
	/// Each `set_service_port(service, on, port)` call appended.
	pub set_service_port: Mutex<Vec<ServiceChange>>,
	/// Each `set_ha_cfg(cfg)` call appended.
	pub set_ha_cfg: Mutex<Vec<HaCfg>>,
	/// Each `talk(adpcm, cfg)` call appended as `(adpcm bytes, cfg)`.
	pub talk: Mutex<Vec<(Vec<u8>, TalkConfig)>>,
	/// Count of `talk_ability` invocations.
	pub talk_ability: Mutex<u32>,
}

#[derive(Default)]
struct FakeState {
	listen_on_motion: Script<MotionData>,
	listen_on_floodlight: Script<Receiver<FloodlightStatusList>>,
	battery_info: Script<BatteryInfo>,
	get_pirstate: Script<RfAlarmCfg>,
	is_floodlight_tasks_enabled: Script<bool>,
	get_snapshot: Script<Vec<u8>>,
	get_ledstate: Script<LedState>,
	get_ha_cfg: Script<Option<HaCfg>>,
	get_ptz_preset: Script<PtzPreset>,
	moveto_ptz_preset: Script<()>,
	version: Script<VersionInfo>,
	get_users: Script<UserList>,
	get_service_ports: Script<Vec<(Service, ServicePort)>>,
	get_linktype: Script<LinkType>,
	get_support: Script<Support>,
	get_abilityinfo: Script<AbilityInfo>,
	talk_ability: Script<TalkAbility>,
	talk: Script<()>,
	send_ptz: Script<()>,
	siren: Script<()>,
	set_ha_cfg: Script<()>,
	led_writes: Script<()>,
	/// One [`MotionData`] per `listen_on_motion` call, in order.
	motion_streams: Mutex<VecDeque<MotionData>>,
	abilities: Option<Vec<String>>,
	camera_ip: Option<IpAddr>,
	session_path: Option<SessionPath>,
	check_tcp: Option<CheckTcpFn>,
	check_tcp_lasts: Duration,
	support_lasts: Duration,
	talk_lasts: Duration,
	calls: FakeCalls,
}

/// A scripted [`CameraDriver`]. A read or stream method that the test did not set panics. The PIR,
/// snapshot and webhook reads wait for a waking camera, as in `BcCamera`.
pub struct FakeCamera {
	state: FakeState,
}

impl FakeCamera {
	/// The recorded calls.
	pub fn calls(&self) -> &FakeCalls {
		&self.state.calls
	}
}

/// Builds a [`FakeCamera`].
#[derive(Default)]
pub struct FakeCameraBuilder {
	state: FakeState,
}

impl FakeCameraBuilder {
	/// A builder with every method unset.
	pub fn new() -> Self {
		Self::default()
	}

	/// Result of [`CameraDriver::battery_info`].
	pub fn with_battery_info(
		mut self,
		f: impl Fn() -> Result<BatteryInfo> + Send + Sync + 'static,
	) -> Self {
		self.state.battery_info = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_pirstate`].
	pub fn with_pirstate(
		mut self,
		f: impl Fn() -> Result<RfAlarmCfg> + Send + Sync + 'static,
	) -> Self {
		self.state.get_pirstate = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::is_floodlight_tasks_enabled`].
	pub fn with_is_floodlight_tasks_enabled(
		mut self,
		f: impl Fn() -> Result<bool> + Send + Sync + 'static,
	) -> Self {
		self.state.is_floodlight_tasks_enabled = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_snapshot`].
	pub fn with_snapshot(
		mut self,
		f: impl Fn() -> Result<Vec<u8>> + Send + Sync + 'static,
	) -> Self {
		self.state.get_snapshot = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_ledstate`].
	pub fn with_ledstate(
		mut self,
		f: impl Fn() -> Result<LedState> + Send + Sync + 'static,
	) -> Self {
		self.state.get_ledstate = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_ha_cfg`] and of the read-back in `set_ha_cfg`.
	pub fn with_ha_cfg(
		mut self,
		f: impl Fn() -> Result<Option<HaCfg>> + Send + Sync + 'static,
	) -> Self {
		self.state.get_ha_cfg = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_ptz_preset`].
	pub fn with_ptz_preset(
		mut self,
		f: impl Fn() -> Result<PtzPreset> + Send + Sync + 'static,
	) -> Self {
		self.state.get_ptz_preset = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::moveto_ptz_preset`]; `Ok(())` if unset.
	pub fn with_moveto_ptz_preset(
		mut self,
		f: impl Fn() -> Result<()> + Send + Sync + 'static,
	) -> Self {
		self.state.moveto_ptz_preset = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::version`].
	pub fn with_version(
		mut self,
		f: impl Fn() -> Result<VersionInfo> + Send + Sync + 'static,
	) -> Self {
		self.state.version = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_users`].
	pub fn with_users(mut self, f: impl Fn() -> Result<UserList> + Send + Sync + 'static) -> Self {
		self.state.get_users = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_service_ports`].
	pub fn with_service_ports(
		mut self,
		f: impl Fn() -> Result<Vec<(Service, ServicePort)>> + Send + Sync + 'static,
	) -> Self {
		self.state.get_service_ports = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_linktype`].
	pub fn with_linktype(
		mut self,
		f: impl Fn() -> Result<LinkType> + Send + Sync + 'static,
	) -> Self {
		self.state.get_linktype = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_support`].
	pub fn with_support(mut self, f: impl Fn() -> Result<Support> + Send + Sync + 'static) -> Self {
		self.state.get_support = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::get_abilityinfo`].
	pub fn with_abilityinfo(
		mut self,
		f: impl Fn() -> Result<AbilityInfo> + Send + Sync + 'static,
	) -> Self {
		self.state.get_abilityinfo = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::talk_ability`].
	pub fn with_talk_ability(
		mut self,
		f: impl Fn() -> Result<TalkAbility> + Send + Sync + 'static,
	) -> Self {
		self.state.talk_ability = Script::reply(f);
		self
	}

	/// Result of [`CameraDriver::talk`]; `Ok(())` if unset.
	pub fn with_talk_result(mut self, f: impl Fn() -> Result<()> + Send + Sync + 'static) -> Self {
		self.state.talk = Script::reply(f);
		self
	}

	/// `battery_info` never returns.
	pub fn with_battery_info_pending(mut self) -> Self {
		self.state.battery_info = Script::Pending;
		self
	}

	/// `get_pirstate` never returns.
	pub fn with_pirstate_pending(mut self) -> Self {
		self.state.get_pirstate = Script::Pending;
		self
	}

	/// `is_floodlight_tasks_enabled` never returns.
	pub fn with_is_floodlight_tasks_enabled_pending(mut self) -> Self {
		self.state.is_floodlight_tasks_enabled = Script::Pending;
		self
	}

	/// `get_snapshot` never returns.
	pub fn with_snapshot_pending(mut self) -> Self {
		self.state.get_snapshot = Script::Pending;
		self
	}

	/// `get_ledstate` never returns.
	pub fn with_ledstate_pending(mut self) -> Self {
		self.state.get_ledstate = Script::Pending;
		self
	}

	/// `get_ha_cfg` never returns.
	pub fn with_ha_cfg_pending(mut self) -> Self {
		self.state.get_ha_cfg = Script::Pending;
		self
	}

	/// `get_ptz_preset` never returns.
	pub fn with_ptz_preset_pending(mut self) -> Self {
		self.state.get_ptz_preset = Script::Pending;
		self
	}

	/// How long [`CameraDriver::get_support`] takes; it returns at once if unset.
	pub fn with_support_lasting(mut self, wait: Duration) -> Self {
		self.state.support_lasts = wait;
		self
	}

	/// `listen_on_motion` never returns.
	pub fn with_motion_stream_pending(mut self) -> Self {
		self.state.listen_on_motion = Script::Pending;
		self
	}

	/// `talk_ability` never returns, like a battery doorbell that ignores message 10.
	pub fn with_talk_ability_pending(mut self) -> Self {
		self.state.talk_ability = Script::Pending;
		self
	}

	/// `set_ha_cfg` records the call and never returns.
	pub fn with_set_ha_cfg_pending(mut self) -> Self {
		self.state.set_ha_cfg = Script::Pending;
		self
	}

	/// `send_ptz` records the call and never returns.
	pub fn with_send_ptz_pending(mut self) -> Self {
		self.state.send_ptz = Script::Pending;
		self
	}

	/// `siren` records the call and never returns.
	pub fn with_siren_pending(mut self) -> Self {
		self.state.siren = Script::Pending;
		self
	}

	/// Queue the result of one [`CameraDriver::listen_on_motion`] call.
	pub fn with_motion_stream(mut self, data: MotionData) -> Self {
		let streams = self.state.motion_streams.get_mut();
		streams.expect("motion_streams lock").push_back(data);
		self
	}

	/// Make every [`CameraDriver::listen_on_motion`] call fail with `f()`.
	pub fn with_motion_stream_error(
		mut self,
		f: impl Fn() -> Error + Send + Sync + 'static,
	) -> Self {
		self.state.listen_on_motion = Script::reply(move || Err(f()));
		self
	}

	/// Result of the first [`CameraDriver::listen_on_floodlight`] call; a second one panics.
	pub fn with_floodlight_stream(mut self, rx: Receiver<FloodlightStatusList>) -> Self {
		let rx = Mutex::new(Some(rx));
		self.state.listen_on_floodlight = Script::reply(move || {
			let rx = rx.lock().unwrap().take();
			Ok(rx.expect("FakeCamera: listen_on_floodlight has one stream"))
		});
		self
	}

	/// Make every [`CameraDriver::listen_on_floodlight`] call fail with `f()`.
	pub fn with_floodlight_stream_error(
		mut self,
		f: impl Fn() -> Error + Send + Sync + 'static,
	) -> Self {
		self.state.listen_on_floodlight = Script::reply(move || Err(f()));
		self
	}

	/// How long [`CameraDriver::talk`] plays; it returns at once if unset.
	pub fn with_talk_lasting(mut self, clip: Duration) -> Self {
		self.state.talk_lasts = clip;
		self
	}

	/// The ability report of the login; unset means that none was received.
	pub fn with_abilities(mut self, names: &[&str]) -> Self {
		self.state.abilities = Some(names.iter().map(|n| n.to_string()).collect());
		self
	}

	/// Result of [`CameraDriver::camera_ip`]; `None` if unset.
	pub fn with_camera_ip(mut self, ip: IpAddr) -> Self {
		self.state.camera_ip = Some(ip);
		self
	}

	/// Result of [`CameraDriver::session_path`]; `None` if unset.
	pub fn with_session_path(mut self, path: SessionPath) -> Self {
		self.state.session_path = Some(path);
		self
	}

	/// Result of [`CameraDriver::check_tcp`], which takes the time `lasts`.
	pub fn with_check_tcp(
		mut self,
		lasts: Duration,
		f: impl Fn(&BcCameraOpt) -> Result<()> + Send + Sync + 'static,
	) -> Self {
		self.state.check_tcp = Some(Box::new(f));
		self.state.check_tcp_lasts = lasts;
		self
	}

	/// `led_light_set` and `irled_light_set` record the call and fail.
	pub fn with_led_writes_failing(mut self) -> Self {
		self.state.led_writes =
			Script::reply(|| Err(Error::Other("FakeCamera: scripted LED write failure")));
		self
	}

	/// Finalise the fake and hand back a shared handle.
	pub fn build(self) -> Arc<FakeCamera> {
		Arc::new(FakeCamera { state: self.state })
	}
}

fn record<T>(calls: &Mutex<Vec<T>>, call: T) {
	calls.lock().unwrap().push(call);
}

#[async_trait]
impl CameraDriver for FakeCamera {
	async fn listen_on_motion(&self) -> Result<MotionData> {
		let stream = self.state.motion_streams.lock().unwrap().pop_front();
		match stream {
			Some(data) => Ok(data),
			None => {
				let script = &self.state.listen_on_motion;
				script.run("listen_on_motion (or a further stream)").await
			}
		}
	}

	async fn battery_info(&self) -> Result<BatteryInfo> {
		self.state.battery_info.run("battery_info").await
	}

	async fn get_pirstate(&self) -> Result<RfAlarmCfg> {
		retry_while_waking(|| self.state.get_pirstate.run("get_pirstate")).await
	}

	async fn pir_set(&self, state: bool) -> Result<()> {
		record(&self.state.calls.pir_set, state);
		Ok(())
	}

	async fn listen_on_floodlight(&self) -> Result<Receiver<FloodlightStatusList>> {
		self.state
			.listen_on_floodlight
			.run("listen_on_floodlight")
			.await
	}

	async fn is_floodlight_tasks_enabled(&self) -> Result<bool> {
		self.state
			.is_floodlight_tasks_enabled
			.run("is_floodlight_tasks_enabled")
			.await
	}

	async fn floodlight_tasks_enable(&self, state: bool) -> Result<()> {
		record(&self.state.calls.floodlight_tasks_enable, state);
		Ok(())
	}

	async fn set_floodlight_manual(&self, state: bool, duration: u16) -> Result<()> {
		record(&self.state.calls.set_floodlight_manual, (state, duration));
		Ok(())
	}

	async fn send_ptz(&self, direction: Direction, amount: f32) -> Result<()> {
		record(&self.state.calls.send_ptz, (direction, amount));
		self.state.send_ptz.run_or_ok().await
	}

	async fn set_ptz_preset(&self, preset_id: u8, name: String) -> Result<()> {
		record(&self.state.calls.set_ptz_preset, (preset_id, name));
		Ok(())
	}

	async fn moveto_ptz_preset(&self, preset_id: u8) -> Result<()> {
		record(&self.state.calls.moveto_ptz_preset, preset_id);
		self.state.moveto_ptz_preset.run_or_ok().await
	}

	async fn zoom_to(&self, zoom_pos: u32) -> Result<()> {
		record(&self.state.calls.zoom_to, zoom_pos);
		Ok(())
	}

	async fn get_snapshot(&self) -> Result<Vec<u8>> {
		retry_while_waking(|| self.state.get_snapshot.run("get_snapshot")).await
	}

	async fn led_light_set(&self, state: bool) -> Result<()> {
		record(&self.state.calls.led_light_set, state);
		self.state.led_writes.run_or_ok().await
	}

	async fn irled_light_set(&self, state: LightState) -> Result<()> {
		record(&self.state.calls.irled_light_set, state);
		self.state.led_writes.run_or_ok().await
	}

	async fn reboot(&self) -> Result<()> {
		*self.state.calls.reboot.lock().unwrap() += 1;
		Ok(())
	}

	async fn siren(&self) -> Result<()> {
		*self.state.calls.siren.lock().unwrap() += 1;
		self.state.siren.run_or_ok().await
	}

	async fn ability_advertised(&self, name: &str) -> Option<bool> {
		let names = self.state.abilities.as_ref()?;
		Some(names.iter().any(|a| a == name))
	}

	async fn ability_name_contains(&self, needle: &str) -> Option<bool> {
		let names = self.state.abilities.as_ref()?;
		let needle = needle.to_ascii_lowercase();
		Some(
			names
				.iter()
				.any(|a| a.to_ascii_lowercase().contains(&needle)),
		)
	}

	fn camera_ip(&self) -> Option<IpAddr> {
		self.state.camera_ip
	}

	fn session_path(&self) -> Option<SessionPath> {
		self.state.session_path
	}

	async fn check_tcp(&self, options: &BcCameraOpt) -> Result<()> {
		tokio::time::sleep(self.state.check_tcp_lasts).await;
		let check = self.state.check_tcp.as_ref();
		check.expect("FakeCamera: check_tcp not configured for this test")(options)
	}

	async fn get_ledstate(&self) -> Result<LedState> {
		self.state.get_ledstate.run("get_ledstate").await
	}

	async fn get_ha_cfg(&self) -> Result<Option<HaCfg>> {
		retry_while_waking(|| self.state.get_ha_cfg.run("get_ha_cfg")).await
	}

	async fn set_ha_cfg(&self, cfg: &HaCfg) -> Result<Option<HaCfg>> {
		record(&self.state.calls.set_ha_cfg, cfg.clone());
		self.state.set_ha_cfg.run_or_ok().await?;
		self.get_ha_cfg().await
	}

	async fn get_ptz_preset(&self) -> Result<PtzPreset> {
		self.state.get_ptz_preset.run("get_ptz_preset").await
	}

	async fn version(&self) -> Result<VersionInfo> {
		self.state.version.run("version").await
	}

	async fn set_time(&self, timestamp: OffsetDateTime) -> Result<()> {
		record(&self.state.calls.set_time, timestamp);
		Ok(())
	}

	async fn get_users(&self) -> Result<UserList> {
		self.state.get_users.run("get_users").await
	}

	async fn add_user(&self, user_name: String, password: String, user_level: u8) -> Result<()> {
		record(
			&self.state.calls.add_user,
			(user_name, password, user_level),
		);
		Ok(())
	}

	async fn modify_user(&self, user_name: String, password: String) -> Result<()> {
		record(&self.state.calls.modify_user, (user_name, password));
		Ok(())
	}

	async fn delete_user(&self, user_name: String) -> Result<()> {
		record(&self.state.calls.delete_user, user_name);
		Ok(())
	}

	async fn get_service_ports(&self) -> Result<Vec<(Service, ServicePort)>> {
		self.state.get_service_ports.run("get_service_ports").await
	}

	async fn set_service_port(
		&self,
		service: Service,
		on: Option<bool>,
		port: Option<u32>,
	) -> Result<()> {
		record(&self.state.calls.set_service_port, (service, on, port));
		Ok(())
	}

	async fn get_linktype(&self) -> Result<LinkType> {
		self.state.get_linktype.run("get_linktype").await
	}

	async fn get_support(&self) -> Result<Support> {
		tokio::time::sleep(self.state.support_lasts).await;
		self.state.get_support.run("get_support").await
	}

	async fn get_abilityinfo(&self) -> Result<AbilityInfo> {
		self.state.get_abilityinfo.run("get_abilityinfo").await
	}

	async fn talk_ability(&self) -> Result<TalkAbility> {
		*self.state.calls.talk_ability.lock().unwrap() += 1;
		let script = &self.state.talk_ability;
		if !matches!(script, Script::Pending)
			&& self.ability_advertised("two_way_audio").await == Some(false)
		{
			return Err(Error::MissingAbility {
				name: "two_way_audio".to_string(),
				requested: "read",
				actual: "none",
			});
		}
		script.run("talk_ability").await
	}

	async fn talk(&self, adpcm: &[u8], talk_config: TalkConfig) -> Result<()> {
		record(&self.state.calls.talk, (adpcm.to_vec(), talk_config));
		tokio::time::sleep(self.state.talk_lasts).await;
		self.state.talk.run_or_ok().await
	}
}
