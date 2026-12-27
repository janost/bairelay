//! A `CameraDriver` for tests, driven by the closures that a test sets.

use std::collections::VecDeque;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;
use tokio::sync::mpsc::Receiver;

use crate::bc::xml::{
	AbilityInfo, BatteryInfo, FloodlightStatusList, HaCfg, HttpPort, HttpsPort, LedState, LinkType,
	OnvifPort, PtzPreset, RfAlarmCfg, RtmpPort, RtspPort, ServerPort, Support, TalkAbility,
	TalkConfig, UserList, VersionInfo,
};

use super::camera_driver::CameraDriver;
use super::{
	BcCameraOpt, Direction, Error, LightState, MotionData, Result, SessionPath, retry_while_waking,
};

type BoxFn<T> = Box<dyn Fn() -> Result<T> + Send + Sync>;
type CheckTcpFn = Box<dyn Fn(&BcCameraOpt) -> Result<()> + Send + Sync>;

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
	/// Each `set_serverport(on, port)` call appended.
	pub set_serverport: Mutex<Vec<(Option<bool>, Option<u32>)>>,
	/// Each `set_http(on, port)` call appended.
	pub set_http: Mutex<Vec<(Option<bool>, Option<u32>)>>,
	/// Each `set_https(on, port)` call appended.
	pub set_https: Mutex<Vec<(Option<bool>, Option<u32>)>>,
	/// Each `set_rtsp(on, port)` call appended.
	pub set_rtsp: Mutex<Vec<(Option<bool>, Option<u32>)>>,
	/// Each `set_rtmp(on, port)` call appended.
	pub set_rtmp: Mutex<Vec<(Option<bool>, Option<u32>)>>,
	/// Each `set_onvif(on, port)` call appended.
	pub set_onvif: Mutex<Vec<(Option<bool>, Option<u32>)>>,
	/// Each `set_ha_cfg(cfg)` call appended.
	pub set_ha_cfg: Mutex<Vec<HaCfg>>,
	/// Each `talk(adpcm, cfg)` call appended as `(adpcm bytes, cfg)`.
	pub talk: Mutex<Vec<(Vec<u8>, TalkConfig)>>,
	/// Count of `talk_ability` invocations.
	pub talk_ability: Mutex<u32>,
}

/// A `*_pending` flag makes its method never return.
#[derive(Default)]
struct FakeState {
	battery_info: Option<BoxFn<BatteryInfo>>,
	battery_info_pending: bool,
	get_pirstate: Option<BoxFn<RfAlarmCfg>>,
	get_pirstate_pending: bool,
	get_ledstate_pending: bool,
	led_writes_fail: bool,
	abilities: Option<Vec<String>>,
	camera_ip: Option<IpAddr>,
	session_path: Option<SessionPath>,
	check_tcp: Option<CheckTcpFn>,
	check_tcp_lasts: Duration,
	is_floodlight_tasks_enabled: Option<BoxFn<bool>>,
	get_snapshot: Option<BoxFn<Vec<u8>>>,
	get_snapshot_pending: bool,
	send_ptz_pending: bool,
	siren_pending: bool,
	is_floodlight_tasks_enabled_pending: bool,
	get_ptz_preset_pending: bool,
	get_ledstate: Option<BoxFn<LedState>>,
	get_ha_cfg: Option<BoxFn<Option<HaCfg>>>,
	get_ha_cfg_pending: bool,
	set_ha_cfg_pending: bool,
	get_ptz_preset: Option<BoxFn<PtzPreset>>,
	moveto_ptz_preset: Option<BoxFn<()>>,
	version: Option<BoxFn<VersionInfo>>,
	get_users: Option<BoxFn<UserList>>,
	get_serverport: Option<BoxFn<ServerPort>>,
	get_http: Option<BoxFn<HttpPort>>,
	get_https: Option<BoxFn<HttpsPort>>,
	get_rtsp: Option<BoxFn<RtspPort>>,
	get_rtmp: Option<BoxFn<RtmpPort>>,
	get_onvif: Option<BoxFn<OnvifPort>>,
	get_linktype: Option<BoxFn<LinkType>>,
	get_support: Option<BoxFn<Support>>,
	get_support_pending: bool,
	get_abilityinfo: Option<BoxFn<AbilityInfo>>,
	talk_ability: Option<BoxFn<TalkAbility>>,
	talk_result: Option<BoxFn<()>>,
	talk_lasts: Duration,
	talk_ability_pending: bool,
	/// One [`MotionData`] per `listen_on_motion` call, in order.
	motion_stream: Mutex<VecDeque<MotionData>>,
	floodlight_stream: Mutex<Option<Receiver<FloodlightStatusList>>>,
	motion_stream_pending: bool,
	motion_stream_error: Option<Box<dyn Fn() -> Error + Send + Sync>>,
	floodlight_stream_error: Option<Box<dyn Fn() -> Error + Send + Sync>>,
	calls: FakeCalls,
}

/// A scripted [`CameraDriver`]. A read or stream method that the test did not set panics. The PIR,
/// snapshot and webhook reads wait for a waking camera, as in `BcCamera`.
pub struct FakeCamera {
	inner: Arc<FakeState>,
}

impl FakeCamera {
	/// The recorded calls.
	pub fn calls(&self) -> &FakeCalls {
		&self.inner.calls
	}

	fn led_write_result(&self) -> Result<()> {
		if self.inner.led_writes_fail {
			Err(Error::Other("FakeCamera: scripted LED write failure"))
		} else {
			Ok(())
		}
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

	/// Install the closure invoked on [`CameraDriver::battery_info`].
	pub fn with_battery_info<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<BatteryInfo> + Send + Sync + 'static,
	{
		self.state.battery_info = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_pirstate`].
	pub fn with_pirstate<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<RfAlarmCfg> + Send + Sync + 'static,
	{
		self.state.get_pirstate = Some(Box::new(f));
		self
	}

	/// Result of [`CameraDriver::is_floodlight_tasks_enabled`].
	pub fn with_is_floodlight_tasks_enabled<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<bool> + Send + Sync + 'static,
	{
		self.state.is_floodlight_tasks_enabled = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_snapshot`].
	pub fn with_snapshot<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<Vec<u8>> + Send + Sync + 'static,
	{
		self.state.get_snapshot = Some(Box::new(f));
		self
	}

	/// Queue the result of one [`CameraDriver::listen_on_motion`] call.
	pub fn with_motion_stream(mut self, data: MotionData) -> Self {
		self.state
			.motion_stream
			.get_mut()
			.expect("motion_stream lock")
			.push_back(data);
		self
	}

	/// Result of the first [`CameraDriver::listen_on_floodlight`] call; a second one panics.
	pub fn with_floodlight_stream(mut self, rx: Receiver<FloodlightStatusList>) -> Self {
		self.state.floodlight_stream = Mutex::new(Some(rx));
		self
	}

	/// Make every [`CameraDriver::listen_on_motion`] call fail with `f()`.
	pub fn with_motion_stream_error<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Error + Send + Sync + 'static,
	{
		self.state.motion_stream_error = Some(Box::new(f));
		self
	}

	/// `listen_on_motion` never returns.
	pub fn with_motion_stream_pending(mut self) -> Self {
		self.state.motion_stream_pending = true;
		self
	}

	/// Make every [`CameraDriver::listen_on_floodlight`] call fail with `f()`.
	pub fn with_floodlight_stream_error<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Error + Send + Sync + 'static,
	{
		self.state.floodlight_stream_error = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_ledstate`].
	pub fn with_ledstate<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<LedState> + Send + Sync + 'static,
	{
		self.state.get_ledstate = Some(Box::new(f));
		self
	}

	/// Result of [`CameraDriver::get_ha_cfg`] and of the read-back in `set_ha_cfg`.
	pub fn with_ha_cfg<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<Option<HaCfg>> + Send + Sync + 'static,
	{
		self.state.get_ha_cfg = Some(Box::new(f));
		self
	}

	/// Make `get_ha_cfg` await `pending()` forever.
	pub fn with_ha_cfg_pending(mut self) -> Self {
		self.state.get_ha_cfg_pending = true;
		self
	}

	/// Make `set_ha_cfg` record the call, then await `pending()` forever.
	pub fn with_set_ha_cfg_pending(mut self) -> Self {
		self.state.set_ha_cfg_pending = true;
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_ptz_preset`].
	pub fn with_ptz_preset<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<PtzPreset> + Send + Sync + 'static,
	{
		self.state.get_ptz_preset = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::moveto_ptz_preset`]; without one it succeeds.
	pub fn with_moveto_ptz_preset<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<()> + Send + Sync + 'static,
	{
		self.state.moveto_ptz_preset = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::version`].
	pub fn with_version<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<VersionInfo> + Send + Sync + 'static,
	{
		self.state.version = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_users`].
	pub fn with_users<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<UserList> + Send + Sync + 'static,
	{
		self.state.get_users = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_serverport`].
	pub fn with_serverport<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<ServerPort> + Send + Sync + 'static,
	{
		self.state.get_serverport = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_http`].
	pub fn with_http<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<HttpPort> + Send + Sync + 'static,
	{
		self.state.get_http = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_https`].
	pub fn with_https<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<HttpsPort> + Send + Sync + 'static,
	{
		self.state.get_https = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_rtsp`].
	pub fn with_rtsp<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<RtspPort> + Send + Sync + 'static,
	{
		self.state.get_rtsp = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_rtmp`].
	pub fn with_rtmp<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<RtmpPort> + Send + Sync + 'static,
	{
		self.state.get_rtmp = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_onvif`].
	pub fn with_onvif<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<OnvifPort> + Send + Sync + 'static,
	{
		self.state.get_onvif = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_linktype`].
	pub fn with_linktype<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<LinkType> + Send + Sync + 'static,
	{
		self.state.get_linktype = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_support`].
	pub fn with_support<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<Support> + Send + Sync + 'static,
	{
		self.state.get_support = Some(Box::new(f));
		self
	}

	/// `get_support` never returns.
	pub fn with_support_pending(mut self) -> Self {
		self.state.get_support_pending = true;
		self
	}

	/// Install the closure invoked on [`CameraDriver::get_abilityinfo`].
	pub fn with_abilityinfo<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<AbilityInfo> + Send + Sync + 'static,
	{
		self.state.get_abilityinfo = Some(Box::new(f));
		self
	}

	/// Install the closure invoked on [`CameraDriver::talk_ability`].
	pub fn with_talk_ability<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<TalkAbility> + Send + Sync + 'static,
	{
		self.state.talk_ability = Some(Box::new(f));
		self
	}

	/// `talk_ability` never returns, like a battery doorbell that ignores message 10.
	pub fn with_talk_ability_pending(mut self) -> Self {
		self.state.talk_ability_pending = true;
		self
	}

	/// Result of [`CameraDriver::talk`]; `Ok(())` if unset.
	pub fn with_talk_result<F>(mut self, f: F) -> Self
	where
		F: Fn() -> Result<()> + Send + Sync + 'static,
	{
		self.state.talk_result = Some(Box::new(f));
		self
	}

	/// How long [`CameraDriver::talk`] plays; it returns at once if unset.
	pub fn with_talk_lasting(mut self, clip: Duration) -> Self {
		self.state.talk_lasts = clip;
		self
	}

	/// `battery_info` never returns.
	pub fn with_battery_info_pending(mut self) -> Self {
		self.state.battery_info_pending = true;
		self
	}

	/// Make `get_pirstate` await `pending()` forever.
	pub fn with_pirstate_pending(mut self) -> Self {
		self.state.get_pirstate_pending = true;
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

	/// Install the closure for [`CameraDriver::check_tcp`], which takes the time `lasts`.
	pub fn with_check_tcp<F>(mut self, lasts: Duration, f: F) -> Self
	where
		F: Fn(&BcCameraOpt) -> Result<()> + Send + Sync + 'static,
	{
		self.state.check_tcp = Some(Box::new(f));
		self.state.check_tcp_lasts = lasts;
		self
	}

	/// `led_light_set` and `irled_light_set` record the call and fail.
	pub fn with_led_writes_failing(mut self) -> Self {
		self.state.led_writes_fail = true;
		self
	}

	/// Make `get_ledstate` await `pending()` forever.
	pub fn with_ledstate_pending(mut self) -> Self {
		self.state.get_ledstate_pending = true;
		self
	}

	/// Make `get_snapshot` await `pending()` forever.
	pub fn with_snapshot_pending(mut self) -> Self {
		self.state.get_snapshot_pending = true;
		self
	}

	/// `send_ptz` never returns.
	pub fn with_send_ptz_pending(mut self) -> Self {
		self.state.send_ptz_pending = true;
		self
	}

	/// Make `siren()` await `pending()` forever.
	pub fn with_siren_pending(mut self) -> Self {
		self.state.siren_pending = true;
		self
	}

	/// Make `is_floodlight_tasks_enabled()` await `pending()` forever.
	pub fn with_is_floodlight_tasks_enabled_pending(mut self) -> Self {
		self.state.is_floodlight_tasks_enabled_pending = true;
		self
	}

	/// Make `get_ptz_preset()` await `pending()` forever.
	pub fn with_ptz_preset_pending(mut self) -> Self {
		self.state.get_ptz_preset_pending = true;
		self
	}

	/// Finalise the fake and hand back a shared handle.
	pub fn build(self) -> Arc<FakeCamera> {
		Arc::new(FakeCamera {
			inner: Arc::new(self.state),
		})
	}
}

fn unset(method: &'static str) -> ! {
	panic!("FakeCamera: {} not configured for this test", method)
}

#[async_trait]
impl CameraDriver for FakeCamera {
	async fn listen_on_motion(&self) -> Result<MotionData> {
		if self.inner.motion_stream_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		if let Some(f) = self.inner.motion_stream_error.as_ref() {
			return Err(f());
		}
		match self.inner.motion_stream.lock().unwrap().pop_front() {
			Some(data) => Ok(data),
			None => unset("listen_on_motion (stream not configured, or already consumed)"),
		}
	}

	async fn battery_info(&self) -> Result<BatteryInfo> {
		if self.inner.battery_info_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.battery_info.as_ref() {
			Some(f) => f(),
			None => unset("battery_info"),
		}
	}

	async fn get_pirstate(&self) -> Result<RfAlarmCfg> {
		if self.inner.get_pirstate_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.get_pirstate.as_ref() {
			Some(f) => retry_while_waking(async || f()).await,
			None => unset("get_pirstate"),
		}
	}

	async fn pir_set(&self, state: bool) -> Result<()> {
		self.inner.calls.pir_set.lock().unwrap().push(state);
		Ok(())
	}

	async fn listen_on_floodlight(&self) -> Result<Receiver<FloodlightStatusList>> {
		if let Some(f) = self.inner.floodlight_stream_error.as_ref() {
			return Err(f());
		}
		match self.inner.floodlight_stream.lock().unwrap().take() {
			Some(rx) => Ok(rx),
			None => unset("listen_on_floodlight (stream not configured, or already consumed)"),
		}
	}

	async fn is_floodlight_tasks_enabled(&self) -> Result<bool> {
		if self.inner.is_floodlight_tasks_enabled_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.is_floodlight_tasks_enabled.as_ref() {
			Some(f) => f(),
			None => unset("is_floodlight_tasks_enabled"),
		}
	}

	async fn floodlight_tasks_enable(&self, state: bool) -> Result<()> {
		self.inner
			.calls
			.floodlight_tasks_enable
			.lock()
			.unwrap()
			.push(state);
		Ok(())
	}

	async fn set_floodlight_manual(&self, state: bool, duration: u16) -> Result<()> {
		self.inner
			.calls
			.set_floodlight_manual
			.lock()
			.unwrap()
			.push((state, duration));
		Ok(())
	}

	async fn send_ptz(&self, direction: Direction, amount: f32) -> Result<()> {
		self.inner
			.calls
			.send_ptz
			.lock()
			.unwrap()
			.push((direction, amount));
		if self.inner.send_ptz_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		Ok(())
	}

	async fn set_ptz_preset(&self, preset_id: u8, name: String) -> Result<()> {
		self.inner
			.calls
			.set_ptz_preset
			.lock()
			.unwrap()
			.push((preset_id, name));
		Ok(())
	}

	async fn moveto_ptz_preset(&self, preset_id: u8) -> Result<()> {
		self.inner
			.calls
			.moveto_ptz_preset
			.lock()
			.unwrap()
			.push(preset_id);
		self.inner
			.moveto_ptz_preset
			.as_ref()
			.map_or(Ok(()), |f| f())
	}

	async fn zoom_to(&self, zoom_pos: u32) -> Result<()> {
		self.inner.calls.zoom_to.lock().unwrap().push(zoom_pos);
		Ok(())
	}

	async fn get_snapshot(&self) -> Result<Vec<u8>> {
		if self.inner.get_snapshot_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.get_snapshot.as_ref() {
			Some(f) => retry_while_waking(async || f()).await,
			None => unset("get_snapshot"),
		}
	}

	async fn led_light_set(&self, state: bool) -> Result<()> {
		self.inner.calls.led_light_set.lock().unwrap().push(state);
		self.led_write_result()
	}

	async fn irled_light_set(&self, state: LightState) -> Result<()> {
		self.inner.calls.irled_light_set.lock().unwrap().push(state);
		self.led_write_result()
	}

	async fn reboot(&self) -> Result<()> {
		*self.inner.calls.reboot.lock().unwrap() += 1;
		Ok(())
	}

	async fn siren(&self) -> Result<()> {
		*self.inner.calls.siren.lock().unwrap() += 1;
		if self.inner.siren_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		Ok(())
	}

	async fn ability_advertised(&self, name: &str) -> Option<bool> {
		let names = self.inner.abilities.as_ref()?;
		Some(names.iter().any(|a| a == name))
	}

	async fn ability_name_contains(&self, needle: &str) -> Option<bool> {
		let names = self.inner.abilities.as_ref()?;
		let needle = needle.to_ascii_lowercase();
		Some(
			names
				.iter()
				.any(|a| a.to_ascii_lowercase().contains(&needle)),
		)
	}

	fn camera_ip(&self) -> Option<IpAddr> {
		self.inner.camera_ip
	}

	fn session_path(&self) -> Option<SessionPath> {
		self.inner.session_path
	}

	async fn check_tcp(&self, options: &BcCameraOpt) -> Result<()> {
		tokio::time::sleep(self.inner.check_tcp_lasts).await;
		match self.inner.check_tcp.as_ref() {
			Some(f) => f(options),
			None => unset("check_tcp"),
		}
	}

	async fn get_ledstate(&self) -> Result<LedState> {
		if self.inner.get_ledstate_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.get_ledstate.as_ref() {
			Some(f) => f(),
			None => unset("get_ledstate"),
		}
	}

	async fn get_ha_cfg(&self) -> Result<Option<HaCfg>> {
		if self.inner.get_ha_cfg_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.get_ha_cfg.as_ref() {
			Some(f) => retry_while_waking(async || f()).await,
			None => unset("get_ha_cfg"),
		}
	}

	async fn set_ha_cfg(&self, cfg: &HaCfg) -> Result<Option<HaCfg>> {
		self.inner
			.calls
			.set_ha_cfg
			.lock()
			.unwrap()
			.push(cfg.clone());
		if self.inner.set_ha_cfg_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		self.get_ha_cfg().await
	}

	async fn get_ptz_preset(&self) -> Result<PtzPreset> {
		if self.inner.get_ptz_preset_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.get_ptz_preset.as_ref() {
			Some(f) => f(),
			None => unset("get_ptz_preset"),
		}
	}

	async fn version(&self) -> Result<VersionInfo> {
		match self.inner.version.as_ref() {
			Some(f) => f(),
			None => unset("version"),
		}
	}

	async fn set_time(&self, timestamp: OffsetDateTime) -> Result<()> {
		self.inner.calls.set_time.lock().unwrap().push(timestamp);
		Ok(())
	}

	async fn get_users(&self) -> Result<UserList> {
		match self.inner.get_users.as_ref() {
			Some(f) => f(),
			None => unset("get_users"),
		}
	}
	async fn add_user(&self, user_name: String, password: String, user_level: u8) -> Result<()> {
		self.inner
			.calls
			.add_user
			.lock()
			.unwrap()
			.push((user_name, password, user_level));
		Ok(())
	}
	async fn modify_user(&self, user_name: String, password: String) -> Result<()> {
		self.inner
			.calls
			.modify_user
			.lock()
			.unwrap()
			.push((user_name, password));
		Ok(())
	}
	async fn delete_user(&self, user_name: String) -> Result<()> {
		self.inner.calls.delete_user.lock().unwrap().push(user_name);
		Ok(())
	}

	async fn get_serverport(&self) -> Result<ServerPort> {
		match self.inner.get_serverport.as_ref() {
			Some(f) => f(),
			None => unset("get_serverport"),
		}
	}
	async fn set_serverport(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		self.inner
			.calls
			.set_serverport
			.lock()
			.unwrap()
			.push((set_on, set_port));
		Ok(())
	}
	async fn get_http(&self) -> Result<HttpPort> {
		match self.inner.get_http.as_ref() {
			Some(f) => f(),
			None => unset("get_http"),
		}
	}
	async fn set_http(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		self.inner
			.calls
			.set_http
			.lock()
			.unwrap()
			.push((set_on, set_port));
		Ok(())
	}
	async fn get_https(&self) -> Result<HttpsPort> {
		match self.inner.get_https.as_ref() {
			Some(f) => f(),
			None => unset("get_https"),
		}
	}
	async fn set_https(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		self.inner
			.calls
			.set_https
			.lock()
			.unwrap()
			.push((set_on, set_port));
		Ok(())
	}
	async fn get_rtsp(&self) -> Result<RtspPort> {
		match self.inner.get_rtsp.as_ref() {
			Some(f) => f(),
			None => unset("get_rtsp"),
		}
	}
	async fn set_rtsp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		self.inner
			.calls
			.set_rtsp
			.lock()
			.unwrap()
			.push((set_on, set_port));
		Ok(())
	}
	async fn get_rtmp(&self) -> Result<RtmpPort> {
		match self.inner.get_rtmp.as_ref() {
			Some(f) => f(),
			None => unset("get_rtmp"),
		}
	}
	async fn set_rtmp(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		self.inner
			.calls
			.set_rtmp
			.lock()
			.unwrap()
			.push((set_on, set_port));
		Ok(())
	}
	async fn get_onvif(&self) -> Result<OnvifPort> {
		match self.inner.get_onvif.as_ref() {
			Some(f) => f(),
			None => unset("get_onvif"),
		}
	}
	async fn set_onvif(&self, set_on: Option<bool>, set_port: Option<u32>) -> Result<()> {
		self.inner
			.calls
			.set_onvif
			.lock()
			.unwrap()
			.push((set_on, set_port));
		Ok(())
	}

	async fn get_linktype(&self) -> Result<LinkType> {
		match self.inner.get_linktype.as_ref() {
			Some(f) => f(),
			None => unset("get_linktype"),
		}
	}

	async fn get_support(&self) -> Result<Support> {
		if self.inner.get_support_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		match self.inner.get_support.as_ref() {
			Some(f) => f(),
			None => unset("get_support"),
		}
	}

	async fn get_abilityinfo(&self) -> Result<AbilityInfo> {
		match self.inner.get_abilityinfo.as_ref() {
			Some(f) => f(),
			None => unset("get_abilityinfo"),
		}
	}

	async fn talk_ability(&self) -> Result<TalkAbility> {
		*self.inner.calls.talk_ability.lock().unwrap() += 1;
		if self.inner.talk_ability_pending {
			std::future::pending::<()>().await;
			unreachable!()
		}
		if self.ability_advertised("two_way_audio").await == Some(false) {
			return Err(Error::MissingAbility {
				name: "two_way_audio".to_string(),
				requested: "read",
				actual: "none",
			});
		}
		match self.inner.talk_ability.as_ref() {
			Some(f) => f(),
			None => unset("talk_ability"),
		}
	}

	async fn talk(&self, adpcm: &[u8], talk_config: TalkConfig) -> Result<()> {
		self.inner
			.calls
			.talk
			.lock()
			.unwrap()
			.push((adpcm.to_vec(), talk_config));
		tokio::time::sleep(self.inner.talk_lasts).await;
		match self.inner.talk_result.as_ref() {
			Some(f) => f(),
			None => Ok(()),
		}
	}
}
