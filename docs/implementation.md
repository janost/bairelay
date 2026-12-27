# Bairelay — Implementation Notes

Day-to-day implementation knowledge: API gotchas, design decisions and their reasons. The structure is in `docs/architecture.md`.

---

## `bairelay_neolink_core` API surface

`BcCamera` is the production type. `CameraDriver` is the dyn-compatible trait the binary holds — production code mostly takes `Arc<dyn CameraDriver>`. `CameraHandle` keeps a parallel private `bc_camera_concrete: Arc<BcCamera>` for what isn't on the trait (`logout()` and `shutdown()` at the end of a session; `StreamSource::start` for video pull loops).

### Methods we rely on in production

| Method                                | Notes                                                     |
|---------------------------------------|-----------------------------------------------------------|
| `BcCamera::new(&BcCameraOpt)`         | Connects via discovery. Local/direct: 2–15 s. Remote/relay registration retries 5 times w/ backoff, up to ~80 s for an asleep cam. |
| `login_with_maxenc(MaxEncryption)`    | MD5 challenge-response auth.                              |
| `ask_abilities()`                     | Follows each login (`bc_opts::login`). Waits for a waking camera like `get_snapshot()`. A refusal or silence is no error: the session starts without the list. |
| `logout()`                            | Concrete-only (not on `CameraDriver`). Waits up to 1 s for the answer, because closing the connection drops what is still queued. |
| `get_linktype()`                      | Behind `keepalive_probe()` (see "Keepalive").              |
| `get_support()`                       | Capability probe (PTZ, status LED, AI, doorbell) and power-source detection (`battery`). Runs before the session turns `Connected`; a failed request is repeated during the session, first after 5 s. Cache result. |
| `battery_info()`                      | Returns `BatteryInfo`. **`voltage` is i32 millivolts**, not volts. It does not wait for a waking camera, because a mains camera always answers `400` too. `bairelay battery` and `query/battery` do, through `camera_tasks::battery_info_with_retry`, so they take 12 s to fail on a mains camera. |
| `listen_on_motion()`                  | Returns `MotionData`. `next_alarm_update()` yields every `AlarmUpdate` (motion, AI objects, doorbell press) in order. cmd 33 classification is `classify_alarm` in `bc_protocol/alarm.rs`. |
| `listen_on_floodlight()`             | Returns `mpsc::Receiver<FloodlightStatusList>`.           |
| `is_floodlight_tasks_enabled()`      | Polls schedule state — distinct from on/off.              |
| `get_pirstate()`                      | Returns `RfAlarmCfg`. One-shot query, NOT a stream. Waits for a waking camera like `get_snapshot()`. |
| `pir_set(bool)`                       | Toggle PIR sensor.                                        |
| `get_ha_cfg()`                        | Returns `Option<HaCfg>` (cmd 806). `None` = empty 200 body or no `<HaCfg>`; an error reply code is an `Err`. Only a successful read proves support (`Support.webhook` does not advertise it). Waits for a waking camera like `get_snapshot()`. The binary's `camera_tasks::ha_cfg_support` maps an error reply to "unsupported" with its code (`HaCfgSupport::ErrorReply(code)`, beside `EmptyReply` and `Supported`); transport errors and timeouts stay errors. |
| `set_ha_cfg(&HaCfg)`                  | Reads `<HaCfg>`, changes `enable`, `url` and `verify_cert` in it and writes it (cmd 807), then reads back via `get_ha_cfg()` and returns the stored value. |
| `camera_ip()`                         | The camera's own IP (canonical form) when the session reaches it directly: TCP or local discovery. `None` through remote, map or relay discovery. `CameraHandle::camera_ip()` keeps the last such IP across sessions. |
| `send_ptz(Direction, f32)`            | Always pair with `Direction::Stop` (see Control commands). |
| `set_floodlight_manual(bool, u16)`    | Second arg is duration **seconds**. Use 30.               |
| `zoom_to(u32)`                        | Pre-multiply by 1000 (`ptz::zoom_position`).              |
| `set_ptz_preset(u8, String)`          | Preset ID + name.                                         |
| `talk_ability()` / `talk(adpcm, cfg)` | Two-way audio. `talk` sends `TalkConfig` (msg 201), the ADPCM blocks (msg 202, paced at real time) and talk-stop (msg 11). Only `talk_ability` is gated on `two_way_audio` (neolink parity); `talk::play` refuses a camera that reports abilities without it, unless it has `[cameras.talk_config]`. Battery doorbells never answer `TalkAbility` (msg 10). |
| `start_video(kind)`                   | Returns `StreamData` before the camera has answered; a refused start is the first error of `get_data`. `StreamData::shutdown` stops the stream and waits up to 2 s for the reply, `Drop` stops it in the background; covered by `VideoStream` trait. |
| `get_snapshot()`                      | JPEG; each call wakes battery cameras — use sparingly. An Argus answers msg 109 with `400` (`CameraServiceUnavailable`) for several seconds after connect (6 s or more). So `retry_while_waking` (`bc_protocol/request.rs`) asks again 2 s after each refusal that comes within 12 s of the first attempt, so the last attempt starts at most 14 s after the first; an attempt fails when the camera sends nothing for 10 s, not when a large picture takes longer. The PIR state, `<HaCfg>` and the service ports are read the same way. `get_support()` is not: the session waits for it before it turns `Connected`, and repeats it by itself. |

### Calls that can hang

A command sends its requests through `BcCamera::request` (`bc_protocol/request.rs`), which gives up after 10 s without a reply (`Timeout`). A UDP session ends after 14 s without data (`RECV_TIMEOUT`): the 2 s pause after a refusal, these 10 s, and 2 s for the next request or the logout. `request_set` counts 500 ms without a reply as accepted, because some firmwares stay silent after a changed setting. The login has no limit of its own: it hangs indefinitely when the camera drops the TCP connection without sending RST. A command can also send several requests, so its caller has a limit too. A task of the session needs none, it only drops its request when the session ends:

| Operation         | Deadline |
|-------------------|----------|
| Connect           | 100 s (backstop; the discovery retry loop self-terminates in ~80 s), then 30 s for the login (`bc_opts::connect`, `bc_opts::login`). The question for the abilities comes after these 30 s and ends by itself after 24 s at most, so it cannot undo a login |
| Keepalive         | 3 s (`KEEPALIVE_PROBE_TIMEOUT`), asked every 5 s |
| SETUP waits       | `Connected`: 30 s, 10 s for mains. First SDP: 15 s, 5 s for mains. Audio after that: 3 s, once per stream, skipped when an earlier stream of the same kind had audio or, after 4 s of video, none (`AudioPresence`). A session whose SDP named a remembered sound that does not come, or comes in another format, ends (`SubscriptionHandle::outdated`), because ffmpeg and mpv show no picture until it has come; the camera's stream goes on. The last two end with the stream |
| Media stall       | 60 s without video ends the reader, 30 s when gap bridging is off; also when the camera does not answer `start_video` |
| Stop of a stream  | 2 s for the reply, inside `StreamData` |
| Control commands  | 30 s; the wait for `Connected` before it 30 s, 15 s for mains, 120 s for `control/wakeup` |
| Talk `TalkAbility` query | 5 s (falls back to defaults) |
| Talk WAV load     | 10 s     |
| Talk playback     | clip length + 30 s |
| Logout            | 1 s, inside `logout()` |
| One-shot after Ctrl+C or SIGTERM | 1 s until the exit: at most 500 ms for a login in flight, or for the stop of a move or a talk, then the logout |

### Calls that spawn internal tasks

`listen_on_motion()` spawns an internal tokio task inside `bairelay_neolink_core` that holds a reference to the `BcConnection`. Dropping the outer `BcCamera` (Arc refcount → 0) does not clean it up immediately: it is parked on a channel read. `listen_on_floodlight()` has no task. The task that routes the messages of the connection runs its handler, so pushes keep their order.

**Shutdown sequence (per session, inside `CameraHandle::teardown_session_tasks`):**

`run_connected_session` is the per-session lifecycle coordinator: it installs a session token (a child of the camera token, cancelled by `request_disconnect`), starts the keepalive loop, fetches `<Support>` and detects the power source before setting `Connected`, sets up via `spawn_session_tasks`, waits for the end of the keepalive loop, then on connection loss / shutdown clears the token, leaves `Connected`, clears `bc_camera` + `bc_camera_concrete` so that a late command waits for the next session, cancels the session and hands off to `teardown_session_tasks`, which performs:

1. Wait up to **2 seconds** for `JoinSet` tasks (motion / battery / floodlight / PIR) to exit gracefully.
2. After the deadline, call `abort_all()` on the `JoinSet`.
3. `stop_all_stream_sources().await` — fires cancel on all reader tasks and awaits them together with a 7 s budget. Reader tasks hold their own `Arc<BcCamera>` clones outside the `JoinSet`; without this await the next session's `start_video` can race a still-running previous reader.
4. `logout()`, then `shutdown()`, which closes the connection also when something else still holds the camera, such as a preview snapshot in flight. Uses the local `concrete: Option<Arc<BcCamera>>` parameter — the trait surface intentionally omits both.
5. Publish `disconnected`.

Without the abort deadline, shutdown hangs because internal tasks hold references that prevent cleanup. Without step 3's await, a detached reader keeps `Arc<BcCamera>` alive until its stop is answered (up to 2 s), which bairelay_neolink_core can't reliably handle when the next `BcCamera::new` is already in flight.

### XML parsing brittleness

Reolink firmware routinely adds and removes XML fields between model generations. `crates/core/src/bc/xml.rs` carries `#[serde(default)]` on every field that could plausibly be omitted. When a new firmware surfaces a parse error in production, the fix is almost always one of:

- Add `#[serde(default)]` to the missing field in the relevant struct.
- Add a regression test capturing the new XML payload shape in `crates/core/src/bc/xml_tests.rs`.

Give an element a field only when code reads it or writes it. serde fails the whole message for one field with an odd or repeated value, and skips an element that has no field.

Camera XML is decoded with `parse_lossy_utf8` (`crates/core/src/bc/xml.rs`): invalid UTF-8 bytes become U+FFFD before parsing, because quick-xml rejects a whole document on one bad byte and firmware can carry legacy-encoded text in fields bairelay never reads. Nesting depth is capped at quick-xml's default recursion limit of 128, and the length at `MAX_XML_LEN` (256 KiB), because parsed XML takes many times its length in memory. A longer text counts as unparseable. The 8 MiB of `bc::de::MAX_BC_BODY_LEN` are for pictures.

An XML parse failure does not end the connection. `bc::de` consumes the frame, logs a warning, drops an unparseable `<Extension>` and passes an unparseable payload on as `BcPayloads::Binary`, so only the request waiting for that reply fails.

Inbound deserialisation tolerates absent fields; outbound serialisation still writes the field with its current value, so there's no wire-level regression for messages we send.

A SET replaces a whole settings block on the camera. So the blocks that a command reads, changes and writes back (`FloodlightTask`, `LedState`, `HaCfg`, `rfAlarmCfg`, `SystemGeneral` and the service ports) are not rebuilt from a struct. `BcXml` holds them as `Settings` (`crates/core/src/bc/settings.rs`), a tree of the elements that the camera sent. The command changes single elements in it and sends the others back in the same order, known to bairelay or not. Its `Debug` prints element names only.

### Error variants of note

- `MissingAbility` — camera doesn't expose the feature. Maps to CLI exit code 6 ("unsupported"), distinct from a real protocol bug. Display: `camera does not support 'X': requested Y permission, has Z`. Raised only after the login-time `abilityInfo` report arrived. Without one (account cameras get 421) gated calls go to the camera, which answers for itself.
- `Error::class()` sorts every variant into `LoginRefused`, `Connection`, `Unsupported`, `Usage` or `Protocol`. The pause before the next connect and the exit code of a one-shot follow from it.
- `CameraServiceUnavailable { id, code }` — the camera refused request `id`. Every command returns it for a code other than 200.
- `UnintelligibleReply { reply, why }` — camera replied but the bytes don't parse. Display surfaces `why` (`unexpected camera reply: {why}`).

### `ptzMode = "none"` is fixed-mount, not PTZ

Reolink fixed-mount cameras (e.g. Argus Altas) report `<ptzMode>none</ptzMode>` in the support XML — non-empty but explicitly NOT a motorised mount. A naive `is_empty()` check classifies them as PTZ-capable and HA discovery emits four phantom Pan buttons. The single point of truth is `crate::capabilities::ptz_presence`: `none` / `0` / `false` (case-insensitive) is `Absent`, a missing or empty field `Unknown`, and a `ptzCfg` above 0 `Present` whatever the mode says. Real motorised cameras advertise `pt`, `ptz`, `3d`.

### Status LED and IR LEDs are separate features

The **status LED** (small indicator light; `status/led`, `control/led`) and the **IR night-vision LEDs** (`status/ir`, `control/ir`) are unrelated hardware. A camera can have either, both, or neither. They only share a wire message: one `get_ledstate()` reply (`<LedState>`) carries `lightState` (status LED: `open` / `close`) and `state` (IR mode: `auto` / `open` / `close`).

The reply says nothing about presence — a camera answers with a placeholder for hardware it lacks (an Argus with no IR LEDs reports `state=close`; an IR camera with no status LED reports `lightState=open`). Presence comes from two independent signals, resolved at connect by `capabilities::led_presence` into a three-state `Presence` (`Present` / `Absent` / `Unknown`) per feature:

- `status_led` — `<Support>` item `ledCtrl` bit 0 (`capabilities::LED_CTRL_STATUS_LED`). Captures: Argus `0x4047` (has one), IR camera without one `0x40`, E1 Zoom `0x1`. No item for the channel, or no `ledCtrl` → `Unknown`.
- `ir_leds` — the `ledState` ability (`capabilities::IR_LEDS_ABILITY`) via `CameraDriver::ability_advertised`, a cached lookup returning `None` when the login-time `abilityInfo` was never received (account / cloud cameras answer msg 151 with 421) → `Unknown`. Confirmed on two IR cameras (listed) and two Argus without IR (absent); an IR-equipped model whose firmware omits `ledState` would be classed `Absent` — revisit if one turns up.

Behaviour per state:

| | Present | Unknown | Absent |
|---|---|---|---|
| HA entity (LED switch / IR select) | with `state_topic` | without `state_topic` | not emitted |
| `status/led` / `status/ir` published | yes | no (value may be a placeholder) | no |
| Retained config + status cleared on discovery publish | no | no | yes |

`Unknown` never retracts anything, so a failed or missing probe can't delete an entity ([which configs a publish deletes](#which-discovery-configs-a-publish-deletes)). `get_ledstate`, `led_light_set` and `irled_light_set` carry no ability gate, because an Argus has a status LED and does not list `ledState`. `camera_tasks::publish_led_state` reads after each connect until the camera has answered once, only when a feature is `Present`, and publishes only `Present` fields (retained, cached for broker-reconnect replay; the cache field is dropped when the feature turns out `Absent`). `control/led` / `control/ir` always reach the camera; on success the binary re-reads and publishes only the written field, only when `Present`. Both change one block that they read before, so they must not overlap: the [queue](#event-loop-must-not-block) of the camera runs them one after another. Like PIR, both are configuration values, not live sensors — no polling. `status/ir` is the configured mode; the live day/night switch arrives separately on the cmd 33 alarm push. Don't confuse IR with PIR (passive IR motion sensor), which has its own `get_pirstate` reader.

### Alarm push classification (cmd 33)

`bc_protocol/alarm.rs::classify_alarm` turns one `<AlarmEvent>` (`status` + `AItype`, both comma lists, lower-cased and trimmed, empty tokens dropped) into an `AlarmUpdate { motion, objects, visitor, doorbell_press }`. `classify_alarm_events` applies it to every event of a push for the listener's channel and combines the results: `Start` wins over `Stop` and `Stop` over `NoChange`, `objects` is the union of the `Some` sets, `visitor` is true when one event has it. `MotionData::next_alarm_update()` yields every update in order.

- `status` token `visitor` is a held state: after one button press the doorbell repeats it in every push for roughly 15 s (`MD,visitor` → `MD,visitor` → `visitor` → `none`). The classifier reports it per push as `visitor: Some(bool)` and leaves `doorbell_press` false; `visitor: None` (no event for the channel) leaves the state unchanged.
- A press is the rising edge of `visitor`: `alarm.rs::VisitorEdge`, owned by `camera_tasks::motion_listener`, sets `doorbell_press` on a push holding `visitor` after one without it. Each subscribe starts with no visitor, so the first `visitor` push a new subscription sees is a press, unless a webhook press was published less than `[webhook] motion_wake_hold_secs` earlier.
- `dn` / `daynight` is a day/night switch. Neither it nor `visitor` counts as motion.
- A push whose status tokens are all in {`visitor`, `dn`, `daynight`} with no active `AItype` leaves motion at `NoChange` and `objects` at `None`.
- Any other push is motion `Start` when a status token is outside {`none`, `visitor`, `dn`, `daynight`} or any `AItype` token is not `none`, else `Stop`, and `objects` is `Some(set)` where the set replaces the previous one (an empty set clears every class).
- `AItype` mapping: `people` / `person` / `human` to person, `vehicle` / `car` to vehicle, `dog_cat` / `dog` / `cat` / `pet` to animal, `face`, `package`. Unknown tokens (`other`) still count as active motion but map to no class.
- Argus cameras report motion as AI detections: `status` is `none` and `AItype` carries `people` / `vehicle` / `dog_cat`. Doorbells report `MD` plus the AI types.
- Cameras repeat motion `Start` in every push while motion lasts. The motion listener logs, publishes and caches `status/motion` on transitions only (`camera_tasks::report_motion`; the state is unknown on each subscribe, so the first Start or Stop publishes). A Start or Stop also publishes and caches when the status cache holds the other state, e.g. the push listener's fallback `off` while motion is still on. The wake hold sees every Start and Stop: a Start cancels a pending release and holds the lock, the Stop that ends it schedules the release. A Stop without motion changes nothing. Active motion with no fresh Start for `MOTION_START_TIMEOUT` (60 s) releases the lock, so a lost Stop can't keep a battery camera awake. Session teardown publishes `status/motion` and any AI object still `on` as `off` (`camera_tasks::clear_alarm_state`), since the Stop that would clear them can no longer arrive. A floodlight that is `on` goes `off` in the same place, also while its lamp still burns for the rest of its time.

Presence is resolved at connect into three-state `Presence` values (see Status LED above for `Unknown` semantics):

- `ai` — `<Support>` item `aitype`: greater than 0 is `Present`, 0 is `Absent`, a missing item or field is `Unknown` (`capabilities::support_ai`).
- `doorbell` — `doorbellVersion` greater than 0 in the channel's `<Support>` item, or a login `DeviceInfo` `type` containing `bell` (case-insensitive), is `Present`. A channel item with neither is `Absent`; no item is `Unknown` (`capabilities::doorbell_presence`). Argus items carry no `doorbellVersion` and report type `wifi_solo_ipc`; a Reolink doorbell reports `doorbellVersion` 16 and type `smart_bell`.

MQTT surface: retained `status/ai/{person,vehicle,animal,face,package}` (`on` / `off`) and non-retained `status/doorbell` (`press`). A press publishes at QoS 1 without the retain flag, so a press in flight when the connection breaks is lost, one published while the bridge knows that it is offline is sent late, and a QoS 1 redelivery can fire the HA event twice. HA entities (`ai` and `doorbell` discovery features, both in the default set): person / vehicle / animal binary sensors when `ai` is `Present` or `Unknown`; face / package binary sensors additionally need `doorbell` `Present`; one `event` entity (`device_class: doorbell`, event type `press`) unless `doorbell` is `Absent`. `Absent` retracts the matching retained configs and status topics. `CameraCapabilities::ai_object` is the single rule for both: a class is `Absent` when `ai` is, and a doorbell-only class follows `doorbell`.

At session start the motion listener publishes `off` for every class whose topic the current capabilities keep (retracted topics are cleared by discovery) and caches the empty set, clearing a retained `on` an earlier session or process left; each `Some` set after that publishes only the classes that changed. An `on` always publishes; an `off` publishes only when its topic is not retracted by current capabilities, or when that class was reported `on` earlier in the session, so a retracted topic is never re-created by an `off`. The cache replay after a broker reconnect applies the same filter. `StatusCache::lock_ai_publish` serialises each publish of motion or AI objects together with its change of the cache, capability detection's AI-cache clear and caps write, and the replay's read-and-publish, so a replay never re-emits a state that was replaced or pairs stale objects with new caps. The other states need no lock: they are cached first and then published. Motion is cached after its publish, so that a teardown that aborts the publish still finds the `on` to clear. A press is logged, published, not cached, and holds the wake lock for the per-camera `motion_wake_hold_secs` setting (extending a post-motion hold, never shortening an active motion hold).

The motion listener and the webhook listener publish cmd 33 alarms through `camera_tasks::report_alarm_update`, so AI objects and doorbell presses follow `enable_motion`, and `CameraEnableFlags::allows` gates the `ai` and `doorbell` discovery entities on the same flag. cmd 33 pushes arrive only while bairelay holds a connected session: a press during a session extends the existing wake hold, and a press on a sleeping battery doorbell reaches bairelay through its webhook, or through the push listener (`push_listener.rs`) as a motion edge. Presses from every source share a 10 s dedupe (`StatusCache::claim_doorbell_press`).

### Time + DST split across two Bc messages

Reolink cameras autonomously track DST in a Bc message *separate* from `<SystemGeneral>`. Setting the clock requires modelling both. Load-bearing semantics:

- `msg_id = 104` (`GetGeneral`) `<SystemGeneral>`: `<timeZone>` is the **base UTC offset in seconds, Reolink-inverted** (positive = west of UTC, negative = east, **DST excluded**). `<hour>` is **UTC**, not local. `<year>`/`<month>`/`<day>`/`<minute>`/`<second>` are likewise UTC.
- `msg_id = 106` (`GetDst`) `<Dst>`: `<enable>` (0/1), `<offset>` (hours), plus `<startMonth>`/`<startWeekIndex>`/`<startWeekday>`/`<startHour|Minute|Second>` and the symmetric `<end…>` family. Camera applies DST internally on display: `displayed_local = <hour> + (-<timeZone>/3600) + dst_offset_if_in_window`.
- `msg_id = 105` (`SetGeneral`) accepts the same `<SystemGeneral>` shape. Because the camera double-applies DST otherwise, a SET that wants to land at the host's current local time must compute `<timeZone>` as the host's **base** offset (subtract DST if the host is currently in DST) and `<hour>`/etc. as **UTC**. Sending host-local-effective-offset + host-local-wallclock causes a `+dst_offset` drift.
- `msg_id = 107` (presumed `SetDst`) is not currently observed on the wire — the Reolink Mac client only reads DST. Don't write DST unless the operator explicitly asks.

`<SystemGeneral>` also holds settings that have nothing to do with the clock, on current Argus firmware for example `<deviceId>`, `<loginLock>`, `<lockTime>` and `<allowedTimes>`. `set_time` changes the time fields, always writes `version="1.1"` and sends the rest back unchanged.

---

## Wake lock and grace period

The number of guards and the deadline change in one step of one `watch` channel (`src/wake_lock.rs`), and a waiter reads the current state, so it can neither miss a held lock nor act on an acquire of an earlier session. The watchdog also waits for the deadline, because the count alone would race a `control/wakeup` that arrives at that moment.

How long a camera stays up after each use is in `docs/architecture.md`, Wake lock. `idle_disconnect_timeout_secs` may be shorter than `stream_prune_grace_secs`: the end of a session stops all its streams.

---

## MQTT bridge

`rumqttc::AsyncClient` is `Clone`. The bridge creates one MQTT connection in `main`, clones the `SharedMqttClient` into each per-camera task, and polls the `MqttEventLoop` in a single background task.

### Subscription strategy

Subscribe to ALL camera topics on `ConnAck` (broker connect/reconnect), **not** when individual cameras connect. Critical: sleeping cameras need to receive `control/wakeup` commands before they can come online. The bridge also subscribes to its own `{topic_prefix}/status`, see [Last Will](#last-will-and-ha-availability).

### Event loop must not block

The event loop never runs a command itself: a 10-second PTZ move would block all MQTT processing. `mqtt_dispatch::CommandQueues` has one worker and a queue of 32 commands per camera, so `on` followed by `off` reaches the camera in this order. `control/wakeup`, `control/talk` and `query/*` can take a minute or more and run beside the queue, each in its own task.

A command waits for a sleeping camera until 30 s (15 s on mains) after it came in, however long it stood in the queue. So several commands share one wake, and an unreachable camera costs one wait:

- **Camera not connected in time:** the command gets `FAIL`, and each one behind it does when its own time is over. A command whose time ran out in the queue does not wake the camera. It still runs if the camera is connected.
- **Queue full:** the new command gets `FAIL` at once, with a warning.
- **Shutdown:** the waiting commands get `FAIL` and do not run. A running PTZ move sends its `Stop` at once. Any other running command goes on until the connection of its camera closes, and fails then.

ConnAck handling (subscribe, discovery republish, cached-status replay) runs on its own task too (`mqtt_loop::ConnAckTask`). Its publishes wait (up to 10 s each, see below) on slots in the 256-slot rumqttc request channel, and only the event loop's `poll()` drains that channel: run inline, a channel filled during a broker outage would wedge the loop, and a replay waiting on `StatusCache::lock_ai_publish` behind a motion listener blocked on that channel would deadlock. A newer ConnAck aborts the previous run; the event loop's exit aborts one still in flight. `run_event_loop` also takes a shutdown token (`connack_stop` in `main.rs`, a child of the global token that the shutdown handler cancels before its fan-out): once it fires, a run in flight ends and a new ConnAck starts none, so a reconnect can't republish discovery or status after the fan-out's final `disconnected`, while the loop keeps polling until its own cancel.

### `rumqttc` 10 KiB packet-size default

rumqttc's `MqttOptions` limits packets to **10 KiB** in both directions unless told otherwise; MQTT itself has no such limit. Any new `MqttOptions` instance must call `set_max_packet_size` (we use 16 MiB) **before** the first JPEG flows.

The error rumqttc emits when the cap is hit reads `broker's maximum packet size of '10240'` — misleading; the cap is client-side. Audit this on every rumqttc bump.

### Publishes never wait on a dead broker

rumqttc drains its request channel only while connected, so `SharedMqttClient` bounds every publish (`crates/mqtt/src/client.rs`, `send_publish`). While disconnected (connection error until the next ConnAck), a retained publish is deferred, keeping the latest payload per topic, and is sent right after the next ConnAck. A non-retained publish takes a free channel slot or fails at once. While connected, a publish waits at most 10 s for a slot.

### Last Will and HA availability

MQTT supports only one Last Will per connection. The bridge sets a retained global LWT on `{topic_prefix}/status` with payload `"offline"`, and `MqttEventLoop::poll` publishes a retained `"online"` there on every ConnAck, ahead of anything else queued. A Last Will can also arrive later: from an earlier connection that the broker still held open, or from another bairelay with the same `topic_prefix`. So the bridge listens on that topic, and until shutdown it answers each `"offline"` with a new `"online"` and a warning. bairelay never sends DISCONNECT, so the LWT also fires on a normal exit. Per-camera status is `"connected"` / `"disconnected"` on `{topic_prefix}/{cam}/status`, sent on each change and again after every ConnAck; on a crash it keeps a stale `"connected"`. The HA discovery payloads of an always-connected camera therefore list both topics under `availability` with `availability_mode: all`: an entity is available only while the bridge is `online` and its camera is `connected`. A camera with `idle_disconnect` lists the bridge topic only: it is `disconnected` whenever it sleeps, and HA skips commands to unavailable entities, so the camera could not be woken from HA.

### Which discovery configs a publish deletes

The configs are retained, so an entity stays in HA until somebody clears its topic. `DiscoveryPublisher::publish` decides that for every entity a camera could have, each time and without a memory of earlier publishes. A change in the config therefore takes effect at the next connect of the camera.

- **Deleted:** the feature is not in `[mqtt.discovery] features`, its `enable_*` flag is off, or the hardware is known to be absent. Only absent hardware also clears the status topic: the pollers do not look at `features`, so the topic is still in use.
- **Left as it is:** an entity that needs an answer the camera has not given, such as the pan buttons without a `ptzMode` or the preset select without a list or with an empty one. A camera that sleeps, a failed request and a restarted broker delete nothing.
- **Not covered:** a camera that is gone from the config or has a new name. Nobody publishes for the old name, so its device is deleted by hand in HA.

### States that HA ignores

HA drops a payload that it does not know, and an empty one on a `select`, and keeps the old state. Only `None` resets an entity. The payloads on the topics stay plain for other clients (`unknown` on `status/motion`, empty on `status/ptz/preset`), and a `value_template` in the discovery config turns them into `None`.

### Topic prefix

`mqtt.topic_prefix` config knob (default `"bairelay"`, drop-in compat `"neolink"`) drives every owned topic path and every HA discovery `identifier` / `unique_id`. Validation rejects empty / non-alnum-underscore- hyphen values at startup.

### Shutdown ordering

The MQTT event loop is the **last subsystem to shut down**. The shutdown fan-out publishes `disconnected` per camera. Discovery configs stay retained across restarts: clearing them would make HA delete every entity and its registry customisations on each restart. A discovery publish that comes after the fan-out only repeats them. Availability (the camera topic plus the bridge LWT) marks the entities unavailable instead. The shutdown-signal handler (`src/shutdown_signal/`: Ctrl+C everywhere, plus SIGTERM on Unix — what systemd, Docker and the HA app's s6 send) cancels the global token (cameras, RTSP, watchdog, startup-wake); each per-camera teardown publishes its final `connection_state = false`; only after `orchestrator.run().await` returns does `main()` cancel a separate `mqtt_cancel: CancellationToken` and await the event-loop task with a 2 s timeout against a wedged broker. The loop then goes on until the broker has acknowledged every queued message (`MqttEventLoop::finish`), and ends at once without a connection; its exit aborts any ConnAck handling still in flight. rumqttc does not show whether its queue is empty, so `finish` queues an UNSUBSCRIBE of the bridge status, which goes out last.

Without the separate token, per-camera teardown races the event-loop exit and hits `Failed to send mqtt requests to eventloop`.

**Shutdown budget.** With cameras connected a clean exit takes well under 1 s. Every session task and camera-lifetime poller must exit as soon as its cancel token fires — including a camera request already in flight (`run_until_cancelled` of the token) and the grace-period timer (`camera::grace_period_watch`). A task that ignores cancel costs a full drain window (2 s per session teardown, 2 s for the preview poller) on every shutdown and every battery-camera sleep. SIGTERM handlers are registered synchronously at startup (`shutdown_signal::requested`), so there's no window where the default kill action still applies. Tokio never uninstalls its handlers, so after the first signal `shutdown_signal::force_exit_on_next` arms a second listener: a second Ctrl+C / SIGTERM during a wedged teardown exits immediately with 130 instead of being swallowed.

---

## Keepalive

`CameraDriver::keepalive_probe` asks `get_linktype()`, as neolink does. Some cameras answer with an `UnintelligibleReply`: that counts as success, because the camera is alive and only does not support the query.

The loop starts with the session, beside the question for `<Support>`: a camera that answers neither this question nor the one for its abilities would otherwise be silent for longer than a UDP session lives (14 s).

Allow 5 consecutive failures before disconnecting. A single dropped packet shouldn't kill the connection. An error that means the connection itself is gone (`DroppedConnection`, `TokioBcSendError`, `CameraTerminate`, `RelayTerminate`) disconnects on the first probe.

Cadence shared between production and tests via `KEEPALIVE_INTERVAL = 5 s` and `KEEPALIVE_MAX_FAILURES = 5` constants in `src/camera.rs`. Two decision-table helpers are exported for testing under a paused virtual clock:

- `classify_keepalive_tick(result)` — folds `Ok(Ok)` / `Ok(Err)` / `Elapsed` into `KeepaliveTickOutcome::{Ok, Failed, Dead}` (`Dead` for the connection-gone errors above).
- `advance_keepalive_counter(state, outcome, max_failures) -> (next_failures, should_break)` — drives the consecutive-failure counter (reset on Ok, saturate at max_failures, signal break at exactly `next == max_failures` or on `Dead`).

---

## Pollers

`enable_floodlight` and `enable_pir` are off by default, so that cameras without these features do not refuse a request at each connect.

The battery is polled only when the camera is known to run on one: its Support reply says so or `power = "battery"` is set. A mains camera refuses every poll, and three refusals prove nothing, since a waking Argus answers 400 too. A camera that is found to have a battery later in its session gets the poller then. One that answers the Support request without naming a power source gets one warning per process that asks for the `power` setting.

The battery and the floodlight-schedule poller ask after 5 s, or after their interval if that is shorter, and up to three more times 5 s apart until the camera answers; after that they follow the interval (`camera_tasks::PollTimer`). A battery session often ends before one long interval has passed, and an Argus refuses everything in its first seconds.

`[mqtt.discovery].features` gates only the HA entity, never the poller. `[cameras.mqtt] enable_battery = false` stops the poller and also removes the battery entity.

PIR state (`get_pirstate()`) is a configuration query, **not** a live sensor — it changes only when explicitly set via `control/pir`. Publish once on connect, re-publish after control commands. Do NOT poll periodically.

The PIR state, the LED state and the PTZ presets are asked at connect and, after a refusal or a timeout, again 5, 10, 20, 40 s and so on after the first time, at last every 10 min, until the camera has answered once (`camera_tasks::ask_until_answered`). A `MissingAbility` ends it. Discovery goes out before the presets are known; a changed list publishes it again.

Floodlight has two aspects on separate topics:

- `status/floodlight` — actual on/off state, published via `listen_on_floodlight()` event stream and after `control/floodlight`.
- `status/floodlight_tasks` — schedule enabled/disabled, published via periodic `is_floodlight_tasks_enabled()` polling and after `control/floodlight_tasks`.

These are distinct topics. Don't conflate them.

---

## Control commands

[MQTT topics](architecture.md#mqtt-topics) lists the topics, payloads and replies. These are the reasons behind them:

- **PTZ.** `crate::ptz::ptz_move`, shared by CLI and MQTT, **always** sends `Direction::Stop` after a move. Without it the camera keeps moving forever.
- **Preset.** `control/ptz/preset` takes a name, which the HA `select` sends, or an id. The name wins, because a preset can be named `2` and have the id 0. So a command that comes before the first preset list asks the camera for it, and gets `FAIL` when the camera does not answer. The camera never tells which preset it is at, so `status/ptz/preset` holds the one of the last move or save. It is emptied after a pan, also after a failed one, after a move that got no answer (a refused one leaves the camera where it is), after a move to an id without a name, when the list is read for the first time, and when a new list no longer has that preset with its id. An emptying at every connect, or at every new list, would blank the preset of the command that woke the camera. `control/ptz/assign` reads the list again, because the camera decides what it saved. If the camera does not send it within 10 s, the reply is still `OK`.
- **Siren.** The camera has no command for `off`, so `off` gets `OK` without a wake.
- **Wakeup.** The wake lock starts the connection, and the minutes count from the connect, so a slow wake does not shorten them. The reply comes at the connect or at the timeout, not at the end of the hold.
- **Reply on the topic of the command.** HA automations can confirm a command with it. `parse_control_message` skips `OK` and `FAIL`, so a reply never comes back as a command.
- **Retained commands are ignored.** The broker replays a retained message on every subscribe, so a retained `control/reboot` or `control/siren` would fire on every start and reconnect. `mqtt_loop::RetainedFilter` drops every retained control/query publish and warns once per topic and connection; clear it with `mosquitto_pub -r -n -t <topic>`. The broker passes that empty message on as a live one; the filter takes it as the clearing and not as a command.
- **Refused subscriptions.** A broker with access rules can accept the login and refuse a SUBSCRIBE. The loop then warns once per connection and names the topics to allow.
- **Talk.** The payload names a file on the host, so any client of the broker could make bairelay open it. That is why the command needs `talk_dir`. The path must lie under it by name with no `..` (`outside_talk_dir`, checked before any filesystem access); a path under it that does not canonicalise, or canonicalises outside it via a symlink, is `not_found`, so an MQTT client learns nothing about files outside `talk_dir`. `status/talk` carries only the code, never the path or OS error text.

---

## Wire-format gotchas

### ADPCM frame padding

`BcMedia::Adpcm` frames are padded to 8 bytes on the wire `payload_size`, which counts the 4-byte sub-header: `(data.len() + 4) % 8`, as in the camera capture `crates/core/src/bcmedia/samples/adpcm_0.raw`. The serialiser and deserialiser both use it, so ADPCM round-trips byte-exact. Talk depends on it: every 516-byte talk block is sent through `serialize`. Old `.bcmedia` dumps carry 4 more pad bytes per ADPCM frame and desync the reader at the first one: record them again.

### Talk ADPCM block layout (DVI4)

The talk encoder (`encode_dvi4` in `crates/rtsp/src/transcode/adpcm.rs`, next to the RTSP-side decoder and sharing its tables and nibble update) matches GStreamer `adpcmenc layout=dvi blockalign=<n>` as used by the neolink talk client. Block size is `length_per_encoder / 2 + 4` bytes (516 for the default 1024); `BcCamera::talk` chunks its input by the same size. Each mono block is: first sample as `i16` LE, step index (0–88, carried over from the previous block), one reserved zero byte, then `2 * (n - 4)` 4-bit codes, low nibble first — 1025 samples per 516-byte block. The predictor restarts from the header sample each block. The last block is padded with silence.

### HEVC NAL whitelist (`is_decodable_nal`)

`crates/rtsp/src/codec/nal.rs::is_decodable_nal` is the single point of truth for "what NAL units a standard receiver expects". `handle_iframe` and `handle_pframe` filter each `Frame::Video` through it, and so the stored keyframe too.

- **H.264**: `nal_unit_type` in `1..=13` (VCL slices 1..=5, SEI 6, SPS 7, PPS 8, AUD 9, EOS 10, EOB 11, FD 12, SPS-ext 13). Drops type 0 and 14..=31.
- **H.265**: type in `{0..=9, 16..=21, 32..=40}` AND `nuh_layer_id == 0`. Keeps standard VCL (0..=9), IRAP keyframes (16..=21), VPS/SPS/PPS/AUD/EOS/EOB/FD/SEI (32..=40). Drops reserved 10..=15 and 22..=31, reserved non-VCL 41..=47, and unspecified 48..=63 — Reolink Argus emits `UNSPEC62` as proprietary metadata; ffmpeg's RTP-HEVC depacketizer rejects it. Drops anything with `nuh_layer_id != 0` (ffmpeg logs `Multi-layer HEVC coding is not implemented`).

In addition to the whitelist, outbound `Frame::Video` strips VPS / SPS / PPS (H.265) and SPS / PPS (H.264) on every keyframe. SDP `sprop-vps` / `sprop-sps` / `sprop-pps` fmtp attributes already carry them out-of-band and every practical client consumes them during DESCRIBE / SETUP. The strip is load-bearing for HA + go2rtc: putting VPS + SPS + PPS + IDR at the same RTP timestamp would let HA's `ffmpeg:` re-publish aggregate the three small NALs into an HEVC Aggregation Packet (NAL type 48 per RFC 7798 §4.4.2); go2rtc's RTPDepay passes the AP through opaquely and its `/api/frame.jpeg` transcoder exits with status 183.

### AAC object types

`handle_aac` takes AAC-LC (AOT 2), 1024 samples per raw AAC frame, and drops every other type with one warning. The 2-bit profile field of ADTS cannot name HE-AAC (AOT 5 and 29): such a stream says AAC-LC at the rate of its core, which is also the RTP clock, so 1024 samples are right for it too.

---

## Audio + video pacers

`bairelay::stream_source::spawn_pacers` starts two `media_pacer_task`s per `StreamSource`, one for video and one for audio, each with its own `PaceSchedule`. The latency of the video is the camera's effective `stream_latency_ms` (1500 ms, or 200 ms for mains when unset), the latency of the audio is the same value capped at 500 ms. The pacers read it for each frame, because the power source can be found while a stream runs. After a change to a shorter latency the catch-up below works off the difference, down to 250 ms at once and the rest within 2 minutes. `stream_latency_ms = 0` starts no pacers; the handlers then broadcast frames directly.

Pacer contract, the same for audio and video:

- **Queue.** A `PacedFrame` holds the `Frame` and its arrival time. The handlers push it with `try_send`. A full queue drops the new frame, with a warning at most once a minute. After such a drop, P-frames are dropped until the next keyframe, because their reference is gone.
- **Step.** A frame is due one PTS step after the frame before it: `due = last due + (pts - last pts) / clock rate`. The step starts at the last due time and not at the time of the send, because the scheduler's delay of ~1 ms per frame would add up.
- **Cushion.** The first frame is due at its arrival plus the latency. So is a frame with a step back, a step of more than 5 s, or a step more than 1 s longer than the time between the two arrivals, but it never leaves before the frame in front of it. The last case is a clock jump, or sound after lost media: the first packet still has the old time, and only the next one has the step over the hole. A shorter restart leaves the rest of the stream without a cushion, and the next silence of an Argus shows.
- **Late frame.** Any other frame that arrives after its due time is due 250 ms after its arrival, or after the latency if that is less. A wait of the whole latency would freeze the picture for that long, also after a stall that the cushion almost covers. The frames that the camera held back arrive together, so they wait longer and bring back the rest of the cushion. If it held nothing back and is only slower from then on, the cushion stays short, and the picture can stop again. Late means late at its arrival and not at the current time, so that a pacer that wakes up late does not add latency.
- **Catch-up.** After a stall the camera can send everything it held back. The schedule then goes on from the first of these frames, and after a long stall every frame behind it waits longer than the latency. The backlog is the smallest delay (`due - arrival`) of the last 5 s, less the latency. While it is more than 250 ms, a video step shrinks to 50 % and an audio step to 90 %, but never by more than the backlog. The delay of a single frame is no measure: the last frame of an Argus burst waits 1.1 s longer than the first. Each cut is taken off the stored delays too, else the catch-up would run on until the next burst and use up the cushion.
- **Spare delay.** A stall or its catch-up leaves up to 250 ms. They hide the next short stall, so they go only after a minute in which no frame needed them, in the same small steps; the minutes follow each other, so that takes 1 to 2 minutes. To remove them at once is worse: with a stall of 0.35 s every 8 s and a latency of 200 ms, the picture stops 37 times in 5 minutes instead of once (simulated).

A backlog must never leave at once: the broadcast channel behind the pacer holds 64 frames, and a viewer that falls further behind is disconnected.

All video that a stream holds shares 32 MiB (`VideoRoom`): what waits in the pacer, what a viewer has not read yet, and the last keyframe. The bytes are free again when the last of them drops the frame. A frame without room is dropped for all viewers, like one that finds the pacer queue full. A stream of 16 Mbit/s has room for a full pacer and for a viewer that is about to lag, so in normal use a slow viewer is disconnected before it costs the others a frame.

Audio: the PTS of AAC-LC advances by 1024 samples per AU (64 ms at 16 kHz), the PTS of G.711 µ-law by one sample per byte at 8 kHz. The `aac_frames` field of the ADTS header (parsed from `number_of_raw_data_blocks_in_frame + 1` per ISO 13818-7 §6.2) multiplies the per-AU sample count when a stream ever packs multiple frames per ADTS packet. The 500 ms cushion absorbs the jitter that arises because the same TCP stream carries 4K HEVC keyframes ahead of audio packets in the camera-side serialisation. Overdue audio that goes out back-to-back makes mpv report `audio end or underrun` every ~10-20 s, with audible 0.1 s glitches.

Video: Argus 4K-HEVC bursts each GOP in ~900 ms then idles ~1.1 s. The 1.5 s cushion keeps frames in the queue across each silence, so the wire cadence stays at PTS rate.

### Pacer vs gap-bridging — division of labour

Three mechanisms keep the wire stream usable, addressing different scales of upstream irregularity:

- **Audio + video pacers (above)** absorb sub-second bursty delivery (Argus's normal "GOP burst then 1.1 s idle" pattern). The video pacer's 1.5 s pre-buffer means a typical idle period is invisible to the receiver.
- **Gap-bridging** (`GapState::Bridging`, `emit_replay_frame_if_bridging`, the 200 ms ticker in the translator loop) handles **multi-second upstream silences** — camera reconnects, wifi hiccups, motion-pause flapping. When `last_live_frame_at` exceeds `gap_threshold_secs` (default 3 s) the source flips to `Bridging` and drops live audio. Once no frame waits in the video pacer, it re-broadcasts the cached `VideoBurst::iframe_nals` once a second with a synthesised PTS. How the timestamps go on after it: architecture.md, "Placeholder streams during gaps". Bridging writes to `broadcast::Sender` directly, bypassing the pacer: a replay between frames that still wait would move the time back.
- **Stall restart** (`StallGuard`, same ticker) handles a camera whose video does not come back: 60 s without a video frame, or 30 s when `bridge_gaps` is off (the mains default), end the reader, so the source turns dead and clients reconnect to a fresh `start_video`. `StallBudget` caps it at 3 per camera in any 60 s; a stall past the cap is held until a restart leaves the window. The clock starts with the source, so a camera that never answers `start_video` counts too.

The 3 s threshold sits above the pacer's 1.5 s buffer — a normal inter-burst gap drains the pacer before bridging fires, but the pacer covers it; only a true camera-side silence reaches bridging. With the pacer in place, bridging rarely fires day-to-day; it's still load-bearing for the "show the last frame instead of a buffering spinner" experience during real silences. A changed threshold must stay above `stream_latency_ms`: below it, live audio is dropped while frames still wait in the video pacer.

## Per-kind session dispatch

`crates/rtsp/src/server/session_task.rs::run` is a small coordinator. PLAY starts it with a oneshot that carries the keyframe to replay; the oneshot closes when the session ends before that. It then spawns two child tasks — `video_dispatch_loop` and `audio_dispatch_loop` — each holding its own `broadcast::Receiver` (via `resubscribe()`). Each child loops on `frames.recv()`, skips frames of the wrong kind, lazily resolves its `RuntimeTrack` from `SessionShared::tracks` on track-miss, and writes RTP packets via the track's transport. The coordinator then awaits cancel + the JoinSet's first completion; either path cascades cancel to the surviving child, awaits both joins, and removes the session. When a child ended by itself (stream closed, subscriber lagged, TCP write failed), the coordinator also closes the RTSP connection, because a player notices a closed connection at once and a silent one only after its own timeout. TEARDOWN ends only the session. The keepalive sweep closes the connection too when no session is left on it.

Why two loops: in a single one, the TCP writes of a 4K HEVC IDR (~150–370 RTP packets) hold up the audio frames behind it, and the receiver then gets them in a burst. The audio loop's `frames.recv()` is always free to fire, and the TCP-interleaved write mutex is held for one batch of `PACKETS_PER_WRITE` packets, so an audio packet waits for about 16 KB of video at most (1.4 ms at 100 Mbit/s). One write per packet took about ten times the CPU for a keyframe (`cargo bench -p bairelay-rtsp --bench rtp_packetizer`), and larger batches gain little more.

Audio bursting on the wire also needs the cushion of the audio pacer (above): the dispatch split alone is not sufficient.

Both receivers start with PLAY, not at SETUP: a client may wait longer than the 64 frames of the channel before it sends PLAY. The replayed keyframe covers the start. Until a live keyframe continues it, the video child skips P-frames and a lag does not end the session. It compares timestamps: the pacer sends a keyframe up to `stream_latency_ms` after the buffer has stored it, so the live copy of the replayed keyframe is skipped, an older one too, and a newer one is sent.

There is no track-append notification. Late-SETUP append picks up the new track via the per-child lazy resolution on the next matching-kind frame.

## RTCP

The session task does not emit Sender Reports: mpv and ffmpeg re-anchor on each one. The PLAY response aligns the tracks instead. `RTP-Info` gives both tracks the `rtptime` of the same moment, the one that the stream has at PLAY (`LastFrameBuffer::live_pts`), and the replayed keyframe goes out with it. With the time that the keyframe came with, GStreamer over UDP played the sound late by the age of the keyframe, and a client that joined in a silence got a step as long as that silence. The audio time is the audio counter when the keyframe came from the camera (`VideoBurst::audio_pts`), moved on by as much. ffmpeg takes both as zero; without them it takes the first packet of each track. The PLAY that ends a PAUSE gives these two times without a replay, because ffmpeg starts its clocks again.

Two cases differ (`SessionClock`):

- **The keyframe is ahead of that time**, because it still waits in the pacer or was moved on in a gap. It keeps its own time. ffmpeg passes the first picture on when the second one arrives, so low-latency mpv shows it for as long as the step between them and stays behind by that, and here the step is short. GStreamer over UDP then plays the sound up to 1.5 s early on battery cameras.
- **The live stream is behind the start.** The time goes on in a silence, but a camera that was cut off then sends what it held back. The first live picture shows it, and the session moves all its timestamps on by the difference, picture and sound alike. Sound from before the start is dropped until then. Other sessions do not change.

A camera that sends its sound in bursts (Argus) can leave a fixed offset. After that the pacers hold the wire cadence at `clock_rate`, and the receiver derives the slope from successive RTP packets.

Over UDP the server sends no RTCP either, but it keeps the advertised RTCP port bound, so client receiver reports do not draw ICMP port-unreachable. It empties that socket at each 5 s keepalive tick: a datagram from the client's address holds the session, counted from the tick before, so that a client that vanishes is gone 35 s after its last sign at the latest, whether that was a request or RTCP.

---

## Authentication

If `BcCamera::new()` or `login_with_maxenc()` returns an authentication error (`AuthFailed`, `CameraLoginFail`, `CloudRefused`, `CloudRateLimited`), retry on the long login ladder of `ReconnectPolicy` (`src/camera.rs`): 5, 10, 20, then every 30 min, each logged at `error` with `retry_in_secs`. More tries can lock the account, so the pauses are long. The loop does not stop, because the login can work again without a restart, for example after a change on the camera. A camera with an explicit battery setting that refuses the login before its first session is parked after that pause, until somebody takes the wake lock (`docs/architecture.md`, Power source). A successful session resets the ladder. The one exception is `CameraLoginFail` with code 400, the answer of a camera that is still waking up: the pauses after it are 2, 4, 6, 8 and 10 s. A command, a viewer or a push needs the camera for 30 s: the first four pauses end in that time, the fifth outlasts it, so a battery camera that nobody needs any more is parked, and the next request gets its own tries. These five tries are for the whole time until the next session, or until somebody needs a parked camera again or a wake ends the pause, and after them a 400 takes the login ladder too, because each try can wake a battery camera. They do not use the connect ladder below: after a long search it stands at 60 s, and a battery camera sleeps again in that time.

`CloudRefused` is Reolink's refusal of the account login, before the camera is contacted, and carries its answer. `CloudRateLimited` is its HTTP 429; unlike a refused refresh token it is not followed by a login with the password. The camera has two distinct rejection shapes: `CameraLoginFail` (a login answered with a non-200 `response_code`, which the error carries, or a cloud camera that does not offer sigV3, without a code) and `AuthFailed` (200 with an empty body, no `DeviceInfo`). `CameraLoginFail` also carries a hint for the operator: the cloud login only when the camera offers sigV3. All logins check the answer in `BcCamera::accept_login`. A refused `AbilityInfo` query after it does not end the session, a lost connection does. The binary's `Login refused` error line includes the full error chain, so service logs distinguish them too. The one-shot CLI prints the chain via `error: {:#}` — `bairelay battery <cam>` is the cheapest way for an operator to surface the variant.

Transient connect failures and lost sessions use the connect ladder (initial 2 s, doubling, capped at 60 s). It restarts from 2 s only after a session that stayed up `STABLE_SESSION_UPTIME` (60 s) or ended on request (grace period, watchdog, shutdown); a session lost sooner escalates it, so a camera that accepts a login and then drops can't drive a reconnect every 2 s. `Orchestrator::run` returns only after shutdown is requested.

Before its first session a camera that is not known to be on mains leaves the connect ladder after five tries in a row that ended with `CameraNotReached`: a server took the request to wake it, but nothing came through. The next pauses are 5, 10, 20 and then 30 min, counted apart from those after a refused login. With an unknown power source fifteen tries come first, about 15 min, because a mains camera that starts late after a power cut looks the same. A try that reaches the camera, or a search that no server takes, starts the count and the pauses again. A camera that is parked after a refused login keeps the connect ladder, since it is woken only when somebody needs it.

A battery camera is awake for a short time only, so a push, a webhook call and `control/wakeup` end the pause of the connect ladder, the one after a 400 and the one after a mere wake (`CameraHandle::try_now`), and start the connect ladder and the five tries after a 400 again, as does the wake of a parked camera. After tries that only woke the camera they bring one try, and when it fails the same long pause follows again. They do not end the pause after a refused login. A wake that comes while a try is running counts at the end of it: when the try fails less than 30 s after the wake, the next one starts at once. Between two early tries lie at least 30 s, because motion that goes on sends a push every few seconds; a wake that comes sooner is dropped, not kept, since the camera may sleep again by then. Viewers and other commands end no pause: a recorder that repeats its request would defeat the ladder.

---

## Configuration

### Validation rules

`config::validate_config` and `run_support::prepare` hold the rules, and the message of each says what is wrong. These need a reason or are easy to miss:

- Camera names: `[A-Za-z0-9_-]` only (MQTT topic safety).
- `password`: required, except with `discovery = "cloud"`. An empty one needs `max_encryption = "none"`.
- `bind_port = 0` needs a `certificate`.
- `bind`, `push_listener_addr`, `webhook_addr`: an IP address, IPv6 with or without brackets. Two TCP listeners that the mode runs need different ports, unless each has an address of its own.
- `address`, `mqtt.broker_addr`, `webhook_advertise`: a host whose last label is a number must be an IP address. `broker_addr` has no port and no scheme.
- `battery_update`, `preview_update`, `floodlight_update`: ≥ 500 ms.
- Each `*_secs` of a camera or listener: at most one day. Zero is allowed only for `motion_wake_hold_secs`.
- `[cameras.talk_config]`: `audio_type = "adpcm"`, `sample_rate > 0`, `length_per_encoder >= 120` and `(length_per_encoder / 2) % 4 == 0`.

### Neolink-compat fields

Keys of neolink without an effect stay in the structs as `Option<_>`, so that an old config parses; `config::warn_neolink_keys` names them at startup.

`#[serde(deny_unknown_fields)]` on all config structs makes typos and truly-unknown keys fail at startup.

---

## Logging

`cli_convert::verbosity_env_filter` holds the filter of each `-v` level; the [README](../README.md#logs) says what they show. The default is `info` for bairelay and `warn` for the rest. rumqttc writes several debug lines for each ping, every 30 s.

Camera UIDs in info / warn lines go through `bairelay_neolink_core::redact::UidTail` — `*` padding plus the last 6 characters, length preserved so short-form and firmware-suffixed long-form UIDs stay distinguishable. The full UID is logged at debug alongside. Info logs get pasted into bug reports; debug is the diagnostic level. Any new info / warn UID log uses the same wrapper.

A camera's tasks run in the span `camera{name=...}`, which names the camera on the lines of the core crate; core itself logs no name. `tokio::spawn` does not pass a span on, so a new task on that path takes `.in_current_span()`.

Each MQTT publish is one debug line: topic, retain flag, length, the first 64 bytes, and `deferred=true` when it waits for the broker to come back. All control commands log dispatch and OK / FAIL result.

Per-camera `debug = true` (`verbose` is the neolink alias) sets `BcCameraOpt::debug`, which unlocks the Baichuan codec's trace-level dumps of decrypted control payloads (`Payload Txt:` / `Extension Txt:` in `crates/core/src/bc/de.rs`) — combine with `RUST_LOG=info,bairelay_neolink_core::bc::de=trace`. The leading `info,` is load-bearing: a bare `RUST_LOG=bairelay_neolink_core::bc::de=trace` is a single-target allowlist that disables the default `info` baseline, so every normal line (Connecting, discovery, `Login refused`) vanishes and the console looks empty — and if `debug = true` is unset on top of that, even the `bc::de` target emits nothing, so the console is genuinely silent. Keep a baseline level before the comma; `-vvv`'s global `trace` also works (it enables everything). The dumps include credential hashes and camera UIDs; `warn_wire_debug_enabled` reminds the operator at startup. Use for wire-level diagnosis (login rejections on new firmware, unmodelled XML), then turn it back off.

**One-shot stdio writers are plain handles, never `.lock()` guards.** `run_support::run_oneshot` passes `std::io::stdout()` / `std::io::stderr()` into `run_oneshot_to`; the plain handles lock per `write` call. The one-shot future is driven by `block_on` on the main thread and parks whenever camera I/O is in flight, so a `StdoutLock` / `StderrLock` guard held across those awaits deadlocks the whole runtime the moment a spawned task emits a log record: the tracing fmt writer blocks on the stderr lock owned by the parked main thread, the blocked worker never finishes its poll, and no other worker re-acquires the IO driver — socket readiness and timers stop firing process-wide. Stdio locks are reentrant, so records logged from the main thread itself keep working and mask the bug; the first record from a worker-thread task (e.g. the BcUdp discovery reader's trace-level decode dumps) trips it. Tests still inject `Vec<u8>` writers through the `_to` seam.

---

## Test infrastructure

Test helpers in `bairelay_neolink_core` (`FakeCameraBuilder`, `MockConnection`, `BcCamera::from_mock_connection`, `BcCamera::test_set_ability`, `MotionData::test_new`) and `bairelay_mqtt::test_support` are gated behind a `test-util` Cargo feature so release builds cannot accidentally substitute a fake for a real camera. The unit tests of the crate itself always see them; other crates opt in with `features = ["test-util"]` under `[dev-dependencies]`, as the binary does. The `*_for_test` functions of the binary, `ScriptedDiscoverer` (core) and `MockVideoStream` (binary, `src/oneshot/snapshot.rs`) are `cfg(test)`-only, visible to their own crate's unit tests.

### `FakeCameraBuilder` (`bairelay_neolink_core::bc_protocol::fake_camera`)

Closure-per-method `CameraDriver` impl:

```rust
let fake = FakeCameraBuilder::new()
    .with_battery_info(|| Ok(info))
    .with_snapshot(|| Ok(jpeg_bytes))
    .with_motion_stream(motion_data)
    .build();
let driver: Arc<dyn CameraDriver> = fake.clone();
```

Side-effecting setters (`reboot`, `pir_set`, `set_floodlight_manual`, etc.) record their args in a public `FakeCalls` struct so tests assert dispatch:

```rust
assert_eq!(*fake.calls().reboot.lock().unwrap(), 1);
assert_eq!(fake.calls().pir_set.lock().unwrap().clone(), vec![true]);
```

Unset reads panic with `FakeCamera: <method> not configured for this test`. `*_pending()` builders return a never-resolving future for testing 30 s timeout error branches under `tokio::time::pause`.

### `MockConnection` (`bairelay_neolink_core::bc_protocol::connection::mock`)

Scriptable request → reply harness for testing `BcCamera` command modules without a real socket:

```rust
let cam = MockConnection::new()
    .expect_msg(MSG_ID_GET_ABILITY_SUPPORT)
    .reply_xml(BcXml { ... })
    .camera(&["user"])
    .await;
let users = cam.get_users().await?;
```

`camera(&["user"])` is a logged-in camera that may read and write what the ability `user` covers. With `&[]` the camera has reported no abilities, so every check passes; `test_abilities_reported()` makes it one that reported and lists nothing. A test that needs `script()` or `injector()` calls `build()` and `BcCamera::from_mock_connection`.

The replies:

| Method                | Use                                                                  |
|-----------------------|----------------------------------------------------------------------|
| `reply_xml(xml)`      | Standard 200 OK with `BcXml` payload.                                |
| `reply_ok()`          | 200 OK, no payload (reboot, setters).                                |
| `reply_err(code)`     | Non-200 response code (error-path tests).                            |
| `reply_with(closure)` | Built from the request, for example with `reply_200_xml(req, xml)`.  |

`reply_with_many(|req| vec![Bc, Bc, ...])` scripts multi-reply exchanges (e.g. snap.rs binary chunks). `reply_none()` drops the request silently — emulates a camera that ack'd via msg-id match but doesn't answer; pair with `tokio::time::timeout(Duration::from_millis(200), op)` so the test doesn't hang. `MockInjector` (`mock.injector()`) supports unsolicited inbound messages for `subscribe_to_id` push-semantics tests.

`reply_with_xml(|req, xml| ...)` hands the request's `BcXml` payload to the closure before it builds the reply. Use it for set / control tests that need to pin the wire-shape of the request payload — without it, a regression that mapped (e.g.) `LightState::On` → `"close"` instead of `"open"` would still pass a shallow `reply_ok` test. Panics if the request is header-only or carries a binary payload — those shapes are caller errors when the test is trying to inspect a set/control request.

A closure runs in the task of the mock, so its panic fails a test only through the missing reply. For a command that waits for no reply (`logout`, `start_video`, the keepalive answer, the audio of `talk`) take `mock.script()` before `from_mock_connection`; its `finished().await` returns the requests and panics when one is missing or wrong.

### `bairelay_mqtt::test_support::mock_client()`

Returns `(SharedMqttClient, MockHandle)`. The handle exposes:

- `published()` — `Vec<(topic, payload, retained)>` of all publishes.
- `on(topic)` — `Vec<(payload, retained)>` of one topic. Compare the whole list: `any` does not see a message that is sent twice or in the wrong order.
- `published_topics()` — only the topics.
- `count()` — total publish count.

The mock doesn't connect to a broker; `EventLoop::poll` is leaked at test construction time so the request channel stays alive.

### Other test seams

| Seam                                                   | Purpose                                          |
|--------------------------------------------------------|--------------------------------------------------|
| `MotionData::test_new(rx)`                             | Wire a caller-supplied `mpsc::Receiver`.         |
| `CameraHandle::set_driver_for_test(driver)`            | Install fake driver + flip state to Connected.   |
| `CameraHandle::run_connected_session_for_test`         | Drive `run()`'s Connected arm directly.          |
| `StreamSource::start_with_packet_source`               | Drive translator loop with scripted `BcMedia`.   |
| `StreamSource::start_fed_for_test`                     | The same, with `BcMedia` from a channel.         |
| `ReconnectPolicy`                                      | Pure reconnect-loop timing, used by `run()`.     |
| `ScriptedDiscoverer` (`test_support` in discovery.rs)  | Script local/remote/map/relay outcomes.          |
| `MockVideoStream`                                      | Drive `drain_first_iframe` with scripted frames. |
| `webhook_listener` tests' `Local` harness              | Run `serve` over `tokio::io::duplex` on paused time; `Local::push` fires a push edge for the dedupe tests. |
| `FakeCameraBuilder::with_set_ha_cfg_pending()`         | Record the HaCfg write, then pend (cancel tests). |
| `crate::test_logs::capture_at(Level)`                  | Thread-scoped log capture for log-content asserts. |

`CameraHandle::run` takes each delay from `ReconnectPolicy` and sleeps it with `run_support::sleep_or_cancel`, so the policy tests pin the production timing.

### Hang-protection discipline

Every mock-based "camera doesn't answer" error-path test wraps the operation in `tokio::time::timeout(Duration::from_millis(200), op)`. A test that awaits a channel/socket with no guaranteed sender hangs `cargo test` indefinitely.

---

## TLS / `rtsps://`

### Plain + TLS run as parallel listeners

When `certificate` is set, `main.rs` spawns two `RtspServer::serve_with_listener` tasks — one with `tls = None` on `bind_port`, one with `tls = Some(...)` on `tls_bind_port` (default 8555). Plain stays running unless the operator explicitly opts into TLS-only by setting `bind_port = 0`. Neolink replaces plain with TLS on the same port; bairelay does not — drop-in users get plain on 8554 plus TLS on 8555.

### MQTT broker TLS (`[mqtt] tls`, `ca`, `client_auth`)

`tls = true` enables TLS to the broker, verified against the OS trust store (`bairelay_mqtt::system_ca_bundle`: rustls-native-certs, PEM-encoded so it travels the same path as a `ca` file; honours `SSL_CERT_FILE` / `SSL_CERT_DIR`; unparseable entries skipped like rumqttc does, empty store is an error). `ca` replaces the system store with a private CA and on its own also enables TLS; an explicit `tls = false` next to `ca` is rejected as contradictory. On Windows rustls-native-certs reads the current-user ROOT store, which Windows fills lazily — a public root never used on that machine may be missing (set `ca` there). `client_auth = [cert, key]` adds mutual TLS and requires TLS on. Each value is a file path (Neolink form) or inline PEM, recognised by a `-----BEGIN` marker (`tls_load::read_pem_source`). `tls_load::load_mqtt_tls` reads everything and runs the checks rumqttc's rustls setup would — each `ca` certificate loads into a root store; the `client_auth` key loads and matches the leaf certificate (`CertifiedKey::from_der`, explicit aws-lc-rs provider) — from `mqtt_loop::build_broker_config`, so bad material fails at startup (when the mode runs MQTT) and in `check-config`. Errors name the path, or `inline PEM` (never the PEM text).

### `TlsConfig::build` runs at startup, not on first connection

`bairelay_rtsp::server::TlsConfig` wraps `Arc<rustls::ServerConfig>`. The builder runs `with_single_cert` and (for `Request`/`Require`) `WebPkiClientVerifier::builder(roots).build()` at config-load time, so a bad cert/key pair, empty cert chain, or empty roots store fails fast with a useful operator message instead of surfacing on the first incoming connection.

### TLS handshake timeout: 10 s

`tokio::time::timeout(Duration::from_secs(10), acc.accept(stream))` caps each handshake. A slow or malicious client otherwise pins an accept task indefinitely. Same shape as our keepalive bound.

### Test certs

Two paths produce the same PKI shape:

- `tests/scripts/gen-test-certs.sh` produces self-signed CA + server leaf (SAN: `localhost`, `127.0.0.1`, `::1`, `host.docker.internal`) + client leaf, all valid 10 years. Output `tests/test-certs/` is gitignored. Used by `tests/scripts/manual-verify.sh --tls`.
- `crates/rtsp/tests/common/mod.rs` uses `rcgen` to mint ephemeral CA + leaves in-memory. `cargo test` is hermetic — no openssl or filesystem state required.

### `client_auth = "require"` rejection timing

Under TLS 1.3 with rustls 0.23, the server's "client cert required" alert can arrive either during the handshake or on the first write/read, depending on whether the client refused to send a cert in `CertificateRequest` mid-handshake. The test accepts either failure mode (`tls_handshake::client_auth_modes`).

### TOML key placement: top-level vs section-scoped

`certificate`, `tls_bind_port`, `tls_client_auth`, `tls_client_ca` are **top-level** config keys. Any tooling that builds a `config.toml` programmatically must place them before the first `[section]` header (typically `[mqtt]` or `[[cameras]]`). TOML parses scalar key/value pairs as members of whichever table they appear under, so appending them at the end of an operator's config scopes them to the last table, and bairelay refuses to start (`misplaced top-level keys`). The awk wrapper of `manual-verify.sh --tls` therefore inserts before the first `^[[:space:]]*\[` line.

### Client-cert revocation: deliberately not checked

When `tls_client_auth = "request"` or `"require"`, bairelay verifies the client cert against `tls_client_ca` via `WebPkiClientVerifier` — chain validity, SAN/EKU, and signature. **CRL and OCSP are not consulted.** Revoking a leaked client cert is a rotate-the-server-CA operation, not a "publish a CRL entry" one. Acceptable in a single-operator home-LAN deployment; explicitly out of scope for any future fleet / multi-tenant use of the binary. Bumping to a verifier with CRL support (e.g., `rustls::server::WebPkiClientVerifier::builder(roots).with_crls(...)`) is a one-call swap if the threat model ever grows.

---

## Coverage policy

`cargo tarpaulin` measures the whole workspace, with the settings and the limit (`fail-under`) of `tarpaulin.toml`. The limit is a little below the real value, so that normal drift does not fail CI.

Per-file targets:

- Pure-logic modules: ≥ 95 %.
- Command modules and pollers: ≥ 90 %.
- I/O-adjacent modules (`bc_protocol.rs::find_camera`, `camera.rs::run`, `stream_source.rs`): ≥ 85 % via test seams; the residual is real-socket bind paths.

Files at < 85 % with a documented reason:

- `src/main.rs` — `#[tokio::main]` body, signal handlers, real socket binds. Fundamentally untestable at unit level.
- `src/oneshot/runner.rs` — `bc_opts::connect` requires a real socket. The session after it, with the stop and the logout, is tested.
- `src/cli.rs` — `clap` derive macro output.
- `crates/core/src/bc_protocol/connection/{discovery,udpsource}.rs` — UDP socket internals; the search through `CameraDiscoverer` is covered, the UDP exchange of each way partly.

---

## Wake server

`docs/cloud-interception.md` has the protocol (Part I) and the push listener (Part II).

### Wake burst: fire-and-forget + first-error-then-break

The 10 × `R2D_C` packets are sent from a `tokio::spawn`'d task so the register loop stays responsive to other clients. The burst breaks early on the first send error rather than retrying — a vanished camera or a transient ENETUNREACH means the next heartbeat would fix the address anyway, and a tight retry loop on a stale path floods logs without changing outcomes.

A `C2R_C` that arrives while a burst to that camera runs joins it, because the request needs no login and each one would otherwise start its own burst.

### Stale entries

There is no periodic sweep, because each lookup checks the age: `CameraRegistry::lookup_fresh` reads a stale entry as missing, and the client gets `rsp = -1`. Each heartbeat removes the stale entries of all cameras.

### No link to bairelay's own discovery

The wake server and `discovery.rs` in the core crate do not know each other. The search asks `p2p*.reolink.com` either way, and only the DNS answer decides whether Reolink or our server replies, so both take the same code path.

---

## Camera webhook (HaCfg)

A sleeping battery doorbell with an armed HaCfg webhook POSTs its wake reason to bairelay over plain HTTP. Code:

| Concern | Where |
|---------|-------|
| HTTP request and body parsers, alarm XML helper | `crates/core/src/ha_webhook.rs` |
| Listener, admission, routing, event mapping, `WebhookTarget` | `src/webhook_listener.rs` |
| Arming, `ArmMemo`, `url_host`, `ha_cfg_support` | `src/camera_tasks.rs` |
| Wake-lock holds, motion edges, `claim_wake`, `push_edge` | `src/wake_events.rs` |
| Wake and press dedupe state | `src/status_cache.rs` |
| `[webhook]`, `webhook = true`, `parse_webhook_advertise` | `src/config.rs` |

### Security model

- **Token:** 128 bits as 32 lowercase hex digits: 16 bytes from the operating system's random source (`rand::rngs::SysRng`), made by core's `ha_webhook::random_hex_token`. One per opted-in camera, new on every start. Only the payload dumps of a camera with `debug = true` can log it.
- **Source IP:** the accept loop closes a connection, unread and outside the connection caps, unless its canonical peer IP is an opted-in camera's recorded IP or literal configured `address` (`Shared::is_known_peer`). A request must then come from its token's camera (403 otherwise), so a camera with a hostname `address` is served once a direct session has recorded its IP.
- **Changed camera IP:** a camera whose IP changed (e.g. a DHCP renewal) has its POSTs closed at accept until a direct session records the new IP, which the next direct session does; a literal `address` must be kept current.
- **Limits:** 16 connections, 4 per peer, 8 KiB of headers, 64 KiB of body, 10 s per request, 2 s per response, 5 s per dispatch. Responses are fixed and carry no request data.
- **Plain HTTP:** `verify_cert = 0`; the token travels in clear on the LAN. A request that replays it must also come from the camera's IP. The reach of a forged request matches the push listener's: a wake-lock hold and motion or press publishes.
- **Arming** happens after each connect. When the camera gives no answer, it is asked again 5, 10, 20, 40 s and so on after the first time, at last every 10 min, until the session ends (`CameraHandle::arm_webhook`). Each try starts with the read, because a write without an answer may have been stored. The first failure is a warning, the others of the same streak are debug lines.
- **One slot:** HaCfg holds one URL, which Home Assistant's Reolink integration also uses. Arming replaces it and warns with only its host, because the path can hold that system's webhook secret.
- The `bairelay webhook <cam>` one-shot prints the stored URL in full (control characters escaped, long values truncated) because the one-shot is the operator's own read-only view of the stored configuration.
