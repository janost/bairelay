# Bairelay — Architecture

The structure of the project and its runtime patterns. Day-to-day implementation knowledge is in `docs/implementation.md`.

---

## Workspace structure

```
bairelay/
├── Cargo.toml              # workspace root + binary crate
├── tarpaulin.toml          # coverage tool and its limit
├── src/                    # binary: CLI, config, orchestration, lifecycle
├── crates/
│   ├── core/               # bairelay_neolink_core: Baichuan protocol (vendored)
│   ├── rtsp/               # bairelay_rtsp: RTSP server + RTP packetisation
│   ├── mqtt/               # bairelay_mqtt: MQTT bridge + HA discovery
│   └── wake-server/        # bairelay_wake_server: local BcUdp wake server
├── fuzz/                   # cargo-fuzz harness (excluded from workspace)
├── docs/                   # architecture, implementation notes, testing, cloud protocols
└── tests/                  # integration tests, fixtures, scripts
```

## Crate responsibilities

### `bairelay` (binary, `src/`)

Owns the application lifecycle:

- CLI parsing via `clap` — service modes (`mqtt` / `rtsp` / `mqtt-rtsp`), one-shot camera commands (`reboot`, `snapshot`, `battery`, `talk`, etc.), and `check-config` (no camera connect).
- Two-way audio (`src/talk/`) — WAV reader and linear resampler, plus the `TalkConfig` resolver shared by the `talk` one-shot and the MQTT `control/talk` topic.
- TOML configuration loading and validation: `run_support::prepare` holds every check that can stop the daemon and loads the certificates of the services that the mode runs. The daemon starts from its result, `check-config` calls it for `mqtt-rtsp`.
- Camera orchestrator: spawns per-camera task trees, manages connections.
- Wake-lock counter with Drop-based RAII guards.
- Watchdog: 30 s sweep reconciling camera state vs. active wake locks.
- `Supervisor` (`src/supervisor.rs`) — named-spawn + cancel-on-shutdown for the long-running services (RTSP plain, RTSPS, wake server, push listener, webhook listener, watchdog, startup-wake). MQTT lives outside the supervisor: its event loop has a distinct cancel token because per-camera teardown publishes its final `disconnected` status via MQTT, so MQTT must outlive the orchestrator.
- `run_event_loop` (`src/mqtt_loop.rs`) — polls the MQTT event loop, reconnects to the broker after 1, 2, 4, 8, 16, then every 30 s, and logs one connection error a minute. Only a connection that lasted 60 s restarts at 1 s.
- `sleep_or_cancel` (`src/run_support.rs`) — shared sleep+cancel primitive used by every retry / backoff path.
- All listener sockets bind synchronously in `main.rs` before any "started" log line; bind failures halt startup.
- Graceful shutdown on Ctrl+C or SIGTERM (`src/shutdown_signal/`; SIGTERM is Unix-only) via `CancellationToken` + supervisor-orchestrated task joins sharing one 2 s budget. With cameras connected a clean exit takes well under 1 s; a second signal force-exits.

### `crates/core/` — `bairelay_neolink_core`

Vendored Baichuan protocol implementation. Public surface:

- `BcCamera` — async API for every camera operation: login, streaming, PTZ, motion detection, battery, LED, reboot, etc.
- `CameraDriver` — `dyn`-compatible trait mirroring the subset of `BcCamera` the binary's non-stream code paths call. Lets test code substitute a `FakeCamera` without a live camera session.
- `BcConnection` — TCP/UDP connection management.
- Discovery: `Discovery` struct with `CameraDiscoverer` trait (TCP check, local broadcast, registration, remote, map, relay).
- Protocol decoding via `nom` parsers, encoding via `bytes::BufMut`.
- AES-CFB encryption, MD5 challenge-response authentication.
- `VideoStream` trait over `StreamData` so video pull loops can be tested against `MockVideoStream`.

### `crates/rtsp/` — `bairelay_rtsp`

Pure-Rust RTSP server:

- RTSP session state machine (OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN).
- SDP generation from codec parameters.
- H.264 RTP packetisation per RFC 6184 (NAL fragmentation, SPS/PPS handling).
- H.265 RTP packetisation per RFC 7798 (FU fragmentation, VPS/SPS/PPS handling).
- AAC (RFC 3640 AU-hbr) and G.711 µ-law (RFC 3551 PT 0) audio.
- ADPCM → G.711 transcode with 16 → 8 kHz resample, and the DVI4 IMA ADPCM encoder for talk.
- TCP-interleaved transport (RTP-over-RTSP) and UDP-unicast transport. RTCP from the client is not parsed and counts as session keepalive, in `$` frames and from the client's address on the UDP RTCP port; pipelined requests are all answered. Every TCP write is capped at 5 s so a client that stops reading can't pin a session. A UDP packet that cannot be sent is dropped with one warning per track, and the keepalive ends the session of a client that is gone.
- PLAY writes its response (with `RTP-Info` built from the SETUP-chosen first seq, the timestamps that picture and sound have at that moment and each track's SETUP URL) before releasing media.
- Unsupported methods get 501 and keep the connection; empty-body SET_PARAMETER is a keepalive.
- Per-session keepalive watchdog; digest auth (qop=auth and RFC 2069 no-qop for live555 clients) with 5 min nonce TTL, valid only for the camera and stream it was signed for; Basic challenge offered only over TLS (preemptive Basic on plain TCP is still verified).
- 30 s slow-loris timer on every connection without a session. Each request renews it, also OPTIONS without a login, so the cap per address is what keeps one client from holding every slot.
- `max_connections` semaphore (256 per port in the binary) caps concurrent client handlers; more clients wait in the OS backlog. One address holds at most 64 connections, the next one is closed before the TLS handshake. `log_limit` writes the lines about reached limits, refused players and who asks for which stream at most once a minute for each address (IPv6: each /64) and reason, the others at debug. It knows 256 of these pairs; further ones share a line per last byte of the address, so that a flood from many addresses does not hide the other hosts of a /24.
- `Content-Length` capped at the request buffer maximum (64 KiB) with `checked_add` arithmetic.
- `RtspServer::serve_with_listener` takes a bound `TcpListener`, so a port in use stops the daemon at startup.
- `StreamProvider` trait — the binary implements via `CameraProvider`.
- Multi-track SETUP with per-SSRC RTP counters, at most one video and one audio track per session and two sessions per connection. A repeated SETUP before PLAY replaces the track, after PLAY it gets 455. Every check comes before the UDP ports are taken, so a refused SETUP costs none. RTCP Sender Reports are intentionally suppressed (mpv/ffmpeg re-anchor on every SR receipt — see `docs/implementation.md` § RTCP).
- Per-session coordinator (`session_task::run`) spawns parallel `video_dispatch_loop` + `audio_dispatch_loop`. Each holds its own `broadcast::Receiver`, so video FU bursts can't queue audio behind them; the TCP-interleaved write mutex is held for one batch of 12 `$`-framed packets (about 16 KB) at a time.

### `crates/mqtt/` — `bairelay_mqtt`

MQTT bridge:

- `SharedMqttClient` wrapping `rumqttc::AsyncClient`.
- Status / control / query topic helpers.
- Home Assistant MQTT discovery payloads (light, camera, binary_sensor, switch, select, button, sensor, event).
- `test_support::mock_client()` returning a `MockHandle` capture sink for unit tests.

### `crates/wake-server/` — `bairelay_wake_server`

Local replacement for Reolink's P2P cloud. Full wire-level reference: `docs/cloud-interception.md` § Part I.

- BcUdp Discovery framing reused from `bairelay_neolink_core::bcudp` (header + CRC + XOR XML).
- Two `tokio::net::UdpSocket` listeners (`middleman` port 9999, `register` port 58200) sharing one `Arc<CameraRegistry>` plus an `Arc<SessionAnchors>` map keyed by camera UID (issued at `M2D_Q_R`, echoed in `R2D_R_R` — cameras anchor to it).
- Middleman: `C2M_Q` (clients) → `M2C_Q_R`; `D2M_Q` (cameras on boot) → `M2D_Q_R` with a session token + ac, the same ones again while they are fresh.
- Register: `D2R_R` (camera registration) → `R2D_R_R{rsp:-4, ac}`; `D2R_HB` upserts UID → source-addr at `Instant::now()`; `C2R_C` for a fresh entry spawns 10 × `R2D_C` at 100 ms then replies `R2C_C_R` + `R2C_T`; `D2R_DISC` acked with `R2D_DC_R`.
- Lazy stale-on-lookup registry (default 80 s TTL, ≈ 4 × heartbeat). No background sweep. `RuntimeConfig::configured_uid` turns the firmware-suffixed UID of a camera into the configured one where a packet enters; the registry and the anchors are keyed by that.
- One public entrypoint, `run_with_sockets`; `src/main.rs` binds the two sockets, to the top-level `bind`; `route::advertise_ip` derives the per-peer local IP when `bind` is a wildcard so we never advertise it. On a `::` socket an IPv4 peer reads as `::ffff:a.b.c.d`: the registry keeps that form for `send_to`, replies and comparisons use the plain IPv4 address.

## Dependencies

The `Cargo.toml` of each crate lists them. Two choices need a reason:

- The RTP packetisation of H.264 (RFC 6184) and H.265 (RFC 7798) is our own code, because no Rust crate covers it.
- TLS is `rustls` with the `aws-lc-rs` provider, everywhere: RTSPS, the broker and Reolink's cloud. That needs a C compiler, but no OpenSSL.

## Architecture patterns

### Per-camera task tree

Each camera gets a tokio task tree rooted in the orchestrator. All tasks for a camera share a `CancellationToken` derived from the global token:

```
global CancellationToken
├── MQTT event loop (own cancel token; spawns dispatch + ConnAck tasks)
├── watchdog (30 s sweep, requests disconnect for idle cameras)
└── camera "frontdoor" token
    └── connection loop (discover → login → keepalive → reconnect)
        └── session tasks (cancelled on disconnect, aborted after 2 s)
            ├── motion detection listener (retry on error)
            ├── battery poller (configurable interval)
            ├── floodlight tasks poller (configurable interval)
            ├── floodlight event listener (real-time)
            ├── PIR, LED and preset readers (until the first answer, re-publish on set)
            ├── preview poller (camera-lifetime — see Last-frame buffer)
            ├── webhook arming (one-shot on connect, `webhook = true` only)
            └── grace period (until the wake lock is free and its deadline has passed)
```

Cancelling the global token shuts down everything. Each camera has a child token. Each connected session has a session token that cancels pollers and listeners on disconnect.

### Wake lock + grace period

`WakeLockCounter` (`src/wake_lock.rs`) is one `watch` channel with the number of guards and a deadline. A parked camera connects once the number is above zero, and the grace-period task ends the session once it is zero and the deadline has passed. Each guard names its use (`Linger`), and its release moves the deadline to that many seconds later, never to an earlier time:

| use | awake after it |
|---|---|
| RTSP viewer, startup wake | `idle_disconnect_timeout_secs` (45 s) |
| MQTT command, query, talk, setup of a session | 15 s |
| motion, push, webhook, `control/wakeup` | 5 s after their own hold |

A shorter `idle_disconnect_timeout_secs` limits all of them. A viewer who left 10 s ago keeps the rest of the 45 s when a command comes in between. The setup of a session holds a guard, so a session lasts at least 15 s, also when whoever woke the camera gave up while it was connecting.

The watchdog also monitors wake-lock state and can force-disconnect via `request_disconnect()`, which cancels the camera's live session token (a child of the camera token). Between sessions it is a no-op, so a request that lands during teardown can't end the next session.

### Talk (two-way audio)

```
WAV file ──load (10 s, regular file, size cap)──▶ mono PCM
                                                    │
TalkConfig ◀── [cameras.talk_config] │ TalkAbility (5 s) │ Reolink defaults
    │                                               ▼
    └──────────▶ resample → volume → DVI4 IMA ADPCM blocks ──▶ BcCamera::talk (msg 201, 202, 11)
```

- **Entry points.** `bairelay talk` runs through the one-shot runner with an op deadline of clip length + 30 s. It probes the camera every 5 s during the playback, as the service does, because a UDP session ends after 14 s without data from the camera. MQTT `control/talk` runs in its own task, only with `talk_dir` set: the WAV loads before the wake lock is taken, so a bad path never wakes a battery camera. The wake lock is held for the clip, the 30 s margin and the wait for the connect, which ends 30 s (15 s on mains) after the message came in. Clips are capped at 60 s. Resample and encode run on a blocking thread.
- **Resolver tiers.** `[cameras.talk_config]` wins. Otherwise the first entry of each `TalkAbility` list, when all three are non-empty and the entry passes the `[cameras.talk_config]` rules (a camera reply we cannot encode falls through). Otherwise FDX / followVideoStream / adpcm / 16000 Hz / 16 bit / 1024 / mono. With the table set, the `TalkAbility` query and the `two_way_audio` ability check are skipped. Without it, a camera whose ability report lacks `two_way_audio` is refused; an unreported ability map lets the query run.
- **One talk per camera.** A second `control/talk` on a camera that is playing gets `error: busy`; letting it through would make the camera reply 422 and the core's retry would stop the first clip.

### MQTT topics

Topics without a `<...>` in front start with `<topic_prefix>/<camera>/`; the default prefix is `bairelay`. `tests/it/docs_match_the_code.rs` compares both tables with the code.

bairelay publishes:

| Topic | Payload | Retained | Meaning |
|---|---|---|---|
| `<topic_prefix>/status` | `online`, `offline` | yes | bairelay itself; `offline` is the Last Will |
| `<topic_prefix>/<camera>/status` | `connected`, `disconnected` | yes | a battery camera that sleeps is `disconnected` |
| `status/motion` | `on`, `off`, `unknown` | yes | `unknown` from the start of bairelay to the first motion event |
| `status/ai/<object>` | `on`, `off` | yes | `<object>` is `person`, `vehicle`, `animal`, `face` or `package` |
| `status/doorbell` | `press` | no | one message per press |
| `status/battery_level` | `0` to `100` | yes | percent |
| `status/battery` | XML | no | answer to `query/battery` |
| `status/preview` | base64 JPEG | yes | the last picture; an old one has the caption `SLEEPING` or `CONNECTING` |
| `status/floodlight` | `{"state":"on"}`, `{"state":"off"}` | yes | |
| `status/floodlight_tasks` | `on`, `off` | yes | the schedule |
| `status/pir` | `on`, `off`; XML after `query/pir` | yes; the XML no | the setting, not the detection |
| `status/ir` | `on`, `off`, `auto` | yes | the mode of the IR LEDs |
| `status/led` | `on`, `off` | yes | the status LED |
| `status/ptz/preset` | name of the preset | yes | the last one that bairelay moved to or saved; empty when it does not know, for example after a pan |
| `status/talk` | `playing`, `done`, `error: <code>` | no | codes: `disabled`, `not_found`, `not_a_file`, `outside_talk_dir`, `decode`, `timeout`, `busy`, `camera` |

`enable_motion` (also for `status/ai` and `status/doorbell`), `enable_battery`, `enable_preview`, `enable_floodlight` and `enable_pir` in `[cameras.mqtt]` decide whether bairelay reads these states; the last two are off by default. A query gets its answer in any case.

With `[mqtt.discovery]`, bairelay also publishes a retained config per Home Assistant entity on `<discovery topic>/<component>/<topic_prefix>_<camera>_<entity>/config`; [testing.md](testing.md#ha-mqtt-discovery) lists the entities.

bairelay takes these commands:

| Topic | Payload | Effect |
|---|---|---|
| `control/floodlight` | `on`, `off` | `on` lasts 30 s |
| `control/floodlight_tasks` | `on`, `off` | the schedule |
| `control/led` | `on`, `off` | the status LED |
| `control/ir` | `on`, `off`, `auto` | the mode of the IR LEDs |
| `control/pir` | `on`, `off` | the PIR detection |
| `control/reboot` | any | |
| `control/ptz` | `up`, `down`, `left`, `right`, `left 64` | moves for the number divided by 32, in seconds: 32 without a number, at most 10 s |
| `control/ptz/preset` | `Front door`, `2` | moves to a preset by its name, else by its id |
| `control/ptz/assign` | `2 Front door` | saves the current position as a preset with this id and name, and updates the Home Assistant select |
| `control/zoom` | `0`, `2.5` | the zoom level; `1` is position 1000 of the camera |
| `control/siren` | `on`, `off` | sounds once; `off` does nothing |
| `control/wakeup` | `1` to `1440` | keeps the camera awake for so many minutes after it has connected |
| `control/talk` | `/srv/chime.wav` | plays a WAV file of the bairelay host, only from `talk_dir` |
| `query/battery` | any | publishes `status/battery` |
| `query/preview` | any | publishes `status/preview` |
| `query/pir` | any | publishes `status/pir` |
| `query/ptz/preset` | any | reads the list of presets again and updates the Home Assistant select |

- `true` and `1` count as `on`, `false` and `0` as `off`.
- Every command gets the reply `OK` or `FAIL` on its own topic, not retained. `FAIL` stands for a payload that the command does not take, for an error of the camera, and for a camera that does not connect in time. `control/led`, `control/ir`, `control/pir` and, with `enable_floodlight`, `control/floodlight_tasks` read the value back, up to 10 s, and also get `FAIL` when the camera reports another one.
- A command wakes a sleeping camera and waits up to 30 s for it, 15 s on mains, `control/wakeup` 2 minutes.
- Retained commands are ignored with a warning, because the broker sends them again at each connect.

### Watchdog

A tokio task that runs every 30 seconds. If the effective `idle_disconnect` of a camera is on (see [Power source](#power-source)), the camera is connected and the wake lock is free with its deadline passed, it calls `request_disconnect()` to cancel the session. Normally the grace-period task has done that before.

The watchdog is a safety net, not the primary lifecycle mechanism.

### End of a stream

The reader of a `StreamSource` ends itself when the stream has had no subscriber for `stream_prune_grace_secs`; its 200 ms ticker checks that. Whoever waits for a stream holds a subscription: a SETUP that waits for the first keyframe, and the startup wake. The end of a session stops all its streams, and a stream without video ends after 30 or 60 s, as described under [Placeholder streams during gaps](#placeholder-streams-during-gaps).

A source whose reader exits (no subscriber, no video, `start_video` failed, the stream ended, the translator panicked) is marked dead. `CameraHandle::stream_source` replaces a dead entry instead of returning it, and because `StreamSource` keeps only a weak broadcast sender, the channel closes with the reader, its RTSP sessions end and their connections close, so players reconnect instead of hanging. The new source starts only after the old reader has stopped the stream on the camera, else that stop would end the new stream.

### Power source

Each camera has an effective power source: the per-camera `power` setting (`battery` / `mains`), else what the camera reported, else `Unknown`. `run_connected_session` fetches `<Support>` before it sets `Connected` and reads the channel item's `battery` field: `> 0` is battery, `0` is mains, and a missing field falls back to any login ability name containing "battery" (`src/power.rs`). A failed request detects nothing; the session repeats it after 5, 10, 15 and 20 s and then every 30 s until the camera answers, then publishes the HA entities and, on battery, starts the grace period. The result lives on `CameraHandle` for the process lifetime; a later session that detects nothing keeps it. The `Connected` log line carries `power`, `power_from` (`configured` / `detected`), the Support `battery` value or why detection found nothing, the login device type and the session path (TCP or the UDP discovery method). A repeated request that succeeds logs its result in a line of its own, and a detection that contradicts the `power` setting logs one warning.

Defaults for unset fields follow it, resolved through `CameraConfig::effective_*`, `Power::timeouts` and `CameraHandle::power`; the [README](../README.md#from-scratch-config) has the table. A stream that runs already takes over the values of a late detection: `CameraHandle::tune_streams` puts them into a watch channel, and the reader and the pacers of each stream read them there.

Unknown leaves `idle_disconnect` off, so a battery camera connects once (the startup wake), is detected in that session, and parks after it. With `power = "battery"` or `idle_disconnect = true` the loop also parks only after a first session: a camera that was not found during the startup wake is looked for on the connect ladder. A camera that was found, and so woken, but refuses the login or gives no session in five tries, is parked without one (`ReconnectPolicy::gave_up`), since each further try would wake it again. A search that a register server takes can wake the camera too, even when nothing comes through (`CameraNotReached`). After five of them in a row, or fifteen with an unknown power source, the pauses grow to 30 min. The loop does not park, because a camera or router that starts late after a power cut looks the same. This holds until the first session or until the camera is parked, and not for mains. Before the first detection only an explicit `power = "mains"` keeps the UID discovery off Reolink's servers. When the first detection finds a mains camera with an `address` in a session that is not over TCP, bairelay asks the address over TCP beside that session. If the camera answers, the session ends before it is `Connected`, and the next connect uses TCP. When only a repeated `<Support>` request found it, viewers may use the session, so it ends once nobody holds the wake lock. If the address does not answer, the session stays: the next search leaves out Reolink's servers and may not find the camera. The address is then asked again 10 minutes after each refusal, while nobody holds the wake lock. All this happens only in the session of the first detection, because the result stays.

### RTSP session lifecycle (battery camera)

```
RTSP client connects
  → acquire wake lock
  → if camera sleeping: wake camera
  → camera awake: start Baichuan video stream, wait for its first keyframe
  → relay frames as RTP to client

RTSP client disconnects
  → release wake lock, grace period starts (45 s)
  → no viewer for stream_prune_grace_secs: stop Baichuan video stream
  → no new clients: camera disconnects and sleeps
```

The RTSP server asks the binary for a stream through `StreamProvider::subscribe`. The answer holds a guard, and dropping it at the end of the RTSP session releases the wake lock. The RTSP crate knows nothing about cameras.

### Last-frame buffer

`LastFrameBuffer` holds the latest keyframe of one stream. The `StreamSource` owns it, because main and sub differ in codec and clock. The RTSP server sends the keyframe at PLAY, so that a new client has a picture at once, and the replay below repeats it. The buffer also knows the time that the live stream has: the pacer tells it when each frame is due, and between two frames and in a silence it goes on with the clock. The keyframe at PLAY gets that time, see [RTCP](implementation.md#rtcp). A new source starts empty; a subscribe waits for the SDP, which the first I-frame fills together with the buffer.

The preview JPEG is separate, one per camera (`CameraHandle::preview_jpeg`). The preview poller and `query/preview` store each `BcCamera::get_snapshot` in it, and the MQTT preview publisher (`status/preview` topic) reads it, also while the camera sleeps.

Neither is persisted to disk.

### Placeholder streams during gaps

Per-`StreamSource` `GapState { Live, Bridging }`. A 200 ms ticker compares `last_live_frame_at` against `gap_threshold_secs` (default 3.0). On exceedance, the source flips to `Bridging` and, once no frame waits in the video pacer, re-broadcasts the cached `VideoBurst::iframe_nals` once a second with synthesised PTS so RTSP clients see continuous RTP. The buffer keeps the keyframe with that PTS, and with its audio time moved by as much, also while nobody watches: a client that connects during the gap starts at the current time, and not with a step as long as the gap. Audio packets are dropped on the wire while bridging.

A replayed keyframe resets the decoder, so after a replay the source stays in `Bridging` and drops P-frames until the camera's next keyframe. A camera that sends its backlog is behind the replays by then. The video clock then moves past the last replay, and the audio clock moves by the same time.

Audio timestamps count the samples of the received packets, also of the dropped ones. When the camera's clock moves on by more than 1 s from one video frame to the next, media is missing, and the audio clock advances by that step less the audio received in it. There is no limit on the difference between the two clocks: an Argus sends its audio in bursts up to 2 s apart.

The same ticker ends a reader that has had no video frame for 60 s, or for 30 s with `bridge_gaps` off (mains by default), where no replays keep the clients fed. A camera that never answers the start counts too. The source turns dead, subscribers see the channel close and reconnect, and the next SETUP starts a fresh `start_video`. When none comes, the wake lock is free and a battery camera sleeps. A per-camera `StallBudget` allows 3 such restarts in any 60 s; a stall past the cap holds the reader until the oldest restart leaves the window.

A stale MQTT preview has a caption (`PreviewState { Live, Connecting, Sleeping }`), so that HA dashboards distinguish it from a live one. The caption follows the picture, not the streams: a picture that the preview poller has just taken has none, one from before gets `SLEEPING` or `CONNECTING`. The poller asks for one at the start of each session and then every `preview_update`; a refused first one is repeated like the other polls (`PollTimer`). It publishes only when the picture or its caption changes; `StatusCache::lock_preview` holds what is on the topic and is sent again after each ConnAck.

### Trait abstractions for testing

| Trait              | Location                                            | Purpose                                              |
|--------------------|-----------------------------------------------------|------------------------------------------------------|
| `CameraDriver`     | `bairelay_neolink_core::bc_protocol::camera_driver`          | Subset of `BcCamera` the binary calls                |
| `CameraDiscoverer` | `bairelay_neolink_core::bc_protocol::connection::discovery`  | The ways to find a camera                            |
| `VideoStream`      | `bairelay_neolink_core::bc_protocol::stream`                 | `BcMedia` pull loop over `StreamData`                |
| `EventSource`      | `bairelay::mqtt_loop` (binary)                      | scripted MQTT events for `run_event_loop` tests      |
| `StreamProvider`   | `bairelay_rtsp::provider`                           | RTSP server's view of a camera                       |

Production impls forward to the concrete types (`BcCamera`, `Discovery`, `StreamData`, etc.); test impls (`FakeCamera`, `ScriptedDiscoverer`, `MockVideoStream`) live alongside and let unit tests exercise the same code paths a live camera would drive.

## Error handling strategy

- **Library crates** (`core`, `rtsp`, `mqtt`, `wake-server`): use `thiserror` with typed error enums. Each crate defines its own error type.
- **Binary crate** (`bairelay`): uses `anyhow` for top-level error propagation with context.
- **Failed connections and refused logins** are logged and retried with growing pauses, see `docs/implementation.md` § Authentication. The login token of a cloud camera is fetched before the discovery, which wakes the camera.
- **Daemon lifetime**: the orchestrator returns only once shutdown is requested, so the process never exits 0 on its own.
- **Damaged data from a camera**: XML that does not parse fails one request, damaged media is skipped up to the next frame, a damaged message header ends the connection.
- **Configuration errors**: fail fast at startup with clear messages.

`src/oneshot/classify.rs` turns the error of a one-shot command into its [exit code](../README.md#command-line-usage).

## Reproducible builds

The Rust code of a release depends only on the commit, the target triple and the rustc version. The C code in `aws-lc-rs` also depends on the C compiler of the runner, and an archive holds the time of the build. So a rebuild does not give the same `SHA256SUMS`. What the Rust part rests on:

- `Cargo.lock` is committed, and every release and nightly build passes `--locked`.
- No `git = "..."` dependencies — everything resolves through `crates.io` or workspace `path =`.
- `build.rs` is absent. The version comes from `env!("CARGO_PKG_VERSION")`, sourced from `[workspace.package].version`, unless the build sets `BAIRELAY_VERSION`; the nightly workflow sets it to `<version>+nightly-<commit>`.
- No build time, hostname or username is embedded. Every `SystemTime::now()` / `OffsetDateTime::now_utc()` in the tree is runtime.
- `[profile.release]` sets `strip = "symbols"`. The release workflow additionally exports `RUSTFLAGS=--remap-path-prefix=...` to rewrite the cargo registry + workspace paths that otherwise leak into panic strings. Cargo's `trim-paths` profile key, stable since 1.101, could replace it.
