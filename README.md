# Bairelay

[![codecov](https://codecov.io/github/mgc8/bairelay/graph/badge.svg?token=BUUBTI4K5E)](https://codecov.io/github/mgc8/bairelay)

A pure-Rust bridge between Reolink cameras, **battery** first, mains-powered too (proprietary "Baichuan" protocol on TCP/9000) and standard RTSP / MQTT, with a local replacement for Reolink's wake-up cloud and motion-push channel.

## Acknowledgements

Bairelay stands on the shoulders of [Neolink](https://github.com/QuantumEntangledAndy/neolink), the project that originally reverse-engineered the Baichuan protocol and proved that a local-only alternative to Reolink's cloud was possible. Enormous thanks to:

- **[thirtythreeforty](https://github.com/thirtythreeforty/neolink)** — original author, who did the bulk of the protocol reverse-engineering and shipped the first working RTSP bridge.
- **[QuantumEntangledAndy](https://github.com/QuantumEntangledAndy/neolink)** — long-term maintainer of the active fork, who added MQTT, motion detection, paused streams, and the deeper battery-camera support that bairelay builds on.

Without their multi-year work this project would not exist. The vendored `bairelay_neolink_core` crate is a modernised descendant of their codebase under the same AGPL-3.0 license.

Thanks also to [apocaliss92](https://github.com/apocaliss92) for [nodelink-js](https://github.com/apocaliss92/nodelink-js) (MIT), whose reverse-engineered Baichuan documentation informs the status-LED `ledCtrl` decoding, the cmd 33 alarm event tokens, and the HaCfg webhook.

This project's development made use of **AI agentic coding**, especially for test generation, packet capture analysis, and reverse-engineering tasks against pcap dumps of camera ↔ cloud traffic. The protocol work itself is grounded in public reverse-engineering of cameras the operator owns; no Reolink code, firmware, or proprietary documentation was used.

---

## What is Bairelay?

Bairelay is a small daemon that acts as a proxy between Reolink IP cameras and standard RTSP / MQTT clients. Some Reolink cameras — the **battery line** in particular — do not implement ONVIF or RTSP and instead use a proprietary "Baichuan" protocol on TCP/9000, only compatible with Reolink's own apps and NVRs. Bairelay lets you use NVR software (Frigate-adjacent setups, Shinobi, Blue Iris, Synology Surveillance Station) and Home Assistant to consume video from these cameras directly. The Reolink NVR is not required, and the cameras are unmodified.

Your client connects to bairelay; bairelay maintains the Baichuan session with the camera and re-packages the H.264 / H.265 video and AAC / G.711 audio as RTP-over-RTSP (or RTSPS).

### Supported cameras

Bairelay's primary design target is **Reolink battery cameras** — the Argus 3 / Eco / 4, Argus PT, Argus Track, Argus Altas, etc. These are the cameras that:

1. Speak Baichuan only (no native RTSP).
2. Sleep aggressively to preserve battery and need to be woken on demand.
3. Push motion alerts via a cloud channel rather than a LAN broadcast.

**Battery-powered doorbells** (Reolink battery Video Doorbell class) are in scope for their event surface (doorbell press, AI objects: person, vehicle, animal, face, package), published to MQTT and Home Assistant. Presses and AI objects arrive on the camera's alarm push, which bairelay sees only while it holds a connected session: a press during a session publishes and extends the existing wake hold, and a press on a sleeping battery doorbell reaches bairelay through its [webhook](#battery-doorbell-webhook), or through the [push listener](#push-listener-tcp443), as a motion edge.

**Mains-powered cameras** (PoE, wired, or WiFi on a power adapter) work too. Many of them also offer native RTSP, but bairelay gives them the same MQTT / Home Assistant surface and one config for a mixed fleet. Bairelay reads the power source from the camera's Support XML at connect (`battery` field) and picks defaults to match; set `power = "battery"` or `power = "mains"` per camera to skip detection. A mains camera stays connected (no idle disconnect), uses a 200 ms stream buffer, skips gap bridging in favour of a stall restart, has shorter stream-start timeouts, gets no battery poller or battery entity, and with an `address` set is searched by its `uid` on the local network only, so a PoE camera that is down never falls back to the Reolink relay. See [Key recommended defaults](#from-scratch-config) for the table.

---

## Why bairelay exists

Bairelay is best thought of as a **continuation of Neolink** rather than a fork. Neolink's use case and bairelay's overlap, but bairelay's tighter scope (battery cameras first) lets it commit to a few decisions Neolink can't:

- **Pure Rust, no GStreamer.** Neolink shells out to GStreamer for RTSP serving and codec handling. Bairelay implements the RTSP server, the H.264 / H.265 / AAC / G.711 RTP packetisers, the SDP generator, and the ADPCM → G.711 transcoder in-process. There is no native dependency to install, and the release archives for Linux are static musl binaries.
- **Stable, jitter-free streaming.** The camera delivers video in bursty GOPs (a ~900 ms burst, then ~1.1 s of silence). Bairelay's video pacer holds a 1.5 s pre-buffer for battery cameras (per-camera `stream_latency_ms`; 200 ms for mains) and emits at the codec's natural cadence, so receivers never see underruns. The audio pacer does the same for AAC / G.711, eliminating the periodic A-V hitches you'd otherwise see every few seconds.
- **First-class Home Assistant integration.** Retained MQTT discovery payloads for camera, motion, floodlight, LED, IR, PTZ, battery, and siren entities; preview JPEGs with state overlays (`SLEEPING`, `CONNECTING`); the HA-specific quirks (HEVC parameter-set stripping for go2rtc compatibility, ffmpeg DTS handling) are baked in.
- **Fully local operation.** Bairelay ships its own UDP wake server and its own TCP push listener that — with a small DNS redirect on the operator's LAN — completely replace Reolink's `p2p*.reolink.com` and `pushx.reolink.com` cloud surfaces. Cameras can be firewalled off the public internet and still work end-to-end.

If you are running only wired Reolink cameras and their native RTSP and HA integration already cover you, bairelay adds little. If you are running Argus battery cameras, or a mix of battery and PoE cameras, and tired of fighting GStreamer, sleeping cameras, and Reolink's cloud, this is the tool.

---

## Release binaries

This fork publishes nightly binaries only. Every push to `main` replaces the files of its [nightly pre-release](https://github.com/janost/bairelay/releases/tag/nightly): `bairelay-nightly-x86_64-debian13.tar.gz` for Debian 13 (or another distribution with glibc 2.41 or newer) and `bairelay-nightly-x86_64-windows.zip`. For other systems, [build from source](#build-from-source).

The [releases of mgc8/bairelay](https://github.com/mgc8/bairelay/releases) are upstream's and do not contain the changes of this fork. Their targets in the v1 release matrix:

| Archive suffix              | Format    | Notes                            |
|-----------------------------|-----------|----------------------------------|
| `x86_64-linux`              | `.tar.gz` | static musl, glibc-independent   |
| `aarch64-linux`             | `.tar.gz` | Pi 4/5, aarch64 NAS              |
| `aarch64-apple-darwin`      | `.tar.gz` | Apple Silicon (M-series)         |
| `x86_64-pc-windows-msvc`    | `.zip`    |                                  |

Releases are not codesigned. macOS / Windows will refuse to run the binary on first launch; the one-time unblock is below.

### Linux

```bash
tar -xzf bairelay-vX.Y.Z-x86_64-linux.tar.gz
cd bairelay-vX.Y.Z-x86_64-linux
./bairelay --help
```

Static musl binaries — run on any modern distribution (glibc or musl), no system dependencies. Move `bairelay` to `~/bin`, `/usr/local/bin`, or wherever your service manager expects it.

### macOS

```bash
tar -xzf bairelay-vX.Y.Z-aarch64-apple-darwin.tar.gz
cd bairelay-vX.Y.Z-aarch64-apple-darwin
xattr -d com.apple.quarantine bairelay
./bairelay --help
```

The `xattr -d` line clears the quarantine flag macOS adds to downloaded files; without it Gatekeeper blocks the unsigned binary with "cannot be opened because the developer cannot be verified". Apple Silicon (M-series) only — Intel Macs need to build from source.

### Windows

Extract the `.zip` and launch `bairelay.exe` from PowerShell or `cmd`. On first launch SmartScreen blocks the unsigned executable — click **More info** → **Run anyway**. Alternatively: right-click `bairelay.exe` → Properties → tick **Unblock** before launching.

Running as a Windows service is not packaged; use Task Scheduler or run interactively.

---

## Build and install

### Prerequisites

- A current stable Rust toolchain (1.101+). Distro-packaged rustc is often too old for the workspace tests; install via [rustup](https://rustup.rs/) for the smoothest path.
- A C toolchain for `aws-lc-rs` (the rustls crypto provider) — `build-essential` on Debian / Ubuntu, Xcode Command Line Tools on macOS, MSVC build tools on Windows.
- That's it. No GStreamer. No OpenSSL. No system MQTT library.

### Build from source

```bash
git clone https://github.com/janost/bairelay
cd bairelay
cargo build --release
```

The binary lands at `target/release/bairelay`. Copy it wherever you run services from (`~/bin`, `/usr/local/bin`, a systemd unit's `ExecStart`, a Docker image — your choice).

### Install as a Home Assistant App

On a Home Assistant OS or Supervised installation (HA 2026.2+ — add-ons were renamed to apps):

1. Settings → Apps → **Install app** (bottom-right) → ⋮ (top-right) → Repositories.
2. Paste `https://github.com/mgc8/bairelay` → Add.
3. Install the **Bairelay** app that appears in the list.
4. Configuration tab → set `topic_prefix` (default `bairelay`) and add one entry per camera (`name`, one of `address` or `uid`, `username`, `password`).
5. Start. Advanced settings (TLS, wake server, push listener, per-camera floodlight / PIR / pause) live in a `/config/bairelay/config.toml` overlay — see the app's Documentation tab.

The app takes the broker from the **Mosquitto broker** app; for another one, set `broker_addr` under `[mqtt]` in the overlay. The app is published per-arch at `ghcr.io/mgc8/bairelay-hassio-{amd64,aarch64}` on every release; HA Container / Core installations without the Supervisor must use the cargo-build path above.

The published app is upstream's and does not contain the changes of this fork. To build the app image with this fork's code, run in the root of the repository:

```bash
docker build -f hassio/bairelay/Dockerfile.local -t bairelay-hassio .
```

### Run

```bash
bairelay -c config.toml mqtt-rtsp      # MQTT bridge + RTSP server (typical)
bairelay -c config.toml rtsp           # RTSP server only
bairelay -c config.toml mqtt           # MQTT bridge only
```

Logs go to stderr; redirect or capture via your service manager. `RUST_LOG=bairelay=debug` or `-v / -vv / -vvv` raises verbosity.

### Stream addresses

`<camera>` is the `name` from the config, with the same upper and lower case:

- `rtsp://<host>:8554/<camera>` is the main stream.
- `rtsp://<host>:8554/<camera>/sub` is the low-resolution stream.
- `rtsp://<host>:8554/<camera>/extern` is the one between the two, on cameras that have it.

With `[[users]]` in the config, put the login into the address: `rtsp://user:password@<host>:8554/<camera>`. With a `certificate`, the same paths are at `rtsps://<host>:8555/<camera>`.

### Platform support

Bairelay's primary targets are Linux and macOS — CI runs on Linux for every push and on macOS once a day. Windows is a secondary target: the workspace builds and the architecture is platform-agnostic, but no CI runner tests it, so use at your own risk. The wake-server and push-listener features bind privileged-ish ports (UDP 9999, UDP 58200, TCP 443 for push) — on Linux you'll either run as root, grant `CAP_NET_BIND_SERVICE`, or rebind the push listener to a non-privileged port and have your firewall NAT 443 to it.

---

## Configuration

Bairelay's config file is TOML. Start from `sample_config.toml` in the repo root — every defaultable option is shown commented out with its default value.

A camera's `address` is an IP or hostname with an optional port (`192.168.1.187`, `cam1.lan:9000`, `[::1]:9000`). Hostnames are resolved on every connect attempt, so DNS or DHCP changes are picked up. Scoped IPv6 (`fe80::1%eth0`) and an empty port (`192.168.1.187:`) are rejected at startup and by `check-config`.

Give a camera an `address`, a `uid`, or both. A battery camera needs its `uid`: bairelay cannot wake it by address. The uid is on the camera's sticker and in the Reolink app under Device Info.

### Migrating from Neolink

Bairelay's config is **a deliberate near-superset of Neolink's** so existing configs mostly drop in. To migrate:

1. **Set the topic prefix.** Neolink publishes under `neolink/`; bairelay defaults to `bairelay/`. To keep your existing HA automations and topic subscriptions working, add this to the `[mqtt]` section:

   ```toml
   [mqtt]
   broker_addr = "192.168.1.10"
   topic_prefix = "neolink"
   ```

   You can also rename it to anything else later — `[A-Za-z0-9_-]+`. Each bairelay on the same broker needs a `topic_prefix` of its own.

2. **Power source decides the defaults.** Bairelay detects battery vs mains per camera (or takes `power = "battery" | "mains"`) and sets `idle_disconnect`, `stream_latency_ms`, `[cameras.pause] bridge_gaps`, `[cameras.mqtt] preview_update` and `stream_prune_grace_secs` from it when they are unset. Wired cameras can stay in the config; an explicit value always wins.

3. **`[cameras.pause]` semantics simplified.** Neolink had `on_motion`, `on_client`, `on_disconnect`, `motion_timeout`, and `mode` knobs. Bairelay treats the battery lifecycle as a single concern: the camera is woken on demand (RTSP client connect, MQTT command, motion push) and sleeps some seconds after its last use. The old fields are still **accepted with a startup warning** so you don't have to edit configs urgently — they simply have no effect. The replacement knobs are:

   ```toml
   [[cameras]]
   name = "driveway"
   idle_disconnect = true                   # default for detected battery cams
   idle_disconnect_timeout_secs = 45        # awake after the last viewer (default 45 s)
   ```

   `pause.timeout` is still honoured as a soft alias for `idle_disconnect_timeout_secs` if you'd rather not edit.

4. **`update_time` and `print_format` are gone.** Use `bairelay set-time <camera>` and `--dump-bcmedia <dir>` instead. `debug = true` still works per camera: it dumps decrypted protocol payloads at trace level, including credential hashes.

5. **Strict config parsing.** Bairelay's config structs use `#[serde(deny_unknown_fields)]` — typos in keys will cause startup to fail loudly with a pointer to the bad key. This is intentional; silent drops are how stale configs survive.

6. **MQTT discovery is now top-level.** Neolink puts `[cameras.mqtt.discovery]` per camera; bairelay puts `[mqtt.discovery]` at the top level and emits per-camera discovery payloads automatically:

   ```toml
   [mqtt]
   broker_addr = "192.168.1.10"

   [mqtt.discovery]
   topic = "homeassistant"
   ```

7. **Talk (two-way audio) plays WAV files only.** `bairelay talk <camera> --file <wav> [--volume <gain>]` replaces `neolink talk --file-path`. The input must be a 16-bit PCM WAV of at most 60 s and 48 kHz (stereo input is downmixed, other rates are resampled linearly); there is no GStreamer, so there is no microphone source and no other container or codec. Over MQTT, publish an absolute host path to `<prefix>/<cam>/control/talk`; progress appears on `<prefix>/<cam>/status/talk` as `playing`, then `done` or `error: <code>`, where the code is one of `disabled`, `not_found`, `not_a_file`, `outside_talk_dir`, `decode`, `timeout`, `busy` or `camera` (no path or OS text is published).

   **Trust:** the payload is a path on the bairelay host, so MQTT talk is off until you set the top-level `talk_dir = "/srv/bairelay/talk"` (an absolute path to an existing directory); until then `control/talk` replies `error: disabled`. Paths must lie under `talk_dir` by name, with no `..`; anything else is `outside_talk_dir` before any file is touched, and a symlink that resolves out of `talk_dir` is reported as `not_found`. Anyone who can write inside `talk_dir` can still race the resolve-then-open check with a symlink swap, so keep it writable only by trusted users. `talk_dir` does not restrict the `talk` CLI.

   The `TalkConfig` comes from an optional `[cameras.talk_config]` table, else the camera's `TalkAbility` reply (5 s timeout), else the Reolink ADPCM defaults. **A battery doorbell needs a `[cameras.talk_config]` table, even an empty one:** it neither answers `TalkAbility` nor advertises the `two_way_audio` ability, and without the table that ability check refuses talk. With the table, bairelay skips the query and the check. `check-config` validates the table (`audio_type = "adpcm"`, `sample_rate > 0`, `length_per_encoder >= 120` with `length_per_encoder / 2` a multiple of 4):

   ```toml
   [[cameras]]
   name = "doorbell"

   [cameras.talk_config]   # every field optional; these are the defaults
   duplex = "FDX"
   audio_stream_mode = "followVideoStream"
   audio_type = "adpcm"
   sample_rate = 16000
   sample_precision = 16
   length_per_encoder = 1024
   sound_track = "mono"
   ```

8. **Camera names have no spaces.** The name is part of the RTSP path and the MQTT topics, so rename for example `storage shed` to `storage_shed`; `[A-Za-z0-9_-]` is allowed.

9. **`enable_floodlight` is off by default.** In Neolink it is on. Set `enable_floodlight = true` under `[cameras.mqtt]` for each camera that has a floodlight.

### From-scratch config

Minimum viable config for a single camera with MQTT + RTSP:

```toml
bind = "0.0.0.0"

[mqtt]
broker_addr = "192.168.1.10"
port = 1883
credentials = ["mqtt-user", "mqtt-password"]
topic_prefix = "bairelay"

[mqtt.discovery]
topic = "homeassistant"

[[cameras]]
name = "driveway"
username = "admin"
password = "camera-password"
uid = "ABCDEF0123456789"
# power = "auto"   # auto | battery | mains; auto reads the camera's Support XML
```

Key recommended defaults and why. Several follow the camera's power source when unset (`power`, detected or configured); an explicit value always wins:

| Unset field | battery | mains | unknown (not yet detected) |
|---|---|---|---|
| `idle_disconnect` | `true` | `false` | `false` |
| `stream_latency_ms` | `1500` | `200` | `1500` |
| `[cameras.pause] bridge_gaps` | `true` | `false` | `true` |
| `[cameras.mqtt] preview_update` | `30000` | `2000` | `30000` |
| `stream_prune_grace_secs` (top level, one value for all cameras) | `10` | `30` | `10` |
| `start_video` / SETUP wait for connect / first SDP | 30 / 30 / 15 s | 10 / 10 / 5 s | 30 / 30 / 15 s |
| battery poller + HA battery entity | yes | no (entity retracted) | no (an entity from before is left alone) |
| UID discovery when `address` is set | fallback | fallback, on the local network only (none with `discovery = "cloud"`) | fallback |


- **`bind = "0.0.0.0"`** — listen on all interfaces; `"::"` does the same for IPv4 and IPv6. The advertise IP for the wake server is computed per peer at runtime, so you don't have to nail the LAN address.
- **`bind_port = 8554`** — RTSP standard. Plain RTSP. If you set `certificate`, TLS RTSP gets a parallel listener on `tls_bind_port = 8555`.
- **`power = "auto"`** — detect battery vs mains from the camera's Support XML at connect; the `Connected` log line shows the result (`power`, `power_from`, `support_battery`). When the camera refuses the question at first, the line `The camera answered the Support request` shows it some seconds later. Set `battery` or `mains` when detection reports `unknown`; bairelay asks for it with a warning, because such a camera is never sent to sleep and its battery level is not read. Before the first detection a camera counts as unknown, so a battery camera is connected once (the startup wake), detected, and parks from the next session on.
- **`idle_disconnect`** — on for battery cams, so they sleep; off for mains. With it off, bairelay holds the Baichuan session open and a battery camera never enters its low-power state. After a start bairelay first connects every camera once, and looks for one that it does not find again after 2 to 60 s. With `power = "battery"` or `idle_disconnect = true` a camera that refuses the login, or gives no answer to it in five tries, is then left asleep until a viewer, an MQTT command, a push or a restart needs it, and the log says so. With an unknown power source it is tried again after 5 to 30 min, or after 2 to 60 s without an answer, which wakes a battery camera each time. After a refused login no request brings the next try before these 5 to 30 min are over, because more tries can lock the account; a restart does.
- **`idle_disconnect_timeout_secs = 45`** — how long the camera stays awake after the last RTSP client disconnects. Lower means faster sleep but more wake-up latency on the next connect; higher is the opposite. 30–60 s is the practical band. Other uses need less: 15 s after an MQTT command, a query or a talk clip, and 5 s after motion, a push, a webhook or `control/wakeup`, once their own hold has ended. A value below that shortens these too.
- **`stream_prune_grace_secs`** — how long the camera goes on streaming after the last viewer has left. A viewer who comes back in this time needs no new stream start; each second costs a battery camera one more second of video.
- **`stream_latency_ms`** — how long the pacers buffer before a stream starts playing, and so the latency bairelay adds. Battery cams send video in bursts with ~1.1 s gaps and need 1500; mains cams stream steadily and default to 200. `0` turns pacing off; at most 5000. Audio uses the same value capped at 500 ms.
- **`[cameras.pause] bridge_gaps`** — on for battery cams: a silent camera is covered with the last frame. Off for mains: instead, a stream with no video for 30 s is ended so clients reconnect to a fresh one, at most 3 times a minute per camera.
- **`gap_threshold_secs = 3.0`** (per-camera, in `[cameras.pause]`) — the placeholder/bridging trigger when the upstream stalls. Sub streams with a naturally low fps may need this raised. Default is fine for main streams. Keep it above `stream_latency_ms`, or the sound stops while the picture still moves.
- **`[mqtt.discovery] features`** — unset, Home Assistant gets every entity that `[cameras.mqtt]` turns on (`enable_floodlight` and `enable_pir` are off by default). Bairelay omits those for hardware it detects as absent (PTZ, status LED, IR, AI, doorbell) and keeps them when detection is inconclusive. Set the list only to restrict them, to any of `floodlight`, `camera`, `motion`, `led`, `ir`, `reboot`, `pt`, `pt_preset`, `battery`, `siren`, `pir`, `ai` and `doorbell`. The entities of a feature that you drop disappear at the next connect of the camera.

### Discovery modes

`discovery` says how bairelay looks for a camera by its `uid`. It tries all ways of the mode side by side, the relay with half a second of delay, and uses the first that answers. The `Connected` log line names that way as `path`.

| `discovery` | How the camera is found | What reaches Reolink's servers |
|---|---|---|
| `local` | broadcast on the local network, and a packet to the `address` | nothing |
| `remote` | as `local`, or Reolink's servers wake the camera and exchange the addresses: bairelay connects to the camera, or the camera to bairelay | the search |
| `map` | as `remote`, or the camera connects to bairelay over the internet | the search |
| `relay` (default) | as `map`, or through Reolink's relay | the search, and the video when it takes the relay |
| `cellular` | only what `map` and `relay` add, for cameras on a mobile network | as `relay` |
| `cloud` | as `relay`, for a [camera bound to a Reolink account](#cloud-account-device-cameras) | as `relay`, and the account login |

- **A configured `address` comes first in every mode**, over TCP. The search by `uid` starts only when that fails.
- **Mains cameras with an `address`** are searched on the local network only, whatever the mode, and a camera found there is asked over TCP once more. With `discovery = "cloud"` there is no search. This needs the power source, which bairelay detects at the first connect and a one-shot command never does: set `power = "mains"` to have it always.
- **To keep bairelay off Reolink's servers**, set `discovery = "local"`, or redirect `p2p*.reolink.com` to the [wake server](#wake-server-udp), also for the host that runs bairelay. The login of a `cloud` camera still goes to Reolink. A sleeping battery camera does not answer a local search: it needs the wake server and a mode other than `local`. The camera itself also talks to Reolink's servers, which only the redirect or a firewall stops.

### Camera names and how they appear in MQTT / Home Assistant

Camera names (`name = "..."` in `[[cameras]]`) are restricted to `[A-Za-z0-9_-]+` so they're safe in MQTT topics, HA unique IDs, and URL paths. The name flows into three different places, with one transform along the way:

- **MQTT topic paths** — verbatim. `name = "front_door"` publishes to `bairelay/front_door/status/...`; `name = "Front-Door"` publishes to `bairelay/Front-Door/status/...`. Topics are case-sensitive.
- **HA `unique_id` / device identifier** — verbatim, joined with the topic prefix and a per-entity suffix using `_`. `name = "front_door"` produces `bairelay_front_door_floodlight` etc. These are stable across renames in the HA UI; never edit the camera name once Home Assistant has discovered the device or you'll orphan the existing entity history. After you remove or rename a camera, delete its device on the device page of Home Assistant.
- **HA display labels** (the friendly name shown on dashboards) — title-cased. `_` and `-` are treated as word separators and replaced with a space; the first character of each word is uppercased; **embedded caps are preserved** so an operator-chosen casing is not flattened. Examples:

  | Camera name   | HA display label   |
  |---------------|--------------------|
  | `front_door`  | `Front Door`       |
  | `front-door`  | `Front Door`       |
  | `MyCamera`    | `MyCamera`         |
  | `4K_Terrace`  | `4K Terrace`       |
  | `IPCam-front` | `IPCam Front`      |
  | `frontdoor`   | `Frontdoor`        |

  The label names the HA device. Each entity's `name` is only its feature label (`Floodlight`, `Battery`, `PIR`, ...); HA prefixes the device name, so dashboards show `Front Door Floodlight`, `Front Door Battery`, and new entity IDs come out as `light.front_door_floodlight`.

HA fixes an entity's ID the first time it sees the entity, so existing installs keep theirs; a name you set in the HA UI wins over bairelay's.

### TLS (RTSPS)

Set `certificate = "/path/to/fullchain-and-key.pem"` at the top level to enable parallel RTSPS on `tls_bind_port` (default 8555). Plain RTSP keeps running on `bind_port`; set `bind_port = 0` for TLS-only. `tls_client_auth = "none" | "request" | "require"` gates client-cert mTLS, with `tls_client_ca` pointing at the CA bundle. It protects only `tls_bind_port`: without `[[users]]`, the plain port shows every camera to anyone, so set `bind_port = 0` or add users. RTSPS carries the media only inside the TLS connection: a player that asks for UDP is refused and has to use TCP.

Bairelay reads the certificate at startup: after a renewal, write the combined PEM again and restart bairelay.

`tests/scripts/gen-test-certs.sh` produces a self-signed CA + leaf for local testing.

### TLS to the MQTT broker

Set `tls = true` in `[mqtt]` to connect over TLS (port is usually 8883). By default the broker's certificate is verified against the operating system's CA store, which suits a broker with a publicly-signed certificate. For a private CA, set `ca` to its certificate instead (`ca` on its own also turns TLS on; `tls = false` next to `ca` is rejected). For mutual TLS add `client_auth = ["client.pem", "client.key"]`. `ca` and `client_auth` each take a file path (as in Neolink) or the PEM text itself inline. All of it is loaded and checked at startup and by `bairelay check-config`, so a wrong path, a bad certificate or a certificate/key mismatch fails immediately rather than at every broker connect. After you renew one of these files, restart bairelay.

### Security defaults you should know about

Bairelay assumes a **trusted LAN** as its deployment context. That assumption shows up in a few places worth calling out:

- **RTSP authentication is opt-in.** Without a `[[users]]` block, the RTSP server accepts anonymous connections. Add a `[[users]]` with name + pass (and optional per-camera `permitted_users` allow-list) to require Digest / Basic auth. Digest enforces a 5-minute nonce TTL and binds the digest to the camera and stream of the request; Digest accepts both the `qop=auth` form and the RFC 2069 no-qop form that VLC/openRTSP (live555) send. Basic is only offered in the challenge on the TLS port; a client that sends Basic unprompted over plain TCP is still accepted, but its password crosses the network in cleartext.
- **Push listener trusts source IP.** Any TCP connection from a known camera's IP (wake-server registry or the camera's `address`) is treated as motion, unless several cameras share that IP. This is correct on a trusted LAN behind NAT, and the listener refuses to start when it has no way to match a camera: `[wake_server]` disabled and no camera with an `address`.
- **Cloud cameras are not verified.** Anyone on the camera's network can pose as a camera with `discovery = "cloud"` and get a short-lived access token for it; see [Gotchas and limitations](docs/cloud-account.md#gotchas-and-limitations).

### Cloud ("account device") cameras

A camera added to a Reolink account stops accepting local-password logins and demands Reolink's cloud-signed **sigV3** login. Bairelay supports this, but it's **discouraged**: it makes a local-only bridge depend on Reolink's cloud (internet needed for the first connect and each time the short-lived token has expired, a token Reolink can revoke, no fallback if the API changes). **Prefer unbinding the camera from the Reolink account** so it logs in with a normal local password.

If you can't unbind, put the account credentials once at the top level and mark each cloud camera `discovery = "cloud"` (no per-camera `password` needed — the cloud token authenticates it):

```toml
cloud_account  = "you@example.com"
cloud_password = "your-reolink-password"

[[cameras]]
name      = "backyard"
uid       = "ABCDEF0123456789"
username  = "admin"
discovery = "cloud"
```

If the login errors out with `8208 "the extra identification is required"`, run the one-time per-host authorisation:

```bash
bairelay cloud-authorise
```

This will prompt Reolink to send an authorisation code (emailed code by default; `--method totp` / `--method backup_code` also work) and afterwards will store a long-lived credential beside the config (`config-cloud-auth.json`) so the host connects headlessly afterwards. Bairelay reads that file at start, so restart it.

More details can be found in the documentation under [`docs/cloud-account.md`](docs/cloud-account.md).

### Battery doorbell webhook

On firmware with HaCfg support, a sleeping battery doorbell can POST its wake reason to bairelay, so a button press publishes `status/doorbell` `press` instead of a bare motion edge. The listener needs `[mqtt]`. `bairelay webhook <camera>` shows whether the camera supports it.

```toml
[webhook]
enable = true

[[cameras]]
name = "front_door"
webhook = true
```

Arming replaces any other webhook URL on the doorbell, such as Home Assistant's Reolink integration's. The webhook is plain HTTP on the LAN, protected by a random per-camera token and a source-IP check.

---

## Command-line usage

Bairelay has three **service modes** (long-running), several **camera commands** (one-shot), and two **utility commands** (`check-config` and `cloud-authorise`). `bairelay --help` lists them all, `bairelay <command> --help` shows the arguments of one.

Every camera command takes a camera name (matched against `[[cameras]]` in the config) and exits with a coarse exit code: 0 success, 1 generic, 2 usage, 3 config, 4 connection / auth, 5 protocol, 6 unsupported (`MissingAbility`), 130 interrupted (Ctrl+C / SIGTERM) — so shell scripts can branch without parsing stdout.

Add `--json` to any read command for machine-readable output; `-v` / `-vv` / `-vvv` raises `RUST_LOG` (info → debug → trace). `-c` / `--config` is global and accepted before or after the subcommand (`bairelay -c cfg.toml <cmd>` and `bairelay <cmd> -c cfg.toml` are equivalent).

`check-config` runs the checks of a `mqtt-rtsp` start: it parses + validates the TOML, loads the certificates, prints the same warnings, and exits 0 (OK), 2 (file missing), or 3 (parse / validate failure) without ever touching a camera. Use it in CI, Ansible pre-task hooks, or `systemctl` `ExecStartPre` to fail fast on bad configs.

### Examples

```bash
# Run the bridge:
bairelay -c /etc/bairelay/config.toml mqtt-rtsp

# Capture a JPEG snapshot:
bairelay snapshot driveway -f /tmp/driveway.jpg

# Raw H.264/H.265 first I-frame (decode with `ffmpeg -i - -vframes 1 out.jpg`):
bairelay snapshot driveway --use-stream-raw -f /tmp/driveway.h265

# Battery status:
bairelay battery driveway --json

# Reboot:
bairelay reboot driveway

# PTZ:
bairelay ptz driveway control 32 left            # move left for amount/speed s (speed 32), then stop
bairelay ptz driveway preset                     # list presets
bairelay ptz driveway preset 0                   # go to preset 0
bairelay ptz driveway assign 1 "Front gate"      # save current pos as preset 1
bairelay ptz driveway zoom 0.5                   # zoom level (0.0–1.0)
bairelay presets driveway                        # shorthand for `ptz preset`

# Manage camera user accounts:
bairelay users driveway                          # list (default action)
bairelay users driveway add operator user        # prompted for password on TTY
bairelay users driveway delete operator

# Sync the camera clock to host (carries local TZ offset):
bairelay set-time driveway

# Toggle the floodlight (held 30 s on `on`):
bairelay floodlight driveway on
bairelay floodlight driveway off

# Dump abilityInfo for `MissingAbility` debugging:
bairelay abilities driveway --json

# Wake a sleeping battery camera for 5 minutes via MQTT:
mosquitto_pub -h <broker> -u <user> -P <pw> \
  -t "bairelay/driveway/control/wakeup" -m 5

# Validate config without connecting to any camera:
bairelay -c /etc/bairelay/config.toml check-config
bairelay -c /etc/bairelay/config.toml check-config --json   # CI-friendly
```

[MQTT topics](docs/architecture.md#mqtt-topics) lists every topic with its payload and reply. They follow Neolink's shape closely; existing automations move over by changing only the `topic_prefix`.

---

## Local cloud replacements (experimental)

Bairelay can replace **two** Reolink cloud surfaces locally. Both are opt-in and both depend on the operator redirecting DNS for specific Reolink hostnames at the LAN resolver — bairelay does not modify the camera or its firmware. If your firmware updates change the protocol or hostnames, **expect breakage** until bairelay catches up. These features are inherently cat-and-mouse with Reolink and are explicitly experimental.

The full wire-level reverse-engineering is in `docs/cloud-interception.md` (Part I: wake server, Part II: push listener). The summary below is what you need to operate, not a protocol reference.

### Wake server (UDP)

Reolink's app finds a sleeping camera via `p2p*.reolink.com` (UDP 9999 / 58200). Bairelay's `bairelay_wake_server` crate impersonates that cloud locally:

```toml
[wake_server]
enable = true
```

**What you have to do**: redirect DNS for `p2p.reolink.com` and all subsequent `p2p*.reolink.com` (any subdomain matching the wildcard) to bairelay's bind address on your LAN. This is a single rule on a Pi-hole / AdGuard / unbound / pfSense — *not* `/etc/hosts` on the bairelay box (the camera consults the LAN resolver).

After **every** DNS rule change, verify the rewrite from a different device on the same network — not from the resolver host itself, since some resolvers don't apply their own rewrites locally. Use `dig p2p.reolink.com @<resolver-ip>` or `host p2p.reolink.com <resolver-ip>` and confirm the answer is bairelay's LAN address. Then **reboot the cameras**: Reolink firmware caches DNS aggressively, so a running camera will keep talking to the real cloud unless power-cycled. A quick `bairelay reboot <camera>` (over the existing Baichuan session) is the easiest way; failing that, use the official app to force a reboot.

With that in place:

- Cameras boot, query the (fake) cloud, get our register address.
- Cameras send heartbeats to bairelay every ~10 s.
- When bairelay (or another LAN client) wants to wake a camera, it asks our wake server, which fires a 10-packet UDP burst at the camera. The camera wakes within seconds. Wake requests that arrive while a burst to that camera is running share it.
- Only cameras with a `uid` in `[[cameras]]` are served. Queries and heartbeats carrying any other UID are dropped, so set `uid` on every camera the wake server should handle.
- Operators see one INFO log line per camera registration / staleness eviction, one when a wake request comes for a camera without a current heartbeat, and one for a camera that asks with a UID that is not in the config: check its `uid` for a typing error.

### Push listener (TCP/443)

Battery cameras report motion to `pushx.reolink.com:443` over TLS. The TLS leaf is cert-pinned, so we can't read the JSON body — but the **TCP connection attempt itself is the motion signal**. There is no other LAN-visible motion traffic from the camera.

```toml
[push_listener]
enable = true
push_listener_port = 443              # rebind if 443 is taken
motion_wake_hold_secs = 30
```

**What you have to do**: redirect DNS for `pushx.reolink.com` to bairelay. The camera connects, bairelay maps the peer IP to a camera (through the wake server's heartbeat registry, or failing that the camera whose `address` is that IP: the literal IP, or the IP its hostname resolved to on the last session), fires a `status/motion=on` MQTT publish (without `[mqtt]` the listener stays off), holds a wake-lock for `motion_wake_hold_secs`, and tears the socket. The TLS handshake never completes; the camera's retry state machine moves on within a few hundred milliseconds with no observable downstream effect.

The "real" `motion=off` arrives once bairelay reconnects in-session and the camera reports `MotionStatus::Stop` natively. The hold-window timeout is a fallback so HA never sticks on `on`.

### Caveats

- **Subject to firmware-induced breakage.** New firmware versions can change cert pinning (push), introduce new BcUdp variants (wake), or change the cadence/format of either. Bairelay's tests pin known-good shapes byte-for-byte but a future firmware revision could land before bairelay does.
- **DNS redirect is the operator's job.** Bairelay cannot redirect cloud traffic on its own — the camera consults whatever DNS resolver DHCP handed it.
- **Non-bypassable MITM is not on the table.** The TLS chain to `pushx` is leaf-pinned. Without a Reolink-signed leaf or modified firmware, the JSON body of motion events is unreachable.
- **Don't run the listener on a public IP.** The push listener accepts any TCP connection to port 443 with a registered peer-IP and treats it as motion. Behind NAT this is fine; on a public IP it's a free DDoS-as-motion vector.

---

## Troubleshooting and ergonomics

### Logs

Local-time timestamps, ANSI colours when stderr is a TTY (disabled when piped or `NO_COLOR` is set):

```text
2026-04-28 20:31:32  INFO bairelay: bairelay starting
2026-04-28 20:31:32  INFO bairelay: Loaded configuration cameras=2 config=config.toml
```

`RUST_LOG=bairelay=debug,bairelay_wake_server=debug` for protocol-level traces. `RUST_LOG=bairelay=trace` for everything.

### MQTT preview JPEGs

By default each camera's `status/preview` topic publishes a base64-encoded JPEG while the camera is awake: one as soon as it is connected, then one every 30 s, or every 2 s on mains power. `preview_update` in `[cameras.mqtt]` sets another interval, and `query/preview` asks for a new picture at once. A 4K picture has 1 to 2 MB, so a short interval costs a battery camera as much radio time as a video stream. Between sessions the last JPEG stays on the topic with a `SLEEPING` / `CONNECTING` overlay. Disable per-camera with `enable_preview = false` in `[cameras.mqtt]`; Home Assistant then has no picture entity for the camera, and `query/preview` still publishes one picture per request. Note: rumqttc defaults `max_packet_size` to 10 KiB — bairelay raises it to 16 MiB internally so 4K snapshots don't crash the connection.

### Build version

Bairelay's version is `[workspace.package].version` in the root `Cargo.toml`, exposed via `bairelay --version`; a nightly binary adds its commit, as in `X.Y.Z+nightly-abc1234`. Release cuts happen via `scripts/release.sh <version>` — it bumps the manifest, refreshes the lockfile, drafts a CHANGELOG entry, commits, tags `v<version>`, and pushes; the `release.yml` workflow then matrix-builds the binaries. Between releases every build of a given commit produces an identical binary — see `docs/architecture.md` § Reproducible builds.

### Test rig

- `tests/scripts/manual-verify.sh` drives ffprobe / ffmpeg / mpv / vlc / go2rtc against a live bairelay instance (install them first locally).
- `tests/scripts/ha-verify.sh` provisions Home Assistant entries via the WebSocket API and pulls snapshots end-to-end. Both are in the repo and run against a real camera on the LAN — see `docs/testing.md`.

---

## Development

### CI

Every push and pull request runs the workspace through GitHub Actions (`.github/workflows/ci.yml`):

- `cargo fmt --all --check` (rustfmt with hard tabs, see `rustfmt.toml`)
- `cargo clippy --all-targets -- -D warnings`
- `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`
- `cargo test` on Linux, and once a day on macOS
- `cargo tarpaulin` with `fail-under` set in `tarpaulin.toml`
- `hadolint/hadolint-action` on `hassio/bairelay/Dockerfile`
- `frenck/action-addon-linter` on `hassio/bairelay`

The same gates run locally:

```bash
cargo fmt --all
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo test
cargo tarpaulin
```

### Test inventory

The workspace ships thousands of tests across the four crates plus the binary. They split roughly into:

- **Unit tests** (most of the count) — pure-logic decision tables, parser round-trips, decision-table classification.
- **Integration tests** under each crate's `tests/` — RTSP end-to-end, TLS handshake, MQTT control parsing, BcMedia replay against captured fixtures, wake-server UDP loopback.
- **Property tests** via `proptest` — fuzz RTSP request / BcMedia / NAL whitelist / AAC ADTS / ADPCM block parsers with generated input. Contract: never panic, never hang.
- **Defensive regression tests** for every category of malformed input we've seen (oversize Content-Length, MQTT topic injection, RTSP URI traversal, auth header pathologies, cross-UID confusion).

### Benchmarks

`crates/rtsp/benches/` ships [criterion](https://crates.io/crates/criterion) benchmarks for the H.264 / H.265 RTP packetisers and the `LastFrameBuffer` read / write paths. Run with `cargo bench -p bairelay_rtsp`.

### Coding standards

- **Tabs, not spaces** for indentation. Enforced by `rustfmt.toml`.
- **DRY** — three similar lines is the threshold to refactor; two is fine.
- **No half-finished implementations** — the diff documents *what*, the commit body documents *why* and *how*.
- **Definition of done** = code review + lint clean + tests + relevant docs updated.

---

## Not yet implemented

A short, unordered, non-committed list of features bairelay does not have today but might grow into:

- Live two-way audio from a microphone (the `talk` command plays WAV files only).
- Multicast RTSP — extra transport for fan-out to many concurrent LAN viewers.
- Periodic background refresh of the PTZ preset cache (currently query-driven).
- On-board email notifications via the camera's built-in SMTP client.
- Anonymous-RTSP guardrails — startup warning + opt-in `allow_anonymous_rtsp` knob, plus an SDP cache so DESCRIBE on a sleeping camera doesn't acquire a wake-lock.
- Health / observability surfaces — Prometheus metrics, structured event log shipping, per-camera SLOs.

No timeline, but will prioritise if enough people show interest in a specific feature. The aim is to implement only what is necessary and prevent scope-creep.

---

## Disclaimer

This project is not affiliated with, endorsed by, sponsored by, or otherwise connected to Reolink in any way. "Reolink", "Argus", and other product names are trademarks of Reolink Innovation Inc. or their respective owners; their use here is purely descriptive. Bairelay is an independent, community-driven, open-source project created for **interoperability** with cameras the operator already owns. No proprietary code, firmware, signing keys, or internal documentation from Reolink is included or required. The protocol implementation is based exclusively on publicly available reverse-engineering of traffic between cameras and clients, and does not circumvent any technological protection measure — every authentication exchange is cooperative and uses credentials the operator already controls.

Bairelay is provided **"as is", without warranty of any kind** (see `LICENSE` for the AGPL-3.0 warranty and liability disclaimers). The operator is solely responsible for ensuring their use of the software is lawful in their jurisdiction, that they own or are authorised to administer every camera they connect to, and that enabling features such as DNS redirection, the local wake server, or the push-listener interception is consistent with whatever terms of service or contractual obligations apply to their devices. The authors accept no liability for misuse, regulatory consequences, or damage of any kind arising from the use of this software.

## License

Bairelay is free software, released under the **GNU Affero General Public License v3** — see `LICENSE`. This means that if you incorporate bairelay into a piece of software available over the network, you must offer that software's source code to your users.
