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

**Mains-powered cameras** (PoE, wired, or WiFi on a power adapter) work too. Many of them also offer native RTSP, but bairelay gives them the same MQTT / Home Assistant surface and one config for a mixed fleet. Bairelay reads the power source from the camera and picks the defaults to match, see the [table](#from-scratch-config). A mains camera stays connected.

---

## Why bairelay exists

Bairelay is best thought of as a **continuation of Neolink** rather than a fork. Neolink's use case and bairelay's overlap, but bairelay's tighter scope (battery cameras first) lets it commit to a few decisions Neolink can't:

- **Pure Rust, no GStreamer.** Neolink shells out to GStreamer for RTSP serving and codec handling. Bairelay implements the RTSP server, the H.264 / H.265 / AAC / G.711 RTP packetisers, the SDP generator, and the ADPCM → G.711 transcoder in-process. There is no native dependency to install.
- **Steady streaming.** A battery camera sends video in bursts: ~900 ms of data, then ~1.1 s of silence. Bairelay holds the stream back by 1.5 s (200 ms on mains power, see `stream_latency_ms`) and sends it at the frame rate, so that players do not stall in the pauses. The sound gets the same treatment.
- **Home Assistant integration.** MQTT discovery for the picture, motion, AI objects, doorbell presses, floodlight, LEDs, PIR, PTZ, battery, siren and reboot. The preview JPEG has a caption while the camera sleeps (`SLEEPING`, `CONNECTING`), and the video is sent in the form that Home Assistant's go2rtc can play.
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
tar -xzf bairelay-nightly-x86_64-debian13.tar.gz
cd bairelay-nightly
./bairelay --help
```

The upstream archives unpack the same way, into `bairelay-vX.Y.Z-x86_64-linux`. Move `bairelay` to `~/bin`, `/usr/local/bin`, or wherever your service manager expects it.

### macOS

Only upstream has a binary, for Apple Silicon; on an Intel Mac, build from source.

```bash
tar -xzf bairelay-vX.Y.Z-aarch64-apple-darwin.tar.gz
cd bairelay-vX.Y.Z-aarch64-apple-darwin
xattr -d com.apple.quarantine bairelay
./bairelay --help
```

The `xattr -d` line clears the quarantine flag macOS adds to downloaded files; without it Gatekeeper blocks the unsigned binary with "cannot be opened because the developer cannot be verified".

### Windows

Extract the `.zip` and launch `bairelay.exe` from PowerShell or `cmd`. On first launch SmartScreen blocks the unsigned executable — click **More info** → **Run anyway**. Alternatively: right-click `bairelay.exe` → Properties → tick **Unblock** before launching.

Running as a Windows service is not packaged; use Task Scheduler or run interactively.

---

## Build and install

### Prerequisites

- [rustup](https://rustup.rs/). It installs the Rust version that `rust-toolchain.toml` names; the one of your distribution is often too old.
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

On Home Assistant OS or a Supervised installation (2026.2 or newer, where add-ons are called apps), follow the [app's documentation](hassio/bairelay/DOCS.md#installation). Home Assistant Container and Core have no Supervisor and no apps: run the binary beside them.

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

[Logs](#logs) go to stderr.

### Stream addresses

`<camera>` is the `name` from the config, with the same upper and lower case:

- `rtsp://<host>:8554/<camera>` is the main stream.
- `rtsp://<host>:8554/<camera>/sub` is the low-resolution stream.
- `rtsp://<host>:8554/<camera>/extern` is the one between the two, on cameras that have it.

With `[[users]]` in the config, put the login into the address: `rtsp://user:password@<host>:8554/<camera>`. With a `certificate`, the same paths are at `rtsps://<host>:8555/<camera>`.

### Platform support

CI runs the tests on Linux for every push and on macOS once a day. Windows gets a nightly binary, but nothing tests it there.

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

   Any other name of `[A-Za-z0-9_-]+` works too. Each bairelay on the same broker needs a `topic_prefix` of its own.

2. **The power source decides the defaults**, see the [table](#from-scratch-config). Wired cameras can stay in the config, and a value that you set always wins.

3. **`[cameras.pause]` is simpler.** Bairelay wakes a battery camera on demand (RTSP client, MQTT command, motion push) and lets it sleep some seconds after the last use. `on_motion`, `on_client`, `on_disconnect`, `motion_timeout`, `mode` and `timeout` have no effect. In place of `timeout` set `idle_disconnect_timeout_secs` of the camera; a neolink value such as `2.1` is too short there, because each new viewer then has to wake the camera.

4. **Some keys have no effect any more**, for example `update_time` and `print_format`. Bairelay accepts them with a warning at start, which names the replacement where there is one: here `bairelay set-time <camera>` and `--dump-bcmedia <dir>`. `debug = true` still works per camera: it dumps decrypted protocol payloads at trace level, including credential hashes.

5. **Unknown keys are errors.** With a typing error in a key bairelay does not start, and the message names the line.

6. **MQTT discovery is global.** Neolink has `[cameras.mqtt.discovery]` for each camera, bairelay one `[mqtt.discovery]` for all:

   ```toml
   [mqtt]
   broker_addr = "192.168.1.10"

   [mqtt.discovery]
   topic = "homeassistant"
   ```

7. **Talk plays WAV files only**, see [Talk](#talk-two-way-audio). `--file-path` still works.

8. **Camera names have no spaces.** Rename for example `storage shed` to `storage_shed`, see [Camera names](#camera-names-and-how-they-appear-in-mqtt--home-assistant).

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

Several defaults follow the camera's power source (`power`, detected or configured). A value that you set always wins:

| Unset field | battery | mains | unknown (not yet detected) |
|---|---|---|---|
| `idle_disconnect` | `true` | `false` | `false` |
| `stream_latency_ms` | `1500` | `200` | `1500` |
| `[cameras.pause] bridge_gaps` | `true` | `false` | `true` |
| `[cameras.mqtt] preview_update` | `30000` | `2000` | `30000` |
| `stream_prune_grace_secs` (top level, one value for all cameras) | `10` | `30` | `10` |
| end of a stream without video | 60 s | 30 s | 60 s |
| SETUP wait for connect / first SDP | 30 / 15 s | 10 / 5 s | 30 / 15 s |
| battery poller + HA battery entity | yes | no (entity retracted) | no (an entity from before is left alone) |
| UID discovery when `address` is set | fallback | fallback, on the local network only (none with `discovery = "cloud"`) | fallback |

- **`bind = "0.0.0.0"`** — listen on all interfaces; `"::"` does the same for IPv4 and IPv6.
- **`bind_port = 8554`** — plain RTSP. With a `certificate`, RTSPS gets its own listener on `tls_bind_port = 8555`.
- **`power = "auto"`** — detect battery vs mains from the camera's Support XML at connect; the `Connected` log line shows the result (`power`, `power_from`, `support_battery`). When the camera refuses the question at first, the line `The camera answered the Support request` shows it some seconds later. Set `battery` or `mains` when detection reports `unknown`; bairelay asks for it with a warning, because such a camera is never sent to sleep and its battery level is not read. Before the first detection a camera counts as unknown: a battery camera is connected once at the start, detected, and goes to sleep after that session.
- **`idle_disconnect`** — on for battery cams, so they sleep; off for mains. With it off, bairelay holds the Baichuan session open and a battery camera never enters its low-power state. After a start bairelay first connects every camera once, and looks for one that it does not find again after 2 to 60 s. When five searches in a row may have woken a battery camera that never got through, for example because a firewall drops its packets, the next ones come after 5, 10, 20 and then every 30 min, and the log names what helps. With an unknown power source fifteen searches come first, which takes about 15 min; with `power = "mains"` the pauses stay short. A push, a webhook call or `control/wakeup` brings a search at once. With `power = "battery"` or `idle_disconnect = true` a camera that refuses the login, or gives no answer to it in five tries, is then left asleep until a viewer, an MQTT command, a push or a restart needs it, and the log says so. With an unknown power source it is tried again after 5 to 30 min, or after 2 to 60 s without an answer, which wakes a battery camera each time. After a refused login no request brings the next try before these 5 to 30 min are over, because more tries can lock the account; a restart does.
- **`idle_disconnect_timeout_secs = 45`** — how long the camera stays awake after the last RTSP client disconnects. Lower means faster sleep but more wake-up latency on the next connect; higher is the opposite. 30–60 s is the practical band. Other uses need less: 15 s after an MQTT command, a query or a talk clip, and 5 s after motion, a push, a webhook or `control/wakeup`, once their own hold has ended. A value below that shortens these too.
- **`stream_prune_grace_secs`** — how long the camera goes on streaming after the last viewer has left. A viewer who comes back in this time needs no new stream start; each second costs a battery camera one more second of video.
- **`stream_latency_ms`** — how long the pacers buffer before a stream starts playing, and so the latency bairelay adds. Battery cams send video in bursts with ~1.1 s gaps and need 1500; mains cams stream steadily and default to 200. `0` turns pacing off; at most 5000. Audio uses the same value capped at 500 ms.
- **`[cameras.pause] bridge_gaps`** — on for battery cams: a silent camera is covered with the last frame. Off for mains. A stream with no video for 60 s, or 30 s with this off, is ended so clients reconnect to a fresh one, at most 3 times a minute per camera. When nobody reconnects, a battery camera goes to sleep.
- **`gap_threshold_secs = 3.0`** (per-camera, in `[cameras.pause]`) — the placeholder/bridging trigger when the upstream stalls. Sub streams with a naturally low fps may need this raised. Default is fine for main streams. Keep it above `stream_latency_ms`, or the sound stops while the picture still moves.
- **`[mqtt.discovery] features`** — unset, Home Assistant gets every entity that `[cameras.mqtt]` turns on (`enable_floodlight` and `enable_pir` are off by default). Bairelay publishes them once the camera has said what hardware it has, and leaves out those for hardware that is absent. Where the answer leaves that open, the status LED, IR, person, vehicle, animal and doorbell entities are there, and the PTZ, battery, face and package ones are not. Set the list only to restrict them, to any of `floodlight`, `camera`, `motion`, `led`, `ir`, `reboot`, `pt`, `pt_preset`, `battery`, `siren`, `pir`, `ai` and `doorbell`. The entities of a feature that you drop disappear at the next connect of the camera.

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
- **Mains cameras with an `address`** are searched on the local network only, whatever the mode, and a camera found there is asked over TCP once more. With `discovery = "cloud"` there is no search. This needs the power source, which bairelay detects at the first connect and a one-shot command never does: set `power = "mains"` to have it always. When that first connect took another way than TCP, bairelay asks the `address` after the detection: if it answers, the session ends and the next one uses TCP. If not, the session stays, and a warning tells you to correct the `address` or remove it. bairelay then asks again every 10 minutes while nobody uses the camera.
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
- **Push listener trusts source IP.** Any TCP connection from a known camera's IP (wake-server registry or the camera's `address`) is treated as motion, unless several cameras share that IP. This is correct on a trusted LAN behind NAT. Bairelay refuses a config with which it could match no push: `[wake_server]` disabled and no camera with an `address`.
- **Cloud cameras are not verified.** Anyone on the camera's network can pose as a camera with `discovery = "cloud"` and get a short-lived access token for it; see [Gotchas and limitations](docs/cloud-account.md#gotchas-and-limitations).

### Cloud ("account device") cameras

A camera that was added to a Reolink account refuses its local password and wants a login that Reolink's cloud has signed. Bairelay supports this with `discovery = "cloud"`, but then a local bridge depends on Reolink. **Remove the camera from the account if you can.** [docs/cloud-account.md](docs/cloud-account.md) has the setup, the login verification and the limits.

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

### Talk (two-way audio)

`bairelay talk <camera> --file <wav> [--volume <gain>]` plays a WAV file through the speaker of the camera. The file is 16-bit PCM of at most 60 s and 48 kHz; stereo is mixed down and other rates are resampled. There is no microphone source and no other format.

Over MQTT, publish the absolute path of a file on the bairelay host to `control/talk`; [MQTT topics](docs/architecture.md#mqtt-topics) has the replies. This is off until you set `talk_dir`, because any client of the broker could otherwise make bairelay open any file:

```toml
talk_dir = "/srv/bairelay/talk"   # an existing directory; before the first [section]
```

Bairelay then plays only files under it, with no `..` in the path and no symlink that leads out. Somebody who can write there can swap a file between this check and the open, so let only trusted users write there. The `talk` command ignores `talk_dir`.

**A battery doorbell needs a `[cameras.talk_config]` table, even an empty one.** It does not report that it can talk, and without the table bairelay refuses. `sample_config.toml` lists the fields and their defaults.

---

## Command-line usage

Bairelay has three **service modes** (long-running), several **camera commands** (one-shot), and two **utility commands** (`check-config` and `cloud-authorise`). `bairelay --help` lists them all, `bairelay <command> --help` shows the arguments of one.

Every camera command takes the name of a `[[cameras]]` entry. The exit code tells scripts what happened:

| Code | Meaning |
|------|---------|
| 0    | success |
| 1    | any other error |
| 2    | wrong use: a bad argument, an unknown camera, no config file, no code for `cloud-authorise`, a camera user that does not exist or exists already |
| 3    | the config does not parse, is not valid or lacks the cloud account that `cloud-authorise` needs |
| 4    | no connection, or the login was refused |
| 5    | the camera refused the request or sent something unreadable |
| 6    | the camera or its account lacks the feature |
| 130  | interrupted by Ctrl+C or SIGTERM |

`--json` makes the output of a camera command machine-readable. `--json`, `-c` / `--config` and `-v` can stand before or after the command.

`check-config` runs the checks of a `mqtt-rtsp` start without touching a camera: it parses and validates the TOML, loads the certificates and prints the same warnings. Use it in CI, Ansible pre-task hooks, or `systemctl` `ExecStartPre` to fail fast on bad configs.

### Examples

```bash
# Run the bridge:
bairelay -c /etc/bairelay/config.toml mqtt-rtsp

# Capture a JPEG snapshot:
bairelay snapshot driveway -f /tmp/driveway.jpg

# First keyframe as raw H.264/H.265 (decode with `ffmpeg -i /tmp/driveway.h265 -vframes 1 out.jpg`):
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

[MQTT topics](docs/architecture.md#mqtt-topics) lists every topic with its payload and reply. They follow Neolink's shape: existing automations keep working with its `topic_prefix`.

---

## Local cloud replacements (experimental)

Bairelay can replace **two** Reolink cloud surfaces locally. Both are opt-in, and both need a DNS redirect of some Reolink hostnames at the resolver of your LAN. Bairelay does not modify the camera or its firmware. A firmware update that changes the protocol or the hostnames breaks them until bairelay catches up.

The full wire-level reverse-engineering is in `docs/cloud-interception.md` (Part I: wake server, Part II: push listener). The summary below is what you need to operate, not a protocol reference.

### Wake server (UDP)

Reolink's app finds a sleeping camera via `p2p*.reolink.com` (UDP 9999 / 58200). Bairelay's `bairelay_wake_server` crate impersonates that cloud locally:

```toml
[wake_server]
enable = true
```

**What you have to do**: redirect DNS for 12 names, `p2p.reolink.com` and `p2p1.reolink.com` … `p2p11.reolink.com`, to the LAN address of bairelay. Do this on the resolver that the cameras use (Pi-hole, AdGuard, unbound, dnsmasq, pfSense), not in `/etc/hosts` of the bairelay host: the cameras do not read that.

After **every** DNS rule change, verify the rewrite from a different device on the same network — not from the resolver host itself, since some resolvers don't apply their own rewrites locally. Use `dig p2p.reolink.com @<resolver-ip>` or `host p2p.reolink.com <resolver-ip>` and confirm the answer is bairelay's LAN address. Then **reboot the cameras**, with `bairelay reboot <camera>` or the official app: they keep the old address for a long time, so a running camera goes on talking to the real cloud.

With that in place:

- Cameras boot, query the (fake) cloud, get our register address.
- Cameras send heartbeats to bairelay every ~10 s.
- When bairelay (or another LAN client) wants to wake a camera, it asks our wake server, which fires a 10-packet UDP burst at the camera. The camera wakes within seconds.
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

**What you have to do**: redirect DNS for `pushx.reolink.com` to bairelay. When a camera connects, bairelay closes the connection at once and finds the camera by its IP: in the wake server's heartbeats, else by its `address` (an IP, or the one that its hostname had in the last session). Then it publishes `on` to `status/motion` and keeps the camera awake for `motion_wake_hold_secs`. Without `[mqtt]` the listener stays off.

On Linux, port 443 needs root or `CAP_NET_BIND_SERVICE` (`AmbientCapabilities=` in a systemd unit). Or set another `push_listener_port` and let the firewall redirect 443 to it.

The `off` comes from the camera, in the session that the push has started, or at the end of `motion_wake_hold_secs` if that is earlier. When the motion goes on after that, the next message of the camera publishes `on` again.

---

## Troubleshooting and ergonomics

### Logs

Logs go to stderr with local time, in colour on a terminal unless `NO_COLOR` is set:

```text
2026-04-28 20:31:32  INFO bairelay: bairelay starting version=X.Y.Z
2026-04-28 20:31:32  INFO bairelay: Loaded configuration cameras=2 config=config.toml
```

`-v` adds the debug lines of bairelay, `-vv` its trace lines except those of the camera protocol, `-vvv` all trace lines, also of the libraries. `RUST_LOG` wins over them: `RUST_LOG=bairelay=debug` covers all crates of bairelay.

A line about a refused player, and `Motion push from camera`, comes at most once a minute for each address, reason and camera. `left_out=12` in the next one counts those in between; `-v` shows them all.

Info lines contain camera names, camera IPs and the last six characters of each UID. Debug adds full UIDs. Check a log before you post it.

### MQTT preview JPEGs

By default each camera's `status/preview` topic publishes a base64-encoded JPEG while the camera is awake: one as soon as it is connected, then one every 30 s, or every 2 s on mains power. `preview_update` in `[cameras.mqtt]` sets another interval, and `query/preview` asks for a new picture at once. A 4K picture has 1 to 2 MB, so a short interval costs a battery camera as much radio time as a video stream. Between sessions the last JPEG stays on the topic with a `SLEEPING` / `CONNECTING` overlay. Disable per-camera with `enable_preview = false` in `[cameras.mqtt]`; Home Assistant then has no picture entity for the camera, and `query/preview` still publishes one picture per request.

### Version

`bairelay --version` shows the version; a nightly binary adds its commit, as in `X.Y.Z+nightly-abc1234`.

---

## Development

[CONTRIBUTING.md](CONTRIBUTING.md) has the checks that a change must pass, and the way into the rest of the docs.

---

## Not yet implemented

A short, unordered, non-committed list of features bairelay does not have today but might grow into:

- Live two-way audio from a microphone (the `talk` command plays WAV files only).
- Multicast RTSP — extra transport for fan-out to many concurrent LAN viewers.
- Periodic refresh of the PTZ presets (they are read at each connect and by `query/ptz/preset`).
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
