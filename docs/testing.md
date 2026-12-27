# Bairelay — Testing Guide

What the tests need beyond `cargo test`: captures of a camera's stream, the Home Assistant rig, and the checks on real cameras. [CONTRIBUTING.md](../CONTRIBUTING.md) lists the commands that a change must pass, `fuzz/README.md` the fuzz targets.

`cargo bench -p bairelay-rtsp` measures the RTP packetisers and the last-frame buffer. Nothing compares its results, it is for measuring by hand.

---

## Test layout

What the names in `tests/` do not tell:

- `tests/it/` is one program with a module per file, so that a change in `src/` is linked once and not once per file. A new file needs its `mod` line in `main.rs`. `cargo test --test it cli_oneshot` runs the tests of one file.
- `tests/fixtures/` and `tests/logs/` hold camera recordings and the output of the scripts. Only their READMEs are committed.
- `tests/ha-token` and `tests/scripts/ha-config/` are the committed state of the Home Assistant rig, see below. `tests/scripts/mosquitto/` is the broker that belongs to it, and `tests/scripts/colima-vm-setup/` its network on macOS.
- `tests/scripts/cloud-login-verify.py` logs in to Reolink's cloud and to a cloud camera without bairelay. When it succeeds and bairelay does not, the mistake is in bairelay and not in the protocol.
- `tests/scripts/pushx-sink/` shows whether a camera checks the certificate of the push server, see `docs/cloud-interception.md`.

---

## Offline Bc-protocol decoder (`tests/scripts/decode-bc-pcap/`)

Sends a `tcpdump` capture of a session (UDP or TCP) through bairelay's own parsers and prints each message with its decrypted payload. Use it to find message IDs and XML that bairelay does not model yet. [Its README](../tests/scripts/decode-bc-pcap/README.md) has the usage. Captures go under `tests/logs/real-pcap/` (gitignored).

---

## BcMedia captures

`--dump-bcmedia <dir>` writes the `BcMedia` packets of a real camera to files, to look into a codec problem or to make a test sample. `src/replay_tests.rs` sends the samples in `crates/core/src/bcmedia/samples/` through the real reader and RTSP server to a client. To add a camera to that test, cut a capture down to a keyframe and the few packets after it, put it there and add a row to the test.

### Prerequisites

- A real Reolink camera. Most captures and live checks so far come from battery cameras.
- A working `config.toml`.
- Disk space: ~10 MB per minute of 4K HEVC main-stream capture, less for sub or extern.

### Capturing

Pass `--dump-bcmedia <dir>` on the `rtsp` or `mqtt-rtsp` subcommand. Every `BcMedia` packet pulled by the reader task gets mirrored to `<dir>/<camera>-<stream>.bcmedia`.

There is **no per-capture duration flag.** Capture runs as long as the process; stop with Ctrl+C (or SIGTERM).

```
RUST_LOG=bairelay=info cargo run -- mqtt-rtsp \
    --dump-bcmedia tests/fixtures \
    -c config.toml
```

Step by step:

1. Bairelay starts, connects every camera, runs the startup-wake cycle. Startup wake opens the first stream that the camera's `stream` option serves, just long enough to warm the last-frame buffer. So the first capture gets bytes immediately: `<cam>-main.bcmedia`, unless `stream` is `sub`, `extern` or `none`.
2. While a stream runs (startup wake, RTSP client), its packets are appended to its file.
3. Ctrl+C / SIGTERM triggers the graceful shutdown path; the capture buffer flushes before the camera's stop-video handshake. No packets lost on a clean exit.

### Capturing specific streams

By default Main is automatic via startup-wake. For Sub / Extern, subscribe via RTSP in a second terminal so the corresponding `StreamSource` starts:

```
ffprobe -rtsp_transport tcp rtsp://127.0.0.1:8554/<cam>/sub
ffprobe -rtsp_transport tcp rtsp://127.0.0.1:8554/<cam>/extern
```

Many battery cameras have no Extern stream. Bairelay then serves Sub in its place (`subscribe_with_extern_fallback` in `crates/rtsp/src/server/`), and the packets are in `<cam>-sub.bcmedia`.

### File layout

For each `(camera, stream_kind)` pair the dump writer (`src/bcmedia_dump.rs`) produces `<root>/<camera>-<kind>.bcmedia` — concatenated `BcMedia` packets in the wire format. Appends across runs; never truncates. Each I-frame carries the camera's clock.

### Argus codec mix

Argus emits **H.265 on main, H.264 on sub.**

### Reader pattern

```rust
use bytes::BytesMut;
use bairelay_neolink_core::bcmedia::model::BcMedia;
use bairelay_neolink_core::Error;

let raw = std::fs::read("tests/fixtures/cam1-main.bcmedia")?;
let mut buf = BytesMut::from(raw.as_slice());
loop {
    match BcMedia::deserialize(&mut buf) {
        Ok(pkt) => handle(pkt),
        Err(Error::NomIncomplete(_)) => break,    // clean EOF
        Err(e) => return Err(e.into()),           // corrupt / truncated
    }
}
```

### Privacy

Treat captures like the camera stream itself.

- **`.bcmedia` files contain raw camera bytes.** The repo's `.gitignore` excludes `tests/fixtures/`; a sample for the tests is public, so choose a picture that may be.
- **The file name contains the camera name.** Rename the file before you share it.
- **Logs name your cameras too**, also at info: see [Logs](../README.md#logs).
- **Captures are not encrypted at rest.** Put `tests/fixtures/` on an encrypted volume on shared / backed-up machines.

### Old captures

Captures with ADPCM sound that come from an old bairelay stop at the first sound packet, see `docs/implementation.md` § Wire-format gotchas. Record them again.

### Troubleshooting

**Empty `.bcmedia` file.**
- Camera never came online during the startup-wake window. Check bairelay's log for warnings; the capture starts when an RTSP client opens the stream.
- Camera never responded to `start_video`. Check for `start_video failed`, `stream finished unexpectedly` or `no video frame for`.

---

## Home Assistant compatibility rig

Verifies HA can ingest bairelay's RTSP streams via the Generic Camera integration. Local-only — no auth, no TLS, no reverse proxy. The HA instance is **dedicated to bairelay testing**: camera entries are persisted across runs.

### Prerequisites

The rig ships pre-loaded. The committed state under `tests/scripts/ha-config/` includes `configuration.yaml`, the lovelace `Bairelay Test` dashboard, the `bairelay-verify` admin user, and the matching long-lived token (`tests/ha-token`). HA loads all of this from the bind mount at first start — there is no manual onboarding, no token-generation, no dashboard-building.

**One-time install (Linux):**

```
# Debian / Ubuntu — substitute your distro's package manager.
sudo apt install docker.io mosquitto-clients
sudo usermod -aG docker "$USER"   # log out / back in to take effect

docker pull ghcr.io/home-assistant/home-assistant:stable
docker pull eclipse-mosquitto:2
```

**One-time install (macOS):**

```
brew install colima docker mosquitto
colima start

tests/scripts/colima-vm-setup/install.sh     # see "Colima VM networking" below

docker pull ghcr.io/home-assistant/home-assistant:stable
docker pull eclipse-mosquitto:2
```

Then run `tests/scripts/ha-up.sh`. While there is no Home Assistant container, it prints the `docker run` command that creates one; run that and start the script again. It creates the `mosquitto` container by itself.

Both containers use the network of the host: on macOS that is colima's Linux VM, which forwards `localhost:8123`. Home Assistant is at `http://localhost:8123`, and reaches bairelay at `host.docker.internal:8554`.

### Colima VM networking

Colima's default QEMU profile leaves the VM with two flaws that surface as random `network is unreachable` / `server misbehaving` errors on `docker pull`:

1. **Two default routes.** `col0` (metric 100, via the macOS host) works; `eth0` (metric 200, via QEMU's slirp at `192.168.5.2`) doesn't, and the Docker daemon's outbound source-IP routing picks it.
2. **Flaky DNS proxy.** The slirp gateway at `192.168.5.1` answers the VM shell reliably but drops daemon image-pull queries.

`tests/scripts/colima-vm-setup/install.sh` copies four idempotent systemd units + a watcher script into the Colima VM:

- `colima-fix-network.service` (oneshot at boot) — deletes the eth0 default route + writes `/etc/gai.conf` to prefer IPv4 in `getaddrinfo` (the VM has no IPv6 transit).
- `colima-fix-resolv.service` (oneshot, guarded) — rewrites `/etc/resolv.conf` to `1.1.1.1` + `8.8.8.8`.
- `colima-fix-resolv.path` — re-fires the resolv service whenever Colima's host-side agent resets resolv.conf, which it does ~3 s into every boot.
- `colima-route-watcher.service` (Restart=always daemon) — runs `ip monitor route` and deletes the eth0 default route every time Colima's agent re-adds it after the boot oneshot has already finished.

Run the installer once after `brew install colima` (and re-run after any `colima delete` + recreate). Survives `colima stop` / `colima start` because the VM disk persists.

### Regenerating the access token

If you ever invalidate the pre-loaded token (deleting it from the HA UI, recreating the rig from scratch):

1. User icon (bottom-left) → "Security" tab.
2. "Long-lived access tokens" → "Create Token". Name it `bairelay-verify`, copy.
3. Write to `tests/ha-token`:

```
printf '%s\n' '<paste token>' > tests/ha-token
```

### Start / stop

`ha-up.sh` is idempotent. On macOS it starts colima if not already running and writes `tests/logs/colima.started-by-us` so `ha-down.sh` / `ha-verify.sh` can tell later that they (not you) started it; a pre-existing colima for other projects is never touched. On Linux there is no colima step — the script proceeds straight to the HA + mosquitto containers.

```
tests/scripts/ha-up.sh                 # colima (macOS) + HA + test mosquitto + HA MQTT integration
tests/scripts/ha-up.sh --config-only   # HA + mosquitto only (skip colima even on macOS)
tests/scripts/ha-up.sh --wait 60       # override API-ready timeout

tests/scripts/ha-down.sh               # stop HA + mosquitto; stop colima if marker present (macOS)
tests/scripts/ha-down.sh --ha-only     # stop HA + mosquitto only
tests/scripts/ha-down.sh --colima-only # colima only (macOS; no-op on Linux)
```

The test broker listens on `127.0.0.1:1884`, login `bairelay-test` / `bairelay-test-password`. `ha-up.sh` also adds the MQTT integration to Home Assistant if it is missing. On macOS, if colima cannot reach the registry, bring the images in with `docker save | docker load`.

### Test-rig bairelay config

All HA-related testing uses `tests/bairelay-test.toml` (gitignored) instead of the live `config.toml`. Seed it once from `tests/bairelay-test.toml.example` and fill in real camera UIDs / passwords. Leave its MQTT block alone, it points at the test broker.

`ha-verify.sh` defaults to `tests/bairelay-test.toml`. Pass `-c <other.toml>` to override.

### Bairelay Test dashboard

Dashboard `bairelay-test` (sidebar entry "Bairelay Test") is provisioned in `.storage/lovelace.bairelay_test` and committed with the rig. One section per camera: live picture-glance overlay (battery / motion / floodlight badges on top of the stream), a sub-stream tile, sensor + control entity rows, and a 4-button PT pad. Discovery features `enable_floodlight` / `enable_pir` differ per camera in the seed config, so a camera section can drop entity cards for hardware it lacks. To rebuild from scratch, drive HA's WebSocket API (`lovelace/dashboards/{create,delete}` + `lovelace/config/save`) — the `.storage` files are the canonical source of truth and travel with the repo.

### End-to-end verification

```
tests/scripts/ha-verify.sh
```

Steps:

1. Ensures HA is up via `ha-up.sh`.
2. Builds (release) and starts `bairelay mqtt-rtsp`.
3. Waits for the RTSP listener + startup-wake cycle.
4. Issues `<topic_prefix>/<cam>/control/wakeup 3` via MQTT so each camera holds a wake lock across the full check.
5. For each `(camera, stream_kind)`:
   - Looks for an existing Generic Camera config entry with a matching `stream_source`.
   - If absent, creates one via `POST /api/config/config_entries/flow`.
   - **Never deletes entries on exit.**
6. Resolves `entry_id → entity_id` via HA's `/api/template`. Drives HA's WebSocket API (inside the HA container via `docker exec`) to rename the entry title, device `name_by_user`, and entity registry + `entity_id`. Idempotent — reruns are no-ops.
7. Pulls a snapshot two ways per stream:
   - `ha` — `GET /api/camera_proxy/<entity>` (Generic Camera wraps the RTSP URL with `ffmpeg:`).
   - `g2r` — adds a temporary raw-RTSP stream to HA's bundled go2rtc via its unix socket, fetches `GET /api/frame.jpeg?src=<tmp>`, deletes the temporary stream.
8. Asserts each JPEG has more than 1024 bytes and starts with `ff d8 ff`.
9. Stops bairelay. If `ha-up.sh` started colima this run, stops colima and removes the marker. HA container and entries stay.

Flags: `-c <file>`, `--no-build`, `--keep-colima`, `--bairelay-as-container` (see [below](#surface-1-container-parity-colima-rig)).

Expected output:

```
PASS  ha/camera_proxy/Cam1/main   size=...
PASS  ha/camera_proxy/Cam1/sub    size=...
PASS  ha/camera_proxy/Cam2/main   size=...
PASS  ha/camera_proxy/Cam2/sub    size=...
PASS  g2r-native/Cam1/main        size=...
PASS  g2r-native/Cam1/sub         size=...
PASS  g2r-native/Cam2/main        size=...
PASS  g2r-native/Cam2/sub         size=...

passed:       8 / 8
failed:       0
```

A stream without an entity in Home Assistant counts as failed, and so does a missing go2rtc. Exit code is zero when `failed == 0` and `passed > 0`.

### HA MQTT discovery

With `[mqtt.discovery]`, bairelay publishes one device per camera. The [README](../README.md#camera-names-and-how-they-appear-in-mqtt--home-assistant) says how the names come about. Entities per feature:

| Feature    | HA entity                         | Notes                                        |
|------------|-----------------------------------|----------------------------------------------|
| Floodlight | `light` + `switch` (tasks)        | State payload JSON `{"state":"on"}`          |
| Camera     | `camera`                          | Base64 JPEG preview from `status/preview`    |
| Motion     | `binary_sensor`                   | `unique_id` suffix `_md`                     |
| LED        | `switch`                          | Status LED (`ledCtrl` bit 0); `status/led`   |
| IR         | `select`                          | IR LEDs (`ledState` ability); `status/ir`    |
| Reboot     | `button`                          |                                              |
| PT         | 4 × `button`                      | Only when camera reports PTZ support         |
| PtPreset   | `select`                          | Once the camera has told its presets; `status/ptz/preset` |
| Battery    | `sensor`                          | Only when the camera is known to run on a battery |
| Siren      | `button`                          |                                              |
| PIR        | `switch`                          | Only with `enable_pir = true`; `status/pir`  |
| AI         | `binary_sensor` × 3 (5 on doorbells) | person / vehicle / animal; face / package need a doorbell; `status/ai/<object>`; `unique_id` suffix `_ai_<object>` |
| Doorbell   | `event`                           | `device_class: doorbell`, event type `press`; `status/doorbell`; suffix `_doorbell` |

Status LED, IR, PIR, Floodlight Tasks and Reboot have the entity category `config`, Battery has `diagnostic`. HA leaves both out of the generated dashboards and out of actions on a whole area.

Bairelay publishes them once the camera has answered the Support request. [Power source](architecture.md#power-source) says when it asks again.

### Verifying entries directly

```
TOKEN=$(cat tests/ha-token)
curl -s -H "Authorization: Bearer $TOKEN" \
     http://localhost:8123/api/states \
| python3 -c 'import json,sys; [print(s["entity_id"], s["state"]) \
              for s in json.load(sys.stdin) \
              if s["entity_id"].startswith("camera.")]'
```

UI:

- `http://localhost:8123/config/integrations/integration/generic`
- `http://localhost:8123/config/devices/dashboard?domain=generic`

### Troubleshooting

**`token file 'tests/ha-token' missing or empty`** — create it (above).

**`HA API auth check failed (HTTP 401)`** — token expired / revoked. Regenerate.

**`127.0.0.1:8554 is already in use`** — stop the other process, for example a deployed bairelay; it would answer the probes.

**`RTSP listener did not open on :8554`** or **`bairelay exited during startup`** — check `tests/logs/ha-verify/bairelay.log`.

**`cannot reach host.docker.internal from HA container`** — verify with `docker exec homeassistant getent hosts host.docker.internal`. If empty: on macOS, `colima restart`; on Linux, recreate the HA container with `--add-host=host.docker.internal:host-gateway` (`ha-up.sh` prints the command when the container is missing).

**colima gets stopped when I didn't want it to** — pass `--keep-colima`. The script only stops colima if `ha-up.sh` started it in the same run.

**Snapshot returns `exit status NNN`** — body is an ffmpeg exit code propagated by go2rtc:

```
docker exec homeassistant tail -100 /config/home-assistant.log
```

**Delete HA camera entries.** Use the HA UI (Settings → Devices & Services → Generic Camera → click each → Delete) or:

```
TOKEN=$(cat tests/ha-token)
for eid in $(curl -s -H "Authorization: Bearer $TOKEN" \
    'http://localhost:8123/api/config/config_entries/entry?domain=generic' \
    | python3 -c 'import json,sys; [print(e["entry_id"]) for e in json.load(sys.stdin)]'); do
    curl -s -X DELETE -H "Authorization: Bearer $TOKEN" \
        "http://localhost:8123/api/config/config_entries/entry/$eid"
done
```

The next `ha-verify.sh` run recreates them.

---

## HA Add-on verification

The HA Add-on at `hassio/bairelay/` has two distinct test surfaces, only one of which the Colima HA Container rig covers.

### Surface 1: container parity (Colima rig)

The HA Container in Colima has no Supervisor and cannot install add-ons. It can, however, run the add-on image as a plain Docker container and observe that the MQTT-side behaviour is identical to `cargo run`. This validates the entrypoint shim, the `render-hassio-config` subcommand, the merge logic, and bairelay end-to-end — everything below the Supervisor integration layer.

Prerequisites:

- The add-on image, built from this tree in the root of the repository:

    ```
    docker build -f hassio/bairelay/Dockerfile.local -t bairelay-hassio-test:1.1.0 .
    ```

    `ha-verify.sh` runs this tag unless `ADDON_IMAGE` names another one.
- `tests/logs/addon-test/data/options.json` — hand-written Supervisor options for the test cameras:

    ```json
    {
      "topic_prefix": "bairelay",
      "log_level": "info",
      "cameras": [
        {
          "name": "TestCamera",
          "address": "192.168.1.50",
          "username": "admin",
          "password": "<password>",
          "idle_disconnect": true
        }
      ]
    }
    ```

    The image asks Supervisor for `log_level` and stops without an answer. `ha-verify.sh` mounts this file also as `/tmp/.bashio/addons.self.options.config.cache`, where the image looks first; do the same when you start it by hand.
- `tests/logs/addon-test/config/bairelay/config.toml` — the TOML overlay. Should mirror the existing on-host test config shape so the merged result matches what `tests/bairelay-test.toml` produces. The overlay must include `[mqtt]` (since the container has no Supervisor injecting it) and any per-camera knobs not exposed by the form (channel, discovery method, etc.). `username` is supplied by the form so doesn't need to be restated.

Run:

```
tests/scripts/ha-verify.sh --bairelay-as-container
```

The rest of the test rig (HA Container ingest, MQTT entity verification, snapshot probes) runs unchanged. `--bairelay-as-container` implies `--no-build`.

`ha-verify.sh` 8/8 indicates the add-on packaging is functionally equivalent to on-host bairelay for the MQTT path.

### Surface 2: Supervisor integration

Manifest correctness, the options form rendering, `mqtt:want` service injection, `host_network: true` activation, `/config` + `/ssl` mounts, repository discovery in the HA UI — only testable inside a real Supervisor.

Path: HA OS in QEMU, or HA Supervised on a spare Debian host. Not a CI gate; a manual release-prerequisite run before each release tag.

Steps:

1. Boot HA OS in QEMU (see Home Assistant's "Developer install on QEMU" documentation). Or install HA Supervised on a spare Debian box.
2. Install and configure the app as in [its documentation](../hassio/bairelay/DOCS.md#installation).
3. Optional: add a `/config/bairelay/config.toml` overlay via the File editor app or SSH.
4. Start. Verify the app stays running (Log tab shows `bairelay starting version=X.Y.Z` and no immediate exit).
5. Confirm MQTT entities appear in HA exactly as `ha-verify.sh` expects (same `homeassistant/.../config` discovery payloads, same entity IDs).
6. Stop the app. Verify the bairelay entities go unavailable but stay in HA (discovery configs remain retained). Uninstall.

Issues at this surface are usually:

- `services: ["mqtt:want"]` not picking up the broker — the Mosquitto broker app must run before the add-on starts.
- `host_network: true` failing to bind — another process on the host is already on one of [its ports](../hassio/bairelay/DOCS.md#network-ports).
- Options form rejecting input — the regex `^[A-Za-z0-9_-]+$` on camera names doesn't allow dots or slashes; the password field type is `password` (masked) but accepts any string.

---

## Manual live-camera harness

`tests/scripts/manual-verify.sh` exercises the RTSP server + MQTT bridge against real cameras. On-demand only — not wired into `cargo test`. It reads the cameras and the broker from the real `config.toml`, starts bairelay with debug logs, runs the probes with the client tools that it finds, and stops bairelay. Logs go to `tests/logs/manual-verify/` (gitignored).

### Prerequisites

Required:

- A working `config.toml` pointing at real Reolink cameras on your LAN. The script builds bairelay, unless `NO_BUILD` is set.
- `ffmpeg` (which also provides `ffprobe`).
- GNU coreutils' `timeout` (the script falls back to `gtimeout` on macOS; install from Homebrew if missing).
- The RTSP port free: stop any deployed bairelay service sharing the config's bind address first. The harness exits 2 if the port is already taken, rather than probing the other instance.

Optional — the harness exercises whichever tools it finds installed and skips the rest:

- `mpv`
- `vlc` (on macOS the script also looks at `/Applications/VLC.app/Contents/MacOS/VLC` if `vlc` isn't on `PATH`). It needs the live555 module (`vlc --list`), which Debian and Arch leave out; without it the harness skips the VLC rows.
- `mosquitto-clients` (for `mosquitto_pub` / `mosquitto_sub` — drives the MQTT round-trip stage; set `NO_MQTT=1` to skip).
- `go2rtc` — download the release binary for your platform from <https://github.com/AlexxIT/go2rtc/releases> and place it at `tests/scripts/go2rtc/go2rtc` (`chmod +x` it). The script feeds bairelay's RTSP into go2rtc and re-pulls it back; set `NO_GO2RTC=1` to skip.

**Install (Debian / Ubuntu):**

```
sudo apt install ffmpeg mpv vlc mosquitto-clients coreutils
```

**Install (macOS, Homebrew):**

```
brew install ffmpeg mpv mosquitto coreutils
brew install --cask vlc
```

### Running

```
tests/scripts/manual-verify.sh
tests/scripts/manual-verify.sh --duration 10
tests/scripts/manual-verify.sh --tls           # rtsps:// path; auto-runs gen-test-certs.sh
```

### Probe matrix

For the main stream of each camera:

- `ffprobe` / `ffmpeg` / `mpv` / `vlc` over TCP-interleaved.
- `ffprobe` / `ffmpeg` over UDP.
- go2rtc relay (RTSP-in / RTSP-out via the local go2rtc binary).

Once per run:

- `2× ffmpeg` fanout on the first camera (concurrent broadcast subscribers).
- MQTT round-trip on the first battery camera (`query/battery` → `status/battery`), skipped without one.
- Battery sleep + grace-period observation, one result per battery camera (skipped via `SKIP_BATTERY_SLEEP=1`).
- Login on the first camera: bairelay starts again with a `[[users]]` entry, which wakes the cameras once more. `ffprobe` and `vlc` use the right password, `ffprobe` a wrong one that must get 401.

`--tls` leaves out UDP, `vlc` and go2rtc.

---

## Live-verify discipline

Every change passes through:

1. Unit tests for pure logic — `cargo test`.
2. Integration tests: samples of real cameras and mock providers against the real RTSP server.
3. **Live-verify on real battery-camera hardware before merging anything that touches the RTSP path, MQTT bridge, wake server, push listener, or webhook listener.** Mocks pre-populate state that real cameras only fill in over time; race conditions in connect / wake / disconnect cycles only surface on real hardware.

Use `tests/scripts/manual-verify.sh` and `tests/scripts/ha-verify.sh` for that.

If you don't have hardware, say so on the PR — a maintainer with cameras will run the rig before merge.

## XML corpus snapshots

`crates/core/src/xml_corpus_tests.rs` is a snapshot harness over a directory of real camera XML payloads. `cargo test` ignores it, because it needs `BAIRELAY_XML_CORPUS=<dir>`; run it with `-- --ignored`. Each `<dir>/*.xml` is parsed with the production parser chosen by its root element (`<body>` → `BcXml`, `<Extension>` → `Extension`, `<P2P>` → `UdpXml`) and re-serialised; the parsed structure plus the outbound bytes form the snapshot, stored beside the file as `<name>.xml.snap`.

- `BAIRELAY_XML_CORPUS=<dir>` — the corpus.
- `BAIRELAY_XML_CORPUS_BLESS` — when set, writes or refreshes the `.snap` files. Any value (including an empty one) blesses. Without it the test fails listing every file whose snapshot changed and, separately, every `.xml` that has no snapshot ("no snapshot"), and writes the new output as `<name>.xml.snap.new` beside the `.snap`.

The corpus lives in `tests/logs/xml-corpus/` (git-ignored). It holds decrypted camera payloads, including credential hashes and UIDs, so it stays local and is never committed or shared.

Capturing a corpus:

1. Copy `config.toml` to `tests/logs/xml-corpus/config.toml` and set `debug = true` under each `[[cameras]]`.
2. Run the read-only one-shots (`version`, `battery`, `abilities`, `presets`, `services`, `users`, `status-light`, `pir`, `floodlight`) against that config with `RUST_LOG=info,bairelay_neolink_core::bc::de=trace`.
3. Extract each `Payload Txt: "<rust-debug-escaped xml>"` line from stderr, un-escape the string, and write one `<hash>.xml` per unique payload into `tests/logs/xml-corpus/corpus/`.

Run it before and after any XML-stack upgrade (quick-xml, serde, or the `bc/xml.rs` / `bcudp/xml.rs` structs):

```
BAIRELAY_XML_CORPUS=$PWD/tests/logs/xml-corpus/corpus BAIRELAY_XML_CORPUS_BLESS=1 cargo test -p bairelay-neolink-core --lib xml_corpus -- --ignored   # before: bless
BAIRELAY_XML_CORPUS=$PWD/tests/logs/xml-corpus/corpus cargo test -p bairelay-neolink-core --lib xml_corpus -- --ignored                                # after: compare
```

Each `.snap.new` is a payload whose parsed or serialised form changed; review it against the `.snap` and either fix the regression or re-bless.

## Local wake server live-verify

You need a real Argus on the LAN of bairelay and the DNS redirect that the [README](../README.md#wake-server-udp) describes. Bairelay's own discovery uses the same DNS.

1. Set `enable = true` under `[wake_server]` and start bairelay.
2. Wait for `wake-server registered camera` in the log. A sleeping camera sends a heartbeat every ~10 s, one that is awake only after it has gone to sleep. If nothing comes for some minutes, the camera still has the old address: `bairelay reboot <camera>`.
3. When the camera sleeps, wake it: `mosquitto_pub -t bairelay/<cam>/control/wakeup -m 5`.
4. `wake-server wakes camera` follows, and soon after it `Connected`. With `RUST_LOG=bairelay=debug` the log also shows the `C2R_C` of the request and ten `R2D_C ->` lines.
5. Run `ha-verify.sh` and `manual-verify.sh`: both must pass as before.

`crates/wake-server/tests/udp_loopback.rs` tests the same messages without a camera.
