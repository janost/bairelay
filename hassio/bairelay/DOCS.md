# Bairelay

## What this is

Bairelay bridges Reolink Baichuan cameras to standard protocols. It exposes RTSP for video and uses MQTT for camera state, control, and Home Assistant discovery. Battery cameras (Argus-class) wake on demand and sleep again after the RTSP session ends, so HA cards and automations work without keeping the camera awake all the time. Mains-powered cameras (PoE, wired) stay connected and get low-latency defaults; bairelay reads the power source from the camera, or you can set `power` in the TOML file.

## Installation

- Go to **Settings → Apps** and click **Install app** (bottom-right).
- Click the three-dot menu (⋮) → **Repositories**.
- Paste `https://github.com/mgc8/bairelay` and click **Add**.
- The Bairelay app appears in the list. Click it, then **Install**.
- Switch to the **Configuration** tab and fill in `topic_prefix`, `log_level`, and one entry per camera.
- **Start**. The app takes the broker, port and login from the **Mosquitto broker** app and auto-publishes Home Assistant MQTT discovery payloads under the `homeassistant/` prefix — entities show up in HA without further configuration.

The published app is upstream's (`mgc8/bairelay`) and does not contain the changes of the fork [janost/bairelay](https://github.com/janost/bairelay). To build the image with the fork's code, use `hassio/bairelay/Dockerfile.local` in that repository; its README has the command.

## Configuration: options form

| Field | Type | Description |
|-------|------|-------------|
| `topic_prefix` | string | MQTT topic root, default `bairelay`. Set to `neolink` for drop-in compatibility with an existing neolink deployment. |
| `log_level` | enum: `info` / `debug` / `trace` | Default `info`. `debug` surfaces protocol-level traces; `trace` is everything. |
| `cameras` | list | One entry per camera. Each entry has the sub-fields below. |

Each camera entry:

| Sub-field | Required | Description |
|-----------|----------|-------------|
| `name` | yes | Alphanumeric, underscore, or hyphen. Used as the camera's MQTT topic segment and HA entity name. |
| `address` | one of address/uid | LAN IP or hostname (e.g. `192.168.1.50`). Tried first; UID discovery is the fallback when `uid` is also set. |
| `uid` | one of address/uid | Reolink P2P UID (16 alphanumeric characters, e.g. `9527000ABCDEF123`). A battery camera needs it: bairelay cannot wake it by address. Used for discovery when `address` is blank or fails. |
| `username` | no | Camera account username. Defaults to `admin` (Reolink's stock account). |
| `password` | yes | The camera account password. |
| `idle_disconnect` | no | Drop the camera connection when no clients are streaming, letting battery cameras sleep. Unset follows the power source the camera reports: on for battery, off for mains. Set it to override. |

Fill in `address`, `uid`, or both. With both, bairelay connects to `address` first and falls back to UID discovery when that fails, including when a hostname fails to resolve. For a mains-powered camera with an `address`, that search stays on the local network, and `discovery = "cloud"` leaves it out.

## Configuration: TOML file

The full, editable configuration lives at `/config/bairelay/config.toml`. On the app's first start, bairelay writes an annotated template there with every available option documented inline. After that, the file is yours — bairelay never rewrites it.

- Use the **File editor** app, the **Terminal** app, or SSH to edit it.
- On every start, bairelay merges the options form (base) with this file (overlay). Each key in the file overrides the form, also when it has the default value; cameras are matched by `name`. An empty `username` or `broker_addr` counts as not set.
- The broker comes from the **Mosquitto broker** app; while that app runs, bairelay always connects to a broker. To use another one, set `broker_addr` under `[mqtt]`, `credentials` if it wants a login, and `port` if it is not 1883. Bairelay knows the broker app only under the name that Home Assistant gives it, `core-mosquitto`: if you name it by its IP address, set `credentials` too. `topic_prefix` and discovery stay as they are. For TLS to the broker, set `tls = true` (system CAs) or `ca` (a private CA), plus `client_auth` for mutual TLS; keep certificate files under `/ssl` so the app can read them.
- Bairelay reads certificate files at startup. After a renewal, write the combined PEM for `certificate` again and restart the app.
- HA MQTT discovery is enabled with topic prefix `homeassistant`. To change the prefix, set `topic` under `[mqtt.discovery]`. With `features = []` there, bairelay publishes no entities, and those of a camera from before disappear when it connects.
- The exact merged configuration bairelay loaded is written to `/config/bairelay/effective.toml` on every start (read-only diagnostic; only what the form, the file and the Mosquitto broker app set). Don't edit that file — your changes will be overwritten next restart. It holds the passwords of your cameras, the broker and the Reolink account, so don't share it or put it into a Git repository.
- [sample_config.toml](https://github.com/janost/bairelay/blob/main/sample_config.toml) lists every key with its default.

## Worked example

To enable the wake server and add the floodlight entity for a camera called `Hallway` (already configured in the form), add this to `/config/bairelay/config.toml`:

```toml
[wake_server]
enable = true

[[cameras]]
name = "Hallway"            # must match the form's `name` exactly

[cameras.mqtt]
enable_floodlight = true
```

The `name` field is the only required key for a `[[cameras]]` override — the merge layer keeps every other base value (username, password, etc.) from the form unless you explicitly restate them here.

## Stream addresses

`<host>` is the address of the Home Assistant host, `<camera>` the `name` of the camera, with the same upper and lower case:

- `rtsp://<host>:8554/<camera>` is the main stream.
- `rtsp://<host>:8554/<camera>/sub` is the low-resolution stream.
- `rtsp://<host>:8554/<camera>/extern` is the one between the two, on cameras that have it.

With `[[users]]` in the config, put the login into the address: `rtsp://user:password@<host>:8554/<camera>`. With a `certificate`, the same paths are at `rtsps://<host>:8555/<camera>`.

## MQTT topics

For automations that do not go through the Home Assistant entities, [MQTT topics](https://github.com/janost/bairelay/blob/main/docs/architecture.md#mqtt-topics) lists every topic with its payload and reply.

## Cloud cameras

A camera that is bound to a Reolink account refuses its local password. It is best to remove it from the account. To use it as it is, add this to `/config/bairelay/config.toml`; the camera needs no entry in the form:

```toml
# At the top of the file, before the first [section]:
cloud_account = "you@example.com"
cloud_password = "your-reolink-password"

[[cameras]]
name = "Backyard"
uid = "9527000ABCDEF123"
discovery = "cloud"
```

If the log shows the error `8208`, Reolink wants to verify the login once. Run this on the Home Assistant host, in a terminal that can use Docker, such as the **Advanced SSH & Web Terminal** app with its protection mode off:

```bash
docker exec -it $(docker ps -qf name=bairelay) bairelay cloud-authorise -c /homeassistant/bairelay/effective.toml
```

It asks for a code and stores a token beside that file. Then restart the app. See [cloud cameras](https://github.com/janost/bairelay/blob/main/docs/cloud-account.md) for the limits.

## Troubleshooting

### Cameras don't appear in Home Assistant

Check that the MQTT integration is installed and enabled in HA: **Settings → Devices & Services**. Bairelay itself needs the **Mosquitto broker** app or a `broker_addr` under `[mqtt]` in the TOML file; it does not read the broker from the integration. Also check the add-on's **Log** tab — connection failures surface there.

### Battery cameras never wake or never connect

Give the camera its `uid`. A sleeping battery camera can only be woken through it, over Reolink's servers or bairelay's own wake server. By default the video can also take Reolink's relay; set `discovery` in the TOML file to limit the ways, see [Discovery modes](https://github.com/janost/bairelay#discovery-modes).

### Logs

The **Log** tab on the add-on page shows the running output. Set `log_level: debug` in the options to surface bairelay-internal protocol traces, or `trace` for noisier per-packet detail. The add-on entrypoint sets `RUST_LOG` automatically based on `log_level`.

When bairelay cannot start, for example because of a mistake in `config.toml` or a port that is in use, the app stops and the end of the log shows the reason. If the reason goes away by itself, such as a `bind` address that is not up yet, start the app again or turn on its **Watchdog**.

## Network ports

The app uses the network of the host, so its ports are set in the TOML file:

| Port | Used for | Key |
|------|----------|-----|
| `8554/tcp` | plain RTSP | `bind_port` |
| `8555/tcp` | `rtsps://`, only with a `certificate` | `tls_bind_port` |
| `9999/udp` | wake server, only with `enable = true` | `middleman_port` under `[wake_server]` |
| `58200/udp` | wake server, only with `enable = true` | `register_port` under `[wake_server]` |
| `443/tcp` | push listener, only with `enable = true` | `push_listener_port` under `[push_listener]` |
| `8780/tcp` | webhook listener, only with `enable = true` | `webhook_port` under `[webhook]` |

Without `[[users]]`, everybody on your network can watch the streams. To ask for a login, add this:

```toml
[[users]]
name = "me"
pass = "my-password"
```

The push listener is a separate way to detect motion: it intercepts the camera's connection to `pushx.reolink.com`.

The webhook listener is opt-in through `[webhook]` in the overlay plus `webhook = true` on a battery doorbell. It lets a sleeping doorbell report button presses. The doorbell holds one webhook URL, which Home Assistant's Reolink integration also uses, so enable it only for a doorbell that integration doesn't manage. See the bairelay README's "Battery doorbell webhook" section.

## Repository

Source code, issue tracker, full sample config, and deeper docs: <https://github.com/mgc8/bairelay>.
