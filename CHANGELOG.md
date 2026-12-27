# Changelog

## [Unreleased]

### Talk

Two-way audio (talk), ported from the neolink talk client:
- `bairelay talk <camera> --file <wav> [--volume <gain>]` plays a 16-bit PCM WAV (up to 60 s) through the camera speaker. Pure-Rust IMA ADPCM (DVI4 block layout) encoder; no GStreamer.
- MQTT `<prefix>/<cam>/control/talk` (payload: absolute host path to a WAV) with progress on `<prefix>/<cam>/status/talk` (`playing`, `done`, `error: <code>`).
- `[cameras.talk_config]` pins the `TalkConfig` (duplex, stream mode, ADPCM rate and block size). Required for battery doorbells, which neither answer `TalkAbility` nor advertise `two_way_audio`.
- Top-level `talk_dir` enables MQTT talk and confines its paths to one directory; without it `control/talk` replies `error: disabled`.
- one-shots: `talk` and `ptz` probe the camera every 5 s, so that a UDP session does not end after 14 s, in the middle of a clip or before the stop of a long move
- talk: read a `TalkAbility` reply with several stream modes; pace the audio against a schedule so that late timers do not add up
- talk: three-tier `TalkConfig` resolver (config table, camera `TalkAbility`, Reolink defaults)
- talk: WAV reader and linear resampler; DVI4 IMA ADPCM encoder in `bairelay-rtsp` next to the decoder
- config: `[cameras.talk_config]` table and `talk_dir` (absolute, existing directory), validated by `check-config`
- core: `talk` and `talk_stop` no longer gate on `two_way_audio` (neolink parity; the binary checks it unless `[cameras.talk_config]` is set); fix underflow on a short last talk payload and a panic on `sample_rate = 0`
- core: pad serialized ADPCM frames on `(data.len() + 4) % 8` like the camera; talk sent 4 stray bytes after every block, and `--dump-bcmedia` captures with ADPCM desynced on replay
- core: remove the unused `BcCamera::talk_stream` and the `crossbeam-channel` dependency

### Power source and stream latency

Per-camera `stream_latency_ms`: the pacer startup buffer, previously fixed at 1.5 s. Unset, it is 1500 ms, or 200 ms on mains power (below); `0` disables pacing.

Per-camera power source. Bairelay was built for battery cameras and ran battery behaviour on every camera; it now reads the power source from the Support XML at connect (`battery > 0` battery, `0` mains, else a "battery" login ability) or takes `power = "battery" | "mains"`. Unset knobs follow it, also those of a running stream when the camera tells it late:
- `idle_disconnect` (now unset by default): on for battery, off for mains and unknown. A battery camera is detected in its startup-wake session and parks from the next one.
- `stream_latency_ms`: 200 for mains, else 1500. `[cameras.pause] bridge_gaps`: off for mains, else on.
- `[cameras.mqtt] preview_update`: 2000 for mains, else 30000 after a first picture early in each session. One motion event made a battery camera send about 37 pictures of 1 to 2 MB for one still in Home Assistant, now it sends 3
- mains: SETUP wait for `Connected` 10 s (was 30), first SDP 5 s (was 15).
- mains: no battery poller; the HA battery entity is not published, and one published earlier is retracted.
- mains with an `address`: after TCP, the `uid` is searched on the local network only, and a camera found there is asked over TCP again. So a camera with a new IP address is found, and a down PoE camera never lands on the Reolink relay; a `cloud` camera uses TCP only. Before the first detection only an explicit `power = "mains"` counts; a session over UDP or the relay that finds the camera on mains then asks the `address`. If it answers, the session ends and the next one uses TCP; if not, the session stays, a warning says so, and bairelay asks again every 10 minutes while nobody uses the camera.
- a stream with no video for 60 s, or for 30 s without gap bridging, is ended so clients reconnect, at most 3 times a minute per camera. A battery camera whose video stopped showed the same picture for ever and never slept
- a battery camera without a `uid` cannot be woken once it sleeps: the `Connection failed` line says so, and so do the README and the sample config
- the camera stops streaming 10 s after the last viewer has left, or 30 s on mains power; it went on for 30 to 60 s. `stream_prune_grace_secs` sets another time, which is now exact
- the `Connected` log line carries `power`, `power_from`, the Support `battery` value or why detection found nothing, `device_type` and the session `path`.

### Home Assistant and MQTT

- mqtt: after a broker restart or a network outage the `connected` / `disconnected` status of each camera is sent again; cameras used to stay unavailable in Home Assistant until they reconnected
- mqtt: a late or foreign Last Will no longer leaves `{prefix}/status` at `offline` while bairelay runs; it is set back to `online` with a warning
- mqtt: a connection that broke during the connect burst could leave the bridge without subscriptions for an hour or more; retained values deferred during an outage are no longer lost when there are more than 100
- mqtt: the client id is random instead of the process id, so two containers on one broker no longer disconnect each other
- mqtt: clearing a retained `control/reboot` or `query/...` message with an empty one no longer runs the command
- mqtt: a command whose payload cannot be read gets the reply `FAIL` and a warning; it used to vanish
- mqtt: a broker that refuses the subscriptions is named in the log, with the topics to allow
- mqtt: the debug log (`-v`) shows each message that bairelay sends
- mqtt: a broker that accepts the connection and then drops it is tried after 1, 2, 4 ... 30 s; it used to get an attempt and a warning every second
- mqtt: commands to one camera run one after another, in the order in which they came in; `on` and `off` sent to a sleeping camera could run in reverse and leave the light on, and two quick pan commands cut each other short
- mqtt: every command is answered; `control/wakeup` and a command to a camera that does not connect got no reply, and a failed `query/pir` or `query/ptz/preset` replied `OK`. More than 32 waiting commands per camera are refused with `FAIL`
- mqtt: a command waits 30 s for a sleeping camera, as RTSP does, no longer 15 s
- mqtt: a shutdown during a `control/ptz` move stops the camera, which could keep turning
- mqtt: `control/ptz/preset` looks for a preset of that name before it reads the payload as an id, so a preset named `2` is the one that the camera moves to; right after a start it asks the camera for its presets first, where a name got `FAIL` before
- mqtt: `control/siren` with `off` no longer wakes a sleeping battery camera
- mqtt: after `control/pir` the state that the camera reports is published, not the one that was asked for; `control/pir`, `control/led`, `control/ir` and, with `enable_floodlight`, `control/floodlight_tasks` get `FAIL` when the camera reports another value
- mqtt: `control/floodlight` and `control/floodlight_tasks` publish the new state at once; Home Assistant could show the light as off while it burned, and the schedule in its old state when a battery camera with a long `floodlight_update` fell asleep before the next poll
- mqtt: after `control/led`, `control/ir`, `control/pir`, `control/floodlight_tasks` or `control/ptz/assign` to a camera that is just connecting, Home Assistant could show the old state, or the list without the new preset, until the next session; bairelay's own question, answered before the command, was published after it
- mqtt: a floodlight that is on when the camera goes to sleep or its link drops is set to off, since nothing reports its end; Home Assistant showed it as on until the camera reported again
- mqtt: a stop waits until the broker has the last messages; motion or a person that was on at a stop could stay on in Home Assistant until the next start. With a broker that is connected but does not answer, the stop takes up to 2 s longer
- mqtt: motion that ends while the broker connection comes back no longer stays on in Home Assistant until the next motion
- mqtt: two floodlight states that the camera sends together are published in their order; the second one was mostly handled first, so Home Assistant kept the old state
- hassio: `idle_disconnect` in the options form defaults to unset (was `true`), so the power source decides; a TOML `idle_disconnect = false` now overrides a form `true` (the merge treated `false` as "not set")
- mqtt: a camera that disconnects to sleep stays available in HA, so its entities can wake it; an always-connected camera still turns unavailable when it drops
- hassio: an app that cannot start, for example because of a mistake in `config.toml`, stops and leaves the reason at the end of the log; it tried again every second while Home Assistant showed it as running. An error that passes by itself now needs a new start or the watchdog of the app
- hassio: the app starts with a `discovery = "cloud"` camera in `config.toml`, and without any camera; both were refused
- hassio: each key in `config.toml` overrides the options form, also when it equals the default, such as `topic_prefix = "bairelay"` or `port = 1883`; single keys under `[mqtt]` and `[mqtt.discovery]` no longer stop the app with a missing `broker_addr`
- hassio: with a broker from `config.toml` and none in Home Assistant, the topic prefix of the form counts and Home Assistant discovery is on, as documented; `features = []` under `[mqtt.discovery]` turns the entities off
- hassio: a `broker_addr` in `config.toml` that is not Home Assistant's own broker no longer gets the port and the login of that one; the app sent its password to the other broker. If you name the Mosquitto broker app by its IP address there, add `credentials`, and `port` if it is not 1883
- hassio: a camera without a user name gets `admin`; the app wrote a config that bairelay refused
- hassio: the password of the broker no longer stands on a command line, where any account of the host could read it, and `effective.toml`, which holds all passwords, can be read only by its owner
- hassio: a broker without a login works; bairelay logged in as the user `null`
- hassio: the log no longer shows the passwords of the cameras and the broker; with `log_level: trace` the start script wrote them there when bairelay restarted
- hassio: the port fields of the app are gone. They had no effect, because the app uses the network of the host; set `bind_port`, `tls_bind_port` and the ports of the listeners in `config.toml`
- hassio: the options form shows its names and descriptions again; the file with them could not be read
- hassio: two cameras with the same name in `config.toml` stop the app with `Duplicate camera name`; they became one camera with the address of the second, without a word
- hassio: apply `talk_dir`, `cloud_account`, `cloud_password` and `[cameras.talk_config]` from the TOML overlay; they were ignored
- hassio: the `config.toml` that the app writes on its first start shows the right defaults for `gap_threshold_secs` and `discovery`, and names the keys for talk, the cloud account and TLS to the broker. The old file stays as it is: check it for `gap_threshold_secs = 1.0`
- the feature lists to copy from the README and the sample config left out the PTZ preset select and the PIR switch; without `features` Home Assistant gets all entities
- HA availability follows the bridge LWT as well as the camera; `{prefix}/status` is set `online` on every connect
- discovery configs stay retained on shutdown, so HA keeps entities and their customisations across restarts
- mqtt: a camera with `enabled = false` no longer gets a retained `disconnected` status when bairelay stops
- publishes never block on a dead broker; retained control messages are ignored
- entity names carry only the feature; HA adds the device name (upstream #13)
- the entities of a feature that is switched off, by `features` or an `enable_*` option, disappear from Home Assistant at the next connect of the camera, and so do the pan buttons and presets of a camera without PTZ; they used to stay for ever
- Home Assistant shows the motion of a camera as unknown after a start of bairelay, and no preset after a start or once the camera no longer has it; it ignored both messages and kept the old value
- the preset select in Home Assistant, and `status/ptz/preset`, no longer show the old preset after a pan, after a move to an id without a name or after a move that the camera did not answer; they are empty then
- `control/ptz/assign` reads the list of presets again: the new preset is in the select and `control/ptz/preset` finds its name at once, where both waited for the next connect of the camera or `query/ptz/preset`
- the discovery messages no longer hold the UID of the camera, which every client of the broker could read
- the discovery messages no longer hold the address of the camera. Home Assistant refused the entities of a camera that got the address of another one, and put several cameras with one address, the channels of an NVR, into one device. The devices that it already has stay as they are, with their entities, names and areas. A camera with a new `name` or `topic_prefix` is a new device; it joined the old one by its address
- status LED, IR, PIR, Floodlight Tasks and Reboot are in the configuration part of the device page in Home Assistant, and Battery in the diagnostic part. They leave the generated dashboards, and "turn off everything" for an area no longer switches off PIR detection or the floodlight schedule. Home Assistant moves entities that it already knows at its next restart, or when you reload its MQTT integration
- the motion sensor has the class `motion`: Home Assistant shows Detected / Clear and offers it in the automation editor
- `enable_preview = false` removes the picture entity of the camera from Home Assistant; it stayed empty or showed an old picture
- a preview picture with a side over 8192 pixels goes out without the CONNECTING / SLEEPING caption, and the caption is never larger than on a 4K picture; drawing it could take gigabytes of memory and minutes of CPU
- a preview picture is published when it or its caption changes, and once after a reconnect to the broker; the unchanged picture of a sleeping camera went out every 2 s, about 21 GB a day at 0.5 MB a picture
- the caption of a preview follows the picture: only a new picture goes out without one. The old picture of a camera that refused a new one looked live, and a new one could say CONNECTING; `query/preview` never draws a caption

### Protocol fixes

- the logout carries the camera password only in a session whose key is made from the password; before, whoever posed as the camera could pick a weak cipher and read it
- a camera that picks login cipher 0x03, such as an Argus 2, is read as AES; the login ended with `Unknown encryption: 3` (known from one captured reply, not tried on such a camera)
- UDP: ACKs report the measured receive rate in bytes/s (the field the camera's congestion control reads, see neolink #428); we sent ACK spacing in µs, which throttled high-bitrate streams on UID/P2P connections
- UDP: reorder buffer can no longer deadlock when full; wrap-aware sequence handling; a missing packet is waited for as long as the 14 s timeout, which resets only on in-order progress (skipping it broke the next message, and with it the session)
- UDP: a packet that the host cannot send, for example while its network restarts, counts as lost and gets a warning; it ended the session with an unrelated error, and some sessions went on from a new port that the camera did not know
- UDP: packets from other hosts no longer take places in the queue of the camera, and a relay disconnect ends only a session that runs over the relay
- UDP: on Windows a closed port at the camera's address no longer stops the local search or ends the session (not tried on Windows)
- UDP: the first packet of a session is acknowledged within 10 ms, not after up to 500 ms, in which the camera could send it again
- UDP: ACK truth table capped at 200 bytes; undecodable or foreign datagrams are dropped instead of ending the session; D2C_DISC only ends the session when it matches our cid/did
- UDP: an unexpected value in a field that bairelay does not use no longer loses the message; a client that sent a number in the `<debug>` of its wake request could not wake a camera
- UDP: answer post-connect D2C_T with C2D_A; heartbeats keep the discovery tid; remote discovery no longer fails when R2C_C_R has no `dev`
- FullAes: keep the clear tail of binary payloads past `encryptLen`
- TCP: a clean EOF fails subscribers immediately; a stalled subscriber no longer blocks routing for the whole connection
- BcMedia: cap frame size fields, resync on the next magic instead of clearing the buffer, reject AAC frames with mismatched size fields
- BcMedia: drop a video frame with more than 1024 NAL units and limit the video that waits in the pacer or for a slow viewer to 32 MiB per stream, together with the last keyframe; a hostile camera could use up the host's memory
- XML from a camera is read up to 256 KiB, and a snapshot ends when it is longer than announced; one message of 8 MiB could take 320 MB of memory, also before the login
- an empty, negative or repeated value in a part of a camera message that bairelay does not use no longer loses the whole message, such as the login reply, the capabilities or a motion event
- an XML payload that fails to parse no longer ends the connection; legacy frames consume their body; binary mode keyed by (msg_id, msg_num)
- an empty ability map (account cameras) no longer fails every gated command
- snapshot subscribes before sending the request; PTZ zoom no longer panics on an inverted range

### RTSP fixes

- stream: the per-camera `stream` option takes effect; it was accepted and ignored. A config with `stream = "main"` now refuses `/sub`, and the reverse
- stream: when the connection to the camera breaks, the log gives its reason with `stream finished unexpectedly`; it used to blame a `decode error`
- stream: a camera that never answers the start of a stream no longer keeps its TCP connection open for ever, and a refused start is logged with the camera's code
- rtsp: a player that stays connected for 30 s without a session is no longer logged as `slow-loris`
- stream: after a gap that was filled with the last picture, timestamps only move forward and the video starts with a keyframe; they jumped back by seconds and the picture was smeared
- stream: sound and picture stay together when media is lost on the way from the camera; the sound was ahead by the length of each hole until the player reconnected
- stream: a gap is filled with one keyframe per second instead of five
- stream: a player that connects starts at the current time, also while the camera is silent. It got a step as long as the silence, and mpv with low latency stood still for that long
- stream: after a stall of the network the viewers stay connected, and the stream catches up at no more than twice the speed; the frames that had waited went out at once, and every viewer was cut off
- stream: the delay that a short stall leaves goes after 1 to 2 minutes without another one; up to 250 ms stayed until the last viewer left, so a mains camera was 440 ms behind in place of 200 ms
- stream: video is smooth again after a pause of more than 5 s; it used to stutter until the stream restarted
- stream: when more video waits than the pacer can hold, the stream goes on at the next keyframe instead of with a smeared picture
- ADPCM camera audio is decoded high nibble first; the wrong order distorted it
- a camera whose audio was switched off serves its video without sound; every viewer got a 503 until bairelay was restarted
- a stream without sound is waited for once, for 3 s after its first keyframe; each DESCRIBE and each SETUP waited 3 s, also of a stream that had run for hours
- a new stream of a camera starts with the sound format of the last one, or without sound when that had none; an Argus with sound took up to 2 s longer for each start, and a camera without sound that was not reached at startup, or whose sound was switched off later, 3 s. After the sound of a camera is switched off, the players of the first stream are disconnected once, after 4 s of video
- main and sub each keep their own last keyframe; with both open, a new viewer could first get the keyframe of the other stream, in the wrong codec
- a stream that the camera refuses or ends is reported at once; DESCRIBE and SETUP waited out the 15 s (5 s on mains) for the first keyframe
- demux client interleaved data (RTCP RR over TCP) and pipelined requests instead of replying 400 and closing
- PLAY response is written before media; RTP-Info carries the track URL and the SETUP-chosen seq
- sound and picture start in step in ffmpeg-based players (Home Assistant, Frigate, mpv); they were apart by up to the keyframe interval of the camera, by a different amount on each connect
- a new viewer gets each keyframe once, and a player that sends PLAY some seconds after SETUP gets live video; it got one picture and then nothing
- one address holds at most 64 of the 256 connections of an RTSP port, and a reached limit is in the log; one device could lock out all viewers without a password
- without free file descriptors the RTSP server waits 100 ms before it accepts again; it ran at full CPU load and wrote several MB of log per second
- a SETUP that is repeated before PLAY moves the stream to the new ports, and each connection has at most two sessions with one video and one audio track; one player could take all 500 UDP port pairs and the file descriptors that the cameras need
- SETUP answers 404 for a track that the camera does not have
- PAUSE stops the media until the next PLAY, which goes on with a keyframe; it had no effect, and a player that did not read during the pause lost its session
- TCP writes time out after 5 s
- video over TCP goes out in writes of about 16 KB in place of one per packet; a 4K keyframe takes about a tenth of the CPU time to write
- a stream takes about a third less CPU time in bairelay itself: the read buffer is no longer filled with zeros before each read, and the search for the NAL units is at least ten times as fast
- Digest accepts the RFC 2069 no-qop form (VLC, openRTSP); constant-time credential compares; Basic is only offered over TLS
- VLC and other live555 players can log in: a SETUP signed with the URL of the stream was refused with 403
- RTSPS refuses UDP with 461, so players use TCP inside the TLS connection; the video went out unencrypted over UDP
- a TLS proxy (stunnel, HAProxy, nginx) can stand in front of the plain RTSP port, for players over TCP; each `rtsps://` address got a 400 there
- a player that starts TLS on the plain RTSP port is refused at once, with the reason in the log; it hung for 30 s, and the log spoke of a slow-loris attack
- SETUP takes the first supported transport of a list, `OPTIONS *` gets 200 (was 400), and the `Server` header names the running version (was always 0.1.0)
- when a stream ends on the server (camera reconnect, slow player, failed write), the RTSP connection closes with it, so players over TCP reconnect at once; they showed a frozen picture for up to 30 s or for ever
- a UDP stream goes on after a short network gap of the host; the first packet that could not be sent ended it
- a player over UDP that shows only with RTCP that it is alive (openRTSP) keeps its stream; it ended after 30 to 35 s
- a player that connects over a link-local IPv6 address gets its stream over UDP; SETUP answered 500
- when no UDP port is free, SETUP answers 461 in place of 500, so players use TCP
- the log says why a player was lost: the error of the failed write, or no keepalive for 30 s with the name of the camera; a player that vanished was reported as a slow-loris
- each refused player leaves a log line with the reason: login, camera name, path, permission, transport, UDP ports. With `[[users]]`, the login comes before the path (401 before 404), and a request without one leaves no line
- a wrong password gets 401 with a new challenge after a pause of 1 s (was 403 at once); a user outside `permitted_users` gets 403 on DESCRIBE (was 503)
- 501 for unsupported methods, 454 for SETUP on an unknown session, SET_PARAMETER keepalive
- SDP uses `IN IP6` for IPv6; AAC track omitted without a config; H.264 FU-A keeps the F bit; no marker on every PCMU packet; CRC-protected ADTS headers stripped correctly
- remove the unused P-frame buffer, RTCP sender reports and session state machine

### Camera lifecycle fixes

- camera: a failed Support request is repeated during the session, after 5, 10, 15 and 20 s and then every 30 s; one failure used to keep a battery camera awake and its Home Assistant entities missing until the link dropped
- motion: a motion subscription that the camera never answers is tried again after 10 s, with a warning; motion and doorbell presses used to stay silent for the whole session
- mqtt: with a `battery_update` or `floodlight_update` above 5 s the first poll comes 5 s after the connect, and up to three more follow until the camera answers; a battery camera went back to sleep before a long interval had passed, so its level never appeared
- camera: an end of motion without motion no longer restarts `motion_wake_hold_secs`; it kept a doorbell awake for longer than set after a press
- mqtt: the PIR state, the LED state and the PTZ presets are asked again during the session until the camera has answered once; one refused request used to leave them unknown until the next connect, and Home Assistant without the preset list
- webhook: a doorbell that gives no answer when bairelay stores its address is asked again during the session, 5, 10, 20, 40 s and so on after the first time, at last every 10 min; it was asked once per connect, and after a restart of bairelay a press on it could then not wake anything
- battery: a camera with `power = "battery"` or `idle_disconnect = true` that refuses the login, or gives no answer to it in five tries, is left asleep until a viewer, a command, a push or a restart needs it, and the log says so once; each try woke it, up to 48 times a day with a wrong password. With an unknown power source it is tried as before
- battery: a camera that a server wakes, but that never gets through to bairelay, was woken every 75 s without end, for example behind a firewall that drops its packets. After five such tries in a row, or fifteen with an unknown power source, the next ones come after 5, 10, 20 and then every 30 min, and one warning says what helps. A push, a webhook call or `control/wakeup` still brings a try at once. This applies until the first session after a start, and not with `power = "mains"`
- camera: when a viewer gets no stream because the camera is not connected, the log line names the reason of the last failed try
- camera: a push, a webhook call or `control/wakeup` that comes in the pause before the next connect ends it, and one that comes while a try is running that then fails is followed by the next try at once; about half of them came to nothing in a pause of 60 s, and a camera that slept in between started with that pause again. After a refused login the pause of 5 to 30 min stays as it is
- camera: a battery camera that was not reachable in the first 30 s after a start, for example after a power cut, is tried until it has connected once, also with `power = "battery"` or `idle_disconnect = true`; it used to be parked, unknown to Home Assistant, until somebody opened its stream
- battery: a camera stays awake for 15 s after an MQTT command, a query or a talk clip and for 5 s after motion, a push, a webhook or `control/wakeup` (once their own hold has ended), no longer for `idle_disconnect_timeout_secs`, which now counts for viewers and the startup wake only. A battery query costs 17 s awake instead of 47 s, a PIR push 35 s instead of 75 s. A floodlight switched on by hand burns for 30 s, so it can show as off before it is
- camera: a session of a battery camera lasts at least 15 s; when the viewer or the startup wake had given up while the camera was connecting, it ended before battery level and preview were read
- camera: at the start bairelay opens only a stream that RTSP serves: the one that the `stream` option names, and none with `stream = "none"` or `bairelay mqtt`; it had each camera send its main stream, also when nobody could watch it
- motion: all alarm events of the camera's channel in one message count, not only the first, so `none` from one lens no longer hides motion that the other reports
- log: the lines about login, connection and stream name their camera as `camera{name=front}`; with several cameras, about forty of them could not be told apart
- log: each RTSP request that wakes or holds a camera is logged with camera, stream, user and client address, and each RTSP session with its duration when it ends; a player or a health check that drains a battery left no line. The line about an MQTT command that wakes a camera names the command, and the wake server names the client whose request wakes a camera
- log: a `power` setting that contradicts what the camera reports gets a warning with its effect, `Connected` shows `support_battery` also with a configured `power`, and a power source that is detected later in the session is logged
- log: a camera that offers no motion to its account gets one warning; the sensor stayed unknown without a word. A floodlight listener that fails is a warning too
- log: a lost connection is logged with its cause, and the keepalive warnings carry the last error
- log: a sleep and wake cycle of a battery camera has three lines, `Waking the camera`, `Connected` and `Disconnected` with the reason, no longer ten; a camera that is away has one warning per try. The steps of the search and the login are at debug (`-v`)
- log: `too much waits to be sent; dropping frames` counts the frames that found no room for each stream, and picture and sound apart; the losses of one camera could keep those of another out of the log for a minute
- log: a refused player, `RTSP client asks for the stream` and `Motion push from camera` get at most one line a minute for each address, reason and camera. The others are at debug (`-v`), and `left_out` in the next line counts them; one device on the network could write thousands of lines a second without a password. A tool that counts `RTSP login refused`, such as fail2ban, sees one a minute
- log: `Startup wake cycle complete` no longer comes when Ctrl+C or a port that is in use ended the start before that
- battery: the level is polled, and its Home Assistant entity shown, only for a camera that reports a battery or has `power = "battery"`, and then also after refusals; a camera that refused three times while it woke up used to lose its level until a restart. A camera that does not name its power source needs the setting and gets a warning
- a watchdog disconnect request can no longer kill the next session
- dead stream sources are replaced and their RTSP sessions closed; pruned readers are awaited
- the cloud login token is fetched before the camera is woken, so a failing cloud login no longer wakes it every minute
- a `cloud` camera that does not offer the cloud login is tried again after 5–30 min, not woken every minute
- remove the second login of a cloud camera, with its own `password` and `getAccesskey`; no known camera reached it
- a cloud login that Reolink refuses is retried after 5–30 min, not every minute; one-shots exit with 4 instead of 5
- a trace log no longer holds the cloud login token, nor the content of a late camera reply, which could be the webhook address with its token
- a `config-cloud-auth.json` that bairelay cannot read gets a warning at start; it was ignored without a word. The messages about `cloud-authorise` say that bairelay must be restarted after it
- the credential of `cloud-authorise` is used for its 90 days, not only for 30 (a file from an older version keeps its date); when Reolink refuses the refresh token, the password and the trust token are tried
- errors of the cloud login name the cause (DNS, certificate, timeout) and the HTTP status, and none quotes an access token
- network errors read as plain text, such as `Connection refused (os error 111)` and `no answer in time`; they were printed as Rust debug values or as `Timeout`
- a camera that is not found gives the reason for each way that was tried, such as `192.168.1.5:9000: Connection refused (os error 111)`; the log and the one-shots said only `Timed out while waiting for camera reply` or `Cannot contact camera at given address`
- a `uid` that the register server does not know, for example after a typing error, is named as the reason; the log said only that no answer came
- the twelve `p2p*.reolink.com` names are looked up at the same time: one name without a DNS answer could fail each search through Reolink's servers. Without internet each search writes one line with the camera's name, no longer twelve warnings
- a camera found through Reolink's servers or the wake server connects 2 s earlier: bairelay waited until it had repeated a message that gets no answer. A relay that does not answer no longer holds back a direct connection for up to 15 s
- on a host with Docker, a VPN or several networks, the camera gets the address of bairelay that leads to the register server; it could be that of a Docker bridge, which the camera cannot reach
- a camera that dials bairelay from its address in the local network is accepted, not only one that uses its public address
- a camera that refuses a UDP session no longer counts as found; the log has the refusal, and the search goes on
- a sleeping camera with `address` and `uid` is woken up to 3 s earlier: an address that does not answer over TCP is given up after 1 s, not 4 s
- an `address` with a port uses only that port; bairelay also tried 9000 on the same host, which behind one router can be another camera. A wrong port that worked this way has to be corrected in the config
- the logout at the end of a session or of a one-shot reaches the camera, also when bairelay stops while a camera is still waking up; about half of them were lost, and the camera then holds the session until its own timeout, which can keep a battery camera awake
- a one-shot that Ctrl+C or SIGTERM ends logs out first, and stops a `ptz` move or a `talk`; the camera kept the session, a battery camera stayed awake, and the move went on. It takes 1 s at most, and a second Ctrl+C ends it at once
- a preview snapshot in flight no longer keeps the connection open after the end of a session, for up to 22 s
- the main and the sub stream of a camera that no longer answers stop together, in 5 s instead of 10 s, before bairelay connects again
- a refused login names the camera's code and what to do: check the password, or for a camera that wants the cloud login how to get it back to the password. The log said `Authentication failed, check credentials` in each case
- a camera that refuses the login because it is still waking up (code 400) is tried again after 2, 4, 6, 8 and 10 s, not after 5 min; if it still says so, the pause is 5–30 min as after a wrong password
- a camera that accepts the connection but does not answer the login is given up after 30 s, as in the one-shots, no longer after up to 100 s, and it has these 30 s also after a long search
- a camera that offers the cloud login but accepts its password no longer logs a warning at every connect
- a camera that accepts the password but refuses the list of its abilities stays connected; bairelay dropped the session and tried again for ever. A camera that is still waking up (code 400) is asked for the list again for up to 12 s; without it, a battery camera that shows its battery only there was held awake
- a request that the camera refuses is reported as `the camera refused request 109 with code 400`, no longer as `Service Unavailable`
- a refused pan, zoom, preset, reboot, clock, motion or talk request names the code of the camera too; the message said only `unexpected camera reply`
- a request that the camera never answers fails after 10 s, so an MQTT command replies `FAIL` after 10 s and not after 30 s. When the camera does not answer the question for its abilities, the session starts without them; the login failed
- UDP: a session without data from the camera ends after 14 s, no longer after 10 s, which is as long as a request waits. A battery camera that did not answer the question for its abilities, also after a refusal while it was waking up, was connected and woken again and again, and a one-shot without an answer could not log out. A camera that also leaves the next question without an answer keeps its session too
- login failures retry on a 5–30 min backoff instead of stopping the camera; the daemon only exits on shutdown
- session setup requests time out; keepalive drops a dead connection on the first probe; connect backoff resets only after a stable session
- video RTP timestamps stay monotonic across the camera's 71.6 min µs wrap; codec seeded from the BcMedia tag
- `idle_disconnect_timeout_secs` works as written below 30 s; 10 s was raised to 45 s with a warning
- `timeout` under `[cameras.pause]`, neolink's key for it, has no effect any more, and a warning at the start says so: a neolink value such as `2.1` would send a battery camera to sleep 2 s after the last viewer. Set `idle_disconnect_timeout_secs` instead; without it the time is 45 s
- grace period requires the full idle window; motion wake hold released 60 s after the last Start; motion/AI cleared on teardown

### Services, commands and configuration

- snapshot, mqtt: `bairelay snapshot` and `query/preview` wait for a battery camera that has just woken up; `query/preview` replies `FAIL` when no picture was published
- battery, mqtt: `bairelay battery` and `query/battery` wait for a battery camera that has just woken up; a camera without a battery now takes 12 s to fail, and `query/battery` then replies `FAIL`
- one-shots exit with 4, not 5, when the connection breaks in the middle of a request or a stream, and when Reolink's servers cannot be reached for the cloud login
- users: `add` with a name that the camera has already, and `password` and `delete` with one that it does not have, exit with 2 instead of 5; with `--json`, `kind` is `usage` instead of `protocol`
- users: Ctrl+C at the password prompt exits with 130 instead of 1. SIGTERM and SIGINT from outside end the prompt too, also when the password comes from a pipe, and the terminal shows again what you type; the command waited for Enter, and a second signal left the terminal without echo
- cloud-authorise: exits with 3 instead of 2 when `cloud_account` or `cloud_password` is missing, with 1 instead of 4 when it cannot write the credential, and with 2 instead of 4 when no code is entered
- services: `bairelay services <camera>` asks the camera once, not six times, and fails when the camera refuses or does not answer; it printed six rows with port 0 and ended with 0
- services: the list shows `-` in place of port 0 for a service that the camera does not report; `--json` still has `0`
- one-shots: control characters in names, versions and errors that come from the camera or from Reolink are printed as text, such as `\u{1b}`, or `\u009b` with `--json`; a hostile device could rewrite the terminal or add lines of its own
- log: control characters in a text of a camera, of Reolink or of a client are printed as text there too; until now such a text could rewrite the terminal or add lines to the log
- pir, services, mqtt: `bairelay pir`, `bairelay services`, `control/pir` and `query/pir` wait up to 12 s for a battery camera that has just woken up, as a snapshot does; they gave up after 2.5 s. A camera without PIR now takes 12 s to fail
- snapshot: a large picture over a slow link is no longer cut off after 10 s. A snapshot fails when the camera sends nothing for 10 s
- snapshot: two requests for a picture at the same time, such as the preview and `query/preview`, wait for each other; the second one used to fail with `Simultaneous subscription`
- wake server: a sender that knows one camera's UID can no longer fill the table of cameras, which kept battery cameras asleep until a restart; queries for a UID that is not configured get no answer, and a camera whose address changes is logged once
- wake server: a camera with a `uid` shorter than 16 characters is ignored, with a warning at start and in `check-config`; before, only its wake requests were refused
- wake server: a camera whose `uid` is not in the config, for example after a typing error, is named once in the log; text from a packet is quoted there, so a sender can no longer write lines of its own
- wake server: a wake request for a camera that sends no heartbeats is logged once, with the time since the last one; it was refused without a word
- wake server: a camera that asks for its place twice can register with either answer; the second question used to make the first answer void, so a host that knows the UID could keep a camera from registering
- wake server: a reply that cannot be sent to somebody without a configured UID is logged at debug (`-v`); a host on the network could write thousands of warnings a second that way
- wake server: a crash in it ends only the wake server, with an error in the log; it used to stop bairelay with exit code 0
- push listener: a push from an address that several cameras share, for example behind one NAT, counts for none of them; it used to wake a random one and report motion for it
- webhook, wake server: after the host gets a new IP address, cameras are sent to the new one; the old one, or 127.0.0.1 after one failed lookup, was kept until a restart
- config: `bind`, `push_listener_addr` and `webhook_addr` take an IPv6 address with or without brackets; before, no spelling of `::` worked for RTSP and the wake server together. On a `::` socket the wake server gives cameras plain IPv4 addresses
- config: `check-config` refuses an address that is no IP address, two TCP listeners on one port and a `[wake_server]` that cannot start; it said `config OK` and bairelay stopped at start. Such an address now stops every command, also in the block of a listener that is off
- config: `check-config` loads the RTSPS certificate and `tls_client_ca` too; `bairelay mqtt` no longer reads them, so a bad one stops only the modes that serve RTSP
- config: `bairelay mqtt` without an `[mqtt]` section stops with an error; it held the cameras and had no output. `mqtt-rtsp` says in the log that only RTSP is served
- config: `[push_listener]` and `[webhook]` stay off with a warning when MQTT does not run; each event kept the camera awake for more than a minute and nobody was told
- config: `check-config` and the start refuse values that can never work: a `broker_addr` with a port or a scheme, an address such as `192.168.1.300` or `192.168.1` (which was read as 192.168.0.1), a cloud camera with an empty `cloud_account` or `cloud_password`, and a `uid` that is empty or has a character other than a letter or digit. A camera with such a `uid` worked until now if its `address` answered: remove the `uid`, or correct it
- config: the Neolink spellings of `stream`, `discovery` and `max_encryption` load, such as `mainStream`, `Relay` and `BCEncrypt`; `permitted_users = ["anyone"]` gets an error that says what to do
- config: a warning when `tls_client_auth = "require"` is set while the plain RTSP port serves the same cameras without a login
- config: a private key that is pasted into `certificate`, which takes a path, is no longer written to the log
- config: an empty camera `password` is refused at start, unless `max_encryption = "none"` or the camera is a cloud camera; such a login failed every time, without naming the reason
- config: an error in the config file or the add-on overlay names line, column and problem, no longer the whole line, which can hold a password; `cloud_account` and `cloud_password` in the wrong table are named as misplaced, and the hint for `bind_addr` names the key `bind`
- users: `users <camera> add` and `delete` read the list again and fail when the camera did not make the change; a camera that ignored it without an answer was reported as done
- floodlight: `bairelay floodlight <camera> on` and `off` succeed as soon as the camera accepts the command; they used to wait for a status message that may not come, and failed with exit code 1 while the light was on
- snapshot: `bairelay snapshot` without `-f` on a terminal ends with a message and exit code 2; it filled the screen with the bytes of the picture
- snapshot: a picture that cannot be written, for example on a full disk, leaves the old file of that name as it was; it used to be emptied
- snapshot, services: an output path in a missing directory, a directory or read-only file as output and port 0 are refused before bairelay contacts the camera; before, they woke it for nothing
- messages: a misspelled camera name lists the names in the config, a missing config file says how to pass one, and a broker without a connection is named with its address; the prefix `usage error:` is gone
- talk: the error for a camera that does not advertise two-way audio says that a battery doorbell needs an empty `[cameras.talk_config]` table
- services: after a port change of `baichuan` bairelay says that the port in `address` has to change too
- `--help` explains the arguments of `ptz`, `services` and `users`
- log: the times stay right after a clock change; they were an hour off until a restart
- log: a mistake in `RUST_LOG` is reported, and an empty `RUST_LOG`, which docker compose makes of `RUST_LOG=${RUST_LOG}`, counts as not set; it hid everything but errors
- set-time: `--json` returns the clock that was set as RFC 3339 in `time`, for example `2026-12-27T07:15:00+01:00`; the field was called `utc` and held local time in a format of its own. The message without `--json` shows the same text
- users: `--json` returns `added`, `password_changed` or `deleted` in `action`; a changed password was `password changed for`
- users: `password` says that the new password was sent and how to check it; it said `password changed` also when the camera did not answer. `--json` still returns `password_changed`
- battery: `bairelay battery` reports temperature and adapter status (from upstream PR 20)
- `--dump-bcmedia` no longer writes a `.meta.json` file next to each capture; nothing read it, and its start time was wrong after a reconnect
- docs: the examples for `[push_listener]`, the add-on's `config.toml` and `users add` were refused by bairelay; they work as written now
- docs: the guide for cloud cameras said that video never takes Reolink's relay, but it can, for them and for every camera with only a `uid`; README.md lists the discovery modes and how to keep bairelay off Reolink's servers
- docs: `docs/architecture.md` lists every MQTT topic with its payload and reply; until now most of them could only be read from the code
- docs: README.md and the add-on documentation name the stream addresses and say that a renewed certificate needs a restart
- nightly binaries name their commit in `--version`, the start-up log and Home Assistant, as `1.1.2+nightly-abc1234`; all of them called themselves 1.1.2
- changing the floodlight schedule, a LED, the IR light, the PIR sensor, a service port, the clock or the webhook of a doorbell sends the camera's other settings back as they were; settings that bairelay does not know were lost, and floodlight settings that the camera had left out went back as 0
- wake server only serves configured UIDs, matches exactly (or plus the 4-character firmware suffix) and runs one wake burst per camera
- push listener matches cameras by address without the wake server (upstream #9); backs off on accept errors; handles v4-mapped peers
- webhook alarm takes the wake hold before publishing
- one-shots load the MFA trust token; `users` prompts before connecting; CLI and MQTT PTZ share one move/stop path; timeouts exit 4
- config: durations above one day are rejected; parse errors keep line and column; trust token file created 0600

### Toolchain and dependencies

- Rust 1.101, edition 2024 (was 1.94.1 / 2021)
- nom 8, rand 0.10, reqwest 0.13 (cloud HTTPS now verifies against the OS trust store), toml 1, aes/cfb-mode on cipher 0.5, x25519-dalek 3, rcgen 0.14, criterion 0.8, rtsp-types/rtp-types 0.2, sdp-types 0.3, quick-xml 0.43, rpassword 8
- replace unmaintained `get_if_addrs` with `if-addrs` and `rustls-pemfile` with `rustls-pki-types`; drop `lazy_static`, `regex` and `crossbeam-channel`

## [1.1.2] — 2026-06-08

Maintenance release:
- Renamed crates to avoid clashing namespaces
- Published to crates.io
- Updated CI to fix code review issues
- Added automattic crates.io publishing

### Changes

- codeql: build-mode none + v4 actions
- ci: explicit workflow permissions + codeql advanced setup
- ci: auto-publish to crates.io on release publish
- bairelay: fix cargo exclude patterns with leading slash
- bairelay-neolink-core: pin env_logger dev-dep for crates.io
- crates: exclude unneeded files.
- crates: update documentation, add publish-crates.sh
- crates: workspace.dependencies, polish, release.sh bump
- rename: bairelay-* namespace for crates.io publishing

## [1.1.1] — 2026-05-15

HAOS App fixes and improvements:
- separate `address` / `uid` / `username` / `idle_disconnect` fields per camera (was a single `host_or_uid` blob).
- `/config/bairelay/config.toml` is now the authoritative editable config — bootstrapped from an annotated template on first start, merged with the form on every restart. The file no longer needs to restate `username` for partial-overrride camera entries.
- `/config/bairelay/effective.toml` written every start (read-only diagnostic of the merged result, with defaults stripped).
- HA MQTT discovery auto-enabled at default topic `homeassistant`; entities appear in HA without manual `[mqtt.discovery]` configuration.
- Configuration form labels and inline descriptions localised via `translations/en.yaml`.
       
### Changes

- release: mirror CHANGELOG section to hassio/bairelay/CHANGELOG.md
- hassio: config.toml authoritative; auto-discovery; UI labels
- hassio: split address/uid/username; add idle_disconnect (default true)
- hassio: pass --mqtt-ssl as flag; silence bashio Service-not-enabled noise
- docs: HA UI is Settings -> Apps -> Install app (renamed in 2026.2)
- tests: ip-monitor-route daemon kills Colima's re-added eth0 route
- release: arm64 case match; build+release skip on release:published
- ci: force rustup default stable after dtolnay; print rustup show
- Updated CHANGELOG.md and fixed release script.
- ci: pin toolchain via rust-toolchain.toml

## [1.1.0] — 2026-05-15

Added Dockerfile and initial Home Assistant Add-On support under `hassio/` then updated documentation accordingly.

### Changes

- hassio: rename map to homeassistant_config; drop default boot:auto
- hassio: set SHELL ash -o pipefail so sha256sum pipe propagates
- ci: pin hadolint-action to v3.3.0
- tests: persistent fix for Colima VM networking (route + DNS)
- hassio: real icon + logo from docs/logos/ source masters
- hassio: pin base image to ghcr.io/hassio-addons/base:20.1.1
- hassio: field-merge MqttServerConfig — preserve base topic_prefix
- docs: README install-as-add-on section + CHANGELOG 1.1.0 entry
- ha-verify: list --bairelay-as-container in --help; drop dead id file
- ci: hadolint + HA add-on YAML lint on every push
- testing: document HA add-on verification surfaces
- ha-verify: --bairelay-as-container runs the add-on image
- release.sh: replay block covers hassio manifest too
- release.sh: bump hassio/bairelay/config.yaml version in lockstep
- release.yml: docker job pushes per-arch images to GHCR on publish
- release.yml: publish SHA256SUMS alongside tarballs
- hassio: boot:auto + entrypoint /tmp comment
- hassio: treat --mqtt-port 0 as unset sentinel
- hassio: CHANGELOG + README stubs for the add-on directory
- hassio: DOCS.md — install, options form, TOML overlay, debug
- hassio: placeholder transparent icon + logo (replace later)
- hassio: s6 longrun service runs render-hassio-config + bairelay
- hassio: Dockerfile pulls SHA-verified tarball from GH release
- hassio: build.yaml pins hassio-addons/base 15.0.10 per arch
- hassio: config.yaml — slug, options, services, network
- hassio: repository.yaml at repo root for HA scanner
- hassio: rustfmt fixup for cmd.rs
- hassio: end-to-end CLI test for render-hassio-config
- hassio: wire render-hassio-config subcommand into CLI
- hassio: tighten merge — pin wake_server.enable, flag mqtt invariant
- hassio: top-level merge() ties top-level + per-camera passes
- hassio: merge_cameras combines HA-options + overlay by name
- hassio: merge_top_level overlays bairelay-wide knobs
- hassio: parse_overlay reads operator TOML
- hassio: pin build_base_config field mappings; cover half-set creds
- hassio: cover empty-camera + no-mqtt-injection + ssl paths
- hassio: build_base_config maps HassioOptions to Config
- hassio: add MqttServiceFlags struct for Supervisor injection
- hassio: parse Supervisor options.json into HassioOptions
- hassio: scaffold module tree for render-hassio-config
- build: target reproducible releases; bump workspace to 1.0.0
- readme: bump stated rust toolchain floor to 1.93

## [1.0.0] — 2026-05-03

First public binary release.

### Changes

- set_time: read DST and compensate, fix +1h drift
- mqtt: cache + republish status on broker ConnAck for HA recovery
- mqtt: title-case preserves caps + splits on `-`; fix Floodlight Tasks

## [0.9.0] — 2026-05-02

Initial repo published.

Bairelay is a pure-Rust replacement for [Neolink](https://github.com/QuantumEntangledAndy/neolink) for Reolink battery cameras (Argus class). Relevant Baichuan-protocol code from Neolink is vendored in `neolink_core`; everything else is a clean rewrite.

### Highlights vs Neolink
- Pure Rust, no GStreamer — single static binary, no native deps.
- Stable jitter-free RTSP / RTSPS with audio + video pacers, gap bridging and proper battery-camera lifecycle.
- Tighter Home Assistant integration via MQTT including image previews with overlays, reading camera presets, PTZ and more.
- HEVC handling that survives Home Assistant's `ffmpeg:` re-publish and go2rtc's snapshot transcoder.
- Local replacements for Reolink's cloud wake server `p2p.reolink.com` and motion-push listener `pushx.reolink.com` (experimental).
- Improved one-shot CLI subcommands and a `check-config` validator with a coarse exit-code table.
- TLS (`rtsps://`) parallel listener with optional client-cert mTLS.
- Drop-in compatible with Neolink configs via `mqtt.topic_prefix = "neolink"`.
- >2000 workspace tests, fuzz harness, live-verify rigs against real Argus hardware.

### Deferred
- Two-way audio (`talk`).

See `README.md` for full rationale and acknowledgements.
