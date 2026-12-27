# Live-camera fixtures

Hand-captured artifacts from real Argus cameras. The whole directory is gitignored except this file — fixtures are per-camera, may carry privacy-sensitive content, and drift with firmware. Recapture on demand.

## BcMedia stream dumps

The packets of each stream as the camera sent them, to look into a codec problem or to make a test sample (see `docs/testing.md`, "BcMedia captures"):

	cargo run -- mqtt-rtsp --dump-bcmedia tests/fixtures -c config.toml

Each stream produces `<cam>-<kind>.bcmedia`. No test reads this directory.

## abilityInfo XML

Ground-truth `<AbilityInfo>` per camera — reference data for `MissingAbility` gate decisions on `email.rs` / `services.rs` / `users.rs` / `pushinfo.rs`:

	cargo run --release -- abilities <CameraName> -c config.toml --json | jq -r .xml > tests/fixtures/<CameraName>.xml

`<CameraName>.xml` is the one-line re-serialised XML the camera replied with. `bairelay abilities` (no `--json`) also prints a parsed `(module, name, kind)` table alongside the XML for quick human inspection.
