# Contributing to Bairelay

Thanks for your interest. This page says how to build, which checks a change has to pass, and where to read next.

## TL;DR

```bash
git clone https://github.com/janost/bairelay
cd bairelay
cargo build
cargo test
```

The [README](README.md#prerequisites) lists what this needs: rustup and a C compiler.

## What has to pass before a PR merges

```bash
cargo fmt --all
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo test
cargo tarpaulin
```

CI runs them on Linux for every push and pull request that changes more than the docs, and the tests on macOS once a day. Windows is built for the nightly but not tested. CI also runs clippy without `--all-targets`, checks the two crates outside the workspace, and lints the Home Assistant app.

`cargo fmt` needs `--all`; clippy, doc and test take all crates from `default-members` in the root `Cargo.toml`.

`cargo tarpaulin` fails below the `fail-under` of `tarpaulin.toml`. `docs/implementation.md` § Coverage policy has the targets for new code.

## Coding standards

- **Tabs, not spaces** — enforced by `rustfmt.toml`'s `hard_tabs = true`.
- **DRY** — three similar lines is the threshold to refactor; two is fine.
- **No half-finished implementations** — don't add error handling, fallbacks, or feature flags for scenarios that can't happen. Trust internal code; only validate at system boundaries.
- **Default to no comments** — well-named identifiers say *what*; only add a comment when the *why* is non-obvious (a hidden constraint, a workaround, a subtle invariant), in at most two lines. Don't reference the current task or PR. `tests/it/tree_rules.rs` checks the length.
- **Portability**: Linux and macOS come first; any OS-specific code goes in a separate file/module.
- **Definition of done**: code review + lint clean + tests + relevant docs updated. No exceptions.

## Reproducible build expectations

This project aims to be buildable reproducibly.

Release builds should not depend on:

- the current time, except through `SOURCE_DATE_EPOCH`;
- the current username, hostname, home directory, or absolute checkout path;
- the presence of a `.git` directory;
- network access during the build;
- nondeterministic filesystem ordering.

For binary releases, build with:

```bash
cargo build --release --locked
```

Before releases, check with `reprotest` where available. `docs/architecture.md` § Reproducible builds says how far the project gets.

## Commit style

`type(area): subject`, for example `fix(rtsp): ...` or `docs: ...`. The subject says what now works, in about 72 characters. After a blank line comes a body of `- ` bullets, each on one line, however long it gets. The diff documents *what*; the body documents *why* and any non-obvious *how*.

Good:

```
fix(log): each stream reports its own dropped frames

- the count of dropped frames was shared by the whole process, so the losses of a second camera could stay out of the log
- the warning says how many frames found no room since the last one
```

## Real cameras

`cargo test` needs no camera. A change to the RTSP path, the MQTT bridge or one of the listeners also needs a run against a real one, see `docs/testing.md`. **If you don't have hardware, say so in the PR**; a maintainer will run it before merge.

New parsers and state machines for untrusted bytes land with a fuzz target (`fuzz/README.md`) or a property test, and the fix of a fuzz crash with its input as a regression test.

## Where to read next

In rough order of "I want to understand the system":

1. **`README.md`** — what bairelay is, who it's for, how to run it.
2. **`docs/architecture.md`** — workspace structure, crate responsibilities, runtime patterns (the *how-it's-shaped*).
3. **`docs/implementation.md`** — API gotchas, design decisions, test helpers (the *what-bites-you*).
4. **`docs/testing.md`** — captures of a camera's stream, the Home Assistant rig, the checks on real cameras.
5. **`docs/cloud-interception.md`** — wire-level protocol reference for the wake server + push listener.

## Scope

Bairelay is built for Reolink battery cameras first. Battery doorbells and mains-powered Reolink cameras are supported. NVRs and other vendors are out of scope.

## Reporting issues

Use the [issue tracker of mgc8/bairelay](https://github.com/mgc8/bairelay/issues), the project this fork comes from. Its templates cover bug reports and feature requests. For protocol-level bugs, a pcap capture of the camera ↔ bairelay traffic is worth a thousand words — but **scrub camera UIDs, IPs, and credentials** before sharing.

## License

By contributing, you agree your contribution is licensed under AGPL-3.0-or-later, the same as the rest of the project. See `LICENSE`.
