//! One program, so that a change in `src/` is linked once. The tests share a process: what needs a
//! signal, an environment variable or an exit code starts `bairelay` itself.

mod cli_oneshot_test;
mod docs_match_the_code;
mod hassio_render_cli;
mod sample_config_parses;
mod tree_rules;
