//! Test-only `so` binary built with `--features test-support` for Mesh integration tests.

use std::process::ExitCode;

fn main() -> ExitCode {
    so::run()
}
