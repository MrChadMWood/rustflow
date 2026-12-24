//! Private test fixture for the fixed completed-empty capture handoff
//! (`cut-empty`, `launch-empty`, `resolve-empty`). It is a trusted native test
//! writer, not a product route: Cargo builds it for this package's tests, and
//! the wheel packages only `flow-local`, which does not contain it.

#[cfg(target_os = "linux")]
#[path = "../capture_batch.rs"]
#[allow(
    dead_code,
    reason = "the schedule operator's capture orders need only the batch type"
)]
mod capture_batch;
#[cfg(target_os = "linux")]
#[path = "../private_operator_config.rs"]
#[allow(dead_code, reason = "the fixture uses only the private file readers")]
mod private_operator_config;
#[cfg(target_os = "linux")]
#[path = "../schedule_operator.rs"]
#[allow(
    dead_code,
    reason = "the fixture uses only the retained admission and profile"
)]
mod schedule_operator;
#[cfg(target_os = "linux")]
#[path = "local_preview/trigger_launch_wheel.rs"]
mod trigger_launch_wheel;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::io::Write;
    let args: Vec<_> = std::env::args_os().skip(1).take(3).collect();
    match trigger_launch_wheel::execute(&args) {
        Ok(data) => {
            std::process::ExitCode::from(writeln!(std::io::stdout().lock(), "{data}").is_err() as u8)
        }
        Err(error) => {
            eprintln!("flow-daily-root-fixture: {error}");
            std::process::ExitCode::from(flow_model::command::exit_code(&[error]))
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("flow-daily-root-fixture: Linux only");
    std::process::ExitCode::from(2)
}
