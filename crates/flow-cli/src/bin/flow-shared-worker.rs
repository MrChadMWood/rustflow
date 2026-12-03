//! Opt-in operator entry for one preselected shared ordinary invocation.

#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "local_preview/runner.rs"]
mod runner;

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    if runner::operator_worker::run().is_ok() {
        return std::process::ExitCode::SUCCESS;
    }
    eprintln!("shared worker: no fresh acceptance; do not resend or repeat");
    std::process::ExitCode::from(2)
}
