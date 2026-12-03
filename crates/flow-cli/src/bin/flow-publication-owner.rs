//! Operator-only, one-shot DB-host publication. No listener or dispatch.

#[cfg(target_os = "linux")]
#[path = "publication_owner/runner.rs"]
mod runner;

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    if runner::run().is_ok() {
        return std::process::ExitCode::SUCCESS;
    }
    if std::env::args_os().nth(1).as_deref() != Some(std::ffi::OsStr::new("--peer-child")) {
        eprintln!("publication owner: no fresh acknowledgement");
    }
    std::process::ExitCode::from(2)
}
