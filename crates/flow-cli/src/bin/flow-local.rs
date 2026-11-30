//! Linux native ordinary-task preview. Do not route through the legacy CLI.

#[cfg(target_os = "linux")]
#[path = "local_preview/runner.rs"]
mod runner;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    runner::main()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("flow-local: this preview requires Linux");
    std::process::ExitCode::from(2)
}
