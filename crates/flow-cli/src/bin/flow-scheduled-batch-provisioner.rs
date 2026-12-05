//! Separately installed, nondefault provisioner. Never a wheel entry point.

#[cfg(target_os = "linux")]
#[path = "scheduled_batch_provisioner/operation.rs"]
mod operation;
#[cfg(target_os = "linux")]
#[path = "../private_operator_config.rs"]
mod private_operator_config;
#[cfg(target_os = "linux")]
#[path = "../schedule_profile.rs"]
mod schedule_profile;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::io::Write;
    let args: Vec<_> = std::env::args_os().skip(1).take(3).collect();
    match operation::execute(&args) {
        Ok(data) => {
            std::process::ExitCode::from(writeln!(std::io::stdout().lock(), "{data}").is_err() as u8)
        }
        Err(error) => {
            eprintln!("flow-scheduled-batch-provisioner: {error}");
            std::process::ExitCode::from(flow_model::command::exit_code(&[error]))
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("flow-scheduled-batch-provisioner: Linux only");
    std::process::ExitCode::from(2)
}
