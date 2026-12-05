//! Opt-in private orders merge sidecar for a disposable Linux deployment.
//! No registration in the installed stock CLI or SDK.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod operator;
#[cfg(target_os = "linux")]
#[path = "../../../flow-cli/src/private_operator_config.rs"]
mod private_operator_config;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::io::Write;
    use std::process::ExitCode;
    // Retain one excess argument so callers cannot override config endpoints.
    let args = std::env::args_os().skip(1).take(3).collect::<Vec<_>>();
    match operator::execute(&args) {
        Ok(value) => ExitCode::from(if writeln!(std::io::stdout().lock(), "{value}").is_ok() {
            0
        } else {
            1
        }),
        Err(error) => {
            eprintln!("orders-merge-operator: {error}");
            ExitCode::from(flow_model::command::exit_code(&[error]))
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("orders-merge-operator: this private sidecar requires Linux");
    std::process::ExitCode::from(2)
}
