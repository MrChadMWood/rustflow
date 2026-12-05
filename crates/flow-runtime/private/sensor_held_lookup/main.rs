//! Explicit-build, one-shot Linux held lookup proof. No installed entry.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[allow(dead_code)] // Same receipt implementation as the stock example; no stock modes here.
#[path = "../../examples/orders_merge_operator/operator.rs"]
mod operator;
#[cfg(target_os = "linux")]
#[path = "../../../flow-cli/src/private_operator_config.rs"]
mod private_operator_config;
#[cfg(target_os = "linux")]
mod runtime;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::{io::Write, process::ExitCode};
    let args = std::env::args_os().skip(1).take(3).collect::<Vec<_>>();
    match runtime::execute(&args) {
        Ok(value) => ExitCode::from(if writeln!(std::io::stdout().lock(), "{value}").is_ok() {
            0
        } else {
            1
        }),
        Err(error) => {
            eprintln!("sensor-held-lookup: {error}");
            ExitCode::from(flow_model::command::exit_code(&[error]))
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("sensor-held-lookup: this private proof requires Linux");
    std::process::ExitCode::from(2)
}
