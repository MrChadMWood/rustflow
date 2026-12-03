//! Linux native ordinary-task preview. Do not route through the legacy CLI.

#[cfg(target_os = "linux")]
#[path = "../private_operator_config.rs"]
mod private_operator_config;
#[cfg(target_os = "linux")]
#[path = "local_preview/runner.rs"]
mod runner;
#[cfg(target_os = "linux")]
#[path = "../schedule_operator.rs"]
mod schedule_operator;

#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    use std::io::Write;
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() == Some(std::ffi::OsStr::new("__daily_schedule_operator")) {
        // A private native entry, separate from the public Python shim and
        // ordinary runner. No stdout other than the bounded terminal result.
        let result = match (args.next(), args.next(), args.next()) {
            (Some(mode), Some(profile), None) => schedule_operator::execute(&[mode, profile]),
            _ => Err(flow_model::Error("INVALID_ARGUMENTS")),
        };
        return match result {
            Ok(data) => std::process::ExitCode::from(
                if writeln!(std::io::stdout().lock(), "{data}").is_ok() {
                    0
                } else {
                    1
                },
            ),
            Err(error) => {
                eprintln!("flow-local: {error}");
                std::process::ExitCode::from(flow_model::command::exit_code(&[error]))
            }
        };
    }
    runner::main()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("flow-local: this preview requires Linux");
    std::process::ExitCode::from(2)
}
