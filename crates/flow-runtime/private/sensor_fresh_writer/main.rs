//! Separate mapped Linux test writer. No native store handle or native opener.
#![forbid(unsafe_code)]
#![allow(
    dead_code,
    reason = "only the fixture selector uses the shared private operator"
)]

#[cfg(target_os = "linux")]
#[path = "../../examples/orders_merge_operator/operator.rs"]
mod operator;
#[cfg(target_os = "linux")]
#[path = "../../../flow-cli/src/private_operator_config.rs"]
mod private_operator_config;
#[cfg(target_os = "linux")]
fn main() -> std::process::ExitCode {
    let args = std::env::args_os().skip(1).take(3).collect::<Vec<_>>();
    // Route only the fixture writer and receipt modes, never the ordinary dispatcher.
    let result = match args.as_slice() {
        [mode, config] if mode == "serve-receipt" => {
            operator::fresh_fixture::serve(config.as_ref())
        }
        [mode, config] if mode == "writer" => operator::fresh_fixture::write(config.as_ref()),
        [mode, config] if mode == "observe" => operator::fresh_fixture::observe(config.as_ref()),
        _ => Err(flow_model::Error("SENSOR_FRESH_WRITER_REFUSED")),
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("sensor-fresh-writer: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    std::process::ExitCode::FAILURE
}
