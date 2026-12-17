//! Opt-in operator entry for one preselected shared ordinary invocation.

// The shared runner also compiles the stock local command implementations.
// This executable selects only its preselected shared-worker entry.
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../asset_yaml_validation.rs"]
mod asset_yaml_validation;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../capture_batch.rs"]
mod capture_batch;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../named_operator.rs"]
mod named_operator;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../observation_local_profile.rs"]
mod observation_local_profile;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../partition_registry.rs"]
mod partition_registry;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../private_operator_config.rs"]
mod private_operator_config;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../private_postgres_reader.rs"]
mod private_postgres_reader;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "local_preview/runner.rs"]
mod runner;

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    {
        let mut args = std::env::args_os().skip(1);
        if args.next().as_deref() == Some(std::ffi::OsStr::new("--receipt-stdio")) {
            if args.next().is_none() && runner::operator_shared_receipt::run().is_ok() {
                return std::process::ExitCode::SUCCESS;
            }
            eprintln!("shared receipt: original acceptance unconfirmed");
            return std::process::ExitCode::from(2);
        }
        if runner::operator_worker::run().is_ok() {
            return std::process::ExitCode::SUCCESS;
        }
    }
    eprintln!("shared worker: no fresh acceptance; do not resend or repeat");
    std::process::ExitCode::from(2)
}
