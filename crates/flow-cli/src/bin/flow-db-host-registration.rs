//! One-shot retained registration owned by the DB-host operator.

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
        if args.next().as_deref() == Some(std::ffi::OsStr::new("--retained-stdio"))
            && args.next().is_none()
            && runner::db_host_registration::retained_owner::run().is_ok()
        {
            return std::process::ExitCode::SUCCESS;
        }
    }
    eprintln!("DB-host registration: selection unconfirmed");
    std::process::ExitCode::from(2)
}
