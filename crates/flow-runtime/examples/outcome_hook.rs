//! Source-only one-shot operator for one independently provisioned SQLite hook.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "outcome_hook/adapter.rs"]
mod adapter;
#[cfg(target_os = "linux")]
#[path = "outcome_hook/operator.rs"]
mod operator;

fn main() {
    #[cfg(target_os = "linux")]
    if let Err(error) = operator::run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
    #[cfg(not(target_os = "linux"))]
    {
        eprintln!("the private outcome hook requires Linux");
        std::process::exit(1);
    }
}
