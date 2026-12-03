//! Opt-in operator entry for one preselected sealed observation turn.

fn main() -> std::process::ExitCode {
    #[cfg(target_os = "linux")]
    if std::env::args_os().len() == 1 && flow_runtime::observation::operator::run().is_ok() {
        return std::process::ExitCode::SUCCESS;
    }
    eprintln!("observation reader: no receipt confirmed; inspect the retained intent");
    std::process::ExitCode::from(2)
}
