//! Development entry points are separate from the product's command authority.
#![forbid(unsafe_code)]

mod contracts;
mod evidence;
mod evidence_applicability;
mod evidence_claims;
mod evidence_coverage;
mod evidence_io;
mod evidence_schema;
mod evidence_selection;
mod evidence_writer;
mod performance;
mod performance_analysis;
mod performance_coordinator_fixture;
mod performance_distribution_fixture;
mod performance_fixture;
mod performance_handoff_fixture;
mod performance_mapping_fixture;
mod performance_planning_fixture;
mod performance_probability;
mod performance_startup_fixture;
mod qualify;

use std::{env, path::PathBuf, process::ExitCode};

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    let Some(command) = args.next() else {
        eprintln!("usage: xtask <contracts|evidence|performance|performance-fixture> [options]");
        return ExitCode::from(2);
    };
    if command == "evidence" {
        return qualify::entry(args.collect());
    }
    if command == "performance" {
        return performance::entry(args.collect());
    }
    if command == "performance-fixture" {
        return performance_fixture::entry(args.collect());
    }
    if command != "contracts" {
        eprintln!("unsupported xtask command: {}", command.to_string_lossy());
        return ExitCode::from(2);
    }
    let project = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask is inside the workspace")
        .to_path_buf();
    let mut root = project.clone();
    let mut python = env::var_os("RUSTFLOW_DEV_PYTHON").unwrap_or_else(|| "python3".into());
    let mut seen_root = false;
    let mut seen_python = false;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--root") if !seen_root => {
                let Some(value) = args.next() else {
                    eprintln!("--root requires a path");
                    return ExitCode::from(2);
                };
                root = value.into();
                seen_root = true;
            }
            Some("--python") if !seen_python => {
                let Some(value) = args.next() else {
                    eprintln!("--python requires an executable");
                    return ExitCode::from(2);
                };
                python = value;
                seen_python = true;
            }
            _ => {
                eprintln!("unknown or repeated option: {}", flag.to_string_lossy());
                return ExitCode::from(2);
            }
        }
    }
    match contracts::verify(&project, &root, &python) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("contract check could not execute: {error}");
            ExitCode::from(2)
        }
    }
}
