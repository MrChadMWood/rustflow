//! Opt-in harness for a private association proof, not a packaged operator.
#![allow(
    dead_code,
    reason = "intentionally does not call the CLI dispatch entry"
)]

#[path = "../../src/named_operator.rs"]
mod named_operator;
#[path = "../../src/private_operator_config.rs"]
mod private_operator_config;
#[path = "../../src/schedule_operator.rs"]
mod schedule_operator;

mod runner {
    include!("../../src/bin/local_preview/runner.rs");

    mod definition_worker_provenance {
        include!("definition_worker_provenance.rs");
    }
}
