//! The worker loop on the PostgreSQL store: the shared cases and a worker
//! process killed mid-task. Each test reads one fresh disposable database
//! from `RUSTFLOW_TEST_POSTGRES` and gives every case its own schema.

#![cfg(unix)]

mod exec_cases;

use exec_cases::Deployment;
use flow_store_postgres::v2::PostgresStore;
use postgres::{Client, Config, NoTls};
use std::time::Duration;

fn session() -> Client {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    config.connect_timeout(Duration::from_secs(5));
    // Bounds a broken fixture; never reached by a passing test.
    config.options("-c statement_timeout=30000 -c lock_timeout=25000");
    config.connect(NoTls).unwrap()
}

struct Pg(String);

impl Pg {
    fn fresh(label: &str) -> Self {
        let schema = format!(
            "exec_{}_{}",
            std::process::id(),
            &label[..label.len().min(40)]
        );
        drop(PostgresStore::initialize(session(), &schema, "deployment").unwrap());
        Self(schema)
    }
}

/// A case's schema is dropped once the case is done with it, unless the
/// case failed: a whole-suite run keeps one case's tables at a time, as each
/// relation left behind stays in the server's catalog and cumulative
/// statistics (dynamic shared memory, which a container's default 64 MiB
/// /dev/shm bounds).
impl Drop for Pg {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            session()
                .batch_execute(&format!("DROP SCHEMA \"{}\" CASCADE", self.0))
                .unwrap();
        }
    }
}

impl Deployment for Pg {
    type Store = PostgresStore;

    fn connect(&self) -> PostgresStore {
        PostgresStore::open(session(), &self.0).unwrap()
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn worker_loop_passes_every_case_on_postgres() {
    exec_cases::run_all(Pg::fresh);
}

/// Not ignored: it does nothing unless the test below starts it.
#[test]
fn killed_worker_child() {
    exec_cases::killed_child(|schema| PostgresStore::open(session(), schema).unwrap());
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn a_killed_worker_process_is_resumed_without_rerunning_successes_on_postgres() {
    let deployment = Pg::fresh("killed");
    let marks = std::env::temp_dir().join(format!("flow-exec-pg-killed-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&marks);
    exec_cases::killed_parent(&deployment, &deployment.0, "killed_worker_child", &marks);
    let _ = std::fs::remove_dir_all(&marks);
}
