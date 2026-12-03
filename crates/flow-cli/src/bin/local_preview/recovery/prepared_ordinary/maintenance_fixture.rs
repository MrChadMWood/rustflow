//! Disposable peer observer subprocesses. No installed entry point.

use super::*;
use std::io::Read;

const OPERATOR: &str = "/run/epoch/operator";
const SERVING: &str = "/run/epoch/serving/.s.PGSQL.5432";
const A: &str = "epoch_a";
const B: &str = "epoch_b";

fn input() -> Vec<u8> {
    let mut bytes = Vec::new();
    std::io::stdin().take(4097).read_to_end(&mut bytes).unwrap();
    assert!(bytes.len() <= 4096);
    bytes
}

fn scope() -> (Deployment, String, String) {
    let (namespace, incarnation, attempt, commit): (String, String, String, String) =
        serde_json::from_slice(&input()).unwrap();
    assert!(
        [&namespace, &incarnation, &attempt, &commit]
            .iter()
            .all(|key| valid_key(key))
    );
    (
        Deployment {
            namespace,
            incarnation,
        },
        attempt,
        commit,
    )
}

#[test]
#[ignore = "subprocess of the disposable PostgreSQL maintenance observer"]
fn initialize_store() {
    let dir = Path::new(OPERATOR);
    PostgresTasks::initialize_local_preview(connect(dir, "epoch-initialize")).unwrap();
    initialize(&mut connect(dir, "epoch-inventory")).unwrap();
}

#[test]
#[ignore = "subprocess of the disposable PostgreSQL maintenance observer"]
fn prepare() {
    let commit: String = serde_json::from_slice(&input()).unwrap();
    assert!(valid_key(&commit));
    let dir = Path::new(OPERATOR);
    let mut work = PostgresTasks::open_local_preview(connect(dir, "epoch-plan")).unwrap();
    let (id, worker) = submit_plan(&mut work);
    let socket = dir.join(".s.PGSQL.5432");
    let admission = claim_ordinary_once(
        &socket,
        &config("epoch-claim"),
        work.deployment(),
        &id,
        &worker,
        60_000,
        Instant::now() + Duration::from_secs(4),
    )
    .unwrap()
    .unwrap();
    let mut prepared = make(&admission.fence, "original");
    prepared.completion.commit = commit;
    let record = String::from_utf8(prepared.canonical_bytes().unwrap()).unwrap();
    println!(
        "EPOCH_FIXTURE {}",
        serde_json::to_string(&(admission, record)).unwrap()
    );
}

#[test]
#[ignore = "subprocess of the disposable PostgreSQL maintenance observer"]
fn provision_publisher() {
    let (admission, record): (Admission, String) = serde_json::from_slice(&input()).unwrap();
    let prepared = PreparedOrdinary::decode(record.as_bytes()).unwrap();
    let dir = Path::new(OPERATOR);
    let mut admin = connect(dir, "epoch-provision");
    let socket = dir.join(".s.PGSQL.5432");
    let owner = Inventory {
        socket: &socket,
        config: &config("epoch-bind"),
    };
    allocate_original_publisher(
        &owner,
        A,
        &admission,
        admission.lease_until_ms,
        &prepared.completion.commit,
        &prepared,
        Instant::now() + Duration::from_secs(4),
    )
    .unwrap();
    // The bounded fixture co-locates the publisher and original acceptance
    // privileges on one old principal so the observer has exactly one A route.
    admin.batch_execute("CREATE ROLE epoch_b LOGIN;
        GRANT USAGE ON SCHEMA flow_native_v1 TO epoch_a, epoch_b;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO epoch_a, epoch_b;
        GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO epoch_a;
        REVOKE INSERT, UPDATE, DELETE ON flow_native_v1.deployment, flow_native_v1.deployment_incarnation FROM epoch_a;
        GRANT UPDATE (singleton) ON flow_native_v1.deployment TO epoch_a, epoch_b;
        GRANT USAGE ON ALL SEQUENCES IN SCHEMA flow_native_v1 TO epoch_a;
        GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO epoch_b;
        GRANT SELECT ON flow_prepared_ordinary_test.deployment, flow_prepared_ordinary_test.pin TO epoch_b;").unwrap();
}

#[test]
#[ignore = "subprocess of the disposable PostgreSQL maintenance observer"]
fn produce() {
    let prepared = PreparedOrdinary::decode(&input()).unwrap();
    let (completion, bundle) = prepared.envelope();
    let config = peer_login(A);
    let socket = Path::new(SERVING);
    let until = Instant::now() + Duration::from_secs(4);
    let publisher = Inventory {
        socket,
        config: &config,
    };
    assert_eq!(
        publish_bound(&publisher, &prepared, until).unwrap(),
        Publication::Fresh
    );
    let mut owner =
        Acceptance::attach(socket, &config, completion.fence.deployment.clone(), until).unwrap();
    let reader = Reader(Cell::new(0));
    let receipt = owner
        .complete_s3_bundle(
            completion,
            bundle,
            &reader,
            4096,
            CompletionDeadlines {
                preflight: until,
                artifact: until,
                acceptance: until,
            },
        )
        .unwrap();
    assert_eq!(&receipt.completion, completion);
    assert_eq!(reader.0.get(), 1);
}

#[test]
#[ignore = "subprocess of the disposable PostgreSQL maintenance observer"]
fn retire() {
    let (deployment, attempt, commit) = scope();
    let socket = Path::new(OPERATOR).join(".s.PGSQL.5432");
    let owner = Inventory {
        socket: &socket,
        config: &config("epoch-retire"),
    };
    retire_bound_publisher(
        &owner,
        &deployment,
        &attempt,
        &commit,
        Instant::now() + Duration::from_secs(4),
    )
    .unwrap();
}

#[test]
#[ignore = "subprocess of the disposable PostgreSQL maintenance observer"]
fn replay() {
    let (deployment, attempt, commit) = scope();
    let config = peer_login(B);
    let socket = Path::new(SERVING);
    let inventory = Inventory {
        socket,
        config: &config,
    };
    let until = Instant::now() + Duration::from_secs(4);
    let prepared = reopen(&inventory, &deployment, &commit, until)
        .unwrap()
        .expect("original pin");
    let (completion, bundle) = prepared.envelope();
    assert_eq!(completion.fence.attempt, attempt);
    assert_eq!(completion.fence.invocation.task, "produce");
    assert_eq!(completion.fence.epoch, 1);
    assert_eq!(bundle, &make(&completion.fence, "original").bundle);
    let mut owner = Acceptance::attach(socket, &config, deployment, until).unwrap();
    let receipt = prepared
        .replay(&mut owner, until)
        .unwrap()
        .expect("original native receipt");
    assert_eq!(&receipt.completion, completion);
}
