//! Actual load_complete competing-error controls, scoped to the raw prefix.
//! Minimal SQL is deliberately NOT the workspace schema, a genuine producer, or
//! public qualification. Every call fails before binding/domain authority. The
//! toy shared records exercise encoding/copy ordering only.
use super::*;
use read_operation::Operation;
use rusqlite::types::Value as SqlValue;
use std::time::Instant;

#[path = "raw_binding_native_tests.rs"]
mod binding;

struct Fixture {
    c: Connection,
    p: OperationalProfile,
    body: Value,
    id: String,
}

impl Fixture {
    fn new() -> Self {
        let p = profile();
        let body = candidate(&p, true);
        assert!(body["binding"].is_null());
        let id = body["command_id"].as_str().unwrap().to_owned();
        let bytes = canonical(&body, &p).unwrap();
        // Use the independent old encoder only to seed copies, not to decide
        // any native observation below. It receives no meter or authority.
        let compact = original(&bytes, &p, &id, 7, |_| Ok(())).unwrap();
        let digest = identity::blob_digest(&bytes);
        let compact_digest = identity::blob_digest(&compact);
        let request = body["request_digest"].as_str().unwrap();
        let c = Connection::open_in_memory().unwrap();
        // Include columns referenced even by the unexecuted TERMINAL CASE arm:
        // SQLite resolves them at prepare time. No constraints/indices imitate
        // producer provenance; no tables needed after null binding are supplied.
        c.execute_batch(
            "CREATE TABLE runtime_admissions (
                command_id TEXT, body BLOB, committed_sequence INTEGER,
                state TEXT, terminal_sequence INTEGER, body_digest TEXT,
                request_digest TEXT);
             CREATE TABLE facts (
                sequence INTEGER, entity_id TEXT, kind TEXT, canonical_body BLOB,
                body_digest TEXT, incarnation TEXT, owner_generation INTEGER);
             CREATE TABLE intents (
                intent_id TEXT, operation TEXT, request_digest TEXT,
                committed_sequence INTEGER, incarnation TEXT,
                receipt_body BLOB, receipt_digest TEXT);
             CREATE TABLE workspace_header (
                singleton INTEGER, incarnation TEXT, generation INTEGER,
                last_sequence INTEGER);
             CREATE TABLE task_completions (
                command_id TEXT, committed_sequence INTEGER, body_digest TEXT,
                body BLOB);
             CREATE TABLE read_projection_versions (
                entity_key TEXT, valid_from INTEGER, projection_name TEXT,
                projection_version TEXT, body BLOB, body_digest TEXT,
                tombstone INTEGER, valid_to INTEGER);",
        )
        .unwrap();
        c.execute(
            "INSERT INTO runtime_admissions VALUES (?1,?2,7,'ADMITTED',NULL,?3,?4)",
            params![id, bytes, digest, request],
        )
        .unwrap();
        c.execute(
            "INSERT INTO facts VALUES (7,?1,'TASK_ADMITTED',?2,?3,'toy-incarnation',1)",
            params![id, compact, compact_digest],
        )
        .unwrap();
        c.execute(
            "INSERT INTO intents VALUES (?1,'admit_task',?2,7,'toy-incarnation',?3,?4)",
            params![id, request, compact, compact_digest],
        )
        .unwrap();
        c.execute_batch("INSERT INTO workspace_header VALUES (1,'toy-incarnation',1,7);")
            .unwrap();
        c.execute(
            "INSERT INTO read_projection_versions VALUES (?1,7,'metadata','1',?2,?3,0,NULL)",
            params![id, compact, compact_digest],
        )
        .unwrap();
        // Row assertions are outside any operation; all ordinary prefix rows
        // exist and agree. The native full-budget control below reaches mint,
        // then fails on binding, proving unrelated earlier loader gates pass.
        let rows: (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>) = c
            .query_row(
                "SELECT a.body,f.canonical_body,i.receipt_body,v.body
                 FROM runtime_admissions a JOIN facts f ON f.sequence=a.committed_sequence
                 JOIN intents i ON i.intent_id=a.command_id
                 JOIN read_projection_versions v ON v.entity_key=a.command_id",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(rows, (bytes, compact.clone(), compact.clone(), compact));
        assert_eq!(count(&c, "SELECT count(*) FROM task_completions"), 0);
        assert_eq!(
            count(&c, "SELECT count(*) FROM facts WHERE kind='TASK_COMPLETED'"),
            0
        );
        Self { c, p, body, id }
    }

    // Calibration mutations happen only BETWEEN independent operations. The
    // admission digest follows its full body; immutable compact copies stay put.
    fn set_body(&self, body: &Value) {
        let bytes = canonical(body, &self.p).unwrap();
        assert_eq!(
            self.c
                .execute(
                    "UPDATE runtime_admissions SET body=?1,body_digest=?2 WHERE command_id=?3",
                    params![bytes, identity::blob_digest(&bytes), self.id],
                )
                .unwrap(),
            1
        );
    }

    fn prefix_sql_cost(&self) -> usize {
        let mut malformed = self.body.clone();
        malformed["context"]["workflow_scope"]["plan"]["record_id"] = "wrong".into();
        self.set_body(&malformed);
        // Invalid shared reference returns before the sole compact debit. The
        // same uncached SQL programs precede that gate for valid/invalid blobs;
        // changing BLOB contents/length does not change their VM branch paths.
        let first = observe(self, None, "CORRUPT_STORE", 0, false).0;
        let second = observe(self, None, "CORRUPT_STORE", 0, false).0;
        assert_eq!(
            first, second,
            "same-connection uncached SQL calibration drift"
        );
        assert!(first > 0);
        self.set_body(&self.body);
        first
    }
}

fn count(c: &Connection, sql: &str) -> i64 {
    c.query_row(sql, [], |r| r.get(0)).unwrap()
}

#[derive(Debug, PartialEq)]
struct Image {
    changes: u64,
    schema: Vec<Vec<SqlValue>>,
    tables: Vec<(String, Vec<Vec<SqlValue>>)>,
}

fn sql_rows(c: &Connection, sql: &str) -> Vec<Vec<SqlValue>> {
    let mut statement = c.prepare(sql).unwrap();
    let columns = statement.column_count();
    let rows = statement
        .query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
        .unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

fn image(c: &Connection) -> Image {
    let names: Vec<String> = c
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    Image {
        changes: c.total_changes(),
        schema: sql_rows(c, "SELECT * FROM sqlite_schema ORDER BY type,name"),
        tables: names
            .into_iter()
            .map(|name| {
                let rows = sql_rows(
                    c,
                    &format!(
                        "SELECT * FROM \"{}\" ORDER BY rowid",
                        name.replace('"', "\"\"")
                    ),
                );
                (name, rows)
            })
            .collect(),
    }
}

// Each observation owns a NEW operation, not an allowance renewed inside a
// load. Neither the profile nor its numerical limits are changed. Snapshot SQL
// runs only outside the active operation and thus cannot skew measured work.
fn observe(
    fixture: &Fixture,
    allowance: Option<usize>,
    expected: &'static str,
    mints: usize,
    latched: bool,
) -> (usize, usize) {
    let Fixture { c, p, id, .. } = fixture;
    let before = image(c);
    let operation = Operation::begin(c, p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(c);
    if let Some(allowance) = allowance {
        read_operation::step(c, initial.checked_sub(allowance).unwrap()).unwrap();
    }
    let available = read_operation::remaining_work(c);
    take_command_encoding_mint_probe();
    let result = load_complete(c, p, id, None, None, None, None).map(|_| ());
    let remaining = read_operation::remaining_work(c);
    assert_eq!(result, Err(Error(expected)));
    assert_eq!(take_command_encoding_mint_probe(), (mints, mints));
    if latched {
        assert_eq!(read_operation::step(c, 0), Err(Error("RESOURCE_LIMIT")));
        // An ordinary successful caller result must not erase the meter latch.
        assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    } else {
        // Zero remaining is not itself a failure/latch. Preserve the ORIGINAL
        // model/store error at finish, without claiming arbitrary errors latch.
        assert_eq!(read_operation::step(c, 0), Ok(()));
        assert_eq!(operation.finish(c, result), Err(Error(expected)));
    }
    assert_eq!(image(c), before, "proof call changed SQL state");
    (available - remaining, remaining)
}

#[test]
fn native_candidate_corruption_precedes_exhausted_compact_debit() {
    // Each mutation gets a fresh database; calibration and replay share only
    // that case's connection, SQL shape, and independent operation diagnostics.
    for shared_reference in [false, true] {
        let fixture = Fixture::new();
        observe(&fixture, None, "CORRUPT_STORE", 1, false);
        let prefix = fixture.prefix_sql_cost();
        let mut malformed = fixture.body.clone();
        if shared_reference {
            malformed["context"]["workflow_scope"]["plan"]["record_id"] = "wrong".into();
        } else {
            malformed["gate_released"] = true.into();
        }
        fixture.set_body(&malformed);
        assert_eq!(observe(&fixture, None, "CORRUPT_STORE", 0, false).0, prefix);
        assert_eq!(
            observe(&fixture, Some(prefix), "CORRUPT_STORE", 0, false),
            (prefix, 0)
        );
        fixture.set_body(&fixture.body);
        // Exact same SQL allowance on valid shared references reaches compact
        // debit with zero left and must now latch RESOURCE_LIMIT, before mint.
        assert_eq!(
            observe(&fixture, Some(prefix), "RESOURCE_LIMIT", 0, true),
            (prefix, 0)
        );
    }
}

#[test]
fn native_compact_refusal_precedes_copy_query_prepare_storage_io() {
    let fixture = Fixture::new();
    observe(&fixture, None, "CORRUPT_STORE", 1, false);
    fixture
        .c
        .execute_batch("DROP TABLE read_projection_versions")
        .unwrap();
    assert_eq!(
        count(
            &fixture.c,
            "SELECT count(*) FROM sqlite_schema WHERE name='read_projection_versions'"
        ),
        0
    );
    // Calibrate AFTER dropping: schema-cookie/prepare differences are not
    // assumed harmless. All earlier SQL still resolves without this table.
    let prefix = fixture.prefix_sql_cost();
    observe(&fixture, None, "STORAGE_IO", 0, false);
    assert_eq!(
        observe(&fixture, Some(prefix), "RESOURCE_LIMIT", 0, true),
        (prefix, 0)
    );
}

#[test]
fn native_copy_and_covering_corruption_precede_final_step_exhaustion() {
    for duplicate_cover in [false, true] {
        let fixture = Fixture::new();
        observe(&fixture, None, "CORRUPT_STORE", 1, false);
        if duplicate_cover {
            fixture
                .c
                .execute_batch(
                    "INSERT INTO read_projection_versions
                 SELECT entity_key,6,projection_name,projection_version,body,body_digest,0,NULL
                 FROM read_projection_versions WHERE valid_from=7",
                )
                .unwrap();
            // The copies JOIN sees only from=7; only the later covering query
            // sees from=6 as well. Both bodies/digests remain unchanged.
            assert_eq!(
                count(
                    &fixture.c,
                    "SELECT count(*) FROM read_projection_versions WHERE valid_from=7 AND tombstone=0 AND valid_to IS NULL"
                ),
                1
            );
            assert_eq!(
                count(
                    &fixture.c,
                    "SELECT count(*) FROM read_projection_versions WHERE valid_from<=7 AND (valid_to IS NULL OR valid_to>7)"
                ),
                2
            );
        } else {
            assert_eq!(
                fixture
                    .c
                    .execute("UPDATE read_projection_versions SET tombstone=1", [])
                    .unwrap(),
                1
            );
            assert_eq!(
                count(
                    &fixture.c,
                    "SELECT count(*) FROM read_projection_versions WHERE valid_from=7 AND tombstone=1"
                ),
                1
            );
        }
        let cost = observe(&fixture, None, "CORRUPT_STORE", 0, false).0;
        assert_eq!(observe(&fixture, None, "CORRUPT_STORE", 0, false).0, cost);
        // No work remains for step(1), but the original copies/covering error
        // returns first, unlatched and without creating CommandEncoding.
        assert_eq!(
            observe(&fixture, Some(cost), "CORRUPT_STORE", 0, false),
            (cost, 0)
        );
    }
}

#[test]
fn native_final_step_refusal_latches_before_command_encoding_mint() {
    let fixture = Fixture::new();
    let cost = observe(&fixture, None, "CORRUPT_STORE", 1, false).0;
    assert_eq!(observe(&fixture, None, "CORRUPT_STORE", 1, false).0, cost);
    // Null binding returns immediately after step(1), parse, and mint: no
    // subsequent channel SQL exists in the fixture to contaminate calibration.
    assert_eq!(
        observe(&fixture, Some(cost), "CORRUPT_STORE", 1, false),
        (cost, 0)
    );
    let before_step = cost.checked_sub(1).unwrap();
    assert_eq!(
        observe(&fixture, Some(before_step), "RESOURCE_LIMIT", 0, true),
        (before_step, 0)
    );
}
