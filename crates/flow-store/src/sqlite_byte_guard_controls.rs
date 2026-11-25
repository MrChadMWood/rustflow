//! Direct persisted-column controls only. A parameter/expression is deliberately
//! not in this domain: octet_length observes a TEXT value's current encoding,
//! while CAST AS BLOB uses the database encoding. The pinned bindText happens to
//! normalize host parameters too; that is not a reason to broaden this change.
use rusqlite::{Connection, params, types::ValueRef};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

// Genuine source568 query, retained independently of the production constant.
const OLD: &str = "SELECT CASE WHEN length(CAST(entity_key AS BLOB))<=?1 THEN entity_key ELSE NULL END,projection_name,projection_version,valid_from,valid_to,tombstone,CASE WHEN length(body)<=?1 THEN body ELSE NULL END,CASE WHEN length(CAST(body_digest AS BLOB))=71 THEN body_digest ELSE NULL END FROM read_projection_versions WHERE entity_key GLOB 'declared-keyed-role:*' ORDER BY entity_key,valid_from";
const NEW: &str = "SELECT CASE WHEN octet_length(entity_key)<=?1 THEN entity_key ELSE NULL END,projection_name,projection_version,valid_from,valid_to,tombstone,CASE WHEN length(body)<=?1 THEN body ELSE NULL END,CASE WHEN length(CAST(body_digest AS BLOB))=71 THEN body_digest ELSE NULL END FROM read_projection_versions WHERE entity_key GLOB 'declared-keyed-role:*' ORDER BY entity_key,valid_from";

// Cut07 pair retained independently of production. Unary + retains the first Column
// load/SQLITE_LIMIT_LENGTH checkpoint while removing only the subsequent Cast.
const PLUS: &str = "SELECT CASE WHEN octet_length(entity_key)<=?1 THEN entity_key ELSE NULL END,projection_name,projection_version,valid_from,valid_to,tombstone,CASE WHEN length(body)<=?1 THEN body ELSE NULL END,CASE WHEN octet_length(+body_digest)=71 THEN body_digest ELSE NULL END FROM read_projection_versions WHERE entity_key GLOB 'declared-keyed-role:*' ORDER BY entity_key,valid_from";

fn database(encoding: &str) -> Connection {
    let c = Connection::open_in_memory().unwrap();
    super::preflight_connection(&c).unwrap();
    c.pragma_update(None, "encoding", encoding).unwrap();
    c
}

fn cells(row: &rusqlite::Row<'_>, columns: usize) -> Vec<(u8, Vec<u8>)> {
    (0..columns)
        .map(|i| match row.get_ref(i).unwrap() {
            ValueRef::Null => (0, vec![]),
            ValueRef::Integer(n) => (1, n.to_le_bytes().to_vec()),
            ValueRef::Real(n) => (2, n.to_bits().to_le_bytes().to_vec()),
            ValueRef::Text(b) => (3, b.to_vec()),
            ValueRef::Blob(b) => (4, b.to_vec()),
        })
        .collect()
}

#[test]
fn persisted_byte_length_encoding_affinity_and_guard_boundaries() {
    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        let c = database(encoding);
        for (affinity, strict) in [
            ("TEXT", " STRICT"),
            ("BLOB", ""),
            ("ANY", " STRICT"),
            ("REAL", ""),
            ("INTEGER", ""),
        ] {
            c.execute_batch(&format!("CREATE TABLE primitive(v {affinity}){strict}"))
                .unwrap();
            // Persist before reading: no CTE, parameter or expression alias.
            for expression in [
                "NULL",
                "''",
                "'λ😀'",
                "CAST(X'610062' AS TEXT)",
                "CAST(X'80ff' AS TEXT)",
                "CAST(X'00d8' AS TEXT)",
                "CAST(X'd800' AS TEXT)",
                "X'610080ff'",
                "0",
                "-9223372036854775808",
                "1.25",
                "1e300",
            ] {
                // STRICT TEXT rejects BLOB rather than representing it as TEXT.
                if affinity == "TEXT" && expression.starts_with("X'") {
                    continue;
                }
                c.execute_batch(&format!("INSERT INTO primitive VALUES({expression})"))
                    .unwrap();
            }
            for n in [
                0, 1, 31, 32, 33, 70, 71, 72, 255, 256, 257, 4095, 4096, 4097,
            ] {
                c.execute("INSERT INTO primitive VALUES(?1)", ["λ\0x".repeat(n)])
                    .unwrap();
                c.execute("INSERT INTO primitive VALUES(?1)", ["x".repeat(n)])
                    .unwrap();
                c.execute(
                    "INSERT INTO primitive VALUES(CAST(?1 AS TEXT))",
                    [vec![b'x'; n]],
                )
                .unwrap();
            }
            for n in [1_048_575, 1_048_576, 1_048_577] {
                c.execute("INSERT INTO primitive VALUES(?1)", ["x".repeat(n)])
                    .unwrap();
            }
            for cap in [
                -1_i64,
                0,
                1,
                32,
                71,
                256,
                4096,
                1_048_576,
                67_108_864,
                i64::MAX,
            ] {
                for call in ["octet_length(v)", "octet_length(+v)"] {
                    let sql = "SELECT length(CAST(v AS BLOB)),octet_length(v),CASE WHEN length(CAST(v AS BLOB))<=?1 THEN v ELSE NULL END,CASE WHEN octet_length(v)<=?1 THEN v ELSE NULL END,CASE WHEN length(CAST(v AS BLOB))=71 THEN v ELSE NULL END,CASE WHEN octet_length(v)=71 THEN v ELSE NULL END FROM primitive".replace("octet_length(v)", call);
                    let mut s = c.prepare(&sql).unwrap();
                    let mut rows = s.query([cap]).unwrap();
                    while let Some(row) = rows.next().unwrap() {
                        let values = cells(row, 6);
                        assert_eq!(values[0], values[1], "{encoding}/{affinity}/{cap}");
                        assert_eq!(values[2], values[3], "{encoding}/{affinity}/{cap}");
                        assert_eq!(values[4], values[5], "{encoding}/{affinity}/{cap}");
                    }
                }
            }
            c.execute_batch("DROP TABLE primitive").unwrap();
        }
        if encoding != "UTF-8" {
            // The suggested host-UTF8/UTF16 counterexample is excluded from the
            // product domain, but does NOT reproduce on this pinned build:
            // bindText (sqlite3.c:95287) converts to ENC(db) before evaluation.
            let old: i64 = c
                .query_row("SELECT length(CAST(?1 AS BLOB))", ["abc"], |r| r.get(0))
                .unwrap();
            let new: i64 = c
                .query_row("SELECT octet_length(?1)", ["abc"], |r| r.get(0))
                .unwrap();
            assert_eq!((old, new), (6, 6), "pinned host-parameter normalization");
        }
    }
}

fn role_table(c: &Connection) {
    // Exact production table and index shape, without unrelated native history.
    c.execute_batch("CREATE TABLE facts(sequence INTEGER PRIMARY KEY) STRICT;
        CREATE TABLE read_projection_versions(projection_name TEXT NOT NULL,projection_version TEXT NOT NULL,entity_key TEXT NOT NULL,valid_from INTEGER NOT NULL CHECK(valid_from>=1),valid_to INTEGER CHECK(valid_to IS NULL OR valid_to>valid_from),tombstone INTEGER NOT NULL CHECK(tombstone IN (0,1)),body BLOB NOT NULL,body_digest TEXT NOT NULL,PRIMARY KEY(projection_name,projection_version,entity_key,valid_from),FOREIGN KEY(valid_from) REFERENCES facts(sequence)) STRICT;
        CREATE UNIQUE INDEX read_projection_one_current ON read_projection_versions(projection_name,projection_version,entity_key) WHERE valid_to IS NULL;
        INSERT INTO facts VALUES(1),(2);").unwrap();
}

#[derive(Debug, PartialEq)]
enum End {
    Done,
    Corrupt,
    Interrupted,
    SqlError(rusqlite::ErrorCode),
}
#[derive(Debug)]
struct Run {
    rows: Vec<Vec<(u8, Vec<u8>)>>,
    prefixes: Vec<usize>,
    end: End,
    steps: usize,
}

fn run(c: &Connection, sql: &str, cap: i64, allowance: usize, corrupt_at: Option<usize>) -> Run {
    let mut s = c.prepare(sql).unwrap();
    let steps = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&steps);
    c.progress_handler(
        1,
        Some(move || observed.fetch_add(1, Ordering::SeqCst) >= allowance),
    )
    .unwrap();
    let mut rows = s.query([cap]).unwrap();
    let mut result = Run {
        rows: vec![],
        prefixes: vec![],
        end: End::Done,
        steps: 0,
    };
    loop {
        match rows.next() {
            Ok(Some(row)) => {
                result.rows.push(cells(row, 8));
                result.prefixes.push(steps.load(Ordering::SeqCst));
                // Rust consumer checkpoint after a chosen returned row. This is
                // a scheduling oracle, not invented positive native authority.
                if corrupt_at == Some(result.rows.len()) {
                    result.end = End::Corrupt;
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                let code = e.sqlite_error_code().unwrap();
                result.end = if code == rusqlite::ErrorCode::OperationInterrupted {
                    End::Interrupted
                } else {
                    End::SqlError(code)
                };
                break;
            }
        }
    }
    result.steps = steps.load(Ordering::SeqCst);
    c.progress_handler(0, None::<fn() -> bool>).unwrap();
    result
}

fn dominance(c: &Connection, cap: i64, exhaust: bool) {
    dominance_pair(c, OLD, NEW, cap, exhaust);
}

fn dominance_pair(c: &Connection, old_sql: &str, new_sql: &str, cap: i64, exhaust: bool) {
    for corrupt_at in [None, Some(1), Some(2)] {
        let old = run(c, old_sql, cap, usize::MAX, corrupt_at);
        let new = run(c, new_sql, cap, usize::MAX, corrupt_at);
        assert_eq!(old.rows, new.rows);
        assert_eq!(old.end, new.end);
        assert_eq!(old.prefixes.len(), new.prefixes.len());
        for (a, b) in old.prefixes.iter().zip(&new.prefixes) {
            assert!(b <= a, "old={old:?} new={new:?}");
        }
        assert!(new.steps <= old.steps, "old={old:?} new={new:?}");
        let budgets: Vec<_> = if exhaust {
            (0..=old.steps + 1).collect()
        } else {
            vec![0, 1, old.steps.saturating_sub(1), old.steps, old.steps + 1]
        };
        for budget in budgets {
            let a = run(c, old_sql, cap, budget, corrupt_at);
            let b = run(c, new_sql, cap, budget, corrupt_at);
            assert!(
                b.rows.len() >= a.rows.len(),
                "budget={budget} old={a:?} new={b:?}"
            );
            assert_eq!(a.rows, b.rows[..a.rows.len()]);
            if a.end != End::Interrupted {
                assert_eq!(a.end, b.end, "budget={budget}");
            }
        }
    }
}

#[test]
fn unary_plus_first_load_retains_column_error_and_every_vm_prefix() {
    use rusqlite::limits::Limit;
    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        let c = database(encoding);
        role_table(&c);
        dominance_pair(&c, NEW, PLUS, 256, true);
        for name in ["zzz", "metadata", "aaa"] {
            c.execute("INSERT INTO read_projection_versions VALUES(?1,'1','declared-keyed-role:same',1,NULL,0,X'7b7d',?2)", params![name, "d".repeat(71)]).unwrap();
            for cap in [0, 1, 32, 71, 256, 1_048_576] {
                dominance_pair(&c, NEW, PLUS, cap, true);
            }
        }
        // Persist raw TEXT in database byte order, including odd byte counts,
        // invalid UTF-8 / unpaired UTF-16, NUL and the actual p.bytes boundary.
        // Never use a parameter/expression as the byte-count function argument.
        for (index, raw) in [
            vec![],
            vec![0],
            vec![0x80, 0xff],
            vec![0, 0xd8],
            vec![0xd8, 0],
            "λ\0😀".as_bytes().to_vec(),
            vec![b'x'; 70],
            vec![b'x'; 71],
            vec![b'x'; 72],
            vec![b'x'; 1_048_575],
            vec![b'x'; 1_048_576],
            vec![b'x'; 1_048_577],
        ]
        .into_iter()
        .enumerate()
        {
            c.set_limit(Limit::SQLITE_LIMIT_LENGTH, 1_000_000_000)
                .unwrap();
            c.execute("INSERT INTO read_projection_versions VALUES(?1,'2',?2,2,NULL,0,X'7b7d',CAST(?3 AS TEXT))", params![format!("late{index}"), if index % 2 == 0 { "declared-keyed-role:λ\0late" } else { "unrelated:foreign" }, raw]).unwrap();
            for limit in [1_048_576, 1_000_000_000] {
                c.set_limit(Limit::SQLITE_LIMIT_LENGTH, limit).unwrap();
                for cap in [0, 1, 32, 71, 256, 1_048_576, 1_048_577] {
                    dominance_pair(&c, NEW, PLUS, cap, true);
                }
            }
        }
        // Concrete first-load counterexample from cut05, without an oversized
        // preceding row: both old and + fail at Column, not at a later CAST.
        c.set_limit(Limit::SQLITE_LIMIT_LENGTH, 1_000_000_000)
            .unwrap();
        c.execute("DELETE FROM read_projection_versions", [])
            .unwrap();
        c.execute("INSERT INTO read_projection_versions VALUES('metadata','1','declared-keyed-role:x',1,NULL,0,X'7b7d',?1)", ["x".repeat(1_048_577)]).unwrap();
        c.set_limit(Limit::SQLITE_LIMIT_LENGTH, 1_048_576).unwrap();
        for sql in [
            NEW,
            PLUS,
            "SELECT body_digest FROM read_projection_versions WHERE ?1>=0",
        ] {
            let error = c
                .query_row(sql, [1_048_576], |r| {
                    r.get::<_, Option<String>>(if sql.starts_with("SELECT body_digest") {
                        0
                    } else {
                        7
                    })
                })
                .unwrap_err();
            assert_eq!(error.sqlite_error_code(), Some(rusqlite::ErrorCode::TooBig));
            assert_eq!(super::error(error), flow_model::Error("RESOURCE_LIMIT"));
        }
        dominance_pair(&c, NEW, PLUS, 1_048_576, true);
    }
}

#[test]
fn unary_plus_removes_only_cast_not_first_load_or_init_work() {
    type Op = (i64, String, i64, i64, i64, Option<String>, i64);
    let c = database("UTF-8");
    role_table(&c);
    let program = |sql: &str| -> Vec<Op> {
        c.prepare(&format!("EXPLAIN {sql}"))
            .unwrap()
            .query_map([256], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let old = program(NEW);
    let plus = program(PLUS);
    assert_eq!(old.iter().filter(|o| o.1 == "Cast").count(), 1);
    assert!(!plus.iter().any(|o| o.1 == "Cast"));
    for ops in [&old, &plus] {
        assert!(ops.iter().any(|o| o.1 == "Column" && o.3 == 7 && o.6 == 0));
        assert!(!ops.iter().any(|o| o.1 == "Column" && o.3 == 7 && o.6 != 0));
    }
    let normalize = |ops: &[Op]| -> Vec<Op> {
        let address = |target| ops.iter().filter(|o| o.0 < target && o.1 != "Cast").count() as i64;
        ops.iter()
            .filter(|o| o.1 != "Cast")
            .map(|o| {
                let mut n = o.clone();
                n.0 = address(o.0);
                if matches!(
                    o.1.as_str(),
                    "Init"
                        | "Goto"
                        | "Rewind"
                        | "Next"
                        | "SorterSort"
                        | "SorterNext"
                        | "Gt"
                        | "Ge"
                        | "Lt"
                        | "Le"
                        | "Eq"
                        | "Ne"
                        | "IsNull"
                        | "NotNull"
                        | "If"
                        | "IfNot"
                        | "Once"
                ) {
                    n.3 = address(o.3);
                }
                if n.5.as_deref() == Some("octet_length(1)") {
                    n.5 = Some("length(1)".to_owned());
                }
                n
            })
            .collect()
    };
    assert_eq!(normalize(&old), normalize(&plus));
    eprintln!(
        "UNARY_PLUS_FIRST_LOAD old_cast=1 plus_cast=0 digest_column_p5=0 full_normalized_program_equal=true"
    );
}

#[test]
fn role_query_every_row_completion_and_consumer_error_prefix() {
    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        let c = database(encoding);
        role_table(&c);
        dominance(&c, 256, true); // Empty program init/completion matters too.
        for (i, name) in ["zzz", "metadata", "aaa"].into_iter().enumerate() {
            c.execute("INSERT INTO read_projection_versions VALUES(?1,'1','declared-keyed-role:same',1,NULL,0,?2,?3)", params![name, b"{}".as_slice(), "d".repeat(71)]).unwrap();
            for cap in [0, 1, 32, 71, 256, 67_108_864] {
                dominance(&c, cap, true);
            }
            assert_eq!(i + 1, run(&c, OLD, 256, usize::MAX, None).rows.len());
        }
        // Unselected, foreign, NUL, large Unicode and late malformed digest rows;
        // preserve ORDER BY ties and scan order, not an indexed replacement.
        for (name, key, digest) in [
            ("foreign", "unrelated:λ".repeat(1000), "d".repeat(71)),
            (
                "foreign",
                "declared-keyed-role:λ".repeat(1000),
                "λ\0".repeat(10000),
            ),
            (
                "foreign",
                "declared-keyed-role:\0tail".to_owned(),
                "bad".to_owned(),
            ),
        ] {
            c.execute(
                "INSERT INTO read_projection_versions VALUES(?1,'2',?2,2,NULL,0,?3,?4)",
                params![name, key, b"{}".as_slice(), digest],
            )
            .unwrap();
        }
        for cap in [0, 1, 32, 71, 256, 67_108_864] {
            dominance(&c, cap, true);
        }
    }
}

#[test]
fn role_byte_guards_remove_cast_and_mark_metadata_only_columns() {
    let c = database("UTF-8");
    role_table(&c);
    let explain = |sql: &str| -> Vec<(String, i64, String, i64)> {
        c.prepare(&format!("EXPLAIN {sql}"))
            .unwrap()
            .query_map([256], |r| {
                Ok((
                    r.get(1)?,
                    r.get(3)?,
                    r.get::<_, Option<String>>(5)?.unwrap_or_default(),
                    r.get(6)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let old = explain(OLD);
    let new = explain(NEW);
    assert_eq!(old.iter().filter(|x| x.0 == "Cast").count(), 2);
    assert_eq!(new.iter().filter(|x| x.0 == "Cast").count(), 1);
    assert_eq!(
        old.iter()
            .filter(|x| x.0 != "Cast")
            .map(|x| &x.0)
            .collect::<Vec<_>>(),
        new.iter()
            .filter(|x| x.0 != "Cast")
            .map(|x| &x.0)
            .collect::<Vec<_>>()
    );
    {
        let column = 2;
        assert!(
            new.iter()
                .any(|x| x.0 == "Column" && x.1 == column && x.3 == 0xc0)
        );
        assert!(
            !old.iter()
                .any(|x| x.0 == "Column" && x.1 == column && x.3 == 0xc0)
        );
    }
    assert_eq!(
        new.iter()
            .filter(|x| x.0 == "Function" && x.2 == "octet_length(1)")
            .count(),
        1
    );

    // Stronger than comparing totals/opcode names: retain the complete program
    // and its control flow, normalizing only the removed key Cast address,
    // byte-count function name and its documented Column P5 annotation.
    type Op = (i64, String, i64, i64, i64, Option<String>, i64);
    let program = |sql: &str| -> Vec<Op> {
        c.prepare(&format!("EXPLAIN {sql}"))
            .unwrap()
            .query_map([256], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let normalize = |ops: Vec<Op>| -> Vec<Op> {
        let removed =
            |i: usize| ops[i].1 == "Cast" && i > 0 && ops[i - 1].1 == "Column" && ops[i - 1].3 == 2;
        let address = |target| {
            ops.iter()
                .enumerate()
                .filter(|(i, o)| o.0 < target && !removed(*i))
                .count() as i64
        };
        ops.iter()
            .enumerate()
            .filter(|(i, _)| !removed(*i))
            .map(|(_, o)| {
                let mut normalized = o.clone();
                normalized.0 = address(o.0);
                if matches!(
                    o.1.as_str(),
                    "Init"
                        | "Goto"
                        | "Rewind"
                        | "Next"
                        | "SorterSort"
                        | "SorterNext"
                        | "Gt"
                        | "Ge"
                        | "Lt"
                        | "Le"
                        | "Eq"
                        | "Ne"
                        | "IsNull"
                        | "NotNull"
                        | "If"
                        | "IfNot"
                        | "Once"
                ) {
                    normalized.3 = address(o.3);
                }
                if normalized.5.as_deref() == Some("octet_length(1)") {
                    normalized.5 = Some("length(1)".to_owned());
                }
                if o.1 == "Column" && o.6 == 0xc0 {
                    normalized.6 = 0;
                }
                normalized
            })
            .collect()
    };
    assert_eq!(normalize(program(OLD)), normalize(program(NEW)));
}

#[test]
fn role_query_retains_sqlite_length_limit_errors_and_rejects_digest_rewrite() {
    use rusqlite::limits::Limit;
    let limit = 1_048_576;
    for encoding in ["UTF-8", "UTF-16le", "UTF-16be"] {
        for column in ["entity_key", "body", "body_digest"] {
            for delta in [-1, 0, 1] {
                let c = database(encoding);
                role_table(&c);
                c.execute("INSERT INTO read_projection_versions VALUES('metadata','1','declared-keyed-role:x',1,NULL,0,X'7b7d',?1)", ["d".repeat(71)]).unwrap();
                let n = usize::try_from(limit + delta).unwrap();
                match column {
                    "entity_key" => c.execute(
                        "UPDATE read_projection_versions SET entity_key=?1",
                        [format!("declared-keyed-role:{}", "x".repeat(n - 20))],
                    ),
                    "body" => c.execute(
                        "UPDATE read_projection_versions SET body=?1",
                        [vec![b'x'; n]],
                    ),
                    "body_digest" => c.execute(
                        "UPDATE read_projection_versions SET body_digest=?1",
                        ["x".repeat(n)],
                    ),
                    _ => unreachable!(),
                }
                .unwrap();
                c.set_limit(Limit::SQLITE_LIMIT_LENGTH, limit).unwrap();
                for cap in [0, 1, 32, 71, 256, i64::from(limit), i64::from(limit) + 1] {
                    dominance(&c, cap, true);
                }
                if encoding == "UTF-8" && column == "body_digest" && delta == 1 {
                    let rejected = NEW.replace(
                        "length(CAST(body_digest AS BLOB))",
                        "octet_length(body_digest)",
                    );
                    let old_error = c
                        .query_row(OLD, [limit], |r| r.get::<_, Option<String>>(7))
                        .unwrap_err();
                    assert_eq!(
                        old_error.sqlite_error_code(),
                        Some(rusqlite::ErrorCode::TooBig)
                    );
                    assert_eq!(super::error(old_error), flow_model::Error("RESOURCE_LIMIT"));
                    let missing: Option<String> =
                        c.query_row(&rejected, [limit], |r| r.get(7)).unwrap();
                    assert_eq!(missing, None); // Native reader would instead say CORRUPT_STORE.
                }
            }
        }
    }
}

#[test]
fn admitted_role_catalogue_excludes_analyze_and_entity_key_leading_indexes() {
    let c = database("UTF-8");
    c.execute_batch(super::SCHEMA).unwrap();
    let digest = super::catalogue_digest(&c).unwrap();
    c.execute(
        "INSERT INTO schema_info VALUES(1,1,'SQLITE_WAL',?1)",
        [digest],
    )
    .unwrap();
    super::validate_schema(&c).unwrap();
    let indexes: Vec<String> = c
        .prepare("PRAGMA index_list('read_projection_versions')")
        .unwrap()
        .query_map([], |r| r.get(1))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(indexes.len(), 2);
    for index in indexes {
        let leading: String = c
            .query_row(
                &format!("SELECT name FROM pragma_index_info('{index}') WHERE seqno=0"),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(leading, "projection_name");
    }
    let program = || {
        c.prepare(&format!("EXPLAIN {PLUS}"))
            .unwrap()
            .query_map([256], |r| Ok(cells(r, 8)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let automatic = program();
    c.pragma_update(None, "automatic_index", false).unwrap();
    assert_eq!(
        automatic,
        program(),
        "single-table role query gains no automatic-index program"
    );
    c.execute_batch("ANALYZE").unwrap();
    assert_eq!(
        super::validate_schema(&c),
        Err(flow_model::Error("UNSUPPORTED_STORE_SCHEMA"))
    );
}
