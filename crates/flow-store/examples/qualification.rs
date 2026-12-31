//! Development-only real-process fixture. Not included as a product executable.
#![forbid(unsafe_code)]
use flow_model::{Error, identity, profile};
use flow_store::{Initializer, Snapshot, Store};
use serde_json::{Value, json};
use std::{
    env, fs,
    io::{self, Write},
    path::Path,
    time::{Duration, Instant},
};

fn pause(value: Value) -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", json!({"ready":value}));
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    Ok(())
}

fn definition(name: &str, policy_id: &Value, limits: flow_model::Limits) -> Result<Value, Error> {
    let payload = json!({"dag_id":name,"tasks":[],"edges":[],"component_lock_ids":[],"construction_observation_ids":[],
        "parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":policy_id});
    Ok(
        json!({"schema_version":1,"record_type":"definition","record_id":identity::content_id("definition",&payload,limits)?,"payload":payload}),
    )
}

fn run() -> Result<Value, Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    let mode = args.first().ok_or("mode required")?.as_str();
    if mode == "engine" {
        // Independent observation of a deliberately unreviewed negative-control
        // binary. In-memory only: no workspace is opened and WAL is not enabled.
        let connection = rusqlite::Connection::open_in_memory()?;
        let (version, source): (String, String) =
            connection.query_row("SELECT sqlite_version(),sqlite_source_id()", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        let options = connection
            .prepare("PRAGMA compile_options")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(
            json!({"version":version,"source_id":source,"compile_options":options,"wal_enabled":false}),
        );
    }
    let path = Path::new(args.get(1).ok_or("path required")?);
    if mode.starts_with("wal-") {
        return wal(mode, path);
    }
    let profile = profile::parse(&fs::read(args.get(2).ok_or("profile required")?)?, true)?;
    let intent = args
        .get(3)
        .map(String::as_str)
        .unwrap_or("command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    match mode {
        "hold-owner" => {
            let store = Store::open(path, &profile)?;
            pause(
                json!({"generation":store.stamp().generation.to_string(),"settings":store.settings()?}),
            )?;
            Ok(json!({"released":true}))
        }
        "init-before-commit" | "init-after-commit" => {
            let mut initializer = Initializer::prepare(path, intent, &profile)?;
            if mode == "init-after-commit" {
                initializer.commit()?;
            }
            pause(json!({"phase":mode}))?;
            Ok(initializer.finish()?)
        }
        "snapshot" => {
            let reader = Snapshot::open(path, &profile)?;
            pause(reader.summary()?)?;
            Ok(reader.summary()?)
        }
        "pin-wal" => {
            flow_store::sqlite::preflight()?;
            let connection = rusqlite::Connection::open_with_flags(
                path.join("metadata.sqlite"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            connection.execute_batch("BEGIN; SELECT count(*) FROM facts;")?;
            pause(json!({"phase":"external-long-reader"}))?;
            connection.execute_batch("ROLLBACK")?;
            Ok(json!({"released":true}))
        }
        "register-many" => {
            let summary = flow_store::inspect(path, &profile)?;
            let mut store = Store::open(path, &profile)?;
            // Finite by count, not by the wall clock: the external reader holds
            // its snapshot, so no checkpoint can move these records out of the
            // WAL, and every accepted record appends at least its 12000-byte
            // parameter to it. More records than fit in the WAL limit must
            // therefore reach the fail-closed boundary.
            let payload_bytes = 12000;
            let wal_limit = profile.limit("wal_growth_bytes")?;
            for index in 0..=wal_limit / payload_bytes {
                let mut record = definition(
                    &format!("item-{index}"),
                    &summary["genesis_policy_id"],
                    profile.limits,
                )?;
                record["payload"]["parameters"] =
                    json!({"tag":"text","value":"x".repeat(payload_bytes)});
                record["record_id"] =
                    identity::content_id("definition", &record["payload"], profile.limits)?.into();
                let intent = format!("command:r128:{index:032x}");
                match store.register_definition(&store.stamp(), &intent, &record) {
                    Ok(_) => (),
                    Err(Error("RESOURCE_LIMIT")) => {
                        return Ok(json!({"blocked":"RESOURCE_LIMIT","registered":index,
                        "wal_bytes":fs::metadata(path.join("metadata.sqlite-wal"))?.len(),"wal_limit":wal_limit}));
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            Err("WAL growth did not reach the expected fail-closed boundary".into())
        }
        "substitute-view"
        | "corrupt-projection"
        | "invalid-projection-shape"
        | "wrong-journal-mode"
        | "invalid-receipt-shape" => {
            flow_store::sqlite::preflight()?;
            let connection = rusqlite::Connection::open(path.join("metadata.sqlite"))?;
            if mode == "invalid-receipt-shape" {
                connection.execute(
                    "UPDATE intents SET receipt_body=?1,receipt_digest=?2",
                    rusqlite::params![b"[]", identity::blob_digest(b"[]")],
                )?;
            } else if mode == "wrong-journal-mode" {
                connection.pragma_update(None, "journal_mode", "DELETE")?;
            } else if mode == "substitute-view" {
                connection.execute_batch("DROP TABLE read_projection_versions; CREATE VIEW read_projection_versions AS SELECT 1 AS body;")?;
            } else if mode == "invalid-projection-shape" {
                connection.execute(
                    "UPDATE read_projection_versions SET body=?1,body_digest=?2",
                    rusqlite::params![b"[]", identity::blob_digest(b"[]")],
                )?;
            } else {
                connection.execute("UPDATE read_projection_versions SET body=x'7b7d'", [])?;
            }
            connection.close().map_err(|(_, error)| error)?;
            Ok(json!({"negative_control_installed":mode}))
        }
        "register" | "register-drop-ack" | "register-stale" => {
            let summary = flow_store::inspect(path, &profile)?;
            let record = definition(
                args.get(4).map(String::as_str).unwrap_or("alpha"),
                &summary["genesis_policy_id"],
                profile.limits,
            )?;
            let mut store = Store::open(path, &profile)?;
            let mut stamp = store.stamp();
            if mode == "register-stale" {
                stamp.generation -= 1;
            }
            let receipt = store.register_definition(&stamp, intent, &record)?;
            if mode == "register-drop-ack" {
                pause(json!({"phase":"metadata-committed-before-caller-ack"}))?;
            }
            Ok(receipt)
        }
        "records" => {
            flow_store::sqlite::preflight()?;
            let connection = rusqlite::Connection::open_with_flags(
                path.join("metadata.sqlite"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            let rows: Vec<(String, String, Vec<u8>)> = connection
                .prepare("SELECT record_id,domain,canonical_body FROM records ORDER BY record_id")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect::<Result<_, _>>()?;
            let values = rows.into_iter().map(|(id,domain,bytes)| Ok(json!({"schema_version":1,"record_type":domain,"record_id":id,"payload":serde_json::from_slice::<Value>(&bytes)?}))).collect::<Result<Vec<_>,serde_json::Error>>()?;
            Ok(json!(values))
        }
        _ => Err("unknown fixture".into()),
    }
}

fn wal(mode: &str, path: &Path) -> Result<Value, Box<dyn std::error::Error>> {
    flow_store::sqlite::preflight()?;
    if mode == "wal-setup" {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
    }
    let connection = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    connection.load_extension_disable()?;
    connection.busy_timeout(Duration::from_millis(20))?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    if mode == "wal-setup" {
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(
            "CREATE TABLE samples(sequence INTEGER PRIMARY KEY,value TEXT NOT NULL) STRICT;",
        )?;
        return Ok(json!({"initialized":true}));
    }
    let journal: String = connection.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    let sync: i64 = connection.pragma_query_value(None, "synchronous", |row| row.get(0))?;
    if journal != "wal" || sync != 2 {
        return Err("wrong actual fixture settings".into());
    }
    if mode == "wal-verify" {
        let integrity: String =
            connection.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        let rows: Vec<(i64, String)> = connection
            .prepare("SELECT sequence,value FROM samples ORDER BY sequence")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<_, _>>()?;
        if integrity != "ok"
            || rows
                != (1..=200)
                    .map(|n| (n, format!("row-{n}")))
                    .collect::<Vec<_>>()
        {
            return Err("independent WAL data oracle failed".into());
        }
        return Ok(
            json!({"integrity":integrity,"rows":rows.len(),"journal_mode":journal,"synchronous":sync}),
        );
    }
    pause(json!({"phase":mode}))?;
    let start = Instant::now();
    let mut busy = 0;
    if mode == "wal-writer" {
        for sequence in 1..=200 {
            loop {
                match connection.execute(
                    "INSERT INTO samples VALUES(?1,?2)",
                    rusqlite::params![sequence, format!("row-{sequence}")],
                ) {
                    Ok(_) => break,
                    Err(error)
                        if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) =>
                    {
                        busy += 1
                    }
                    Err(error) => return Err(error.into()),
                }
                if busy > 500 || start.elapsed() > Duration::from_secs(10) {
                    return Err("finite writer budget exhausted".into());
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    } else if mode == "wal-checkpointer" {
        for round in 0..200 {
            let statement = if round % 2 == 0 {
                "PRAGMA wal_checkpoint(RESTART)"
            } else {
                "PRAGMA wal_checkpoint(TRUNCATE)"
            };
            let result: (i64, i64, i64) = connection.query_row(statement, [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
            busy += result.0;
            std::thread::sleep(Duration::from_millis(1));
            if start.elapsed() > Duration::from_secs(10) {
                return Err("finite checkpoint budget exhausted".into());
            }
        }
    } else {
        return Err("unknown WAL fixture".into());
    }
    connection.close().map_err(|(_, error)| error)?;
    Ok(
        json!({"completed":mode,"iterations":200,"busy":busy,"elapsed_ms":start.elapsed().as_millis().to_string(),"synchronous":sync}),
    )
}

fn main() {
    match run() {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{error}");
            let code = error
                .downcast_ref::<Error>()
                .map(|error| flow_model::command::exit_code(&[*error]))
                .unwrap_or(10);
            std::process::exit(i32::from(code));
        }
    }
}
