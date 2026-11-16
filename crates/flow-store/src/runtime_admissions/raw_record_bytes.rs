//! The original physical record-byte gate, without a candidate payload tree.
use super::*;
use std::borrow::Cow;

fn payload_encoding<'a>(
    payload: Option<json_read::JsonRead<'a>>,
    profile: &OperationalProfile,
) -> Result<Cow<'a, [u8]>, Error> {
    match payload {
        Some(json_read::JsonRead::Canonical { raw, .. }) => {
            // This is an existing encoding gate, not expected-value equality.
            // Current limits must be checked even though source bytes were valid.
            json::validate_canonical(raw, profile.limits)?;
            Ok(Cow::Borrowed(raw))
        }
        Some(json_read::JsonRead::Value(value)) => canonical(value, profile).map(Cow::Owned),
        // Preserve the old immutable record["payload"] encoding/error point.
        // Absence stays absent in the candidate: this is only that encoder's
        // output, not a fabricated candidate field or successful shape proof.
        None => canonical(&Value::Null, profile).map(Cow::Owned),
    }
}

pub(super) fn verify(
    connection: &Connection,
    profile: &OperationalProfile,
    record: Option<json_read::JsonRead<'_>>,
    domain: &str,
    birth: i64,
) -> Result<(), Error> {
    let record = record.ok_or(Error("CORRUPT_STORE"))?;
    let record_id = record
        .member("record_id")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    let payload = payload_encoding(record.member("payload")?, profile)?;
    let (len, valid): (i64, bool) = connection.query_row(
        "SELECT length(canonical_body),domain=?2 AND format_major=1 AND body_digest=?3 AND created_sequence=?4 FROM records WHERE record_id=?1",
        params![record_id.as_ref(), domain, identity::blob_digest(&payload), birth],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).map_err(db_error)?;
    if !valid || len != payload.len() as i64 {
        return Err(Error("CORRUPT_STORE"));
    }
    let stored: Vec<u8> = connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [record_id.as_ref()],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if stored.as_slice() != payload.as_ref() {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile() -> OperationalProfile {
        flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
            true,
        )
        .unwrap()
    }

    fn original(c: &Connection, p: &OperationalProfile, record: &Value) -> Result<(), Error> {
        let id = record["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let payload = canonical(&record["payload"], p)?;
        let (len, valid): (i64, bool) = c.query_row(
            "SELECT length(canonical_body),domain=?2 AND format_major=1 AND body_digest=?3 AND created_sequence=?4 FROM records WHERE record_id=?1",
            params![id, "attempt", identity::blob_digest(&payload), 7],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).map_err(db_error)?;
        if !valid || len != payload.len() as i64 {
            return Err(Error("CORRUPT_STORE"));
        }
        let stored: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM records WHERE record_id=?1",
                [id],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if stored != payload {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    fn database(mode: &str, record: &Value, p: &OperationalProfile) -> Connection {
        let c = Connection::open_in_memory().unwrap();
        if mode == "no-table" {
            return c;
        }
        // Physical comparison fixture only, not a native record/provenance factory.
        c.execute_batch(
            "CREATE TABLE records(record_id TEXT, domain TEXT, format_major INTEGER,
            canonical_body BLOB, body_digest TEXT, created_sequence INTEGER);",
        )
        .unwrap();
        let expected = canonical(&record["payload"], p).unwrap();
        let mut stored = expected.clone();
        if mode == "same-length-wrong-bytes" {
            stored[0] ^= 1;
        }
        if mode == "wrong-length" {
            stored.push(b' ');
        }
        c.execute(
            "INSERT INTO records VALUES('record',?1,?2,?3,?4,?5)",
            params![
                if mode == "domain" {
                    "segment"
                } else {
                    "attempt"
                },
                if mode == "version" { 2 } else { 1 },
                stored,
                if mode == "digest" {
                    "wrong".to_owned()
                } else {
                    identity::blob_digest(&expected)
                },
                if mode == "birth" { 8 } else { 7 },
            ],
        )
        .unwrap();
        c
    }

    #[test]
    fn raw_record_bytes_keep_current_encoding_sql_and_exact_copy_gates() {
        let original_profile = profile();
        let records = [
            Value::Null,
            object!({}),
            object!({"record_id":false}),
            object!({"record_id":"record"}),
            object!({"record_id":"record","payload":null}),
            object!({"record_id":"record","payload":{"nested":[{}, {"λ":12345}]}}),
        ];
        for record in records {
            let raw = canonical(&record, &original_profile).unwrap();
            for mode in [
                "matching",
                "no-table",
                "domain",
                "version",
                "digest",
                "birth",
                "wrong-length",
                "same-length-wrong-bytes",
            ] {
                for dimension in 0..5 {
                    let mut p = original_profile.clone();
                    match dimension {
                        1 => p.limits.bytes = 1,
                        2 => p.limits.nodes = 1,
                        3 => p.limits.depth = 0,
                        4 => p.limits.integer_digits = 0,
                        _ => {}
                    }
                    let c = database(mode, &record, &original_profile);
                    let changes = c.total_changes();
                    let expected = original(&c, &p, &record);
                    assert_eq!(
                        verify(
                            &c,
                            &p,
                            Some(json_read::JsonRead::Value(&record)),
                            "attempt",
                            7
                        ),
                        expected
                    );
                    assert_eq!(
                        verify(
                            &c,
                            &p,
                            Some(json_read::JsonRead::Canonical {
                                raw: &raw,
                                limits: original_profile.limits,
                            }),
                            "attempt",
                            7
                        ),
                        expected,
                        "mode={mode}, dimension={dimension}, record={record}"
                    );
                    assert_eq!(c.total_changes(), changes);
                }
            }
        }
    }

    #[test]
    fn payload_absence_preserves_encoder_gate_without_inventing_a_field() {
        let p = profile();
        let record = object!({"record_id":"record"});
        let raw = canonical(&record, &p).unwrap();
        let selected = json_read::JsonRead::Canonical {
            raw: &raw,
            limits: p.limits,
        };
        assert!(selected.member("payload").unwrap().is_none());
        assert_eq!(payload_encoding(None, &p).unwrap().as_ref(), b"null");
        let c = Connection::open_in_memory().unwrap();
        assert_eq!(
            verify(&c, &p, None, "attempt", 7),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(
            verify(&c, &p, Some(selected), "attempt", 7),
            Err(Error("STORAGE_IO"))
        );
        let mut short = p.clone();
        short.limits.bytes = 1;
        assert_eq!(
            verify(&c, &short, Some(selected), "attempt", 7),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert!(selected.member("payload").unwrap().is_none());
    }
}
