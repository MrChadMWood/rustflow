use flow_model::{
    Error, Limits, identity,
    source::{self, CapturedSource},
};
use serde_json::{Value, json};
fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 20,
    }
}
fn capture(bytes: &[u8]) -> CapturedSource {
    CapturedSource::capture(
        bytes,
        "python",
        &format!("policy:sha256:{}", "1".repeat(64)),
        limits(),
        1024,
    )
    .unwrap()
}
fn mapping(source: &CapturedSource, start: &str, end: &str, pointer: &str) -> Value {
    let payload = json!({"source_snapshot_ids":[source.record()["record_id"]],"entries":[{
        "semantic_pointer":pointer,"span":{"source_id":source.record()["record_id"],"byte_start":start,"byte_end":end,
            "line":"1","column":"1","expansion_sites":[]}}]});
    json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&payload,limits()).unwrap(),"payload":payload})
}
#[test]
fn source_is_owned_and_not_unicode_normalized() {
    let mut original = "é\n".as_bytes().to_vec();
    let captured = capture(&original);
    original[0] = b'x';
    assert_eq!(captured.bytes(), "é\n".as_bytes());
    assert_eq!(captured.record()["payload"]["byte_count"], "3");
    assert_ne!(
        captured.record()["record_id"],
        capture("e\u{301}\n".as_bytes()).record()["record_id"]
    );
}
#[test]
fn captured_source_transfers_record_and_utf8_storage() {
    let text = "# e\u{301}\r\n";
    let captured = capture(text.as_bytes());
    let expected = captured.record().clone();
    let record_id_buffer = captured.record()["record_id"].as_str().unwrap().as_ptr();
    let bytes_buffer = captured.bytes().as_ptr();
    let (record, bytes) = captured.into_parts();
    assert_eq!(record, expected);
    assert_eq!(
        record["record_id"].as_str().unwrap().as_ptr(),
        record_id_buffer
    );
    let utf8 = String::from_utf8(bytes).unwrap();
    assert_eq!(utf8, text);
    assert_eq!(utf8.as_ptr(), bytes_buffer);
}
#[test]
fn map_ranges_are_half_open_utf8_boundaries_and_pointers_are_data() {
    let captured = capture("é\n".as_bytes());
    let valid = mapping(&captured, "0", "2", "/a~1b/~0key");
    source::validate_map_bytes(&valid, std::slice::from_ref(&captured), limits(), 1024).unwrap();
    for (start, end, pointer) in [
        ("1", "2", "/a"),
        ("0", "4", "/a"),
        ("2", "0", "/a"),
        ("0", "2", "/bad~2"),
    ] {
        assert!(
            source::validate_map_bytes(
                &mapping(&captured, start, end, pointer),
                std::slice::from_ref(&captured),
                limits(),
                1024
            )
            .is_err()
        );
    }
}
#[test]
fn capture_encoding_and_aggregate_bounds_are_fail_closed() {
    let policy = format!("policy:sha256:{}", "1".repeat(64));
    assert_eq!(
        CapturedSource::capture(b"\xff", "text", &policy, limits(), 1024).err(),
        Some(Error("INVALID_SOURCE_ENCODING"))
    );
    assert_eq!(
        CapturedSource::capture(b"ab", "text", &policy, limits(), 1).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        CapturedSource::capture(b"", "text", &policy, limits(), 0).err(),
        Some(Error("INVALID_LIMITS"))
    );
    let captured = capture(b"abc");
    assert_eq!(
        source::validate_map_bytes(
            &mapping(&captured, "0", "3", ""),
            std::slice::from_ref(&captured),
            limits(),
            2
        )
        .unwrap_err()
        .0,
        "RESOURCE_LIMIT"
    );
}

fn located_map(source: &CapturedSource, start: &str, end: &str, line: &str, column: &str) -> Value {
    let mut record = mapping(source, start, end, "/tasks/0");
    record["payload"]["entries"][0]["span"]["line"] = line.into();
    record["payload"]["entries"][0]["span"]["column"] = column.into();
    record["record_id"] = identity::content_id("source_map", &record["payload"], limits())
        .unwrap()
        .into();
    record
}

#[test]
fn precise_locations_bind_unicode_columns_and_universal_newlines() {
    let captured = capture("é\r\n\tcall(1)\rnext()\n".as_bytes());
    for (start, end, line, column) in [
        ("5", "12", "2", "2"),
        ("13", "19", "3", "1"),
        ("20", "20", "4", "1"),
    ] {
        source::validate_precise_map_bytes(
            &located_map(&captured, start, end, line, column),
            std::slice::from_ref(&captured),
            limits(),
            1024,
        )
        .unwrap();
    }
    let captured = capture("é\u{2028}call()".as_bytes());
    source::validate_precise_map_bytes(
        &located_map(&captured, "5", "11", "1", "3"),
        std::slice::from_ref(&captured),
        limits(),
        1024,
    )
    .unwrap();
}

#[test]
fn resealed_false_locations_cannot_pass_precise_compiler_boundary() {
    let captured = capture("é call()".as_bytes());
    for (line, column) in [("1", "4"), ("2", "3"), ("1", "1")] {
        let record = located_map(&captured, "3", "9", line, column);
        // Old passive maps retain hint semantics; resealing does not make a
        // false coordinate acceptable at the new compiler boundary.
        source::validate_map_bytes(&record, std::slice::from_ref(&captured), limits(), 1024)
            .unwrap();
        assert_eq!(
            source::validate_precise_map_bytes(
                &record,
                std::slice::from_ref(&captured),
                limits(),
                1024
            ),
            Err(Error("SOURCE_LOCATION_MISMATCH"))
        );
    }
}
