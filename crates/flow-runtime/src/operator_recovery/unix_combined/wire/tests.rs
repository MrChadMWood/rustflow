use super::*;

#[test]
fn parses_only_the_bounded_exact_selector() {
    let key = "k".repeat(128);
    let frame = Frame {
        version: VERSION,
        namespace: key.as_str(),
        incarnation: &key,
        run: &key,
        revision: &key,
        task: &key,
        attempt: &key,
        hold_generation: i64::MAX,
    };
    let exact = serde_json::to_vec(&frame).unwrap();
    let mut padded = exact.clone();
    padded.resize(MAX_REQUEST, b' ');
    let selection = Frame::parse(&padded).unwrap();
    assert_eq!(serde_json::to_vec(&Frame::new(&selection)).unwrap(), exact);
    padded.push(b' ');
    assert!(Frame::parse(&padded).is_none());

    for version in 0..VERSION {
        let bytes = serde_json::to_vec(&Frame { version, ..frame }).unwrap();
        assert!(Frame::parse(&bytes).is_none());
    }
    let positional = serde_json::json!([VERSION, key, key, key, key, key, key, 1]);
    assert!(Frame::parse(&serde_json::to_vec(&positional).unwrap()).is_none());
    for body in [
        ",\"actor\":\"a\"}",
        ",\"attempt\":\"a\"}",
        ",\"bundle\":{}}",
        ",\"receipt\":{}}",
        "}{}",
    ] {
        let mut candidate = exact[..exact.len() - 1].to_vec();
        candidate.extend_from_slice(body.as_bytes());
        assert!(Frame::parse(&candidate).is_none(), "accepted suffix {body}");
    }
    for hold_generation in [0, -1] {
        let bytes = serde_json::to_vec(&Frame {
            hold_generation,
            ..frame
        })
        .unwrap();
        assert!(Frame::parse(&bytes).is_none());
    }
}
