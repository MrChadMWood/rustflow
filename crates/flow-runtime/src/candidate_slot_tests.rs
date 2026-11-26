use super::*;
use rustix::fs::fcntl_add_seals;
use std::io::{Seek, SeekFrom, Write};
use std::os::{fd::AsRawFd, unix::fs::MetadataExt};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn filled(raw: &[u8], seals: SealFlags) -> CandidateSlot {
    let slot = CandidateSlot::new(&profile(), 1).unwrap().unwrap();
    (&slot.file).write_all(raw).unwrap();
    fcntl_add_seals(&slot.file, seals).unwrap();
    slot
}
fn description(raw: &[u8]) -> Value {
    object!({"sha256":identity::blob_digest(raw),"size_bytes":raw.len()})
}
fn seals() -> SealFlags {
    SealFlags::SEAL | SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK
}
const EMPTY: &[u8] = br#"{"definition":{},"source_map":{}}"#;

#[test]
fn required_seals_stabilize_size_before_metadata_snapshot() {
    let slot = filled(EMPTY, seals());
    assert!(fcntl_get_seals(&slot.file).unwrap().contains(seals()));
    let shared = slot.file.try_clone().unwrap();
    assert!(shared.set_len(EMPTY.len() as u64 + 1).is_err());
    assert!(shared.set_len(0).is_err());
    assert!(shared.write_at(b"changed", 0).is_err());
    assert_eq!(slot.file.metadata().unwrap().len(), EMPTY.len() as u64);
    assert!(slot.read(&description(EMPTY), || Ok(())).is_ok());
}

#[test]
fn original_deadline_callback_interrupts_after_reads_parse_and_validation() {
    let raw =
        serde_json::to_vec(&object!({"definition":{"padding":"x".repeat(140000)},"source_map":{}}))
            .unwrap();
    for fail_at in [3, 5, 6, 7] {
        let slot = filled(&raw, seals());
        let mut ticks = 0;
        let result = slot.read(&description(&raw), || {
            ticks += 1;
            if ticks == fail_at {
                Err(Error("BUILDER_DEADLINE"))
            } else {
                Ok(())
            }
        });
        assert_eq!(result.unwrap_err(), Error("BUILDER_DEADLINE"));
        assert_eq!(ticks, fail_at);
    }
}

#[test]
fn candidate_slot_derives_budget_and_respects_descriptor_admission() {
    let mut profile = profile();
    assert_eq!(
        CandidateSlot::new(&profile, 1)
            .unwrap()
            .unwrap()
            .description(),
        object!({"format":1,"bytes":"1048576","depth":"32","nodes":"100000","integer_digits":"20"})
    );
    profile.payload["limits"]["live_descriptors"] = "1".into();
    assert!(CandidateSlot::new(&profile, 1).unwrap().is_none());
    profile.payload["limits"]["live_descriptors"] = "4".into();
    profile.payload["limits"]["memory_reservation_bytes"] = "800".into();
    assert_eq!(
        CandidateSlot::new(&profile, 3)
            .unwrap()
            .unwrap()
            .description()["bytes"],
        "100"
    );
    assert!(CandidateSlot::new(&profile, 4).unwrap().is_none());
    profile.payload["limits"]["memory_reservation_bytes"] = "0".into();
    assert!(CandidateSlot::new(&profile, 1).is_err());
}

#[test]
fn candidate_slot_releases_its_descriptor_before_decode() {
    let slot = filled(EMPTY, seals());
    let metadata = slot.file.metadata().unwrap();
    let fd_path = format!("/proc/self/fd/{}", slot.file.as_raw_fd());
    let mut ticks = 0;
    slot.read(&description(EMPTY), || {
        ticks += 1;
        // Check the file identity, not whether another test reused the fd.
        let same_file = std::fs::metadata(&fd_path).is_ok_and(|current| {
            current.ino() == metadata.ino() && current.dev() == metadata.dev()
        });
        assert_eq!(same_file, ticks < 3);
        Ok(())
    })
    .unwrap();
    assert_eq!(ticks, 5);
}

#[test]
fn candidate_slot_reads_exact_sealed_payload_without_shared_offset() {
    let mut slot = filled(EMPTY, seals());
    slot.limits.bytes = EMPTY.len();
    (&slot.file).seek(SeekFrom::Start(99999)).unwrap();
    let mut ticks = 0;
    assert_eq!(
        slot.read(&description(EMPTY), || {
            ticks += 1;
            Ok(())
        })
        .unwrap(),
        object!({"definition":{},"source_map":{}})
    );
    assert!(ticks >= 4);
    let mut slot = filled(EMPTY, seals());
    slot.limits.bytes = EMPTY.len() - 1;
    assert_eq!(
        slot.read(&description(EMPTY), || Ok(())).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
}

#[test]
fn candidate_slot_refuses_mutability_size_digest_and_deadline() {
    for flags in [
        SealFlags::empty(),
        SealFlags::SEAL | SealFlags::GROW | SealFlags::SHRINK,
    ] {
        let slot = filled(EMPTY, flags);
        assert_eq!(
            slot.read(&description(EMPTY), || Ok(())).unwrap_err(),
            Error("INVALID_CANDIDATE_SLOT")
        );
    }
    let mut wrong = description(EMPTY);
    wrong["size_bytes"] = (EMPTY.len() + 1).into();
    assert_eq!(
        filled(EMPTY, seals()).read(&wrong, || Ok(())).unwrap_err(),
        Error("INVALID_CANDIDATE_SLOT")
    );
    wrong = description(EMPTY);
    wrong["sha256"] = format!("sha256:{}", "0".repeat(64)).into();
    assert_eq!(
        filled(EMPTY, seals()).read(&wrong, || Ok(())).unwrap_err(),
        Error("CANDIDATE_DIGEST_MISMATCH")
    );
    assert_eq!(
        filled(EMPTY, seals())
            .read(&description(EMPTY), || Err(Error("BUILDER_DEADLINE")))
            .unwrap_err(),
        Error("BUILDER_DEADLINE")
    );
    for wrong in [
        Value::Null,
        object!({"sha256":null,"size_bytes":1}),
        object!({"sha256":"bad","size_bytes":1}),
        object!({"sha256":identity::blob_digest(EMPTY),"size_bytes":true}),
        object!({"sha256":identity::blob_digest(EMPTY),"size_bytes":0}),
    ] {
        assert!(filled(EMPTY, seals()).read(&wrong, || Ok(())).is_err());
    }
}

#[test]
fn strict_parse_and_post_parse_deadline_precede_key_inclusive_refusal() {
    let cases = [
        (
            br#"{"definition":{"a":null},"source_map":{}}"#.as_slice(),
            Error("RESOURCE_LIMIT"),
            Error("BUILDER_DEADLINE"),
        ),
        (
            br#"{"definition":{"a":null},"source_map":{},"source_map":{}}"#.as_slice(),
            Error("DUPLICATE_KEY"),
            Error("DUPLICATE_KEY"),
        ),
        (
            br#"{"definition":{"a":null},"source_map":{}}false"#.as_slice(),
            Error("INVALID_JSON"),
            Error("INVALID_JSON"),
        ),
    ];
    for (raw, expected, with_deadline) in cases {
        let mut slot = filled(raw, seals());
        // Four values pass strict decode, but their three keys exceed this cap.
        slot.limits.nodes = 6;
        assert_eq!(slot.read(&description(raw), || Ok(())), Err(expected));
        let mut slot = filled(raw, seals());
        slot.limits.nodes = 6;
        let mut ticks = 0;
        assert_eq!(
            slot.read(&description(raw), || {
                ticks += 1;
                if ticks == 4 {
                    Err(Error("BUILDER_DEADLINE"))
                } else {
                    Ok(())
                }
            }),
            Err(with_deadline),
        );
    }
}

#[test]
fn candidate_slot_enforces_payload_grammar_and_key_inclusive_limits() {
    for raw in [
        br#"{"definition":{},"source_map":{},"definition":{}}"#.as_slice(),
        br#"{"definition":{},"source_map":{}}false"#.as_slice(),
        br#"{"definition":{},"source_map":null}"#.as_slice(),
        br#"{"definition":{}}"#.as_slice(),
        br#"{"definition":{},"source_map":{},"extra":false}"#.as_slice(),
        br#"{"definition":{"value":9007199254740992},"source_map":{}}"#.as_slice(),
    ] {
        assert!(
            filled(raw, seals())
                .read(&description(raw), || Ok(()))
                .is_err()
        );
    }
    let mut slot = filled(EMPTY, seals());
    slot.limits.nodes = 5;
    slot.limits.depth = 1;
    assert!(slot.read(&description(EMPTY), || Ok(())).is_ok());
    let mut slot = filled(EMPTY, seals());
    slot.limits.nodes = 4;
    slot.limits.depth = 1;
    assert_eq!(
        slot.read(&description(EMPTY), || Ok(())).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let raw = br#"{"definition":{"value":123},"source_map":{}}"#;
    let mut slot = filled(raw, seals());
    slot.limits.integer_digits = 2;
    assert_eq!(
        slot.read(&description(raw), || Ok(())).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let mut slot = filled(raw, seals());
    slot.limits.integer_digits = 3;
    assert!(slot.read(&description(raw), || Ok(())).is_ok());
}

#[test]
fn integer_width_preserves_negative_sign_and_refusal_order() {
    let raw =
        br#"{"definition":{"value":-9007199254740991,"\u00e9":"\ud83d\ude00"},"source_map":{}}"#;
    let mut slot = filled(raw, seals());
    slot.limits.integer_digits = 17;
    assert!(slot.read(&description(raw), || Ok(())).is_ok());

    let mut slot = filled(raw, seals());
    slot.limits.integer_digits = 16;
    assert_eq!(
        slot.read(&description(raw), || Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );

    let mut slot = filled(raw, seals());
    slot.limits.integer_digits = 16;
    let mut ticks = 0;
    assert_eq!(
        slot.read(&description(raw), || {
            ticks += 1;
            if ticks == 4 {
                Err(Error("BUILDER_DEADLINE"))
            } else {
                Ok(())
            }
        }),
        Err(Error("BUILDER_DEADLINE"))
    );
}
