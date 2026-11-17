//! Common reader and inventory controls over genuine native effect fixtures.
use super::*;
use std::path::PathBuf;

#[test]
#[ignore = "requires tests/fake_service/test_composition.py fresh native fixture"]
fn composed_effect_completion_authority() {
    let path = PathBuf::from(std::env::var_os("RUSTFLOW_EFFECT_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var_os("RUSTFLOW_EFFECT_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let id = std::env::var("RUSTFLOW_EFFECT_COMMAND").unwrap();
    let workflow = std::env::var("RUSTFLOW_EFFECT_WORKFLOW").unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    let sequence: Option<i64> = c
        .query_row(
            "SELECT committed_sequence FROM task_completions WHERE command_id=?1",
            [&id],
            |r| r.get(0),
        )
        .optional()
        .unwrap();
    let check = |mode: &str| {
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        let result = (|| {
            let cut = publication::cut(&c)?;
            match mode {
                "owned" => task_completions::read(&c, &p, &id).map(|v| v.is_some()),
                "raw" => {
                    let (profile, _) = read_operation::generation_source(&c, &p)?;
                    task_completions::read_data_for_history(
                        &c,
                        &profile,
                        &id,
                        &workflow,
                        cut,
                        sequence.unwrap_or(cut),
                    )
                    .map(|v| v.is_some())
                }
                "inventory" => {
                    workflows::completion_sequences(&c, &p, &id, cut).map(|v| v.0.is_some())
                }
                _ => unreachable!(),
            }
        })();
        op.finish(&c, result)
    };
    for mode in ["owned", "raw", "inventory"] {
        assert_eq!(check(mode), Ok(sequence.is_some()), "intact {mode}");
    }
    for sql in [
        "DELETE FROM read_projection_versions WHERE entity_key LIKE 'effect:%:EXTERNAL_EFFECT_APPROVED_V1'",
        "UPDATE read_projection_versions SET valid_from=1 WHERE entity_key LIKE 'effect:%:EXTERNAL_EFFECT_APPROVED_V1'",
    ] {
        c.execute_batch("PRAGMA foreign_keys=OFF; SAVEPOINT damaged")
            .unwrap();
        c.execute_batch(sql).unwrap();
        for mode in ["owned", "raw", "inventory"] {
            // Present inventory is an index, not a completion authority proof.
            if sequence.is_some() && mode == "inventory" {
                continue;
            }
            assert_eq!(check(mode), Err(Error("CORRUPT_STORE")), "damaged {mode}");
        }
        c.execute_batch("ROLLBACK TO damaged; RELEASE damaged")
            .unwrap();
    }
    if sequence.is_some() {
        c.execute_batch("SAVEPOINT missing_observation; UPDATE facts SET kind='REMOVED_EFFECT_OBSERVATION_CONTROL' WHERE kind='EXTERNAL_EFFECT_OBSERVED_V1'").unwrap();
        for mode in ["owned", "raw"] {
            assert_eq!(
                check(mode),
                Err(Error("CORRUPT_STORE")),
                "historical certainty {mode}"
            );
        }
        c.execute_batch("ROLLBACK TO missing_observation; RELEASE missing_observation")
            .unwrap();
        // Reuse the same enclosing operation, then move valid certainty beyond
        // the completion. The fresh current view must not retrovalidate it.
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        read_operation::generation_source(&c, &p).unwrap();
        for mode in ["raw", "owned", "raw", "owned"] {
            assert_eq!(check(mode), Ok(true), "same-cut reuse {mode}");
        }
        c.execute_batch("SAVEPOINT later_certainty").unwrap();
        let (old, raw): (i64, Vec<u8>) = c.query_row(
            "SELECT sequence,canonical_body FROM facts WHERE kind='EXTERNAL_EFFECT_OBSERVED_V1'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        let late = publication::cut(&c).unwrap() + 1;
        let mut body: Value = serde_json::from_slice(&raw).unwrap();
        body["committed_sequence"] = late.to_string().into();
        let raw = canonical(&body, &p).unwrap();
        let digest = identity::blob_digest(&raw);
        c.execute(
            "UPDATE facts SET sequence=?1,canonical_body=?2,body_digest=?3 WHERE sequence=?4",
            params![late, raw, digest, old],
        )
        .unwrap();
        c.execute("UPDATE read_projection_versions SET valid_from=?1,body=?2,body_digest=?3 WHERE entity_key=?4", params![late,raw,digest,format!("effect:{id}:EXTERNAL_EFFECT_OBSERVED_V1")]).unwrap();
        assert_eq!(
            read(&c, &p, &id, late).unwrap().unwrap()["certainty"],
            "CONFIRMED_APPLIED"
        );
        for mode in ["owned", "raw"] {
            assert_eq!(
                check(mode),
                Err(Error("CORRUPT_STORE")),
                "changed certainty cut {mode}"
            );
        }
        c.execute_batch("ROLLBACK TO later_certainty; RELEASE later_certainty")
            .unwrap();
        op.finish(&c, Ok(())).unwrap();
    }
    for mode in ["owned", "raw", "inventory"] {
        assert_eq!(check(mode), Ok(sequence.is_some()), "restored {mode}");
    }
}
