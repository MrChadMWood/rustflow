//! Default-header negative fixtures. SQL only injects contradictory witnesses;
//! every positive workspace is created by the ordinary native initializer.
use super::*;
use std::{path::PathBuf, process::Command};

#[test]
#[ignore = "requires explicit bound CLI/interpreter and owned namespace fixture directory"]
fn default_orphans_refuse_before_namespace_owner_and_unrelated_source() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let output = PathBuf::from(std::env::var_os("FLOW_NAMESPACE_FIXTURES").unwrap());
    let flow = std::env::var_os("FLOW_NAMESPACE_FLOW").unwrap();
    let python = std::env::var_os("FLOW_NAMESPACE_PYTHON").unwrap();
    let workflow = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let save = "command:r128:cccccccccccccccccccccccccccccccc";
    for selected in [
        "fact_only",
        "receipt_only",
        "projection_only",
        "projection_wrong_key",
        "projection_wrong_name",
        "receipt_invalid",
        "receipt_oversized",
        "projection_invalid",
        "projection_oversized",
    ] {
        let base = output.join(selected);
        std::fs::create_dir(&base).unwrap();
        let path = base.join("workspace");
        initialize(&path, "command:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", &p).unwrap();
        let original_header = std::fs::read(path.join("format.json")).unwrap();
        let source = base.join("unrelated.py");
        let marker = base.join("must-not-import");
        let text = format!(
            "from pathlib import Path\nPath({:?}).write_text('imported')\n",
            marker.to_str().unwrap()
        );
        std::fs::write(&source, &text).unwrap();
        // Genuine default absence, including the normal reservation path.
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(snapshot.saved_workflow_plan(workflow).unwrap(), None);
        let operation = snapshot.read_operation().unwrap();
        assert!(!command_reserved(&snapshot.connection, &p, workflow).unwrap());
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        drop(snapshot);
        let c = Connection::open(path.join("metadata.sqlite")).unwrap();
        let body = canonical(
            &object!({"command":{"command_id":workflow},
            "readiness_policy":{"payload":{"kind":"SAVED_WORKFLOW_READINESS_V1"}}}),
            &p,
        )
        .unwrap();
        let digest = identity::blob_digest(&body);
        match selected {
            "fact_only" => {
                // Beyond the genuine header cut: opening absence is physical,
                // not a historical selector which may hide later contradictions.
                c.execute("INSERT INTO facts SELECT 3,incarnation,owner_generation,?1,'WORKFLOW_PLAN_SAVED',?2,?3,causal_sequence,wall_utc FROM facts WHERE sequence=1",
                    params![workflow, body, digest]).unwrap();
            }
            "receipt_only" | "receipt_invalid" | "receipt_oversized" => {
                let bytes = match selected {
                    "receipt_invalid" => b"invalid-json".to_vec(),
                    "receipt_oversized" => vec![0; p.limits.bytes + 1],
                    _ => body.clone(),
                };
                c.execute("INSERT INTO intents SELECT ?1,incarnation,'save_workflow_plan',request_digest,?2,?3,committed_sequence FROM intents WHERE operation='init'",
                    params![save, bytes, identity::blob_digest(&bytes)]).unwrap();
            }
            _ => {
                let bytes = match selected {
                    "projection_invalid" => b"invalid-json".to_vec(),
                    "projection_oversized" => vec![0; p.limits.bytes + 1],
                    _ => body.clone(),
                };
                let key = if selected == "projection_wrong_key" {
                    "not-a-command-key"
                } else {
                    save
                };
                let name = if selected == "projection_wrong_name" {
                    "other"
                } else {
                    "metadata"
                };
                c.execute(
                    "INSERT INTO read_projection_versions VALUES(?1,'1',?2,2,NULL,0,?3,?4)",
                    params![name, key, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
            }
        }
        drop(c);
        let before = super::tests::image(&path);
        assert_eq!(
            std::fs::read(path.join("format.json")).unwrap(),
            original_header
        );
        // Native Snapshot/Store both reject at opening. No writer handle, owner
        // generation or namespace permission exists after this failure.
        assert!(
            matches!(Snapshot::open(&path, &p), Err(Error("CORRUPT_STORE"))),
            "{selected}: Snapshot admission"
        );
        assert!(
            matches!(Store::open(&path, &p), Err(Error("CORRUPT_STORE"))),
            "{selected}: Store admission"
        );
        // Direct historical/root helpers remain independent. This deliberate
        // internal diagnostic connection bypasses admission only to test them;
        // it is NOT a usable Store or an unguarded command_reserved context.
        let c = sqlite::connect(&path.join("metadata.sqlite"), &p, true, false).unwrap();
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        assert_eq!(
            require_default_absence(&c, &p, &crate::storage_format::manifest().unwrap()),
            Err(Error("CORRUPT_STORE")),
            "{selected}: physical absence"
        );
        let descriptor: Value = serde_json::from_slice(&original_header[5..]).unwrap();
        let reservation =
            check_header(&c, &descriptor, &p).and_then(|()| command_reserved(&c, &p, workflow));
        assert_eq!(
            reservation,
            Err(Error("CORRUPT_STORE")),
            "{selected}: namespace opening gate"
        );
        let lookup = read(&c, &p, workflow, i64::MAX).unwrap_err();
        assert!(matches!(
            lookup.0,
            "CORRUPT_STORE" | "UNSUPPORTED_STORE_CONTRACT"
        ));
        let roots = visit_roots(&c, &p, i64::MAX, &mut |_| Ok(())).unwrap_err();
        assert!(matches!(
            roots.0,
            "CORRUPT_STORE" | "UNSUPPORTED_STORE_CONTRACT"
        ));
        operation.finish(&c, Ok(())).unwrap();
        drop(c);
        let result = Command::new(&flow)
            .args(["run"])
            .arg(&source)
            .arg("--workspace")
            .arg(&path)
            .arg("--profile")
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../profiles/candidates/builder-linux.json"),
            )
            .args(["--candidate-profile", "--interpreter"])
            .arg(&python)
            .args(["--trust-project", "--intent", workflow, "--json"])
            .output()
            .unwrap();
        std::fs::write(base.join("source.stdout"), &result.stdout).unwrap();
        std::fs::write(base.join("source.stderr"), &result.stderr).unwrap();
        let response: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert!(
            !result.status.success(),
            "{selected}: unrelated SOURCE succeeded"
        );
        assert_eq!(response["error"]["code"], "CORRUPT_STORE");
        assert!(!marker.exists(), "{selected}: source imported");
        assert_eq!(std::fs::read_to_string(&source).unwrap(), text);
        assert_eq!(
            std::fs::read(path.join("format.json")).unwrap(),
            original_header
        );
        assert_eq!(
            super::tests::image(&path),
            before,
            "{selected}: authoritative tables"
        );
        println!(
            "C1 PASS {selected}: preopen namespace/Store/Snapshot; independent lookup/root; unrelated SOURCE; unchanged tables/header/source"
        );
    }
}
