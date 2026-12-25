//! Native lifecycle composition: no SQL-created positive histories.
use super::*;

/// The private sibling directory that holds a source fixture's backups and
/// restores; [`super::Fixture`] removes it with the source on success.
pub(super) fn anchor(source: &Path) -> PathBuf {
    source.with_file_name(format!(
        "backup-anchor-{}",
        source.file_name().unwrap().to_str().unwrap()
    ))
}

pub(super) fn destination(source: &Path, label: &str) -> PathBuf {
    let anchor = anchor(source);
    if !anchor.exists() {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&anchor)
            .unwrap();
    }
    anchor.join(format!("backup-{label}-{}", event_id("command").unwrap()))
}

fn roundtrip(source: &Path, p: &OperationalProfile, digest: &str, available: bool) -> PathBuf {
    let bundle = destination(source, "bundle");
    backup::backup(source, &bundle, p).expect("back up the expected retention state");
    let restored = destination(source, "restore");
    restore::restore(&bundle, &restored, p).unwrap();
    let snapshot = Snapshot::open(&restored, p).unwrap();
    assert_eq!(
        snapshot.blob_availability(digest).unwrap()["current_availability"],
        if available {
            "AVAILABLE_VERIFIED"
        } else {
            "ERASED"
        }
    );
    let name = artifacts::object_name(digest).unwrap();
    assert_eq!(restored.join(&name).exists(), available);
    if available {
        assert_eq!(
            identity::blob_digest(&std::fs::read(restored.join(name)).unwrap()),
            digest
        );
    }
    let plan = snapshot.restoration_plan().unwrap();
    assert_eq!(plan["automatic_continuation"], "FORBIDDEN");
    assert_eq!(
        plan["payload_capability_losses"]
            .as_array()
            .unwrap()
            .is_empty(),
        available
    );
    assert!(matches!(
        BlobDeletion::resume(
            &restored,
            p,
            digest,
            "sha256:0000000000000000000000000000000000000000000000000000000000000000"
        ),
        Err(Error("INACTIVE_WORKSPACE"))
    ));
    restored
}

#[test]
fn backup_retention_populated_pin_delete_tombstone_reinstall() {
    let p = profile();
    let source = fresh(&p, true);
    let bytes = b"unused available managed payload must be inventoried";
    let digest = install(&source, &p, bytes);
    roundtrip(&source, &p, &digest, true);
    for action in [RetentionPinAction::Pin, RetentionPinAction::Unpin] {
        let pin = Snapshot::open(&source, &p)
            .unwrap()
            .retention_pin_preview(&RetentionRoot::Blob(digest.clone()), action)
            .unwrap();
        Store::set_retention_pin(&source, &p, &pin, action, &pin.confirmation).unwrap();
        roundtrip(&source, &p, &digest, true);
    }
    let plan = preview(&source, &p, &digest);
    assert!(plan.protected_by.is_empty());
    let work = BlobDeletion::confirm(&source, &p, &plan, &plan.confirmation).unwrap();
    drop(work);
    // Read-only backup refuses the interrupted intent, before and after unlink.
    for phase in ["intent", "unlink"] {
        if phase == "unlink" {
            let work = BlobDeletion::resume(&source, &p, &digest, &plan.confirmation).unwrap();
            work.unlink().unwrap();
            drop(work);
        }
        let out = destination(&source, phase);
        assert_eq!(
            backup::backup(&source, &out, &p),
            Err(Error("UNSUPPORTED_BACKUP_SCOPE"))
        );
        assert!(!out.exists());
        assert_eq!(
            Snapshot::open(&source, &p)
                .unwrap()
                .blob_availability(&digest)
                .unwrap()["current_availability"],
            "DELETING"
        );
    }
    let work = BlobDeletion::resume(&source, &p, &digest, &plan.confirmation).unwrap();
    work.unlink().unwrap();
    work.finish().unwrap();
    roundtrip(&source, &p, &digest, false);
    assert_eq!(install(&source, &p, bytes), digest);
    roundtrip(&source, &p, &digest, true);
}

#[test]
fn backup_retention_real_deletion_guard_and_final_cut_restart() {
    // The default lifecycle fixture and the real prepared-identity consumer use
    // this same race. The optional case is test-only and selects an already
    // natively constructed, owned fixture; no SQL positive or new product API.
    let case = std::env::var_os("RF_IDENTITY_BACKUP_GUARD_CASE")
        .map(|path| serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap());
    let p = case.as_ref().map_or_else(profile, |case| {
        flow_model::profile::parse(
            &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
            true,
        )
        .unwrap()
    });
    // An optional case's workspace is owned by its caller and never removed.
    let fixture = case.is_none().then(|| fresh(&p, true));
    let source = fixture.as_deref().map_or_else(
        || PathBuf::from(case.as_ref().unwrap()["workspace"].as_str().unwrap()),
        Path::to_path_buf,
    );
    let digest = install(&source, &p, b"GC candidate at online cut");
    let plan = preview(&source, &p, &digest);
    let before = image(&source, &p);
    let bundle = destination(&source, "race");
    let mut added = None;
    let mut restarted = false;
    let mut previous = 0;
    backup::backup_with_step(&source, &bundle, &p, |round, remaining| {
        if round == 3 {
            assert!(matches!(
                BlobDeletion::confirm(&source, &p, &plan, &plan.confirmation),
                Err(Error("GC_BUSY"))
            ));
            assert_eq!(image(&source, &p), before);
            added = Some(install(
                &source,
                &p,
                b"newly installed after early inventory",
            ));
        }
        if round > 3 && remaining >= previous {
            restarted = true;
        }
        previous = remaining;
        Ok(())
    })
    .unwrap();
    assert!(restarted);
    let updated = preview(&source, &p, &digest);
    let work = BlobDeletion::confirm(&source, &p, &updated, &updated.confirmation).unwrap();
    work.unlink().unwrap();
    work.finish().unwrap();
    let restored = destination(&source, "race-restore");
    restore::restore(&bundle, &restored, &p).unwrap();
    let added = added.unwrap();
    for id in [&digest, &added] {
        let bytes = std::fs::read(restored.join(artifacts::object_name(id).unwrap())).unwrap();
        assert_eq!(&identity::blob_digest(&bytes), id);
    }
    if case.is_some() {
        println!(
            "IDENTITY_BACKUP_GUARD {}",
            object!({"workspace":source,"bundle":bundle,"restored":restored,
                "before_cut_digest":digest,"after_restart_digest":added,
                "deletion_before_intent":"GC_BUSY","copied_cut_restart":restarted,
                "deleted_on_original_after_seal":true,"both_restored_payloads_verified":true})
        );
    }
}

fn clone_flat(source: &Path, destination: &Path) {
    std::fs::create_dir(destination).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o700)).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        std::fs::copy(entry.path(), destination.join(entry.file_name())).unwrap();
    }
}

fn corrupt(path: &Path, p: &OperationalProfile, mode: &str) {
    let c = Connection::open(path).unwrap();
    // Deliberately break only an owned negative clone. Native writer connections
    // and all functional positives retain their normal foreign-key enforcement.
    c.pragma_update(None, "foreign_keys", false).unwrap();
    let first: i64 = c
        .query_row(
            "SELECT min(sequence) FROM facts WHERE kind='RETENTION_BLOB_STATE'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    if mode == "superseded-orphan" {
        c.execute("DELETE FROM facts WHERE sequence=?1", [first])
            .unwrap();
    } else if mode == "missing-projection" {
        c.execute("DELETE FROM read_projection_versions WHERE projection_name='retention-v1' AND valid_from=?1", [first]).unwrap();
    } else if mode == "unknown-version" {
        c.execute("UPDATE read_projection_versions SET projection_version='unknown' WHERE projection_name='retention-v1' AND valid_from=?1", [first]).unwrap();
    } else if mode == "interval" {
        c.execute("UPDATE read_projection_versions SET valid_to=valid_to+1 WHERE projection_name='retention-v1' AND valid_from=?1", [first]).unwrap();
    } else {
        let sequence: i64 = c
            .query_row(
                "SELECT max(sequence) FROM facts WHERE kind='RETENTION_BLOB_STATE'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let raw: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .unwrap();
        let mut body = json::parse(&raw, p.limits).unwrap();
        match mode {
            "digest" => body["value"]["digest"] = format!("sha256:{}", "0".repeat(64)).into(),
            "file-form" => body["value"]["file"]["inode"] = "not-an-inode".into(),
            "state-form" => body["value"]["deletion"] = format!("sha256:{}", "1".repeat(64)).into(),
            "sequence-body" => body["committed_sequence"] = first.to_string().into(),
            _ => panic!("unknown negative"),
        }
        let bytes = canonical(&body, p).unwrap();
        let digest = identity::blob_digest(&bytes);
        c.execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![bytes, digest, sequence],
        )
        .unwrap();
        c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='retention-v1' AND valid_from=?3", params![bytes,digest,sequence]).unwrap();
    }
    c.close().unwrap();
}

#[test]
fn backup_retention_authenticates_superseded_and_current_native_versions() {
    let p = profile();
    let source = fresh(&p, true);
    let digest = install(&source, &p, b"retention native integrity preimage");
    let plan = preview(&source, &p, &digest);
    let work = BlobDeletion::confirm(&source, &p, &plan, &plan.confirmation).unwrap();
    work.unlink().unwrap();
    work.finish().unwrap();
    install(&source, &p, b"retention native integrity preimage");
    let good = destination(&source, "integrity");
    backup::backup(&source, &good, &p).unwrap();
    for mode in [
        "superseded-orphan",
        "missing-projection",
        "unknown-version",
        "interval",
        "digest",
        "file-form",
        "state-form",
        "sequence-body",
    ] {
        let expected = if mode == "unknown-version" {
            "UNSUPPORTED_BACKUP_SCOPE"
        } else {
            "CORRUPT_STORE"
        };
        let negative = destination(&source, mode);
        clone_flat(&source, &negative);
        corrupt(&negative.join("metadata.sqlite"), &p, mode);
        let before = image(&negative, &p);
        let output = destination(&source, "refused");
        assert_eq!(
            backup::backup(&negative, &output, &p),
            Err(Error(expected)),
            "{mode}"
        );
        assert!(!output.exists());
        assert_eq!(before, image(&negative, &p));

        let bundle = destination(&source, "resealed");
        clone_flat(&good, &bundle);
        corrupt(&bundle.join("historical.sqlite"), &p, mode);
        let raw = std::fs::read(bundle.join("historical.sqlite")).unwrap();
        let mut manifest: Value =
            serde_json::from_slice(&std::fs::read(bundle.join("backup-manifest.json")).unwrap())
                .unwrap();
        for entry in manifest["payloads"].as_array_mut().unwrap() {
            if entry["role"] == "native_metadata" {
                entry["digest"] = identity::blob_digest(&raw).into();
                entry["byte_count"] = (raw.len() as u64).into();
            }
        }
        let bytes = canonical(&manifest, &p).unwrap();
        std::fs::write(bundle.join("backup-manifest.json"), &bytes).unwrap();
        let mut envelope = backup::BACKUP_MAGIC.to_vec();
        envelope.extend(canonical(&object!({"format":"rustflow-native-backup/2","manifest_digest":identity::blob_digest(&bytes)}), &p).unwrap());
        std::fs::write(bundle.join("format.json"), envelope).unwrap();
        let output = destination(&source, "refused-restore");
        assert_eq!(
            restore::restore(&bundle, &output, &p),
            Err(Error(expected)),
            "resealed {mode}"
        );
        assert!(!output.exists());
        println!(
            "NATIVE_RETENTION_NEGATIVE {mode} backup and checksum-consistent restore {expected}"
        );
    }
    roundtrip(&source, &p, &digest, true);
}

#[test]
fn backup_retention_requires_current_installed_inode_and_available_bytes() {
    use std::os::unix::fs::PermissionsExt;
    // The oracle here is inventory/physical identity, not how much of the
    // reader lifetime the preceding SQLite page copy consumes. Use a private,
    // finite candidate with only that lifetime changed, and bind a fresh
    // workspace to its own profile identity. Copy time/bytes and proof work
    // still have their original limits.
    let storage = profile();
    let mut candidate = storage.payload;
    candidate["limits"]["reader_lifetime_ms"] = "8192".into();
    candidate["profile_id"] = identity::content_id("profile", &candidate, storage.limits)
        .unwrap()
        .into();
    let p = flow_model::profile::parse(&serde_json::to_vec(&candidate).unwrap(), true).unwrap();
    let source = fresh(&p, true);
    let bytes = b"equal digest does not authorize a stale installation inode";
    let digest = install(&source, &p, bytes);
    let name = artifacts::object_name(&digest).unwrap();
    std::fs::rename(
        source.join(&name),
        source.join("retained-negative-original-blob"),
    )
    .unwrap();
    let output = destination(&source, "missing-available");
    assert_eq!(
        backup::backup(&source, &output, &p),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    );
    assert!(!output.exists());
    std::fs::write(source.join(&name), bytes).unwrap();
    std::fs::set_permissions(source.join(&name), std::fs::Permissions::from_mode(0o600)).unwrap();
    let output = destination(&source, "equal-but-replaced");
    assert_eq!(
        backup::backup(&source, &output, &p),
        Err(Error("ARTIFACT_INSTALL_REPLACED"))
    );
    assert!(!output.exists());
    assert_eq!(install(&source, &p, bytes), digest);
    roundtrip(&source, &p, &digest, true);
}

#[test]
fn backup_retention_copied_cut_inherits_reader_deadline() {
    use std::time::Duration;

    let p = profile();
    let source = fresh(&p, true);
    let digest = install(&source, &p, b"valid managed payload before deadline");
    let before = image(&source, &p);
    let expired = destination(&source, "expired-copy");
    let lifetime = Duration::from_millis(p.limit("reader_lifetime_ms").unwrap() as u64);
    let mut paused_during_copy = false;
    assert_eq!(
        backup::backup_with_step(&source, &expired, &p, |round, remaining| {
            if round == 1 {
                // Expire the reader during page copy, before the copied-cut
                // proof begins. Do not inject the error: elapse the lifetime
                // on the test clock so the ordinary deadline check finds it.
                assert!(remaining > 0);
                crate::deadline_clock::elapse(lifetime);
                paused_during_copy = true;
            }
            Ok(())
        }),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert!(paused_during_copy);
    assert!(!expired.exists());
    assert_eq!(image(&source, &p), before);
    let name = artifacts::object_name(&digest).unwrap();
    assert_eq!(
        identity::blob_digest(&std::fs::read(source.join(name)).unwrap()),
        digest
    );
}
