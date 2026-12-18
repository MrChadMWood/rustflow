//! One opt-in installed SQLite publication on the original mapped sink fence.
use super::*;
use flow_model::result_bundle::{Coverage, OutputEvidence, ScopedOutputSlot};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::{SqliteTaskStore, mapped_window_sink::MAX_OUTPUT_BYTES};
use mapped::ordinary_window::{Publication, PublicationPin, WHOLE_KEY, day_key};
use serde_json::json;
use std::{fs, os::unix::fs::MetadataExt};

pub(super) fn run(
    (db, artifact_root): (&Path, &Path),
    mode: Mode,
    expected_incarnation: Option<&str>,
    python: &Path,
    graph: &Graph<'_>,
    request: &Publication,
) -> Result<u8> {
    let pin = graph.mapped_sink.as_ref().ok_or(Error::Contract)?;
    let uid = rustix::process::getuid().as_raw();
    let (reader, cas) = match (mode, expected_incarnation) {
        (Mode::Run, None) => {
            trusted_parents(db, uid).map_err(|_| Error::DatabasePath)?;
            let parent = fs::symlink_metadata(db.parent().ok_or(Error::DatabasePath)?)
                .map_err(|_| Error::DatabasePath)?;
            if parent.uid() != uid || parent.mode() & 0o022 != 0 {
                return Err(Error::DatabasePath);
            }
            store::require_fresh_sqlite(db)?;
            let cas = LocalArtifacts::initialize(artifact_root, NAMESPACE)
                .map_err(|_| Error::Artifact)?;
            let mut writer = initialize_sqlite(db)?;
            let submitted = match request {
                Publication::Single(request) => {
                    PublicationPin::Legacy(Box::new(writer.submit_mapped_window_sink(request)?))
                }
                Publication::Mixed(request) => PublicationPin::Legacy(Box::new(
                    writer.submit_mapped_window_mixed_sink(request)?,
                )),
                Publication::TwoDay(request) => PublicationPin::TwoDay(Box::new(
                    writer.submit_mapped_window_two_day_sink(request)?,
                )),
            };
            if submitted != *pin {
                return Err(Error::Native);
            }
            let reader = store::open_sqlite_read_only(db)?;
            if reader.deployment() != writer.deployment() {
                return Err(Error::Native);
            }
            (reader, cas)
        }
        (Mode::Resume, Some(incarnation)) => {
            crate::private_operator_config::validate_private_database(db, uid)
                .map_err(|_| Error::DatabasePath)?;
            let reader = store::open_sqlite_read_only(db)?;
            let revision = &pin.invocation().revision;
            let matches = match pin {
                PublicationPin::Legacy(pin) => reader
                    .read_mapped_window_sink_pin(incarnation, revision)
                    .map(|actual| actual == **pin),
                PublicationPin::TwoDay(pin) => reader
                    .read_mapped_window_two_day_sink_pin(incarnation, revision)
                    .map(|actual| actual == **pin),
            };
            if !matches.map_err(|_| Error::ResumeMismatch)? {
                return Err(Error::ResumeMismatch);
            }
            if !has_work(&reader, pin)? {
                return report(&reader, pin);
            }
            let cas =
                LocalArtifacts::open(artifact_root, NAMESPACE).map_err(|_| Error::Artifact)?;
            (reader, cas)
        }
        _ => return Err(Error::Contract),
    };
    run_workers(
        &reader,
        python,
        Workers::Unconfigured(1),
        graph,
        None,
        (Some((&cas).into()), None),
        |deployment| store::open_sqlite_worker(db, deployment),
    )
}

pub(super) fn has_work(store: &SqliteTaskStore, pin: &PublicationPin) -> Result<bool> {
    Ok(match pin {
        PublicationPin::Legacy(pin) => store.mapped_window_sink_has_work(pin)?,
        PublicationPin::TwoDay(pin) => store.mapped_window_two_day_sink_has_work(pin)?,
    })
}

pub(super) fn claim(
    store: &mut SqliteTaskStore,
    pin: &PublicationPin,
    worker: &str,
) -> Result<Option<Admission>> {
    let incarnation = store.deployment().incarnation.clone();
    Ok(match pin {
        PublicationPin::Legacy(pin) => {
            store.claim_mapped_window_sink(&incarnation, pin, worker, child::LEASE_MS)?
        }
        PublicationPin::TwoDay(pin) => {
            store.claim_mapped_window_two_day_sink(&incarnation, pin, worker, child::LEASE_MS)?
        }
    })
}

pub(super) fn report(store: &SqliteTaskStore, pin: &PublicationPin) -> Result<u8> {
    let deployment = store.deployment();
    let mut response = json!({
        "incarnation": deployment.incarnation,
        "plan_revision": pin.invocation().revision,
    });
    let accepted = pin
        .read_evidence(store, &deployment.incarnation, &mut response)
        .map_err(|_| Error::Native)?;
    write_response(&response)?;
    Ok(u8::from(!accepted))
}

pub(super) fn publish<S: PreviewStore + Send>(
    store: &mut SqliteTaskStore,
    control: &mut S,
    entry: &Entry<'_>,
    claim: &Admission,
    (python, cas): (&Path, &LocalArtifacts),
    (pin, started): (&PublicationPin, Instant),
) -> Result<()> {
    // Keep the installed worker's smaller inline bytes limit, even though
    // the native materialization contract can accept up to 64 KiB.
    const LIMIT: u64 = wire::MAX_ARTIFACT_BYTES as u64;
    const { assert!(LIMIT <= MAX_OUTPUT_BYTES) };
    let (bundle, timing) = prepare_attempt(Some(control), claim, started, None, |timing| {
        let slots = match pin {
            PublicationPin::TwoDay(pin) => Some(
                pin.days
                    .iter()
                    .map(|day| {
                        (
                            day_key(day.day_start_local_seconds),
                            pin.civil_asset.as_str(),
                            &day.slot,
                        )
                    })
                    .chain([(
                        WHOLE_KEY.to_owned(),
                        pin.unpartitioned_asset.as_str(),
                        &pin.unpartitioned_slot,
                    )])
                    .collect::<Vec<_>>(),
            ),
            PublicationPin::Legacy(_) => None,
        };
        let request_slots = slots.as_ref().map(|slots| {
            slots
                .iter()
                .map(|(key, asset, _)| (key.clone(), *asset))
                .collect()
        });
        let reply = exchange(
            store,
            child::Launch::Direct(python),
            entry,
            claim,
            timing,
            None,
            None,
            |request| {
                request.artifacts = true;
                request.version = pin.version();
                match request.version {
                    2 => request.materialization_assets = &entry.task.assets,
                    3 => request.materialization_slots = request_slots.as_ref(),
                    _ => {}
                }
            },
        )?;
        let slots: Vec<(&ScopedOutputSlot, Vec<u8>)> = if let Some(slots) = slots {
            let StagedReply::Other(AttemptReply::Materialized(mut outputs)) = reply else {
                return Err(Error::Child);
            };
            // Resolve every named slot before the first CAS write, in date order,
            // never by reply order nor by the (non-unique) asset name.
            slots
                .into_iter()
                .map(|(key, _, slot)| Ok((slot, outputs.remove(&key).ok_or(Error::Child)?)))
                .collect::<Result<_>>()?
        } else {
            let PublicationPin::Legacy(pin) = pin else {
                return Err(Error::Contract);
            };
            match (reply, &pin.mixed) {
                (StagedReply::Other(AttemptReply::Materialized(outputs)), Some(mixed)) => {
                    let expected = BTreeMap::from([
                        (&mixed.civil_asset, &pin.slot),
                        (&mixed.unpartitioned_asset, &mixed.slot),
                    ]);
                    if !outputs.keys().eq(expected.keys().copied()) {
                        return Err(Error::Child);
                    }
                    expected.into_values().zip(outputs.into_values()).collect()
                }
                (StagedReply::Other(AttemptReply::Succeeded(WireValue::Bytes(bytes))), None) => {
                    vec![(&pin.slot, bytes.into_bytes())]
                }
                (
                    StagedReply::Other(
                        AttemptReply::Succeeded(WireValue::Scalar(_))
                        | AttemptReply::Failed
                        | AttemptReply::ResourceFailed(_),
                    ),
                    None,
                ) => return Ok((None, false)),
                // A missing or invalid mixed return must not settle the original
                // fence or create any acceptance. The managed route retires.
                _ => return Err(Error::Child),
            }
        };
        let outputs = slots
            .into_iter()
            .map(|(slot, bytes)| {
                timing.check()?;
                let reference = cas
                    .install(bytes.as_slice(), LIMIT, timing.staging_deadline())
                    .map_err(|_| Error::MaterializationStaging)?;
                Ok(OutputEvidence {
                    coordinate: slot.coordinate.clone(),
                    binding: slot.binding.clone(),
                    coverage: Coverage::Materialized(reference),
                })
            })
            .collect::<Result<_>>()?;
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks: vec![],
            },
        )
        .map_err(|_| Error::Native)?;
        Ok((Some(bundle), true))
    })?;
    let Some(bundle) = bundle else {
        finish(store, claim, None, None, None, None, timing)?;
        return Ok(());
    };
    let completion = Completion {
        fence: claim.fence.clone(),
        commit: format!("local:{}", claim.fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    timing.check()?;
    // No reattempt on uncertainty. Exact read-back can confirm a lost reply.
    let response = store
        .complete_local_materializations(
            &completion,
            &bundle,
            cas,
            LIMIT,
            timing.verification_deadline(),
        )
        .map_err(Error::from);
    timing.confirm(store, &completion, Some(&bundle), response)
}
