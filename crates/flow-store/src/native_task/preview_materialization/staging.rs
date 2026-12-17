//! Passive evidence of an actual install error, never a result or retry hint.

use super::*;

const CAS_STAGING_INSTALL_ERROR: &str = "cas_staging_install_error";

#[derive(Debug, Serialize)]
pub struct StoppedPreviewMaterialization {
    #[serde(flatten)]
    report: PreviewMaterializationReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    staging_observation: Option<Observation>,
}

#[derive(Debug, Serialize)]
pub(super) struct Observation {
    kind: &'static str,
    fence: Fence,
}

impl StoppedPreviewMaterialization {
    pub(super) fn new(
        report: PreviewMaterializationReport,
        observation: Option<Observation>,
    ) -> Self {
        Self {
            report,
            staging_observation: observation,
        }
    }
}

impl SqliteTaskStore {
    /// Called by the trusted local driver only after an actual CAS install
    /// returned an error. An exact live replay is inert; no past fence may write.
    pub fn record_preview_cas_staging_error(&mut self, fence: &Fence) -> Result<()> {
        require(valid_fence(fence) && fence.invocation.run == RUN && fence.epoch >= 1)?;
        require(matches!(self.schema, NativeSchema::Configured))?;
        self.write(|tx, deployment| {
            if deployment.namespace != NAMESPACE {
                return Err(Rejection::Conflict.into());
            }
            active_deadline(tx, deployment, fence, now(tx)?)?;
            let inspected = if let Some(graph) = dag::Graph::read(tx)? {
                require_producer(&graph.producer, fence)?;
                inspect_graph_producer(tx, deployment, &graph)?
            } else {
                let id = &fence.invocation;
                let retained = read_retained_assets(tx, id)?.ok_or(Rejection::Conflict)?;
                let plan = PreviewMaterialization::parse_retained_assets(id, &retained)?;
                require_producer(&plan, fence)?;
                let (plan, stored, check) = read_standalone_producer(tx, plan.asset())?;
                require_producer(&plan, fence)?;
                inspect_standalone(tx, deployment, plan.asset(), &plan, &stored, check)?.0
            };
            // The exact graph inspection above checks the producer's original
            // unreleased generation-1 reservation and the attempt/worker join.
            if !matches!(inspected, ProducerInspection::NoSuccess("in_flight")) {
                return Err(Rejection::Stale.into());
            }
            let prior = retained_kind(tx, &fence.attempt)?;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            if !prior {
                tx.execute(
                    "INSERT INTO preview_cas_staging_observation (attempt, kind) VALUES (?1, ?2)",
                    params![fence.attempt, CAS_STAGING_INSTALL_ERROR],
                )?;
            }
            Ok(())
        })
    }
}

fn eligible(plan: &PreviewMaterialization) -> bool {
    (2..=MAX_OUTPUTS).contains(&plan.assets().len())
        && !plan.is_completed_empty()
        && plan.mixed_empty_asset().is_none()
}

fn require_producer(plan: &PreviewMaterialization, fence: &Fence) -> Result<()> {
    if !eligible(plan) || plan.invocation.id != fence.invocation {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn retained_kind(tx: &Connection, attempt: &str) -> Result<bool> {
    match tx
        .query_row(
            "SELECT kind FROM preview_cas_staging_observation WHERE attempt = ?1",
            [attempt],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        None => Ok(false),
        Some(kind) if kind == CAS_STAGING_INSTALL_ERROR => Ok(true),
        Some(_) => Err(CommandError::Format),
    }
}

pub(super) fn read(
    tx: &Connection,
    deployment: &Deployment,
    plan: &PreviewMaterialization,
    stored: &StoredInvocation,
    report: &PreviewMaterializationReport,
) -> Result<Option<Observation>> {
    if !eligible(plan) || !matches!(report.status, "in_flight" | "held") {
        return Ok(None);
    }
    let id = &plan.invocation.id;
    let placement_revision = placed_revision(tx, plan, stored)?;
    let attempt = read_scoped_attempt(tx, deployment, id, stored.epoch, placement_revision)?
        .ok_or(CommandError::Format)?;
    if !retained_kind(tx, &attempt.id)? {
        return Ok(None);
    }
    Ok(Some(Observation {
        kind: CAS_STAGING_INSTALL_ERROR,
        fence: Fence {
            deployment: deployment.clone(),
            invocation: id.clone(),
            worker_incarnation: attempt.worker,
            attempt: attempt.id,
            epoch: stored.epoch,
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;

    fn plan(assets: &[&str]) -> PreviewMaterialization {
        PreviewMaterialization::new_batch(
            "producer",
            &blob_digest(b"staging-observation"),
            &assets
                .iter()
                .map(|key| (*key).to_owned())
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    fn claim(store: &mut SqliteTaskStore, plan: &PreviewMaterialization) -> Fence {
        let worker = store.register_worker("local-materializer").unwrap();
        store
            .claim(&plan.invocation.id, &worker, 35_000)
            .unwrap()
            .unwrap()
            .fence
    }

    fn count(store: &SqliteTaskStore, table: &str) -> i64 {
        store
            .conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn original_live_fence_only_and_passive_after_expiry() {
        let scratch = Scratch::new("cas-staging-fence");
        let path = scratch.path().join("run.sqlite");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let plan = plan(&["ns:a", "ns:b"]);
        store.submit_preview_materialization(&plan).unwrap();
        let fence = claim(&mut store, &plan);
        let mut peer =
            SqliteTaskStore::initialize(&scratch.path().join("peer.sqlite"), NAMESPACE).unwrap();
        peer.submit_preview_materialization(&plan).unwrap();
        let peer_fence = claim(&mut peer, &plan);
        let mut wrong = Vec::new();
        for change in 0..8 {
            let mut candidate = fence.clone();
            match change {
                0 => candidate.deployment.namespace = "other".into(),
                1 => candidate.deployment.incarnation = peer_fence.deployment.incarnation.clone(),
                2 => candidate.worker_incarnation = peer_fence.worker_incarnation.clone(),
                3 => candidate.attempt = peer_fence.attempt.clone(),
                4 => candidate.epoch += 1,
                5 => candidate.invocation.run = "local-preview-v1".into(),
                6 => candidate.invocation.revision = blob_digest(b"unrelated-revision"),
                _ => candidate.invocation.task = "other".into(),
            }
            wrong.push(candidate);
        }
        wrong.push(peer_fence);
        for candidate in &wrong {
            assert!(
                store.record_preview_cas_staging_error(candidate).is_err(),
                "{candidate:?}"
            );
        }
        assert!(peer.record_preview_cas_staging_error(&fence).is_err());
        let mut reader = SqliteTaskStore::open_read_only(&path).unwrap();
        assert!(reader.record_preview_cas_staging_error(&fence).is_err());
        assert_eq!(count(&store, "preview_cas_staging_observation"), 0);
        assert!(
            reader
                .inspect_stopped_preview_materialization("ns:a")
                .unwrap()
                .staging_observation
                .is_none()
        );
        assert_eq!(count(&peer, "preview_cas_staging_observation"), 0);

        let before = store.conn.total_changes();
        store.record_preview_cas_staging_error(&fence).unwrap();
        store.record_preview_cas_staging_error(&fence).unwrap();
        for candidate in &wrong {
            assert!(store.record_preview_cas_staging_error(candidate).is_err());
        }
        assert_eq!(store.conn.total_changes(), before + 1);
        for table in [
            "accepted",
            "outcome_outbox",
            "preview_retry_failure",
            "worker_checkpoint",
            "hold_release",
            "held_resolution",
            "protected_key",
        ] {
            assert_eq!(count(&store, table), 0, "{table}");
        }
        assert_eq!(count(&store, "attempt"), 1);
        let (state, deadline): (String, i64) = store
            .conn
            .query_row("SELECT state, deadline FROM attempt", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(state, "dispatch");
        assert!(deadline > now(&store.conn).unwrap());
        assert_eq!(
            reservation_released(&store.conn, &fence.invocation, 1, Some(1)).unwrap(),
            Some(false)
        );
        for statement in [
            "UPDATE preview_cas_staging_observation SET kind = kind",
            "DELETE FROM preview_cas_staging_observation",
            "INSERT OR REPLACE INTO preview_cas_staging_observation SELECT * FROM preview_cas_staging_observation",
        ] {
            assert!(store.conn.execute(statement, []).is_err());
        }
        store
            .conn
            .execute("UPDATE attempt SET deadline = 1", [])
            .unwrap();
        assert!(store.record_preview_cas_staging_error(&fence).is_err());
        for key in plan.assets() {
            let report = reader.inspect_stopped_preview_materialization(key).unwrap();
            assert_eq!(report.report.status, "held");
            assert_eq!(report.staging_observation.unwrap().fence, fence);
            assert!(report.report.materializations.is_none());
        }
        store.deactivate().unwrap();
        assert!(store.record_preview_cas_staging_error(&fence).is_err());
        assert!(store.activate_restored().is_err());
        let copy = scratch.path().join("restored.sqlite");
        assert!(SqliteTaskStore::restore_inactive(&path, &copy).is_err());
        assert!(!copy.exists());
    }

    #[test]
    fn unavailable_expired_cancelled_and_other_attempts_cannot_leave_evidence() {
        let scratch = Scratch::new("cas-staging-refusals");
        for mode in ["expired", "cancelled", "inactive", "single", "released"] {
            let path = scratch.path().join(mode);
            let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
            let single = ["ns:a"];
            let batch = ["ns:a", "ns:b"];
            let plan = plan(if mode == "single" {
                &single[..]
            } else {
                &batch[..]
            });
            store.submit_preview_materialization(&plan).unwrap();
            let fence = claim(&mut store, &plan);
            match mode {
                "expired" => {
                    store
                        .conn
                        .execute("UPDATE attempt SET deadline = 1", [])
                        .unwrap();
                }
                "cancelled" => {
                    store.cancel(&fence.invocation).unwrap();
                }
                "inactive" => store.deactivate().unwrap(),
                "released" => {
                    store
                        .conn
                        .execute("UPDATE write_reservation SET released = 1", [])
                        .unwrap();
                }
                _ => {}
            }
            assert!(
                store.record_preview_cas_staging_error(&fence).is_err(),
                "{mode}"
            );
            assert_eq!(count(&store, "preview_cas_staging_observation"), 0);
        }
        let path = scratch.path().join("graph.sqlite");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let plan = plan(&["ns:a", "ns:b"]);
        store
            .submit_preview_gated_materialization_dag(
                &plan,
                "prepare",
                &[("follower".into(), vec!["producer".into()])],
            )
            .unwrap();
        let worker = store.register_worker("local-materializer").unwrap();
        let prepare = plan.follower("prepare");
        let admission = store.claim(&prepare.id, &worker, 35_000).unwrap().unwrap();
        assert!(
            store
                .record_preview_cas_staging_error(&admission.fence)
                .is_err()
        );
        assert_eq!(count(&store, "preview_cas_staging_observation"), 0);
    }

    #[test]
    fn former_format_and_relabelled_shape_are_refused() {
        let scratch = Scratch::new("cas-staging-format");
        let path = scratch.path().join("run.sqlite");
        let store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        store
            .conn
            .execute("DROP TABLE preview_cas_staging_observation", [])
            .unwrap();
        store
            .conn
            .pragma_update(
                None,
                "user_version",
                crate::native_task::ORDINARY_FORMAT_VERSION - 1,
            )
            .unwrap();
        assert!(matches!(
            SqliteTaskStore::open(&path),
            Err(CommandError::Format)
        ));
        store
            .conn
            .pragma_update(
                None,
                "user_version",
                crate::native_task::ORDINARY_FORMAT_VERSION,
            )
            .unwrap();
        assert!(matches!(
            SqliteTaskStore::open_read_only(&path),
            Err(CommandError::Format)
        ));
    }

    #[test]
    fn only_requested_keys_project_the_selected_pairs_observation() {
        let scratch = Scratch::new("cas-staging-pair");
        let path = scratch.path().join("run.sqlite");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let plan = PreviewMaterialization::new_subset_batch(
            "producer",
            &blob_digest(b"staging-selected-pair"),
            &["ns:a".into(), "ns:b".into(), "ns:c".into()],
            &["ns:a".into(), "ns:c".into()],
        )
        .unwrap();
        store.submit_preview_materialization(&plan).unwrap();
        let fence = claim(&mut store, &plan);
        store.record_preview_cas_staging_error(&fence).unwrap();
        for key in ["ns:a", "ns:c"] {
            let report = store.inspect_stopped_preview_materialization(key).unwrap();
            assert_eq!(report.staging_observation.unwrap().fence, fence);
        }
        let report = store
            .inspect_stopped_preview_materialization("ns:b")
            .unwrap();
        assert_eq!(report.report.status, "unrequested");
        assert!(report.staging_observation.is_none());
    }
}
