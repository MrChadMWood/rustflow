//! Single-root planning against an exact retained, authoritative catalog cut.

use super::super::{Invocation, TaskPlacement, read_invocation};
use super::{dispatch::read_binding, *};
use flow_model::{native_task::trigger_run_id, native_trigger::CatalogTaskCut};

impl SqliteTaskStore {
    /// Publish an immutable catalog fact as a trusted catalog writer. This is
    /// not authority to run a task or mutate an existing catalog cut.
    pub fn publish_catalog_task_cut(&mut self, cut: &CatalogTaskCut) -> Result<String> {
        require(!super::super::late_report::is_pin(&cut.output_contract))?;
        let digest = cut.digest().ok_or(Rejection::Invalid)?;
        self.write(|tx, _| {
            #[cfg(target_os = "linux")]
            if super::super::preview_materialization::closed(tx)? {
                return Err(Rejection::Conflict.into());
            }
            if super::super::predecessors::closed_preview_graph(tx)? {
                return Err(Rejection::Conflict.into());
            }
            tx.execute(
                "INSERT INTO catalog_task_cut VALUES (?1, ?2, ?3, ?4, ?5)
                ON CONFLICT (digest) DO NOTHING",
                params![
                    digest,
                    cut.task,
                    cut.definition,
                    cut.inputs,
                    cut.output_contract
                ],
            )?;
            if read_cut(tx, &digest)?.as_ref() != Some(cut) {
                return Err(Rejection::Conflict.into());
            }
            Ok(digest)
        })
    }

    /// Plan one root from the exact accepted catalog cut. A missing cut is
    /// pending, not permission to infer a definition from the latest catalog.
    pub fn plan_catalog_trigger_task(&mut self, run: &TriggerRun) -> Result<Option<Invocation>> {
        let pin = run.request.catalog_cut()?.ok_or(Rejection::Invalid)?;
        require(run.request.is_valid())?;
        self.write(|tx, deployment| {
            #[cfg(target_os = "linux")]
            if deployment.namespace == super::super::local_preview::NAMESPACE
                && super::super::preview_retry::has_extended_retry(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            if super::super::predecessors::closed_preview_graph(tx)? {
                return Err(Rejection::Conflict.into());
            }
            let expected = trigger_run_id(&deployment.namespace, &run.trigger, &run.request.key).ok_or(Rejection::Invalid)?;
            let binding = read_binding(tx, &run.trigger, &run.request.key)?.ok_or(Rejection::Stale)?;
            let stored = binding.run_id.ok_or(Rejection::Stale)?;
            if expected != stored { return Err(CommandError::Format); }
            if stored != run.id || run.request.payload != binding.payload { return Err(Rejection::Conflict.into()); }
            let Some((task, placement)) = pinned_task(tx, run, pin)? else { return Ok(None) };
            let id = &task.id;
            tx.execute("INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe, placement)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7) ON CONFLICT (run, revision, task) DO NOTHING",
                params![id.run, id.revision, id.task, task.definition, task.inputs, task.output_contract, placement])?;
            check_planned(tx, &task, &placement)?;
            Ok(Some(task))
        })
    }
}

fn read_cut(tx: &Connection, digest: &str) -> Result<Option<CatalogTaskCut>> {
    let cut = tx.query_row("SELECT task, definition, inputs, output_contract FROM catalog_task_cut WHERE digest = ?1", [digest], |row| {
        Ok(CatalogTaskCut { task: row.get(0)?, definition: row.get(1)?, inputs: row.get(2)?, output_contract: row.get(3)? })
    }).optional()?;
    if cut
        .as_ref()
        .is_some_and(|cut| cut.digest().as_deref() != Some(digest))
    {
        return Err(CommandError::Format);
    }
    Ok(cut)
}

fn pinned_task(
    tx: &Connection,
    run: &TriggerRun,
    pin: &str,
) -> Result<Option<(Invocation, Vec<u8>)>> {
    let Some(cut) = read_cut(tx, pin)? else {
        return Ok(None);
    };
    let invocation = cut.invocation(&run.id).ok_or(CommandError::Format)?;
    let placement = TaskPlacement {
        task: cut.task,
        capabilities: Default::default(),
    }
    .encode_for_submit()?;
    Ok(Some((invocation, placement)))
}

fn check_planned(tx: &Connection, task: &Invocation, placement: &[u8]) -> Result<()> {
    let rows: i64 = tx.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM invocation WHERE run = ?1 LIMIT 2)",
        [&task.id.run],
        |row| row.get(0),
    )?;
    if rows > 1 {
        return Err(Rejection::Conflict.into());
    }
    let stored = read_invocation(tx, &task.id)?.ok_or(Rejection::Stale)?;
    if stored.invocation != *task
        || stored.placement.as_deref() != Some(placement)
        || stored.predecessors != "[]"
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn require_planned(tx: &Connection, run: &TriggerRun, pin: &str) -> Result<()> {
    let (task, placement) = pinned_task(tx, run, pin)?.ok_or(Rejection::Stale)?;
    check_planned(tx, &task, &placement)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::{identity::blob_digest, native_task::TaskCommands};

    #[test]
    fn pending_request_waits_for_exact_cut_then_plans_and_admits_once() {
        let scratch = Scratch::new("trigger-cut");
        let path = scratch.path().join("tasks.db");
        let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
        let cut = CatalogTaskCut {
            task: "orders".into(),
            definition: blob_digest(b"definition-v1"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"output"),
        };
        let request = TriggerRequest::for_catalog_task("orders-request", &cut).unwrap();
        writer
            .accept_trigger_evaluation(&TriggerEvaluation {
                trigger: "sensor".into(),
                id: "e1".into(),
                expected_revision: 0,
                next_cursor: b"cursor".to_vec(),
                requests: vec![request.clone()],
            })
            .unwrap();
        let mut dispatcher = SqliteTaskStore::open(&path).unwrap();
        let run = dispatcher
            .create_or_get_trigger_run("sensor", &request)
            .unwrap();
        let mut different = cut.clone();
        different.definition = blob_digest(b"definition-v2");
        writer.publish_catalog_task_cut(&different).unwrap();

        assert_eq!(dispatcher.plan_catalog_trigger_task(&run).unwrap(), None);
        assert!(matches!(
            dispatcher.acknowledge_trigger_request(&run),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(dispatcher.ready(None, 1).unwrap().scanned, 0);
        assert_eq!(
            dispatcher.pending_trigger_requests(1).unwrap()[0].request,
            request
        );
        let mut ordinary = cut.invocation("unrelated").unwrap();
        ordinary.id.task = "plain".into();
        writer.submit(&ordinary).unwrap();
        let worker = dispatcher.register_worker("worker").unwrap();
        assert!(
            dispatcher
                .claim(&ordinary.id, &worker, 60_000)
                .unwrap()
                .is_some()
        );

        let exact = cut.invocation(&run.id).unwrap();
        assert!(matches!(
            dispatcher.submit(&exact),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        assert_eq!(
            writer.publish_catalog_task_cut(&cut).unwrap(),
            exact.id.revision
        );
        let mut forged = run.clone();
        forged.request = TriggerRequest::for_catalog_task(&request.key, &different).unwrap();
        assert!(matches!(
            dispatcher.plan_catalog_trigger_task(&forged),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(
            dispatcher.plan_catalog_trigger_task(&run).unwrap().as_ref(),
            Some(&exact)
        );
        assert_eq!(
            dispatcher.plan_catalog_trigger_task(&run).unwrap().as_ref(),
            Some(&exact)
        );
        assert_eq!(
            dispatcher.ready(None, 1).unwrap().ready,
            std::slice::from_ref(&exact.id)
        );
        assert_eq!(
            dispatcher
                .claim(&exact.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .invocation,
            exact
        );
        dispatcher.acknowledge_trigger_request(&run).unwrap();
        drop(dispatcher);
        let mut fresh = SqliteTaskStore::open(&path).unwrap();
        assert!(fresh.pending_trigger_requests(1).unwrap().is_empty());
        assert_eq!(fresh.plan_catalog_trigger_task(&run).unwrap(), Some(exact));
        assert!(
            fresh.ready(None, 1).unwrap().scanned == 0,
            "plan replay cannot requeue a claim"
        );
    }
}
