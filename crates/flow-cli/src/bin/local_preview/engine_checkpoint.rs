//! Lowering of `deferral="checkpoint_v1"` to the engine's checkpoint facet
//! (migration stage 5, part b).
//!
//! This is the whole translation and nothing calls it yet: `engine::lower`
//! keeps `deferral` and `loss_policy` among the legacy facets until the
//! dispatcher moves them. Wiring it is one call per task after the
//! `TaskSpec` is built, and removing `facet("deferral", 5)`.
//!
//! What the declaration means on the engine:
//!
//! - The task declares a checkpoint (`TaskSpec::checkpoint`), so its body
//!   may end with `defer(delay_ms=, checkpoint=)` on any dispatch and every
//!   later dispatch receives the latest committed checkpoint as its
//!   `checkpoint` keyword. `PlanSpec` validation refuses it together with
//!   `once`.
//! - `loss_policy="retry_safe"` on that task lowers to
//!   `LossPolicy::RetrySafe`. For a checkpoint task the engine reads it as
//!   the old route did: a lost dispatch is ready again only when a committed
//!   checkpoint exists to re-enter, and a lost first segment is held.
//! - The `checkpoint` parameter is not an input edge; the authored plan
//!   already keeps it out of `inputs`.
//!
//! The old route's caps (one deferral per invocation, a root task only, a
//! delay of at most 60 seconds, a 2 KiB JSON checkpoint, no retry or
//! deadline beside `loss_policy`) are properties of that route and are not
//! lowered: the engine bounds a deferral by `Limits` and the task deadline.

use super::wire::{self, AuthoredLossPolicy, DeferralContract};
use flow_engine::TaskSpec;
use flow_model::identity::blob_digest;
use flow_model::native_task::LossPolicy;

/// Codec of a `checkpoint_v1` checkpoint: the exact bytes the body returned.
pub const CHECKPOINT_V1: &str = "rustflow/codec/checkpoint-bytes/v1";

/// The codec contract digest a `checkpoint_v1` task declares.
pub fn checkpoint_v1_contract() -> String {
    blob_digest(CHECKPOINT_V1.as_bytes())
}

/// Apply a wire task's deferral declaration to its lowered spec. A task
/// without the declaration is left unchanged.
pub fn lower_deferral(task: &wire::Task, spec: &mut TaskSpec) {
    let Some(DeferralContract::CheckpointV1) = task.deferral else {
        return;
    };
    spec.checkpoint = Some(checkpoint_v1_contract());
    if let Some(AuthoredLossPolicy::RetrySafe) = task.loss_policy {
        spec.loss_policy = LossPolicy::RetrySafe;
    }
}

#[cfg(test)]
mod tests {
    use super::super::engine;
    use super::*;
    use flow_engine::{Engine, PlanSpec, Selector};
    use flow_store_api::memory::MemoryStore;

    const SOURCE: &str = "def poll(*, checkpoint):\n    return 1\n";

    fn frame(declaration: &str) -> wire::Plan {
        let raw = format!(
            r#"{{"version":1,"source":{},"tasks":[{{"name":"poll","inputs":{{}}{declaration}}}]}}"#,
            serde_json::to_string(SOURCE).unwrap(),
        );
        wire::Plan::parse(raw.as_bytes()).unwrap()
    }

    /// The scalar lowering of the task without its stage 5 facets, then the
    /// deferral declaration on top: what the wired path does.
    fn lowered(declaration: &str) -> PlanSpec {
        let mut spec = engine::lower(&frame(""), Some("run")).unwrap().plan;
        for (task, spec) in frame(declaration).tasks.iter().zip(&mut spec.tasks) {
            lower_deferral(task, spec);
        }
        spec
    }

    #[test]
    fn a_checkpoint_v1_task_lowers_to_a_checkpoint_declaration_the_engine_admits() {
        let plain = lowered("");
        assert_eq!(plain.tasks[0].checkpoint, None);
        assert_eq!(plain.tasks[0].loss_policy, LossPolicy::Hold);

        let held = lowered(r#","deferral":"checkpoint_v1""#);
        assert_eq!(held.tasks[0].checkpoint, Some(checkpoint_v1_contract()));
        assert_eq!(held.tasks[0].loss_policy, LossPolicy::Hold);
        assert_ne!(held.revision(), plain.revision());

        let safe = lowered(r#","deferral":"checkpoint_v1","loss_policy":"retry_safe""#);
        assert_eq!(safe.tasks[0].loss_policy, LossPolicy::RetrySafe);
        assert_ne!(safe.revision(), held.revision());

        // The engine admits the lowered plan and hands the declaration to
        // the dispatch that may defer.
        let mut engine = Engine::open(MemoryStore::initialize("local")).unwrap();
        let request = engine::lower(&frame(""), Some("run")).unwrap().request;
        engine.submit(&safe, &request).unwrap();
        let worker = engine.register_worker("worker", "host").unwrap();
        let admission = engine
            .claim(&worker, &Selector::default(), 1_000)
            .unwrap()
            .unwrap();
        assert_eq!(
            admission.checkpoint_contract,
            Some(checkpoint_v1_contract())
        );
        assert_eq!(admission.checkpoint, None);
    }
}
