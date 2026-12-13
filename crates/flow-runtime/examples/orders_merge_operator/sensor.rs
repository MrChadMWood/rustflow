//! Explicit one-request wake for an owner-approved ordered destination member.
use super::*;
use flow_store::native_task::{
    CatalogRecoveryHold, OrderedCaptureLoad, OrderedCaptureWake, OrderedSensorDecision,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    dispatch: DispatchConfig,
    expected_revision: i64,
    source_cut: i64,
}

pub(super) fn wake(cfg: Config, uid: u32) -> Result<Value, Error> {
    let Some((decision, store)) = admission(&cfg, uid, true)? else {
        return Ok(json!({"version": 1, "status": "waiting"}));
    };
    drop(store);
    match decision {
        OrderedSensorDecision::BeforeExecution(request, decision) => Ok(
            json!({"version": 1, "status": "before_execution", "request": request, "decision": decision}),
        ),
        OrderedSensorDecision::Admit(admission, decision) => {
            let delivery = run(cfg.dispatch, uid, "run", true)?;
            let mut report = json!({"version": 1, "status": "admitted", "admission": admission, "delivery": delivery});
            if let Some(decision) = decision {
                report["decision"] = json!(decision);
            }
            Ok(report)
        }
    }
}

pub(super) fn resolve(cfg: Config, uid: u32) -> Result<Value, Error> {
    let Some((decision, store)) = admission(&cfg, uid, false)? else {
        return Ok(json!({"version": 1, "status": "unadmitted"}));
    };
    let (admission, decision) = match decision {
        OrderedSensorDecision::BeforeExecution(request, decision) => {
            return Ok(
                json!({"version": 1, "status": "before_execution", "request": request, "decision": decision}),
            );
        }
        OrderedSensorDecision::Admit(admission, decision) => (admission, decision),
    };
    let evidence = store
        .read_catalog_invocation(&admission.invocation)
        .map_err(|_| CONFIG)?
        .ok_or(CONFIG)?;
    let held = match evidence.recovery_hold {
        None => None,
        Some(CatalogRecoveryHold::Scoped(hold)) => Some(json!({
            "attempt": hold.summary.attempt, "generation": hold.summary.generation,
        })),
        Some(_) => return Err(CONFIG),
    };
    let mut report = json!({
        "version": 1, "status": "admitted", "admission": admission,
        "receipt": evidence.accepted, "hold": held,
    });
    if let Some(decision) = decision {
        report["decision"] = json!(decision);
    }
    Ok(report)
}

fn admission(
    cfg: &Config,
    uid: u32,
    wake: bool,
) -> Result<Option<(OrderedSensorDecision, SqliteTaskStore)>, Error> {
    let dispatch = &cfg.dispatch;
    let binding = dispatch.binding.clone().bind()?;
    if uid != binding.roles.operator_uid {
        return Err(CONFIG);
    }
    let pair = association(dispatch.target_manifest.as_deref(), &binding)?.ok_or(CONFIG)?;
    let approved = pair.sensor().ok_or(CONFIG)?;
    if dispatch.native_db != approved.native_db || dispatch.artifact_root != approved.artifact_root
    {
        return Err(CONFIG);
    }
    let order = dispatch.order.as_ref().ok_or(CONFIG)?;
    let exact =
        ExactCaptureRequest::parse_retained(&dispatch.exact_selection).map_err(|_| CONFIG)?;
    private_db(&dispatch.native_db, uid)?;
    let mut store = if wake {
        SqliteTaskStore::open(&dispatch.native_db)
    } else {
        SqliteTaskStore::open_read_only(&dispatch.native_db)
    }
    .map_err(|_| CONFIG)?;
    if store.deployment() != &binding.deployment {
        return Err(CONFIG);
    }
    let selected = store
        .plan_capture_inputs(&exact.as_request())
        .map_err(|_| CONFIG)?;
    binding.selected_input(&selected).ok_or(CONFIG)?;
    order.check_pair(&store, &binding, &pair, &exact, &selected)?;
    pair.check_target(
        &dispatch.merge_db,
        &fs::symlink_metadata(&dispatch.merge_db).map_err(|_| CONFIG)?,
    )?;

    let load = OrderedCaptureLoad {
        id: &binding.id,
        definition: &binding.identity,
        scope: binding.intent.scope(),
        exact: &exact,
        boundary: order.boundary(),
        writes: &binding.writes,
    };
    let predecessor = pair.predecessor(&binding);
    let observation = OrderedCaptureWake {
        trigger: &approved.trigger,
        expected_revision: cfg.expected_revision,
        source_cut: cfg.source_cut,
        daily: predecessor.and(approved.daily_predecessor.as_ref()),
        required_pass: predecessor
            .and(approved.required_correction_pass.as_ref())
            .or(approved.required_pass.as_ref()),
    };
    if !wake {
        let retained = store
            .resolve_ordered_capture_sensor(&observation, load)
            .map_err(|_| CONFIG)?;
        return Ok(retained.map(|admission| (admission, store)));
    }
    private_artifacts(&dispatch.artifact_root, uid)?;
    let prior = if let Some(original) = pair.predecessor(&binding) {
        let Some(prior) = confirmed_predecessor(&store, &dispatch.native_db, original, &pair)?
        else {
            return Ok(None);
        };
        Some(prior)
    } else {
        None
    };
    // Check the pinned target and predecessor bytes before acknowledging the
    // native request. `run` still repeats its normal checks before dispatch.
    destination::Writer::open(&dispatch.merge_db, &binding, Some(&pair), prior)?;
    let accepted = store
        .wake_ordered_capture_sensor(&observation, load)
        .map_err(|_| CONFIG)?;
    Ok(accepted.map(|admission| (admission, store)))
}
