//! Check the sensor side of admission on one existing native root. An ordinary
//! catalog root can match every pin and still lack the protected declaration.

use super::*;
use crate::native_task::{require_active, trigger::sensor_fixture};
use flow_model::{
    native_consumption::{
        ConsumptionReconciliationHistory, ProtectedConsumptionHistory, ProtectedConsumptionIntent,
        protected_admission,
    },
    protected_admission::{ProtectedAdmission, StableKey, WriteScope, WriteSet},
};

#[derive(Clone)]
pub(super) struct DestinationPin {
    pub(super) intent: ProtectedConsumptionIntent,
    pub(super) admission: ProtectedAdmission,
}

impl DestinationPin {
    pub(super) fn for_fixture(selection: &CaptureSelection) -> Self {
        let [batch] = selection.batches() else {
            panic!("expected one capture batch");
        };
        let [input] = batch.batch.materializations.as_slice() else {
            panic!("expected one input");
        };
        let operation = selection.scope().application_digest(&input.id).unwrap();
        let key = |text| StableKey::new(text).unwrap();
        // Provisioned independently of the evaluator. A resource name in the
        // capture recipe doesn't declare the destination's complete writes.
        let writes = WriteSet::new(
            key(RESTART_WORKSPACE),
            &[WriteScope::Resource(key("warehouse"))],
        )
        .unwrap();
        Self {
            intent: ProtectedConsumptionIntent::for_selection(selection, &operation).unwrap(),
            admission: protected_admission(selection, &operation, writes).unwrap(),
        }
    }

    pub(super) fn contract(&self) -> String {
        self.intent.contract_digest()
    }

    pub(super) fn bind(self, original: &RetainedLoad) -> ProtectedLoadDeclaration {
        ProtectedLoadDeclaration {
            original: original.clone(),
            destination: self,
        }
    }
}

/// One trusted provision, including the exact owner reference and typed
/// destination declaration. Neither the trigger payload nor the offered
/// record can construct authority from matching catalog pins.
pub(super) struct ProtectedLoadDeclaration {
    original: RetainedLoad,
    destination: DestinationPin,
}

#[derive(Debug, PartialEq, Eq)]
struct CheckedPrerequisite {
    deployment: Deployment,
    root: Invocation,
    recipe: ExactCaptureRequest,
    intent: ProtectedConsumptionIntent,
    admission: ProtectedAdmission,
}

impl ProtectedLoadDeclaration {
    fn check_admitted_root(
        &self,
        store: &SqliteTaskStore,
        owner: OwnerCustody<'_>,
        offered: Option<&RetainedLoad>,
    ) -> Result<CheckedPrerequisite> {
        let offered = offered.ok_or(Rejection::Stale)?;
        if offered.binding != self.original.binding || offered.recipe != self.original.recipe {
            return Err(Rejection::Conflict.into());
        }
        let tx = store.conn.unchecked_transaction()?;
        require_active(&tx, store.deployment())?;
        let binding = &self.original.binding;
        sensor_fixture::require_sensor_acceptance(&tx, &binding.trigger, &binding.occurrence)?;
        let (root, recipe, selection) = load_preflight(
            store,
            LoadIntent {
                trigger: &binding.trigger,
                occurrence: &binding.occurrence,
                key: &binding.key,
            },
            owner,
            Some(offered),
        )?;
        let run = store
            .lookup_trigger_run(&binding.trigger, &binding.key)?
            .ok_or(Rejection::Stale)?;
        let pin = run.request.catalog_cut()?.ok_or(Rejection::Invalid)?;
        catalog::require_planned(&tx, &run, pin)?;
        let destination = &self.destination;
        let operation = destination.intent.operation();
        let intent = ProtectedConsumptionIntent::for_selection(&selection, operation)
            .map_err(CommandError::Selection)?;
        let admission = protected_admission(
            &selection,
            operation,
            destination.admission.writes().clone(),
        )
        .map_err(CommandError::Selection)?;
        if recipe.as_request().exact_inputs != Some(intent.inputs())
            || intent != destination.intent
            || admission != destination.admission
            || root.output_contract != intent.contract_digest()
        {
            return Err(Rejection::Conflict.into());
        }
        tx.commit()?;
        Ok(CheckedPrerequisite {
            deployment: binding.deployment.clone(),
            root,
            recipe,
            intent,
            admission,
        })
    }
}

impl CheckedPrerequisite {
    /// Even the checked sensor join is not a planned protected route. Only
    /// the native gated preflight for this *same* ID may recover that recipe.
    fn require_native_declaration(&self, store: &SqliteTaskStore) -> Result<()> {
        if store.deployment() != &self.deployment {
            return Err(Rejection::Conflict.into());
        }
        let saved = store.recover_planned_gated_consumption(
            &self.root.id,
            self.intent.operation(),
            &self.intent.scope_digest(),
            self.admission.writes(),
        )?;
        if saved.as_ref() != Some(&self.recipe) {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

pub(super) fn check(
    path: &Path,
    owner: OwnerCustody<'_>,
    retained: &RetainedLoad,
    root: &Invocation,
    declaration: &ProtectedLoadDeclaration,
    correction: &CaptureSelectionRequest<'_>,
    equivalent: ArtifactRef,
) {
    assert!(matches!(
        SqliteTaskStore::open(path),
        Err(CommandError::Format)
    ));
    let mut writer = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    let run = writer
        .lookup_trigger_run(LOAD.trigger, LOAD.key)
        .unwrap()
        .unwrap();
    let intent = &declaration.destination.intent;
    let writes = declaration.destination.admission.writes();
    // The reserved run exists, but the catalog projection is not enough.
    assert!(matches!(
        declaration.check_admitted_root(&writer, owner, Some(retained)),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let (_, recipe, _) = load_preflight(&writer, LOAD, owner, Some(retained)).unwrap();
    let generic_protected_submit = |writer: &mut SqliteTaskStore| {
        assert!(matches!(
            writer.submit_planned_gated_consumption(
                root.id.clone(),
                root.definition.clone(),
                &[],
                &recipe.as_request(),
                intent.operation(),
                writes,
            ),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    };
    generic_protected_submit(&mut writer);
    assert!(read_invocation(&writer.conn, &root.id).unwrap().is_none());

    // Deliberately exercise the existing ordinary root lane as a lookalike:
    // it inserts the exact invocation but cannot express a gated declaration.
    // No trigger ACK or worker call follows.
    assert!(matches!(
        writer.submit(root),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        writer.plan_catalog_trigger_task(&run).unwrap().as_ref(),
        Some(root)
    );
    generic_protected_submit(&mut writer);
    assert_eq!(
        writer.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    let detached = TriggerEvaluation {
        trigger: run.trigger.clone(),
        id: "detached-load-replay".into(),
        expected_revision: 1,
        next_cursor: b"detached".to_vec(),
        requests: vec![run.request.clone()],
    };
    writer.accept_trigger_evaluation(&detached).unwrap();
    drop(writer);

    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    let checked = declaration
        .check_admitted_root(&reader, owner, Some(retained))
        .unwrap();
    assert_eq!(&checked.deployment, reader.deployment());
    assert_eq!(&checked.root, root);
    assert_eq!(checked.recipe, recipe);
    assert_eq!(checked.recipe.as_request().source, SOURCE);
    assert_eq!(checked.recipe.as_request().cut, 2);
    assert_eq!(&checked.intent, intent);
    assert_eq!(&checked.admission, &declaration.destination.admission);
    assert_eq!(checked.admission.writes(), writes);
    assert_eq!(checked.admission.applications().len(), 1);
    assert_eq!(
        reader
            .recover_planned_gated_consumption(
                &root.id,
                intent.operation(),
                &intent.scope_digest(),
                writes,
            )
            .unwrap(),
        None
    );
    assert!(matches!(
        checked.require_native_declaration(&reader),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    assert!(matches!(
        declaration.check_admitted_root(&reader, owner, None),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut wrong_root = retained.clone();
    wrong_root.binding.root.run =
        trigger_run_id(&reader.deployment().namespace, LOAD.trigger, "unadmitted").unwrap();
    assert!(matches!(
        declaration.check_admitted_root(&reader, owner, Some(&wrong_root)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let cas = LocalArtifacts::open(owner.root, owner.namespace).unwrap();
    let corrected = retain_recipe(
        &cas,
        &ExactCaptureRequest::from_request(correction)
            .unwrap()
            .canonical_json(),
    );
    for reference in [corrected, equivalent] {
        assert_ne!(reference, retained.recipe);
        assert!(matches!(
            declaration.check_admitted_root(
                &reader,
                owner,
                Some(&RetainedLoad {
                    recipe: reference,
                    ..retained.clone()
                })
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let wrong_scope = CaptureSelectionRequest {
        target_incarnation: "warehouse-other",
        ..recipe.as_request()
    };
    let wrong = DestinationPin::for_fixture(&reader.plan_capture_inputs(&wrong_scope).unwrap());
    assert_eq!(wrong.intent.inputs(), intent.inputs());
    assert_ne!(wrong.intent.scope_digest(), intent.scope_digest());
    assert!(matches!(
        wrong
            .bind(retained)
            .check_admitted_root(&reader, owner, Some(retained)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // The same run really is linked from the detached evaluation. Even a
    // provision and offer agreeing on that occurrence cannot make it a
    // fenced sensor acceptance.
    let mut other = retained.clone();
    other.binding.occurrence.clone_from(&detached.id);
    let other_intent = LoadIntent {
        occurrence: &detached.id,
        ..LOAD
    };
    assert_eq!(
        load_preflight(&reader, other_intent, owner, Some(&other))
            .unwrap()
            .0,
        *root
    );
    let wrong_occurrence = ProtectedLoadDeclaration {
        original: other.clone(),
        destination: DestinationPin {
            intent: checked.intent,
            admission: checked.admission,
        },
    };
    assert!(matches!(
        wrong_occurrence.check_admitted_root(&reader, owner, Some(&other)),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    let counts: (i64, i64, i64, i64) = reader.conn.query_row(
        "SELECT (SELECT count(*) FROM trigger_logical_run),
                (SELECT count(*) FROM invocation WHERE run = ?1),
                (SELECT count(*) FROM attempt WHERE run = ?1),
                (SELECT count(*) FROM invocation WHERE gated_dispatch OR protected_binding IS NOT NULL)",
        [&root.id.run],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    ).unwrap();
    assert_eq!(counts, (1, 1, 0, 0));
    assert_eq!(
        read_invocation(&reader.conn, &root.id)
            .unwrap()
            .unwrap()
            .epoch,
        0
    );
    assert_eq!(reader.inspect_held_consumption(&root.id).unwrap(), None);
    assert_eq!(
        reader.lookup_consumption_reconciliation(&root.id).unwrap(),
        None
    );
    for input in intent.inputs() {
        assert_eq!(reader.consumed_input(intent.scope(), input).unwrap(), None);
    }
}
