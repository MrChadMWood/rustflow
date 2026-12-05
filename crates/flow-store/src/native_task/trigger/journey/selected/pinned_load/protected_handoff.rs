//! One trusted, fixture-only handoff to the native preflight used by the private
//! merge operator. No destination, reservation, or dispatch is opened here.

use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionReconciliationHistory, ProtectedConsumptionHistory, ProtectedConsumptionIntent,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};

pub(super) struct DestinationPin {
    intent: ProtectedConsumptionIntent,
    writes: WriteSet,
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
        // Fixed provisioned resource, not inferred from the evaluator or
        // the materialization. This test does not provision a destination.
        let key = |text| StableKey::new(text).unwrap();
        Self {
            intent: ProtectedConsumptionIntent::for_selection(selection, &operation).unwrap(),
            writes: WriteSet::new(
                key(RESTART_WORKSPACE),
                &[WriteScope::Resource(key("warehouse"))],
            )
            .unwrap(),
        }
    }

    pub(super) fn contract(&self) -> String {
        self.intent.contract_digest()
    }

    fn provisioned(&self) -> Invocation {
        Invocation {
            id: InvocationId {
                run: "fixture-private-orders-operation".into(),
                revision: "protected-original-v1".into(),
                task: "load-orders".into(),
            },
            definition: blob_digest(b"fixture private orders protected plan"),
            inputs: self.intent.selection_digest().into(),
            output_contract: self.contract(),
            loss_policy: LossPolicy::Hold,
        }
    }

    pub(super) fn stage(&self, store: &mut SqliteTaskStore, recipe: &ExactCaptureRequest) {
        let provisioned = self.provisioned();
        let submitted = store
            .submit_planned_gated_consumption(
                provisioned.id,
                provisioned.definition,
                &[],
                &recipe.as_request(),
                self.intent.operation(),
                &self.writes,
            )
            .unwrap();
        assert_eq!(&submitted, recipe);
    }

    fn preflight(
        &self,
        store: &SqliteTaskStore,
        owner: OwnerCustody<'_>,
        retained: Option<&RetainedLoad>,
    ) -> Result<(Invocation, ExactCaptureRequest, Invocation)> {
        let (root, recipe, selection) = load_preflight(store, LOAD, owner, retained)?;
        let [input] = self.intent.inputs() else {
            return Err(Rejection::Invalid.into());
        };
        if recipe.as_request().exact_inputs != Some(self.intent.inputs())
            || selection.scope().application_digest(input).ok().as_deref()
                != Some(self.intent.operation())
            || ProtectedConsumptionIntent::for_selection(&selection, self.intent.operation())
                .map_err(CommandError::Selection)?
                != self.intent
            || root.output_contract != self.contract()
        {
            return Err(Rejection::Conflict.into());
        }
        // Same read-only native entry used by the private merge operator
        // before its run can proceed. It revalidates the retained selection,
        // intent and write set. Even an equivalent recipe is not a replay.
        let provisioned = self.provisioned();
        let saved = store.recover_planned_gated_consumption(
            &provisioned.id,
            self.intent.operation(),
            &self.intent.scope_digest(),
            &self.writes,
        )?;
        let stored = read_invocation(&store.conn, &provisioned.id)?.ok_or(Rejection::Stale)?;
        if saved.as_ref() != Some(&recipe) || stored.invocation != provisioned {
            return Err(Rejection::Conflict.into());
        }
        // Keep both identities distinct. Matching the selection does not
        // make the protected invocation an admitted sensor root.
        Ok((root, recipe, provisioned))
    }
}

pub(super) fn check(
    path: &Path,
    owner: OwnerCustody<'_>,
    retained: &RetainedLoad,
    root: &Invocation,
    destination: &DestinationPin,
    correction: &CaptureSelectionRequest<'_>,
    equivalent: ArtifactRef,
) {
    // Format 77 cannot be consumed by the installed operator's native opener.
    // Exercise the actual gated store seam, not a format conversion or shim.
    assert!(matches!(
        SqliteTaskStore::open(path),
        Err(CommandError::Format)
    ));
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    let (projection, recipe, provisioned) = destination
        .preflight(&store, owner, Some(retained))
        .unwrap();
    assert_eq!(&projection, root);
    assert_ne!(projection.id, provisioned.id);
    assert_eq!(recipe.as_request().source, SOURCE);
    assert_eq!(recipe.as_request().cut, 2);
    assert_eq!(root.inputs, destination.intent.selection_digest());
    let cas = LocalArtifacts::open(owner.root, owner.namespace).unwrap();
    let corrected = RetainedLoad {
        recipe: retain_recipe(
            &cas,
            &ExactCaptureRequest::from_request(correction)
                .unwrap()
                .canonical_json(),
        ),
        ..retained.clone()
    };
    // Same exact source, cut, input and reader; a different destination
    // incarnation still yields a valid but ineligible protected scope.
    let wrong_scope = CaptureSelectionRequest {
        target_incarnation: "warehouse-other",
        ..recipe.as_request()
    };
    let wrong = DestinationPin::for_fixture(&store.plan_capture_inputs(&wrong_scope).unwrap());
    assert_ne!(
        wrong.intent.scope_digest(),
        destination.intent.scope_digest()
    );
    assert_eq!(wrong.intent.inputs(), destination.intent.inputs());
    // The existing native route reserves derived trigger run IDs. Prove the
    // protected submission API cannot silently adopt the original root.
    assert!(matches!(
        store.submit_planned_gated_consumption(
            root.id.clone(),
            root.definition.clone(),
            &[],
            &recipe.as_request(),
            destination.intent.operation(),
            &destination.writes,
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    drop(store);
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    let (recovered, recovered_recipe, recovered_plan) = destination
        .preflight(&reader, owner, Some(retained))
        .unwrap();
    assert_eq!(recovered_plan, provisioned);
    assert_eq!(&recovered, root);
    assert_eq!(recovered_recipe, recipe);
    assert!(read_invocation(&reader.conn, &root.id).unwrap().is_none());
    let stored = read_invocation(&reader.conn, &provisioned.id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.epoch, 0);
    assert!(matches!(
        destination.preflight(&reader, owner, None),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        destination.preflight(&reader, owner, Some(&corrected)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        wrong.preflight(&reader, owner, Some(retained)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        destination.preflight(
            &reader,
            owner,
            Some(&RetainedLoad {
                recipe: equivalent,
                ..retained.clone()
            }),
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_not_dispatched(&reader, root, &destination.intent);
    assert_not_dispatched(&reader, &provisioned, &destination.intent);
}

fn assert_not_dispatched(
    store: &SqliteTaskStore,
    root: &Invocation,
    intent: &ProtectedConsumptionIntent,
) {
    let attempts: i64 = store
        .conn
        .query_row(
            "SELECT count(*) FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)",
            [&root.id.run, &root.id.revision, &root.id.task],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0);
    assert_eq!(store.ready(None, 1).unwrap().scanned, 0);
    assert_eq!(store.inspect_held_consumption(&root.id).unwrap(), None);
    assert_eq!(
        store.lookup_consumption_reconciliation(&root.id).unwrap(),
        None
    );
    for input in intent.inputs() {
        assert_eq!(store.consumed_input(intent.scope(), input).unwrap(), None);
    }
}
