//! Stock keyed children use the ordinary SQLite worker and completion path.

use super::*;
use flow_store::native_task::{
    SqliteTaskStore,
    keyed_children::{
        KeyedChildBinding, KeyedChildSeal, KeyedChildTemplate, MAX_KEYED_CHILD_BYTES,
    },
};

pub(super) struct Work {
    digest: String,
    task: Task,
}

impl Work {
    pub(super) fn bind(
        store: &mut SqliteTaskStore,
        mode: Mode,
        graph: &Graph<'_>,
        template: &KeyedChildTemplate,
    ) -> Result<Self> {
        let producer = &graph.entries[0].invocation;
        let objects = graph.objects.as_ref().ok_or(Error::Contract)?;
        let digest = match mode {
            Mode::Run => store.submit_local_keyed_child_plan(producer, objects, template)?,
            Mode::Resume => store
                .verify_local_keyed_child_plan(producer, objects, template)
                .map_err(|_| Error::ResumeMismatch)?,
            Mode::LinkedResume => return Err(Error::Contract),
        };
        Ok(Self {
            digest,
            task: Task {
                name: template.task().into(),
                ..Task::default()
            },
        })
    }

    pub(super) fn expand(
        &self,
        store: &mut SqliteTaskStore,
        cas: &LocalArtifacts,
    ) -> Result<Option<KeyedChildSeal>> {
        store
            .expand_ready_local_keyed_children(
                &self.digest,
                cas,
                Instant::now() + lease::STAGING_LIMIT,
            )
            .map_err(|error| match error {
                flow_store::native_task::CommandError::Artifact(error) => {
                    Error::KeyedExpansion(error)
                }
                error => error.into(),
            })
    }

    pub(super) fn entry<'a>(&'a self, root: &Entry<'a>, child: &KeyedChildBinding) -> Entry<'a> {
        Entry {
            task: &self.task,
            source: root.source,
            invocation: child.invocation_for(&root.invocation),
            predecessors: vec![root.invocation.id.task.clone()],
            retained: BTreeMap::new(),
            retained_objects: BTreeMap::new(),
        }
    }
}

pub(super) fn execute(
    python: &Path,
    entry: &Entry<'_>,
    claim: &Admission,
    seal: &KeyedChildSeal,
    row: &str,
    timing: Preparation<'_>,
) -> Result<AttemptResult> {
    check_claim(entry, claim)?;
    let [evidence] = claim.predecessors.as_slice() else {
        return Err(Error::Native);
    };
    verify_predecessor_receipt(&seal.producer.completion, claim, evidence, None)?;
    let Preparation::Renewing(watch) = timing else {
        return Err(Error::Contract);
    };
    timing.check()?;
    let stage = object_io::StagedObject::sealed_bytes(row.as_bytes())?;
    let codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: MAX_KEYED_CHILD_BYTES as u64,
        module: None,
    };
    let request = Request {
        version: 1,
        source: entry.source,
        task: &entry.task.name,
        inputs: BTreeMap::new(),
        object_io: Some(wire::ObjectIo {
            inputs: BTreeMap::from([(
                "keyed-row",
                wire::ObjectFile {
                    slot: 0,
                    size: Some(row.len() as u64),
                    codec: &codec,
                },
            )]),
            output: None,
            outputs: BTreeMap::new(),
            codec_origins: &[],
        }),
        artifacts: false,
        materialization_assets: &[],
        materialization_slots: None,
        requested_asset: None,
        requested_assets: None,
        completed_empty: false,
        empty_asset: None,
        recorded_assets: None,
    };
    match child::run_renewed(child::Launch::Direct(python), &request, vec![stage], watch)? {
        AttemptReply::Succeeded(WireValue::Scalar(value)) => {
            Ok(AttemptResult::Finished(value.into_return(), None))
        }
        AttemptReply::Failed => Ok(AttemptResult::Failed(None)),
        _ => Err(Error::Child),
    }
}
