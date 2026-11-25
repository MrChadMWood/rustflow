//! Explicit same-consumer history. No operation registry or ordinary GEN memo.
use super::*;

pub(in crate::workspace) struct ValidatedHistory {
    origin: read_operation::CohortOrigin,
    workflow: String,
    completions: BTreeMap<String, Option<CompletionEntry>>,
    tasks: BTreeMap<String, TaskReceipt>,
    retained: usize,
    evidence_cut: i64,
    children: Vec<String>,
    segment: Option<invocation_segments::Segment>,
}

// The raw/compatibility reservation belongs to this exact immutable owner. An
// ancestor can lend the pair, but fresh sequence/origin checks remain required.
// Descendants conservatively reserve the full component again.
struct CompletionEntry {
    data: task_completions::CompletionData,
    tree_bytes: usize,
}

/// Complete immutable receipt DATA. Families already have an owned native
/// representation; physical completions retain their exact canonical backing.
#[derive(Clone)]
pub(in crate::workspace) enum TaskReceipt {
    Physical(task_completions::CompletionData),
    Owned(read_operation::ReadValue),
}

impl TaskReceipt {
    pub(in crate::workspace) fn read(&self) -> Result<json::FieldRead<'_>, Error> {
        match self {
            Self::Physical(data) => data.field_read(),
            Self::Owned(value) => Ok(json::FieldRead::Value(value)),
        }
    }

    pub(in crate::workspace) fn encoded_bytes(&self) -> Result<usize, Error> {
        match self {
            Self::Physical(data) => Ok(data.encoded_bytes()),
            Self::Owned(value) => value.encoded_bytes(),
        }
    }

    pub(in crate::workspace) fn owned(
        &self,
        c: &Connection,
    ) -> Result<read_operation::ReadValue, Error> {
        match self {
            Self::Physical(data) => data.shared_read_value(c),
            Self::Owned(value) => Ok(value.clone()),
        }
    }
}

enum RetainedEntry {
    Completion,
    Task,
}
impl RetainedEntry {
    fn work_cell_bytes(&self) -> usize {
        match self {
            // Account the actual optional owner+capacity cell, including its
            // new scalar. This remains a handoff proxy, not CPU equivalence.
            Self::Completion => std::mem::size_of::<Option<CompletionEntry>>(),
            Self::Task => std::mem::size_of::<TaskReceipt>(),
        }
    }
}

impl ValidatedHistory {
    #[cfg(test)]
    pub(in crate::workspace) fn observe_completion(
        &self,
        id: &str,
        observe: impl FnOnce(&str, i64, Option<&task_completions::CompletionData>),
    ) {
        observe(
            &self.workflow,
            self.evidence_cut,
            self.completions
                .get(id)
                .and_then(Option::as_ref)
                .map(|entry| &entry.data),
        );
    }

    pub(in crate::workspace) fn load(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
    ) -> Result<Self, Error> {
        Self::load_at(c, p, initial, publication::cut(c)?)
    }

    pub(in crate::workspace) fn load_at(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        evidence_cut: i64,
    ) -> Result<Self, Error> {
        let _cohort = expansion_publication::enter_initial_dependency(c, p, initial)?;
        expansion_publication::with_history_dependencies(
            c,
            p,
            initial["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            |dependencies| Self::load_from_dependencies(c, p, initial, evidence_cut, dependencies),
        )
    }

    fn load_from_dependencies(
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        evidence_cut: i64,
        dependencies: HistoryDependencies<'_>,
    ) -> Result<Self, Error> {
        if evidence_cut < 1 || evidence_cut > publication::cut(c)? {
            return Err(Error("CORRUPT_STORE"));
        }
        // Capture performs the original complete offered-profile comparison and
        // origin checks. Its immutable operation-owned profile is the same whole
        // value, so nested readers can use the existing identity fast path rather
        // than recompare an external copy at every dependency edge. Origin/SQL
        // freshness checks still run; no profile or native authority is cached.
        let (profile, origin) = read_operation::generation_source(c, p)?;
        let p = profile.as_ref();
        let workflow = initial["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned();
        let successor: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_INVOCATION_SEGMENT_ACQUIRED' AND sequence<=?2)", params![&workflow, evidence_cut], |row| row.get(0)).map_err(db_error)?;
        let segment = if evidence_cut == publication::cut(c)? && successor {
            Some(invocation_segments::at_cut(c, p, initial, evidence_cut)?)
        } else {
            None
        };
        let segment_bytes = if let Some(segment) = &segment {
            retained_value_bytes(c, p, &segment.reference, 0)?
                .checked_add(retained_value_bytes(c, p, segment.start.observation(), 0)?)
                .ok_or(Error("RESOURCE_LIMIT"))?
        } else {
            0
        };
        let retained = std::mem::size_of::<Self>()
            .checked_add(segment_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut history = Self {
            origin,
            workflow,
            completions: BTreeMap::new(),
            tasks: BTreeMap::new(),
            retained,
            evidence_cut,
            children: Vec::new(),
            segment,
        };
        let children = expansion_children::member_commands_with_initial(c, p, initial)?;
        for id in initial["task_commands"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
            .values()
            .map(|id| id.as_str().ok_or(Error("CORRUPT_STORE")))
            .chain(children.iter().map(|id| Ok(id.as_str())))
        {
            let id = id?;
            let (receipt, tree_bytes) =
                if let Some(sequence) = completion_sequences(c, p, id, evidence_cut)?.0 {
                    if let Some(receipt) = dependencies.completion(id, evidence_cut)? {
                        (Some(receipt.data.clone()), receipt.tree_bytes)
                    } else {
                        let receipt = task_completions::read_data_for_history(
                            c,
                            p,
                            id,
                            &history.workflow,
                            evidence_cut,
                            sequence,
                        )?;
                        let tree_bytes = receipt
                            .as_ref()
                            .map(task_completions::CompletionData::retained_bytes)
                            .transpose()?
                            .unwrap_or(0);
                        (receipt, tree_bytes)
                    }
                } else {
                    (None, 0)
                };
            history.retain(c, p, id, tree_bytes, RetainedEntry::Completion)?;
            let receipt = receipt.map(|data| CompletionEntry { data, tree_bytes });
            if history.completions.insert(id.to_owned(), receipt).is_some() {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let children_bytes = children.iter().try_fold(
            children
                .capacity()
                .checked_mul(std::mem::size_of::<String>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
            |sum, id| {
                sum.checked_add(id.capacity())
                    .ok_or(Error("RESOURCE_LIMIT"))
            },
        )?;
        history.retained = history
            .retained
            .checked_add(children_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if history.retained > p.limit("parser_memory_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        history.children = children;
        for (path, id) in initial["task_commands"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let physical = history
                .completion_data(c, p, id.as_str().ok_or(Error("CORRUPT_STORE"))?)?
                .cloned();
            read_operation::step(c, std::mem::size_of::<task_completions::CompletionData>())?;
            let family = if completion_sequences(
                c,
                p,
                id.as_str().ok_or(Error("CORRUPT_STORE"))?,
                evidence_cut,
            )?
            .1
            .is_some()
            {
                if let Some(receipt) = dependencies.family(path, evidence_cut)? {
                    Some(receipt)
                } else {
                    expansion_families::read_with_history(c, p, initial, path, Some(&history))?
                }
            } else {
                None
            };
            let receipt = match (physical, family) {
                (Some(_), Some(_)) => return Err(Error("CORRUPT_STORE")),
                (Some(receipt), None) => Some(TaskReceipt::Physical(receipt)),
                (None, Some(receipt)) => Some(TaskReceipt::Owned(receipt)),
                (None, None) => None,
            };
            if let Some(receipt) = receipt {
                // Physical task entries share exactly the whole root already
                // retained above, not a second JSON tree or an enclosing owner.
                let tree_bytes = match &receipt {
                    TaskReceipt::Owned(value) => retained_value_bytes(c, p, value, 0)?,
                    TaskReceipt::Physical(_) => 0,
                };
                history.retain(c, p, path, tree_bytes, RetainedEntry::Task)?;
                history.tasks.insert(path.clone(), receipt);
            }
        }
        history.origin.check_profile(c, p)?;
        Ok(history)
    }

    fn retain(
        &mut self,
        c: &Connection,
        p: &OperationalProfile,
        key: &str,
        tree: usize,
        entry: RetainedEntry,
    ) -> Result<(), Error> {
        self.retained = self
            .retained
            .checked_add(tree)
            .and_then(|n| n.checked_add(key.len()))
            .and_then(|n| {
                n.checked_add(
                    // Keep the original larger map-node reservation for both
                    // representations, at the original pre-growth point.
                    16 * std::mem::size_of::<(String, Option<read_operation::ReadValue>)>(),
                )
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if self.retained > p.limit("parser_memory_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        read_operation::step(c, key.len() + entry.work_cell_bytes())
    }

    pub(in crate::workspace) fn check(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        workflow: &str,
    ) -> Result<(), Error> {
        self.origin.check_profile(c, p)?;
        read_operation::step(c, workflow.len())?;
        if self.workflow != workflow {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }

    pub(in crate::workspace) fn completion(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
    ) -> Result<Option<read_operation::ReadValue>, Error> {
        let receipt = self.completion_data(c, p, id)?;
        read_operation::step(c, std::mem::size_of::<read_operation::ReadValue>())?;
        receipt.map(|data| data.shared_read_value(c)).transpose()
    }
    #[cfg(test)]
    pub(in crate::workspace) fn completion_ref(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
    ) -> Result<Option<&Value>, Error> {
        self.completion_data(c, p, id)?
            .map(|data| data.value(c))
            .transpose()
    }

    pub(in crate::workspace) fn completion_data(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        id: &str,
    ) -> Result<Option<&task_completions::CompletionData>, Error> {
        self.origin.check_profile(c, p)?;
        read_operation::step(c, id.len() + std::mem::size_of::<&Value>())?;
        self.completions
            .get(id)
            .map(|entry| entry.as_ref().map(|entry| &entry.data))
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(in crate::workspace) fn tasks(&self) -> &BTreeMap<String, TaskReceipt> {
        &self.tasks
    }

    pub(in crate::workspace) fn task_reads(
        &self,
    ) -> Result<BTreeMap<&str, json::FieldRead<'_>>, Error> {
        self.tasks
            .iter()
            .map(|(path, receipt)| Ok((path.as_str(), receipt.read()?)))
            .collect()
    }
    pub(in crate::workspace) fn current_segment(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        owner: &OwnerStamp,
    ) -> Result<std::borrow::Cow<'_, invocation_segments::Segment>, Error> {
        self.check_current(
            c,
            p,
            initial["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let segment = if let Some(segment) = &self.segment {
            std::borrow::Cow::Borrowed(segment)
        } else {
            std::borrow::Cow::Owned(invocation_segments::current(c, p, initial, owner)?)
        };
        if initial.recovered_intention() && segment.index == 1 {
            return Err(Error("SOURCE_EXECUTION_SEGMENT_REQUIRED"));
        }
        if initial["incarnation"] != owner.incarnation || segment.generation != owner.generation {
            return Err(Error("STALE_OWNER"));
        }
        Ok(segment)
    }
    pub(in crate::workspace) fn into_current_segment(
        self,
        c: &Connection,
        p: &OperationalProfile,
        initial: &WorkflowInitialView,
        owner: &OwnerStamp,
    ) -> Result<invocation_segments::Segment, Error> {
        self.check_current(
            c,
            p,
            initial["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let segment = if let Some(segment) = self.segment {
            segment
        } else {
            invocation_segments::current(c, p, initial, owner)?
        };
        if initial.recovered_intention() && segment.index == 1 {
            return Err(Error("SOURCE_EXECUTION_SEGMENT_REQUIRED"));
        }
        if initial["incarnation"] != owner.incarnation || segment.generation != owner.generation {
            return Err(Error("STALE_OWNER"));
        }
        Ok(segment)
    }
    pub(in crate::workspace) fn children(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        workflow: &str,
    ) -> Result<&[String], Error> {
        self.check_current(c, p, workflow)?;
        Ok(&self.children)
    }
    // Inventory was read in this actual SQL interval even for birth-cut receipt
    // selection. It is the complete native inventory, not historical absence.
    pub(in crate::workspace) fn member_commands(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        workflow: &str,
    ) -> Result<&[String], Error> {
        self.check(c, p, workflow)?;
        Ok(&self.children)
    }
    pub(in crate::workspace) fn retained_bytes(&self) -> usize {
        self.retained
    }
    pub(in crate::workspace) fn check_current(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        workflow: &str,
    ) -> Result<(), Error> {
        self.check(c, p, workflow)?;
        if self.evidence_cut != publication::cut(c)? {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }
    pub(in crate::workspace) fn check_cut(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        cut: i64,
    ) -> Result<(), Error> {
        self.origin.check_profile(c, p)?;
        if self.evidence_cut != cut {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    }
    pub(in crate::workspace) fn task(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        path: &str,
    ) -> Result<Option<read_operation::ReadValue>, Error> {
        self.origin.check_profile(c, p)?;
        read_operation::step(
            c,
            path.len() + std::mem::size_of::<read_operation::ReadValue>(),
        )?;
        self.tasks
            .get(path)
            .map(|receipt| receipt.owned(c))
            .transpose()
    }
    pub(in crate::workspace) fn into_tasks(
        self,
        c: &Connection,
    ) -> Result<BTreeMap<String, read_operation::ReadValue>, Error> {
        self.tasks
            .into_iter()
            .map(|(path, receipt)| Ok((path, receipt.owned(c)?)))
            .collect()
    }
}

/// A non-escaping borrow of the actual immutable dependencies of this prefix.
/// Entry/exit validate every origin; only positive receipt data is available.
pub(in crate::workspace) struct HistoryDependencies<'a> {
    c: &'a Connection,
    histories: &'a [std::sync::Arc<ValidatedHistory>],
    cut: i64,
}
impl HistoryDependencies<'_> {
    fn completion(&self, id: &str, cut: i64) -> Result<Option<&CompletionEntry>, Error> {
        for history in self.histories.iter().rev() {
            read_operation::step(
                self.c,
                id.len() + std::mem::size_of::<read_operation::ReadValue>(),
            )?;
            if let Some(Some(receipt)) = history.completions.get(id) {
                let sequence = receipt.data.sequence();
                if sequence <= self.cut && sequence <= cut {
                    return Ok(Some(receipt));
                }
            }
        }
        Ok(None)
    }
    fn family(&self, path: &str, cut: i64) -> Result<Option<read_operation::ReadValue>, Error> {
        for history in self.histories.iter().rev() {
            read_operation::step(
                self.c,
                path.len() + std::mem::size_of::<read_operation::ReadValue>(),
            )?;
            if let Some(TaskReceipt::Owned(receipt)) = history.tasks.get(path) {
                let sequence = receipt["committed_sequence"]
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or(Error("CORRUPT_STORE"))?;
                if sequence <= self.cut
                    && sequence <= cut
                    && receipt["kind"] == expansion_families::KIND
                {
                    return Ok(Some(receipt.clone()));
                }
            }
        }
        Ok(None)
    }
}

pub(in crate::workspace) fn with_dependencies<T>(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    cut: i64,
    histories: &[std::sync::Arc<ValidatedHistory>],
    consume: impl for<'a> FnOnce(HistoryDependencies<'a>) -> Result<T, Error>,
) -> Result<T, Error> {
    for history in histories {
        history.check(c, p, workflow)?;
    }
    let result = consume(HistoryDependencies { c, histories, cut });
    for history in histories {
        history.check(c, p, workflow)?;
    }
    result
}

// This carrier borrows whole native Arc owners; it does not copy their strings.
// Charge the actual capacity walk, not byte-copy work which never happens.
fn retained_value_bytes(
    c: &Connection,
    p: &OperationalProfile,
    value: &Value,
    depth: usize,
) -> Result<usize, Error> {
    read_operation::step(c, 1)?;
    if depth > p.limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut bytes = std::mem::size_of::<Value>();
    let mut add = |n: usize| -> Result<(), Error> {
        bytes = bytes.checked_add(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    match value {
        Value::String(text) => add(text.capacity())?,
        Value::Array(values) => {
            add(values
                .capacity()
                .checked_mul(std::mem::size_of::<Value>())
                .ok_or(Error("RESOURCE_LIMIT"))?)?;
            for value in values {
                add(retained_value_bytes(c, p, value, depth + 1)?)?;
            }
        }
        Value::Object(fields) => {
            add(fields
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_mul(16 * std::mem::size_of::<(String, Value, usize)>()))
                .ok_or(Error("RESOURCE_LIMIT"))?)?;
            for (key, value) in fields {
                read_operation::step(c, 1)?;
                add(key.capacity())?;
                add(retained_value_bytes(c, p, value, depth + 1)?)?;
            }
        }
        _ => (),
    }
    Ok(bytes)
}

pub(in crate::workspace) fn current(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
) -> Result<Option<ValidatedHistory>, Error> {
    if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"] == 2
        && initial["reuse"]["action"] != "REUSE"
    {
        ValidatedHistory::load(c, p, initial).map(Some)
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod controls {
    use super::*;

    #[test]
    fn completion_capacity_metadata_stays_with_the_exact_immutable_owner() {
        // Capacity bookkeeping only, never a fabricated ValidatedHistory or
        // native completion. Actual origin/sequence controls use writer history.
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        for value in [
            Value::Null,
            object!("text"),
            object!({"nested":[{},"λ",[null,true]]}),
        ] {
            let tree_bytes = retained_value_bytes(&c, &p, &value, 0).unwrap();
            let bytes = canonical(&value, &p).unwrap().len();
            let data = read_operation::CompactPlainReadData::from_read_value(
                read_operation::ReadValue::with_size_bound(value, bytes),
            )
            .unwrap();
            let shared = data.shared_read_value();
            assert!(std::ptr::eq(data.value(), &*shared));
            assert_eq!(
                tree_bytes,
                retained_value_bytes(&c, &p, &shared, 0).unwrap()
            );
            assert_eq!(
                RetainedEntry::Completion.work_cell_bytes(),
                std::mem::size_of::<Option<CompletionEntry>>()
            );
            assert!(
                std::mem::size_of::<(String, Option<CompletionEntry>)>()
                    <= std::mem::size_of::<(String, Option<read_operation::ReadValue>)>()
            );
        }
        op.finish(&c, Ok(())).unwrap();
        assert_eq!(c.total_changes(), 0);
    }

    fn fixture() -> (Root, Connection, OperationalProfile, String) {
        let path = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
        let p = flow_model::profile::parse(
            &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(Path::new(&path), false).unwrap();
        let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
        let workflow = c
            .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
            .unwrap();
        (root, c, p, workflow)
    }

    #[test]
    #[ignore = "requires the owned public-writer fixture; immutable inspection only"]
    fn history_profile_cut_and_finished_operation_are_distinct() {
        check_profile_cut_and_finished_operation(ConsumerProfile::External);
    }

    #[test]
    #[ignore = "requires the owned public-writer fixture; operation-owned consumer coverage only"]
    fn history_operation_owned_consumers_preserve_external_profile_and_origin_checks() {
        check_profile_cut_and_finished_operation(ConsumerProfile::OperationOwned);
    }

    enum ConsumerProfile {
        External,
        OperationOwned,
    }

    fn check_profile_cut_and_finished_operation(routing: ConsumerProfile) {
        let (root, c, p, workflow) = fixture();
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        // History::load performs the complete current-prefix proof itself.
        // Do not spend this operation on an unrelated duplicate prefix first.
        let initial = initial(&c, &p, &workflow).unwrap().unwrap();
        let history = std::sync::Arc::new(ValidatedHistory::load(&c, &p, &initial).unwrap());
        history.check_current(&c, &p, &workflow).unwrap();
        let after_current = read_operation::remaining_work(&c);
        let cut = publication::cut(&c).unwrap();
        let mut positives = 0;
        let mut absent = 0;
        let mut consumer_profile = None;
        for (id, entry) in &history.completions {
            // The first lookup still checks the actual external profile. Only
            // the distinct owner-consumer variant then forwards the existing
            // authenticated owner; the all-external oracle never acquires it.
            let profile = consumer_profile.as_deref().unwrap_or(&p);
            let borrowed = history.completion_ref(&c, profile, id).unwrap();
            if matches!(routing, ConsumerProfile::OperationOwned) && consumer_profile.is_none() {
                let after_external = read_operation::remaining_work(&c);
                let owner = history.origin.profile_owner(&c).unwrap();
                assert!(!std::ptr::eq(owner.as_ref(), &p));
                eprintln!(
                    "history_owner_consumer=FIRST_EXTERNAL_LOOKUP_PASSED after_current={} after_external={} after_owner={}",
                    after_current,
                    after_external,
                    read_operation::remaining_work(&c),
                );
                consumer_profile = Some(owner);
            }
            let profile = consumer_profile.as_deref().unwrap_or(&p);
            let owned = history.completion(&c, profile, id).unwrap();
            if let Some(entry) = entry {
                positives += 1;
                let owned = owned.unwrap();
                assert!(std::ptr::eq(borrowed.unwrap(), &*owned));
                with_dependencies(
                    &c,
                    profile,
                    &workflow,
                    cut,
                    std::slice::from_ref(&history),
                    |dependencies| {
                        let inherited_entry = dependencies.completion(id, cut)?.unwrap();
                        let inherited = inherited_entry.data.shared_read_value(&c)?;
                        assert!(std::ptr::eq(&*inherited, entry.data.value(&c)?));
                        assert_eq!(inherited_entry.tree_bytes, entry.tree_bytes);
                        assert_eq!(inherited.encoded_bytes()?, owned.encoded_bytes()?);
                        assert!(dependencies.completion(id, 1)?.is_none());
                        Ok(())
                    },
                )
                .unwrap();
            } else {
                absent += 1;
                assert!(borrowed.is_none() && owned.is_none());
            }
        }
        assert!(positives > 0);
        assert!(
            absent > 0,
            "fixture must include known absent family command roots"
        );
        assert_eq!(
            history.completion_ref(&c, &p, "unknown").unwrap_err().0,
            "CORRUPT_STORE"
        );
        let mut families = 0;
        let profile = consumer_profile.as_deref().unwrap_or(&p);
        for (path, task) in history.tasks() {
            let TaskReceipt::Owned(task) = task else {
                continue;
            };
            if task["kind"] == expansion_families::KIND {
                families += 1;
                let full = history.task(&c, profile, path).unwrap().unwrap();
                assert!(std::ptr::eq(
                    task.family_encoding().unwrap(),
                    full.family_encoding().unwrap()
                ));
                with_dependencies(
                    &c,
                    profile,
                    &workflow,
                    cut,
                    std::slice::from_ref(&history),
                    |dependencies| {
                        let inherited = dependencies.family(path, cut)?.unwrap();
                        assert!(std::ptr::eq(
                            task.family_encoding()?,
                            inherited.family_encoding()?
                        ));
                        Ok(())
                    },
                )
                .unwrap();
            }
        }
        assert!(families > 0);
        assert_eq!(
            history
                .check_cut(&c, &p, publication::cut(&c).unwrap() - 1)
                .unwrap_err()
                .0,
            "CORRUPT_STORE"
        );
        let mut changed = p.clone();
        changed.query_rows += 1;
        assert_eq!(
            history.check(&c, &changed, &workflow).unwrap_err().0,
            "PROFILE_CONFLICT"
        );
        assert_eq!(
            history
                .check(&c, &p, "command:r128:11111111111111111111111111111111")
                .unwrap_err()
                .0,
            "CORRUPT_STORE"
        );
        let before_finish = read_operation::remaining_work(&c);
        op.finish(&c, Ok(())).unwrap();
        let later =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        assert_eq!(
            history.check_current(&c, &p, &workflow).unwrap_err().0,
            "INVALID_READ_OPERATION"
        );
        later.finish(&c, Ok(())).unwrap();
        if matches!(routing, ConsumerProfile::OperationOwned) {
            eprintln!(
                "history_owner_consumer=COMPLETE positives={} absent={} families={} before_finish={} external_conflict=PROFILE_CONFLICT retired_origin=INVALID_READ_OPERATION",
                positives, absent, families, before_finish,
            );
        }
    }

    #[test]
    #[ignore = "requires a private public-writer fixture; rolls back its test-only SQL"]
    fn history_same_cut_rollback_invalidates_positive_receipts() {
        let (root, c, p, workflow) = fixture();
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        let initial = initial(&c, &p, &workflow).unwrap().unwrap();
        let history = ValidatedHistory::load(&c, &p, &initial).unwrap();
        let positive = history
            .completions
            .iter()
            .find(|(_, entry)| entry.is_some())
            .map(|(id, _)| id.clone())
            .expect("fixture must have a positive native completion");
        assert!(history.completion_ref(&c, &p, &positive).unwrap().is_some());
        let cut = publication::cut(&c).unwrap();
        c.execute_batch(
            "BEGIN IMMEDIATE; UPDATE facts SET entity_id=entity_id WHERE sequence=1; ROLLBACK;",
        )
        .unwrap();
        assert_eq!(publication::cut(&c).unwrap(), cut);
        assert_eq!(
            history.check_current(&c, &p, &workflow).unwrap_err().0,
            "CORRUPT_STORE"
        );
        assert_eq!(
            history.completion_ref(&c, &p, &positive).unwrap_err().0,
            "CORRUPT_STORE"
        );
        assert_eq!(
            history.completion(&c, &p, &positive).unwrap_err().0,
            "CORRUPT_STORE"
        );
        op.finish(&c, Ok(())).unwrap();
    }
}
