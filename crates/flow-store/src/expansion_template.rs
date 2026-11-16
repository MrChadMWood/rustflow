//! Authenticated construction/discovery join only. No persisted expansion seal.
use super::*;
use flow_model::expansion_template::{KeyedTemplate, TemplateDiscoveryBinding};

/// Explicit native inspection request, not an authored mapping or launch intent.
pub struct KeyedExpansionRequest<'a> {
    pub template_path: &'a str,
    pub discovery_intent: &'a str,
}

/// Complete read-only batch; does not authenticate invocation-bound fixed inputs.
/// ```compile_fail
/// let _: flow_store::PreparedKeyedExpansions = serde_json::from_str("{}").unwrap();
/// ```
pub struct PreparedKeyedExpansions {
    expansions: Vec<PreparedKeyedExpansion>,
    graph: flow_model::expansion_template::GraphEnvelope,
}
impl PreparedKeyedExpansions {
    pub fn expansions(&self) -> &[PreparedKeyedExpansion] {
        &self.expansions
    }
    pub fn graph_envelope(&self) -> flow_model::expansion_template::GraphEnvelope {
        self.graph
    }
}

/// Native preflight, not a serialized permit or a runnable child instance.
/// ```compile_fail
/// let _: flow_store::PreparedKeyedExpansion = serde_json::from_str("{}").unwrap();
/// ```
pub struct PreparedKeyedExpansion {
    template: KeyedTemplate,
    binding: TemplateDiscoveryBinding,
    construction: Value,
    discovery: Value,
    candidate_count: usize,
    canonical_row_bytes: usize,
    candidates_digest: String,
    task_graph: flow_model::expansion_template::TaskGraphEnvelope,
    graph: flow_model::expansion_template::GraphEnvelope,
}

impl PreparedKeyedExpansion {
    pub(super) fn template(&self) -> &KeyedTemplate {
        &self.template
    }
    pub fn template_contract(&self) -> &Value {
        self.template.payload()
    }
    pub fn binding_contract(&self) -> &Value {
        self.binding.payload()
    }
    pub fn binding_contract_id(&self) -> &str {
        self.binding.contract_id()
    }
    pub fn construction(&self) -> &Value {
        &self.construction
    }
    pub fn discovery(&self) -> &Value {
        &self.discovery
    }
    pub fn candidate_count(&self) -> usize {
        self.candidate_count
    }
    pub(super) fn canonical_row_bytes(&self) -> usize {
        self.canonical_row_bytes
    }
    pub fn candidates_digest(&self) -> &str {
        &self.candidates_digest
    }
    pub fn task_graph_envelope(&self) -> flow_model::expansion_template::TaskGraphEnvelope {
        self.task_graph
    }
    pub fn graph_envelope(&self) -> flow_model::expansion_template::GraphEnvelope {
        self.graph
    }
}

impl Store<'_> {
    /// Reuses single-template preparation under one inherited operation. Only a
    /// complete distinct-template batch passing composed capacity is returned.
    pub fn prepare_keyed_expansions(
        &self,
        construction: &str,
        requests: &[KeyedExpansionRequest<'_>],
    ) -> Result<PreparedKeyedExpansions, Error> {
        #[cfg(test)]
        {
            COMPOSED_REACHED.set(false);
            BATCH_COUNT.set(0);
        }
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            if requests.len() > self.profile.limit("graph_nodes")? {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut paths = std::collections::BTreeSet::new();
            for request in requests {
                read_operation::step(
                    &self.connection,
                    request
                        .template_path
                        .len()
                        .checked_add(1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if !paths.insert(request.template_path) {
                    return Err(Error("DUPLICATE_EXPANSION_TEMPLATE"));
                }
            }
            let mut expansions = Vec::new();
            for request in requests {
                read_operation::step(&self.connection, 1)?;
                expansions.push(self.prepare_keyed_expansion(
                    construction,
                    request.template_path,
                    request.discovery_intent,
                )?);
                #[cfg(test)]
                {
                    BATCH_COUNT.set(expansions.len());
                    if expansions.len() == 1 {
                        AFTER_BATCH_FIRST.with(|slot| {
                            if let Some(hook) = slot.borrow_mut().take() {
                                hook();
                            }
                        });
                    }
                }
            }
            let constructed = constructions::read(&self.connection, self.profile, construction)?
                .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
            if constructed["state"] != "COMMITTED" {
                return Err(Error("CONSTRUCTION_NOT_COMMITTED"));
            }
            read_operation::step(&self.connection, expansions.len())?;
            let templates = expansions
                .iter()
                .map(|entry| {
                    Ok((
                        &entry.template,
                        u64::try_from(entry.candidate_count)
                            .map_err(|_| Error("RESOURCE_LIMIT"))?,
                    ))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            #[cfg(test)]
            COMPOSED_REACHED.set(true);
            let graph = flow_model::expansion_template::GraphEnvelope::composed(
                &constructed["definition"],
                &templates,
                self.profile,
                &mut |n| read_operation::step(&self.connection, n),
            )?;
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            Ok(PreparedKeyedExpansions { expansions, graph })
        })();
        operation.finish(&self.connection, result)
    }

    pub fn prepare_keyed_expansion(
        &self,
        construction: &str,
        template_path: &str,
        discovery_intent: &str,
    ) -> Result<PreparedKeyedExpansion, Error> {
        self.prepare_keyed_expansion_validated(
            construction,
            template_path,
            discovery_intent,
            &mut |_, _| Ok(()),
        )
    }

    pub(super) fn prepare_keyed_expansion_validated(
        &self,
        construction: &str,
        template_path: &str,
        discovery_intent: &str,
        validate: &mut impl FnMut(
            &flow_model::expansion_template::ValidatedTaskCandidate,
            &Value,
        ) -> Result<(), Error>,
    ) -> Result<PreparedKeyedExpansion, Error> {
        #[cfg(test)]
        GRAPH_PREFLIGHT_REACHED.set(false);
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            let constructed = constructions::read(&self.connection, self.profile, construction)?
                .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
            if constructed["state"] != "COMMITTED" {
                return Err(Error("CONSTRUCTION_NOT_COMMITTED"));
            }
            let (discovery, fresh) = discovery_publication::DiscoveryReader {
                connection: &self.connection,
                profile: self.profile,
                root: &self.root,
            }
            .read_prepared(discovery_intent)?
            .ok_or(Error("DISCOVERY_NOT_FOUND"))?
            .into_parts();
            let observed = flow_model::discovery::KeyedDiscovery::parse(
                &discovery["record"],
                self.profile.limits,
            )?;
            let inputs = observed.record()["payload"]["input_names"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .map(|name| {
                    name.as_str()
                        .map(str::to_owned)
                        .ok_or(Error("CORRUPT_STORE"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let template = KeyedTemplate::new_with_meter(
                &constructed["definition"],
                template_path,
                &inputs,
                self.profile,
                &mut |n| read_operation::step(&self.connection, n),
            )?;
            let binding = template.bind_discovery(&observed, self.profile.limits)?;
            let expected = flow_model::worker::unsigned(
                observed.record()["payload"]["cardinality"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
            #[cfg(test)]
            {
                GRAPH_PREFLIGHT_REACHED.set(true);
                CANDIDATE_COUNT.set(0);
            }
            let task_graph = template.task_graph_envelope(expected, self.profile, &mut |n| {
                read_operation::step(&self.connection, n)
            })?;
            let graph = template.graph_envelope(expected, self.profile, &mut |n| {
                read_operation::step(&self.connection, n)
            })?;
            let mut hasher = identity::BlobHasher::default();
            hasher.update(b"rustflow-keyed-task-candidates-v1\0")?;
            hasher.update(&expected.to_be_bytes())?;
            let mut candidate_count = 0usize;
            #[cfg(test)]
            CANDIDATE_COUNT.set(0);
            let producer = &observed.record()["payload"]["producer"];
            fresh.visit_rows(&self.connection, &self.root, &mut |row| {
                #[cfg(test)]
                if candidate_count == 1 {
                    AFTER_FIRST.with(|slot| {
                        let hook = slot.borrow_mut().take();
                        if let Some(hook) = hook {
                            hook();
                        }
                    });
                }
                let candidate = template.candidate(row, self.profile, &mut |n| {
                    read_operation::step(&self.connection, n)
                })?;
                validate(&candidate, row)?;
                for bytes in [candidate.canonical_key(), candidate.canonical_bytes()] {
                    read_operation::step(
                        &self.connection,
                        bytes.len().checked_add(8).ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    hasher.update(
                        &u64::try_from(bytes.len())
                            .map_err(|_| Error("RESOURCE_LIMIT"))?
                            .to_be_bytes(),
                    )?;
                    hasher.update(bytes)?;
                }
                candidate_count = candidate_count
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                #[cfg(test)]
                CANDIDATE_COUNT.set(candidate_count);
                Ok(())
            })?;
            let summary = fresh.summary();
            let payload = &observed.record()["payload"];
            if u64::try_from(candidate_count).map_err(|_| Error("RESOURCE_LIMIT"))? != expected
                || fresh.producer() != producer
                || summary.rows != candidate_count
                || payload["key_set_digest"] != summary.key_set_digest
                || payload["order_digest"] != summary.order_digest
                || payload["rows_digest"] != summary.rows_digest
            {
                return Err(Error("CORRUPT_STORE"));
            }
            let candidates_digest = hasher.finish().0;
            let construction = constructions::workflow_reference(&constructed, &mut |n| {
                read_operation::step(&self.connection, n)
            })?;
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            Ok(PreparedKeyedExpansion {
                template,
                binding,
                construction,
                discovery,
                candidate_count,
                canonical_row_bytes: fresh.canonical_row_bytes(),
                candidates_digest,
                task_graph,
                graph,
            })
        })();
        operation.finish(&self.connection, result)
    }
}

#[cfg(test)]
thread_local! {
    static CANDIDATE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static GRAPH_PREFLIGHT_REACHED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static COMPOSED_REACHED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BATCH_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static AFTER_BATCH_FIRST: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static AFTER_FIRST: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn validated_candidate_count() -> usize {
    CANDIDATE_COUNT.get()
}

#[cfg(test)]
pub(super) fn graph_preflight_reached() -> bool {
    GRAPH_PREFLIGHT_REACHED.get()
}

#[cfg(test)]
pub(super) fn batch_progress() -> (bool, usize) {
    (COMPOSED_REACHED.get(), BATCH_COUNT.get())
}

#[cfg(test)]
pub(super) fn arm_after_batch_first(hook: impl FnOnce() + 'static) {
    AFTER_BATCH_FIRST.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(Box::new(hook));
    });
}

#[cfg(test)]
pub(super) fn arm_after_first(hook: impl FnOnce() + 'static) {
    AFTER_FIRST.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(Box::new(hook));
    });
}
