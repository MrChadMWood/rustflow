//! Private SQLite reader. Native DATA provenance, not column lineage,
//! external observation, or evidence that user code actually read an argument.
use super::*;
use flow_model::release::PublishedBinding;

#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct Output {
    command: String,
    attempt: String,
    name: String,
    result: String,
}

impl Output {
    fn from_proof(c: &Connection, proof: &Value) -> Result<Self, Error> {
        Ok(Self {
            command: own_text(c, &proof["producer_command_id"])?,
            attempt: own_text(c, &proof["producer_attempt_id"])?,
            name: own_text(c, &proof["producer_output_name"])?,
            result: own_text(c, &proof["result_id"])?,
        })
    }
}

fn own_text(c: &Connection, value: &Value) -> Result<String, Error> {
    let text = value.as_str().ok_or(Error("CORRUPT_STORE"))?;
    read_operation::copy_text_bytes(c, text)?;
    Ok(text.to_owned())
}

fn sequence(value: &Value) -> Result<i64, Error> {
    value
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .filter(|seq| *seq > 0)
        .ok_or(Error("CORRUPT_STORE"))
}

// A named edge is separate from node identity. Queue an output only once,
// even when several proof names (or different consumers) reach it.
#[derive(Default)]
struct Graph {
    ids: BTreeMap<std::rc::Rc<Output>, usize>,
    pending: std::collections::VecDeque<std::rc::Rc<Output>>,
    nodes: Vec<Value>,
    edges: Vec<Value>,
    incomplete: bool,
}

impl Graph {
    fn enqueue(&mut self, c: &Connection, cap: usize, output: Output) -> Result<usize, Error> {
        let id = self.ids.len();
        read_operation::step(c, 1 + id.max(1).ilog2() as usize)?;
        if let Some(existing) = self.ids.get(&output) {
            return Ok(*existing);
        }
        if id >= cap {
            return Err(read_operation::resource_limit(c));
        }
        read_operation::native_owned_memory(c, 256)?;
        let output = std::rc::Rc::new(output);
        self.ids.insert(output.clone(), id);
        self.pending.push_back(output);
        Ok(id)
    }
}

impl Snapshot<'_> {
    /// Source-only operator query, pinned to one historical publication event.
    /// No inferred current, declared, or observed lineage is returned.
    #[doc(hidden)]
    pub fn exact_accepted_upstream(
        &self,
        coordinate: &str,
        acceptance: &str,
    ) -> Result<Value, Error> {
        self.exact_upstream_with_limit(coordinate, acceptance, None)
    }

    /// The same query with a caller-selected, lower work ceiling. The
    /// profile still owns the hard maximum, deadline and other limits.
    #[doc(hidden)]
    pub fn exact_accepted_upstream_with_work_limit(
        &self,
        coordinate: &str,
        acceptance: &str,
        work_limit: usize,
    ) -> Result<Value, Error> {
        self.exact_upstream_with_limit(coordinate, acceptance, Some(work_limit))
    }

    fn exact_upstream_with_limit(
        &self,
        coordinate: &str,
        acceptance: &str,
        work_limit: Option<usize>,
    ) -> Result<Value, Error> {
        let lookup = PublicationLookup::at_acceptance(coordinate, acceptance)?;
        let operation = self.read_operation()?;
        let result = (|| {
            if let Some(limit) = work_limit {
                let withheld = self
                    .profile
                    .limit("parser_work")?
                    .checked_sub(limit)
                    .ok_or_else(|| read_operation::resource_limit(&self.connection))?;
                // Spend rather than replace the inherited allowance: a
                // nested caller cannot renew already consumed work.
                read_operation::step(&self.connection, withheld)?;
            }
            self.exact_accepted_upstream_inner(&lookup, coordinate, acceptance)
        })();
        operation.finish(&self.connection, result)
    }

    fn exact_accepted_upstream_inner(
        &self,
        lookup: &PublicationLookup,
        coordinate: &str,
        acceptance: &str,
    ) -> Result<Value, Error> {
        self.asset_reader_live()?;
        let mut selected = self.publication_binding(lookup)?;
        let cut = sequence(&selected["publication_cut"])?;
        read_operation::native_owned_memory(&self.connection, 4096)?;
        let mut response = object!({
            "scope":"EXACT_ACCEPTED_UPSTREAM_NATIVE_DATA",
            "dependency_precision":"WHOLE_PRODUCING_TASK",
            "acceptance_event_id":acceptance,"coordinate_id":coordinate,
            "read_cut":self.cut.to_string(),"publication_cut":cut.to_string(),
            "root_materialization_id":null,"root_node":null,"nodes":[],"edges":[],
        });
        let c = &self.connection;
        let p = self.profile;
        let binding = selected["binding"].take();
        if binding.is_null() {
            response["status"] = "NO_ACCEPTED_BINDING".into();
        } else {
            let bytes = read_operation::admit_logical(c, &binding)?;
            read_operation::step(c, bytes)?;
            let binding: PublishedBinding =
                serde_json::from_value(binding).map_err(|_| Error("CORRUPT_STORE"))?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: own_text(c, &header["incarnation"])?,
                generation: sequence(&header["generation"])?,
            };
            let record = read(c, p, &owner, cut, &binding.materialization_id)?.asset_payload()?;
            validate_closure(c, p, &owner, cut, &record)?;
            let AssetPayload::Materialization(materialized) = record.as_ref() else {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            };
            if materialized.asset_binding_id != binding.asset_binding_id
                || materialized.result_id != binding.result_id
                || materialized.asset_key_id != binding.coordinate.asset_key_id
                || materialized.scope != binding.coordinate.scope
                || materialized.partition != binding.coordinate.partition
            {
                return Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH"));
            }
            let actual = payload(c, p, &owner, cut, &materialized.asset_binding_id)?;
            let AssetPayload::Binding(actual) = actual else {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            };
            let AssetTarget::Produced { output, .. } = actual.target else {
                return Err(Error("CORRUPT_STORE"));
            };
            let root = Output {
                command: copy_text(c, &materialized.producer_command_id)?,
                attempt: copy_text(c, &materialized.producer_attempt_id)?,
                name: output.output_name,
                result: binding.result_id,
            };
            let graph = self.traverse_exact_outputs(cut, &owner, root)?;
            response["root_node"] = 0.into();
            response["root_materialization_id"] = binding.materialization_id.into();
            response["status"] = if graph.incomplete {
                "INCOMPLETE"
            } else {
                "COMPLETE_NATIVE_DATA"
            }
            .into();
            response["nodes"] = graph.nodes.into();
            response["edges"] = graph.edges.into();
        }
        let bytes = read_operation::admit_logical(c, &response)?;
        if bytes > p.query_bytes {
            return Err(read_operation::resource_limit(c));
        }
        self.asset_reader_live()?;
        Ok(response)
    }

    fn traverse_exact_outputs(
        &self,
        cut: i64,
        owner: &OwnerStamp,
        root: Output,
    ) -> Result<Graph, Error> {
        let mut graph = Graph::default();
        graph.enqueue(&self.connection, self.profile.query_rows, root)?;
        while let Some(output) = graph.pending.pop_front() {
            self.expand_exact_output(cut, owner, &output, &mut graph)?;
        }
        Ok(graph)
    }

    fn expand_exact_output(
        &self,
        cut: i64,
        owner: &OwnerStamp,
        output: &Output,
        graph: &mut Graph,
    ) -> Result<(), Error> {
        let c = &self.connection;
        let p = self.profile;
        // Indexed by original command; read() authenticates the completion and
        // its slots keyed by (command, output_name). Never reverse-seek a Result.
        let completed = task_completions::read(c, p, &output.command)?
            .ok_or(Error("INPUT_RESULT_NOT_COMMITTED"))?;
        let admission =
            runtime_admissions::load(c, p, &output.command)?.ok_or(Error("CORRUPT_STORE"))?;
        let input_cut = sequence(&admission["context"]["read_cut"])?;
        let completion_cut = sequence(&completed["committed_sequence"])?;
        let slot = &completed["outputs"][&output.name];
        let command = &completed["command"];
        if command != &admission["command"]
            || command["command_id"] != output.command
            || completed["attempt_id"] != output.attempt
            || completed["execution"] != "SUCCEEDED"
            || completed["required_outputs"] != "COMPLETE"
            || completed["output_commit"] != "COMMITTED"
            || completed["shutdown"] != "QUIESCENT"
            || input_cut >= completion_cut
            || completion_cut > cut
            || slot["presence"] != "PRESENT"
            || slot["result"]["record_id"] != output.result
            || sequence(&slot["committed_sequence"])? > completion_cut
        {
            return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
        }
        let definition_id = admission["context"]["definition_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let definition = context_records::read(
            c,
            p,
            owner,
            input_cut,
            definition_id,
            context_records::Kind::Definition,
        )?;
        let task = expansion_children::task_view_for_command(c, p, command, &definition)?;
        let proofs = data_inputs::inspect_all_provenance(
            c,
            p,
            command,
            &definition,
            task.as_ref(),
            input_cut,
            &admission["context"]["input_provenance"],
        )?;
        let Value::Object(proofs) = proofs else {
            return Err(Error("CORRUPT_STORE"));
        };
        let partition = partition_domains::resolve(c, p, owner, cut, command)?;
        let partition = observed_partition(
            c,
            partition.map(flow_model::partition::BoundPartition::into_coordinate),
        )?;
        let node = graph.nodes.len(); // breadth-first queue order equals insertion order
        let task_path = own_text(c, &command["arguments"]["task_path"])?;
        read_operation::step(
            c,
            512 + output.command.len()
                + output.attempt.len()
                + output.name.len()
                + output.result.len(),
        )?;
        read_operation::native_owned_memory(
            c,
            2048 + output.command.len()
                + output.attempt.len()
                + output.name.len()
                + output.result.len(),
        )?;
        graph.nodes.push(object!({
            "producer_command_id":output.command,"producer_attempt_id":output.attempt,
            "output_name":output.name,"result_id":output.result,
            "task_path":task_path,"partition":partition,
        }));
        for (name, proof) in proofs {
            read_operation::step(c, 256 + name.len())?;
            if graph.edges.len() >= p.query_rows {
                return Err(read_operation::resource_limit(c));
            }
            read_operation::native_owned_memory(c, 2048)?;
            let (upstream, status) = match task.as_ref()["bindings"][&name]["kind"].as_str() {
                Some("output") => {
                    // inspect_all_provenance matches the entire proof, including
                    // original attempt, slot and commit sequence at input_cut.
                    let upstream = Output::from_proof(c, &proof)?;
                    (
                        Some(graph.enqueue(c, p.query_rows, upstream)?),
                        "EXACT_NATIVE_OUTPUT",
                    )
                }
                Some("collection") => {
                    // The collection proof identifies a family, not a physical
                    // output slot. Do not follow its reserved template command.
                    graph.incomplete = true;
                    (None, "COLLECTION_NOT_TRAVERSED")
                }
                _ => return Err(Error("CORRUPT_STORE")),
            };
            let mut edge = object!({
                "consumer_node":node,"input_name":name,"upstream_node":upstream,"status":status,
            });
            edge["proof"] = proof;
            graph.edges.push(edge);
        }
        Ok(())
    }
}

fn copy_text(c: &Connection, text: &str) -> Result<String, Error> {
    read_operation::copy_text_bytes(c, text)?;
    Ok(text.to_owned())
}

/// Nonempty collector control on a genuine committed slot without publication.
#[cfg(test)]
pub(in crate::workspace) fn assert_collection_frontier(
    snapshot: &Snapshot<'_>,
    owner: &OwnerStamp,
    completed: &Value,
    proofs: &Value,
) {
    let c = &snapshot.connection;
    let operation = snapshot.read_operation().unwrap();
    let root = Output {
        command: own_text(c, &completed["command"]["command_id"]).unwrap(),
        attempt: own_text(c, &completed["attempt_id"]).unwrap(),
        name: "result".to_owned(),
        result: own_text(c, &completed["outputs"]["result"]["result"]["record_id"]).unwrap(),
    };
    let traversed = snapshot.traverse_exact_outputs(snapshot.cut, owner, root);
    let graph = operation.finish(c, traversed).unwrap();
    assert!(graph.incomplete);
    assert_eq!(graph.nodes.len(), 1);
    assert_eq!(graph.edges.len(), 2);
    for (name, edge) in ["a", "b"].into_iter().zip(graph.edges) {
        assert_eq!(edge["input_name"], name);
        assert_eq!(edge["status"], "COLLECTION_NOT_TRAVERSED");
        assert_eq!(edge["upstream_node"], Value::Null);
        assert_eq!(edge["proof"], proofs[name]);
    }
    assert_eq!(c.total_changes(), 0);
}
