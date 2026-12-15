//! Passive inverse join over verified observed input bindings, never a repair
//! plan or authority to execute. Registered relations annotate observed edges;
//! they cannot erase consumption that actually occurred.
use super::*;
use flow_model::{asset, partition::PartitionSelection};

enum ImpactSource<'a> {
    Materialization(&'a str),
    NativeOutput {
        command_id: &'a str,
        output_name: &'a str,
    },
}

#[cfg(test)]
thread_local! {
    // Local branch witness for genuine API limit controls; never diagnostic or
    // durable authority, and not present in production builds.
    static ROW_LIMIT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(super) fn take_row_limit() -> Option<&'static str> {
    ROW_LIMIT.with(|value| value.take())
}

impl Snapshot<'_> {
    /// All directly observed consumers among registered materializations at this
    /// cut. Refuse instead of returning a truncated "complete" impact set.
    pub fn materialization_impact(
        &self,
        id: &str,
        mapping_relation_id: Option<&str>,
    ) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.materialization_impact_inner(id, mapping_relation_id);
        operation.finish(&self.connection, result)
    }

    /// Direct registered-materialization consumers of one authenticated named
    /// native output. The Result identity is derived from the exact completion,
    /// never accepted from a caller or selected by equal content alone.
    pub fn native_output_impact(
        &self,
        command_id: &str,
        output_name: &str,
        mapping_relation_id: Option<&str>,
    ) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.observed_impact_inner(
            ImpactSource::NativeOutput {
                command_id,
                output_name,
            },
            mapping_relation_id,
        );
        operation.finish(&self.connection, result)
    }

    fn materialization_impact_inner(
        &self,
        id: &str,
        mapping_relation_id: Option<&str>,
    ) -> Result<Value, Error> {
        self.observed_impact_inner(ImpactSource::Materialization(id), mapping_relation_id)
    }

    fn observed_impact_inner(
        &self,
        selection: ImpactSource<'_>,
        mapping_relation_id: Option<&str>,
    ) -> Result<Value, Error> {
        self.asset_reader_live()?;
        let header = self.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: header["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: header["generation"]
                .as_str()
                .and_then(|n| n.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let (materialization_id, mut source) = match selection {
            ImpactSource::Materialization(id) => {
                asset::content_ref(id, "materialization")?;
                (Some(id), self.observed_materialization_identity(id)?)
            }
            ImpactSource::NativeOutput {
                command_id,
                output_name,
            } => (
                None,
                self.native_output_source(&owner, command_id, output_name)?,
            ),
        };
        let command = source["producer_command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let completion = task_completions::read(&self.connection, self.profile, command)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let selected = completion["command"]["arguments"]
            .get("partition")
            .map(|raw| PartitionSelection::parse(raw, self.profile.limits))
            .transpose()?;
        let mapping = mapping_relation_id
            .map(|mapping_id| {
                asset::content_ref(mapping_id, "partition_mapping")?;
                let record = assets::prepared_record(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    mapping_id,
                )?;
                let parsed = asset::parse_record(&record, self.profile.limits)?;
                assets::validate_closure(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    &parsed,
                )?;
                let asset::AssetPayload::Mapping(declaration) = parsed else {
                    return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                };
                declaration.explicit_pairs()?;
                if selected.as_ref().is_none_or(|selection| {
                    selection.space_revision_id() != declaration.source_space_revision_id()
                }) {
                    return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
                }
                Ok(declaration)
            })
            .transpose()?;

        // Enumerate the finite registered-materialization domain, not an
        // untrusted JSON input-results projection used as dependency authority.
        let cap = self.profile.query_rows;
        let mut statement = self.connection.prepare(
            "SELECT substr(record_id,1,256),length(CAST(record_id AS BLOB)) FROM records WHERE domain='materialization' AND created_sequence<=?1 ORDER BY record_id LIMIT ?2"
        ).map_err(db_error)?;
        let ids = statement
            .query_map(
                params![
                    self.cut,
                    i64::try_from(cap)
                        .ok()
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error("RESOURCE_LIMIT"))?
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?;
        if ids.len() > cap {
            #[cfg(test)]
            ROW_LIMIT.with(|value| value.set(Some("REGISTERED_MATERIALIZATIONS")));
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut consumers = Vec::new();
        for (consumer_id, length) in &ids {
            read_operation::step(&self.connection, 1)?;
            if !(1..=256).contains(length) {
                return Err(Error("CORRUPT_STORE"));
            }
            if materialization_id == Some(consumer_id.as_str()) {
                continue;
            }
            let Some(mut consumer) =
                self.observed_dependencies_matching(consumer_id, Some(&source))?
            else {
                continue;
            };
            let inputs = std::mem::take(
                consumer["inputs"]
                    .as_object_mut()
                    .ok_or(Error("CORRUPT_STORE"))?,
            );
            let mut inputs = inputs.into_iter().peekable();
            while let Some((name, mut input)) = inputs.next() {
                read_operation::step(&self.connection, 1)?;
                let proof = input["proof"].take();
                // The proof-complete helper has selected only exact source
                // command/task/output/Result matches, never equal Results alone.
                if consumers.len() == cap {
                    #[cfg(test)]
                    ROW_LIMIT.with(|value| value.set(Some("MATCHED_EDGES")));
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let relation_status = if let Some(declaration) = &mapping {
                    let consumer_command = consumer["producer_command_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?;
                    let completed =
                        task_completions::read(&self.connection, self.profile, consumer_command)?
                            .ok_or(Error("CORRUPT_STORE"))?;
                    let target = completed["command"]["arguments"]
                        .get("partition")
                        .map(|raw| PartitionSelection::parse(raw, self.profile.limits))
                        .transpose()?;
                    match (selected.as_ref(), target.as_ref()) {
                        (Some(from), Some(to))
                            if to.space_revision_id() == declaration.target_space_revision_id() =>
                        {
                            let mut included = false;
                            for &pair in declaration.pairs() {
                                read_operation::step(&self.connection, 1)?;
                                if pair == (from.member_index(), to.member_index()) {
                                    included = true;
                                    break;
                                }
                            }
                            if included {
                                "PAIR_INCLUDED"
                            } else {
                                "PAIR_EXCLUDED"
                            }
                        }
                        _ => "TARGET_REVISION_MISMATCH",
                    }
                } else {
                    "NOT_REQUESTED"
                };
                read_operation::step(&self.connection, consumer_id.len() + name.len() + 512)?;
                let mut edge =
                    object!({"materialization_id":consumer_id,"relation_status":relation_status});
                // The last edge can consume these owned fields. Earlier edges
                // retain charged copies when several inputs name this source.
                for field in [
                    "producer_command_id",
                    "task_path",
                    "output_name",
                    "partition",
                ] {
                    edge[field] = if inputs.peek().is_none() {
                        consumer[field].take()
                    } else {
                        read_operation::copy_value(
                            &self.connection,
                            self.profile,
                            &consumer[field],
                            0,
                        )?;
                        consumer[field].clone()
                    };
                }
                edge["input_name"] = Value::String(name);
                edge["proof"] = proof;
                consumers.push(edge);
            }
        }
        read_operation::step(
            &self.connection,
            materialization_id.map(str::len).unwrap_or(0)
                + mapping_relation_id.map(str::len).unwrap_or(0)
                + 768,
        )?;
        let mut data = object!({"scope":"DIRECT_OBSERVED_REGISTERED_MATERIALIZATION_CONSUMERS","dependency_precision":"WHOLE_PRODUCING_TASK",
            "mapping_relation_id":mapping_relation_id,
            "relation_authority":"DECLARATION_COMPARISON_ONLY","registered_materializations_examined":ids.len().to_string(),
            "read_cut":self.cut.to_string(),"repair_authorized":false,"native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
        if let Some(id) = materialization_id {
            data["materialization_id"] = id.into();
        } else {
            data["source_kind"] = "NATIVE_TASK_OUTPUT".into();
        }
        for field in [
            "producer_command_id",
            "task_path",
            "output_name",
            "result_id",
            "partition",
        ] {
            data[field] = source[field].take();
        }
        data["consumers"] = Value::Array(consumers);
        self.asset_reader_live()?;
        read_operation::response(self.profile, &data)?;
        Ok(data)
    }

    fn native_output_source(
        &self,
        owner: &OwnerStamp,
        command_id: &str,
        output_name: &str,
    ) -> Result<Value, Error> {
        if !identity::is_event_id("command", command_id) {
            return Err(Error("INVALID_COMMAND_ID"));
        }
        if output_name.len() > self.profile.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        read_operation::copy_text_bytes(&self.connection, output_name)?;
        asset::identifier(output_name, self.profile.limits)?;
        let completed = task_completions::read(&self.connection, self.profile, command_id)?
            .ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?;
        let sequence = completed["committed_sequence"]
            .as_str()
            .and_then(|text| text.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if sequence > self.cut
            || completed["command"]["command_id"] != command_id
            || completed["execution"] != "SUCCEEDED"
            || completed["required_outputs"] != "COMPLETE"
            || completed["output_commit"] != "COMMITTED"
            || completed["shutdown"] != "QUIESCENT"
        {
            return Err(Error("INPUT_RESULT_NOT_COMMITTED"));
        }
        let output = completed["outputs"]
            .get(output_name)
            .ok_or(Error("ASSET_OUTPUT_NOT_PRESENT"))?;
        if output["presence"] != "PRESENT" {
            return Err(Error("ASSET_OUTPUT_NOT_PRESENT"));
        }
        let result_id = output["result"]
            .get("record_id")
            .ok_or(Error("CORRUPT_STORE"))?;
        let path = &completed["command"]["arguments"]["task_path"];
        if !path.is_string() || !result_id.is_string() {
            return Err(Error("CORRUPT_STORE"));
        }
        let partition = partition_domains::resolve(
            &self.connection,
            self.profile,
            owner,
            self.cut,
            &completed["command"],
        )?;
        read_operation::copy_value(&self.connection, self.profile, path, 0)?;
        read_operation::copy_value(&self.connection, self.profile, result_id, 0)?;
        read_operation::copy_text_bytes(&self.connection, command_id)?;
        let coordinate = assets::observed_partition(
            &self.connection,
            partition.map(flow_model::partition::BoundPartition::into_coordinate),
        )?;
        let mut source = object!({"producer_command_id":command_id,"task_path":path,
            "output_name":output_name,"result_id":result_id});
        source["partition"] = coordinate;
        Ok(source)
    }
}
