//! Native accepted-membership coverage, not freshness or caller evidence authority.
use super::*;
use flow_model::partition::coverage::CoverageRequest;

fn projection(binding: &PublishedBinding) -> Value {
    object!({"asset_binding_id":binding.asset_binding_id,"materialization_id":binding.materialization_id,
        "result_id":binding.result_id})
}
fn projection_work(binding: &PublishedBinding) -> Result<usize, Error> {
    binding
        .asset_binding_id
        .len()
        .checked_add(binding.materialization_id.len())
        .and_then(|n| n.checked_add(binding.result_id.len()))
        .and_then(|n| n.checked_add(256))
        .ok_or(Error("RESOURCE_LIMIT"))
}
fn growth(values: &Vec<Value>) -> Result<usize, Error> {
    if values.len() == values.capacity() {
        values
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_mul(std::mem::size_of::<Value>()))
            .ok_or(Error("RESOURCE_LIMIT"))
    } else {
        Ok(std::mem::size_of::<Value>())
    }
}

fn fingerprint_work(data: &Value) -> Result<usize, Error> {
    // This fixed descriptor contains validated ASCII IDs/constants plus scope
    // identifiers. Admit canonical buffer construction/growth and hashing, not
    // a decoded JSON-tree clone. Scope strings retain worst-case escape bounds.
    let mut encoded = br#"{"kind":"","workspace_id":"","incarnation":"","expected_space_revision_id":"","asset_key_id":"","scope":{"name":[],"account_scope":"","resource_scope":""},"acceptance_event_id":"","publication_root_id":""}"#.len();
    for field in [
        "kind",
        "workspace_id",
        "incarnation",
        "expected_space_revision_id",
        "asset_key_id",
        "acceptance_event_id",
        "publication_root_id",
    ] {
        encoded = encoded
            .checked_add(data[field].as_str().ok_or(Error("CORRUPT_STORE"))?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    let names = data["scope"]["name"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    for value in names.iter().chain([
        &data["scope"]["account_scope"],
        &data["scope"]["resource_scope"],
    ]) {
        let escaped = value
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .len()
            .checked_mul(6)
            .and_then(|n| n.checked_add(4))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        encoded = encoded
            .checked_add(escaped)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    encoded
        .checked_mul(4)
        .and_then(|n| {
            names
                .len()
                .checked_add(12)
                .and_then(|nodes| nodes.checked_mul(64))
                .and_then(|nodes| n.checked_add(nodes))
        })
        .and_then(|n| n.checked_add(256))
        .ok_or(Error("RESOURCE_LIMIT"))
}

impl Snapshot<'_> {
    /// Rederive exact accepted partition coverage from durable native authority.
    /// A returned fingerprint identifies immutable inputs, not a permission token.
    pub fn partition_completeness(&self, input: &Value) -> Result<Value, Error> {
        self.partition_coverage(input, false)
    }

    /// Assess the source testimony of one exact member of a selected acceptance.
    pub fn partition_freshness(&self, input: &Value) -> Result<Value, Error> {
        self.partition_coverage(input, true)
    }

    fn partition_coverage(&self, input: &Value, freshness: bool) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            read_operation::copy_value(&self.connection, self.profile, input, 0)?;
            let (coverage, evaluation) = if freshness {
                exact_fields(
                    input
                        .as_object()
                        .ok_or(Error("INVALID_FRESHNESS_REQUEST"))?,
                    &["coverage", "member_index", "evaluated_at"],
                )?;
                let index = input["member_index"]
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or(Error("INVALID_FRESHNESS_REQUEST"))?;
                let time = freshness::instant(&input["evaluated_at"])
                    .ok_or(Error("INVALID_FRESHNESS_REQUEST"))?;
                (&input["coverage"], Some((index, time)))
            } else {
                (input, None)
            };
            let request = CoverageRequest::parse(coverage, self.profile.limits)?;
            let mut header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let space = partition_domains::pinned_space(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &request.expected_space_revision_id,
            )?;
            context_records::read(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &request.asset_key_id,
                context_records::Kind::Asset("asset_key"),
            )?;
            let selected:Option<(i64,bool,bool)>=self.connection.query_row(
                "SELECT committed_sequence,reason='PUBLISH',reason='GENESIS' FROM accepted_events WHERE event_id=?",
                [&request.acceptance_event_id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?)))
                .optional().map_err(db_error)?;
            let (evidence_cut, published, genesis) =
                selected.ok_or(Error("PUBLICATION_ACCEPTANCE_NOT_FOUND"))?;
            if evidence_cut < 1 {
                return Err(Error("CORRUPT_STORE"));
            }
            if evidence_cut > self.cut {
                return Err(Error("CONTEXT_NOT_AT_CUT"));
            }
            let current = head(&self.connection, self.profile, evidence_cut)?;
            if current.event != request.acceptance_event_id {
                return Err(Error("CORRUPT_STORE"));
            }
            if !published && !genesis {
                return Err(Error("DATA_PUBLICATION_ACCEPTANCE_REQUIRED"));
            }
            let bindings = if let Some(policy_id) = &current.policy {
                let declared = policy(
                    &self.connection,
                    self.profile,
                    &owner,
                    evidence_cut,
                    policy_id,
                )?;
                validate_policy_references(
                    &self.connection,
                    self.profile,
                    &owner,
                    evidence_cut,
                    &declared,
                )?;
                // Authenticate and validate the FULL accepted snapshot before
                // filtering for this asset/scope/expected revision.
                view(
                    &self.connection,
                    self.profile,
                    &owner,
                    evidence_cut,
                    &current.root,
                    &declared,
                    BTreeMap::new(),
                )?
            } else {
                if !genesis || current.root != PublicationRoot::empty() {
                    return Err(Error("CORRUPT_STORE"));
                }
                BTreeMap::new()
            };
            let assessment = flow_core::partition::coverage::assess(
                &space,
                &request.asset_key_id,
                &request.scope,
                bindings.values(),
                &mut |n| read_operation::step(&self.connection, n),
            )?;
            let evaluated = if let Some((index, time)) = evaluation {
                if index >= space.len() {
                    return Err(Error("PARTITION_MEMBER_NOT_FOUND"));
                }
                let member = assessment
                    .covered
                    .binary_search_by_key(&index, |(index, _)| *index)
                    .ok()
                    .map(|i| assessment.covered[i].1);
                let testimony = self.assess_freshness(&owner, evidence_cut, member, time)?;
                Some(object!({"kind":"NATIVE_PARTITION_EVENT_TIME_FRESHNESS_V1",
                    "evaluated_at":time,"member_index":index,
                    "member_coverage":if member.is_some() {"ACCEPTED"} else {"MISSING"},
                    "freshness":testimony,"availability":"NOT_ASSESSED","refresh":"NOT_SELECTED"}))
            } else {
                None
            };
            let complete = assessment.missing.is_empty();
            let root_id = current.root.id(self.profile.limits)?;
            // The request DTO is no longer needed by the matcher. Move its
            // admitted strings/paths into the response identity instead of
            // manufacturing another proportional scope/request copy.
            read_operation::step(
                &self.connection,
                request
                    .scope
                    .name
                    .len()
                    .checked_mul(std::mem::size_of::<Value>())
                    .and_then(|n| n.checked_add(root_id.len() + 512))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let mut scope = serde_json::Map::new();
            scope.insert(
                "name".into(),
                Value::Array(request.scope.name.into_iter().map(Value::String).collect()),
            );
            scope.insert(
                "account_scope".into(),
                Value::String(request.scope.account_scope),
            );
            scope.insert(
                "resource_scope".into(),
                Value::String(request.scope.resource_scope),
            );
            let mut fields = serde_json::Map::new();
            fields.insert(
                "kind".into(),
                Value::String("NATIVE_ACCEPTED_PARTITION_COVERAGE_V1".into()),
            );
            fields.insert("workspace_id".into(), header["workspace_id"].take());
            fields.insert("incarnation".into(), header["incarnation"].take());
            fields.insert(
                "expected_space_revision_id".into(),
                Value::String(request.expected_space_revision_id),
            );
            fields.insert("asset_key_id".into(), Value::String(request.asset_key_id));
            fields.insert("scope".into(), Value::Object(scope));
            fields.insert(
                "acceptance_event_id".into(),
                Value::String(request.acceptance_event_id),
            );
            fields.insert("publication_root_id".into(), Value::String(root_id));
            let mut data = Value::Object(fields);
            read_operation::step(&self.connection, fingerprint_work(&data)?)?;
            let assessment_id = identity::content_id("fingerprint", &data, self.profile.limits)?;
            let mut covered = Vec::new();
            for (index, binding) in assessment.covered {
                read_operation::step(
                    &self.connection,
                    projection_work(binding)?
                        .checked_add(growth(&covered)?)
                        .and_then(|n| n.checked_add(64))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                let mut value = projection(binding);
                value["member_index"] = index.into();
                covered.push(value);
            }
            let mut other = Vec::new();
            for binding in assessment.other_revisions {
                read_operation::step(
                    &self.connection,
                    projection_work(binding)?
                        .checked_add(growth(&other)?)
                        .and_then(|n| n.checked_add(256))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                let mut value = projection(binding);
                value["space_revision_id"] = binding
                    .coordinate
                    .partition
                    .as_ref()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .space_revision_id
                    .clone()
                    .into();
                other.push(value);
            }
            read_operation::step(
                &self.connection,
                assessment
                    .missing
                    .len()
                    .checked_mul(40)
                    .and_then(|n| n.checked_add(512))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            data["assessment_id"] = assessment_id.into();
            data["status"] = if complete { "COMPLETE" } else { "INCOMPLETE" }.into();
            data["dimension"] = "EXPECTED_MEMBERSHIP_COVERAGE".into();
            data["reason"] = if space.is_empty() {
                "EMPTY_EXPECTED_MEMBERSHIP"
            } else if complete {
                "ALL_EXPECTED_TUPLES_ACCEPTED"
            } else {
                "MISSING_EXACT_REVISION_BINDINGS"
            }
            .into();
            data["expected_count"] = space.len().into();
            data["covered"] = Value::Array(covered);
            data["missing_member_indices"] =
                Value::Array(assessment.missing.into_iter().map(Value::from).collect());
            data["other_revision_bindings"] = Value::Array(other);
            data["unpartitioned_binding_count"] = assessment.unpartitioned.into();
            data["evidence_cut"] = evidence_cut.to_string().into();
            data["read_cut"] = self.cut.to_string().into();
            data["freshness"] = "NOT_EVALUATED".into();
            data["native_checks"] = "NOT_RUN".into();
            data["publication"] = "NOT_PUBLISHED".into();
            if let Some(mut evaluated) = evaluated {
                evaluated["coverage"] = data;
                data = evaluated;
            }
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
