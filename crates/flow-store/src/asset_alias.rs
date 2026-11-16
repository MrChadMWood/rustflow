//! Fixed-four-member declarations over the existing registry. Each metadata member
//! retains its ordinary registration birth/receipt; this is not a new group kind.
use super::*;
use flow_model::asset::{
    self, AssetBinding, AssetDefinition, AssetInput, AssetKind, AssetPayload, AssetTarget,
    VirtualDefinition, VirtualMeaning,
};
use std::collections::BTreeMap;

pub struct AssetDeclarationProposal {
    incarnation: String,
    reply: DeclarationReply,
    members: [(String, Value); 4],
    receipt: Option<Value>,
}

/// Compatibility name for the original exact-alias preparation API.
pub type VirtualAliasProposal = AssetDeclarationProposal;

pub(super) enum DeclarationReply {
    Alias {
        target: String,
    },
    External {
        reference_id: String,
        strength: &'static str,
    },
    View,
}

impl DeclarationReply {
    fn receipt_error(&self) -> Error {
        match self {
            Self::Alias { .. } => Error("ALIAS_RECEIPT_MISMATCH"),
            Self::External { .. } => Error("EXTERNAL_RECEIPT_MISMATCH"),
            Self::View => Error("VIEW_RECEIPT_MISMATCH"),
        }
    }

    fn render(&self, record: Value, receipt: Value) -> Value {
        let mut reply = object!({"commit_model":"REGISTRY_MULTI_COMMIT","record":null,"receipt":null,
            "declaration_status":"REGISTERED","materialization":"NOT_CREATED","execution":"NOT_STARTED","checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
        match self {
            Self::View => {
                reply["scope"] = Value::String("NATIVE_VIRTUAL_VIEW_DECLARATION".into());
                reply["reference_strength"] = Value::String("OPAQUE_VIEW_NOT_EVALUATED".into());
                reply["physical_availability"] = Value::String("NOT_EVALUATED".into());
            }
            Self::Alias { target } => {
                reply["scope"] = Value::String("NATIVE_VIRTUAL_ALIAS_DECLARATION".into());
                reply["target_binding_id"] = Value::String(target.clone());
            }
            Self::External {
                reference_id,
                strength,
            } => {
                reply["scope"] = Value::String("NATIVE_EXTERNAL_ASSET_DECLARATION".into());
                reply["external_data_ref_id"] = Value::String(reference_id.clone());
                reply["reference_strength"] = Value::String((*strength).into());
                reply["physical_availability"] = Value::String("NOT_EVALUATED".into());
                reply["expiry"] = Value::String("NOT_EVALUATED".into());
            }
        }
        reply["record"] = record;
        reply["receipt"] = receipt;
        reply
    }
}

impl AssetDeclarationProposal {
    pub fn incarnation(&self) -> &str {
        &self.incarnation
    }
    pub fn members(&self) -> impl Iterator<Item = (&str, &Value)> {
        self.members
            .iter()
            .map(|(id, record)| (id.as_str(), record))
    }
    pub fn original_receipt(&self) -> Option<&Value> {
        self.receipt.as_ref()
    }
    pub fn into_reply(self, receipt: Value) -> Result<Value, Error> {
        let [_, _, _, (intent, record)] = self.members;
        let error = self.reply.receipt_error();
        exact_fields(
            receipt.as_object().ok_or(error)?,
            &[
                "intent_id",
                "record_id",
                "incarnation",
                "owner_generation",
                "committed_sequence",
            ],
        )
        .map_err(|_| error)?;
        if receipt["intent_id"] != intent
            || receipt["record_id"] != record["record_id"]
            || receipt["incarnation"] != self.incarnation
            || ["owner_generation", "committed_sequence"]
                .iter()
                .any(|field| {
                    receipt[*field]
                        .as_str()
                        .and_then(|n| n.parse::<u64>().ok())
                        .is_none_or(|n| n == 0)
                })
        {
            return Err(error);
        }
        Ok(self.reply.render(record, receipt))
    }
}

fn child(intent: &str, role: &str) -> String {
    let digest = identity::blob_digest(format!("virtual-alias-v1\0{intent}\0{role}").as_bytes());
    format!("command:r128:{}", &digest[7..39])
}

fn registration_at_cut(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    intent: &str,
    record: &Value,
) -> Result<Option<Value>, Error> {
    let id = record["record_id"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?;
    let request = context_request_digest("register_asset_record", id, p)?;
    let Some(receipt) = lookup(c, intent, &request, p)? else {
        return Ok(None);
    };
    let sequence = receipt["committed_sequence"]
        .as_str()
        .and_then(|n| n.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if sequence > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let bytes = canonical(&receipt, p)?;
    let valid: bool=c.query_row("SELECT i.operation='register_asset_record' AND f.kind='ASSET_RECORD_REGISTERED' AND f.entity_id=?2 AND f.canonical_body=?3 AND f.body_digest=?4 AND f.incarnation=?5 AND f.owner_generation BETWEEN 1 AND ?6 FROM intents i JOIN facts f ON f.sequence=i.committed_sequence WHERE i.intent_id=?1",params![intent,id,bytes,identity::blob_digest(&bytes),owner.incarnation,owner.generation],|row|row.get(0)).map_err(db_error)?;
    if !valid || receipt["record_id"] != id {
        return Err(Error("CORRUPT_STORE"));
    }
    let registered = assets::registered_view(c, p, owner, cut, id)?;
    if *registered != *record {
        return Err(Error("CORRUPT_STORE"));
    }
    // This member is byte-identical to our constructed record. Each caller
    // verifies its existing prerequisites before construction. Final replay also
    // checks all four births below, even if a child command row is absent;
    // repeated typed reconstruction adds no reference or birth proof.
    Ok(Some(receipt))
}

impl Snapshot<'_> {
    /// Prepare exact immutable members and preflight known receipt conflicts at
    /// this cut. The returned data is not a writer permit or an atomic group.
    pub fn virtual_alias_proposal(
        &self,
        intent: &str,
        input: &Value,
    ) -> Result<VirtualAliasProposal, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            valid_intent(intent)?;
            read_operation::copy_value(&self.connection, self.profile, input, 0)?;
            let request = asset::VirtualAliasRequest::parse(input, self.profile.limits)?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .into(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|n| n.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let target = assets::prepared_record(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &request.target_binding_id,
            )?;
            let parsed = asset::parse_record(&target, self.profile.limits)?;
            assets::validate_closure(&self.connection, self.profile, &owner, self.cut, &parsed)?;
            let AssetPayload::Binding(target) = parsed else {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            };
            let target_definition = assets::registered_view(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &target.asset_definition_id,
            )?;
            let space = target_definition["payload"]["partition_space_id"]
                .as_str()
                .map(str::to_owned);
            if space.as_deref()
                != target
                    .partition
                    .as_ref()
                    .map(|part| part.space_revision_id.as_str())
            {
                return Err(Error("ASSET_PARTITION_MISMATCH"));
            }
            let key = AssetPayload::Key(request.key).record(self.profile.limits)?;
            let key_id = key["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let definition = AssetPayload::Definition(AssetDefinition {
                asset_key_id: key_id.clone(),
                revision: "1".into(),
                kind: AssetKind::Virtual,
                description: "Native exact-binding alias".into(),
                owners: vec![],
                tags: BTreeMap::from([(
                    "alias_target_binding".into(),
                    request.target_binding_id.clone(),
                )]),
                partition_space_id: space,
                inputs: vec![AssetInput {
                    name: "target".into(),
                    asset_key_id: target.asset_key_id,
                }],
                producer_names: vec![],
                check_contract_ids: vec![],
                automation_policy_id: None,
                publication_scope: target.scope.name.clone(),
            })
            .record(self.profile.limits)?;
            let definition_id = definition["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let virtual_definition = AssetPayload::Virtual(VirtualDefinition {
                asset_key_id: key_id.clone(),
                asset_definition_id: definition_id.clone(),
                scope: target.scope.clone(),
                meaning: VirtualMeaning::Alias {
                    asset_binding_id: request.target_binding_id.clone(),
                },
            })
            .record(self.profile.limits)?;
            let binding = AssetPayload::Binding(AssetBinding {
                asset_key_id: key_id,
                asset_definition_id: definition_id,
                scope: target.scope,
                partition: target.partition,
                target: AssetTarget::Virtual {
                    virtual_definition_id: virtual_definition["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?
                        .into(),
                },
            })
            .record(self.profile.limits)?;
            let members = [
                (child(intent, "key"), key),
                (child(intent, "definition"), definition),
                (child(intent, "virtual"), virtual_definition),
                (intent.to_owned(), binding),
            ];
            self.prepare_asset_declaration(
                owner,
                members,
                DeclarationReply::Alias {
                    target: request.target_binding_id,
                },
            )
        })();
        operation.finish(&self.connection, result)
    }

    pub(super) fn prepare_asset_declaration(
        &self,
        owner: OwnerStamp,
        mut members: [(String, Value); 4],
        reply: DeclarationReply,
    ) -> Result<AssetDeclarationProposal, Error> {
        let intent = &members[3].0;
        let mut receipt = None;
        let mut ids = std::collections::BTreeSet::new();
        let mut verified = [false; 4];
        for (index, (id, record)) in members.iter().enumerate() {
            // The fixed derivation still scales with key/scope/coordinate
            // bytes. Bill each resulting canonical record before it can
            // escape the preparation operation or reach a writer.
            read_operation::step(&self.connection, canonical(record, self.profile)?.len())?;
            if !ids.insert(id) {
                return Err(Error("INTENT_COLLISION"));
            }
            let prior =
                registration_at_cut(&self.connection, self.profile, &owner, self.cut, id, record)?;
            verified[index] = prior.is_some();
            if index == 3 {
                receipt = prior;
            }
        }
        if receipt.is_some() {
            // A final receipt can coexist with missing child command rows.
            // Every member still needs its own valid registered birth,
            // including births established by ordinary alternative intents.
            for (index, (_, record)) in members.iter().enumerate() {
                // The completed same-cut registration check above already
                // authenticated this immutable member's receipt, birth and bytes.
                // Missing child intents still require the independent birth path.
                if verified[index] {
                    continue;
                }
                let registered = assets::registered_view(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    record["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?,
                )?;
                if *registered != *record {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
        }
        // Admit the final acknowledgement before any writer opens. Counter
        // widths conservatively cover all later owner/sequence increments.
        let replay = receipt.is_some();
        let bound = receipt.take().unwrap_or_else(|| object!({"intent_id":intent,"record_id":members[3].1["record_id"],"incarnation":owner.incarnation,"owner_generation":u64::MAX.to_string(),"committed_sequence":u64::MAX.to_string()}));
        // Move the private validated member through the exact full-reply sizing
        // projection and restore it. Do not reconstruct a discarded record tree.
        // Retain admission for the later caller's owned receipt boundary.
        read_operation::copy_value(&self.connection, self.profile, &bound, 0)?;
        let record = std::mem::take(&mut members[3].1);
        let mut projected = reply.render(record, bound);
        read_operation::response(self.profile, &projected)?;
        members[3].1 = projected["record"].take();
        if replay {
            receipt = Some(projected["receipt"].take());
        }
        let proposal = AssetDeclarationProposal {
            incarnation: owner.incarnation,
            reply,
            members,
            receipt,
        };
        Ok(proposal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn profile() -> OperationalProfile {
        flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap()
    }

    fn external(store: &mut Store<'_>) -> String {
        let scope = object!({"name":["local"],"account_scope":"local","resource_scope":"local"});
        let payloads = [
            (
                "asset_key",
                object!({"namespace":"test","path":["external"]}),
            ),
            (
                "external_data_ref",
                object!({"namespace":"test","account_scope":"local","resource_scope":"local","locator":"https://example.invalid/source","read_binding":"LOCATION_ONLY","version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"1","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null}),
            ),
        ];
        let mut ids = Vec::new();
        for (index, (kind, payload)) in payloads.into_iter().enumerate() {
            let record = AssetPayload::parse(kind, &payload, store.profile.limits)
                .unwrap()
                .record(store.profile.limits)
                .unwrap();
            store
                .register_asset_record(
                    &store.stamp(),
                    &format!("command:r128:{:032x}", index + 10),
                    &record,
                )
                .unwrap();
            ids.push(record["record_id"].as_str().unwrap().to_owned());
        }
        let definition = AssetPayload::parse("asset_definition", &object!({"asset_key_id":ids[0],"revision":"1","kind":"EXTERNAL","description":"","owners":[],"tags":{},"partition_space_id":null,"inputs":[],"producer_names":[],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["local"]}), store.profile.limits).unwrap().record(store.profile.limits).unwrap();
        store
            .register_asset_record(
                &store.stamp(),
                "command:r128:00000000000000000000000000000012",
                &definition,
            )
            .unwrap();
        let binding = AssetPayload::parse("asset_binding", &object!({"asset_key_id":ids[0],"asset_definition_id":definition["record_id"],"scope":scope,"partition":null,"target":{"kind":"EXTERNAL","external_data_ref_id":ids[1]}}), store.profile.limits).unwrap().record(store.profile.limits).unwrap();
        store
            .register_asset_record(
                &store.stamp(),
                "command:r128:00000000000000000000000000000013",
                &binding,
            )
            .unwrap();
        binding["record_id"].as_str().unwrap().into()
    }

    #[test]
    fn alias_proposal_retains_cut_work_deadline_reply_and_receipt_guards() {
        let p = profile();
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .canonicalize()
            .unwrap()
            .join(format!("alias-guards-{}", event_id("command").unwrap()));
        initialize(&path, "command:r128:00000000000000000000000000000001", &p).unwrap();
        {
            let mut store = Store::open(&path, &p).unwrap();
            let old = Snapshot::open(&path, &p).unwrap();
            let target = external(&mut store);
            let input =
                object!({"key":{"namespace":"test","path":["alias"]},"target_binding_id":target});
            let intent = "command:r128:00000000000000000000000000000020";
            assert!(matches!(
                old.virtual_alias_proposal(intent, &input),
                Err(Error("CONTEXT_NOT_AT_CUT"))
            ));
            let snapshot = Snapshot::open(&path, &p).unwrap();
            let before = state(&store.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            let work = read_operation::remaining_work(&snapshot.connection);
            let proposal = snapshot.virtual_alias_proposal(intent, &input).unwrap();
            let cost = work - read_operation::remaining_work(&snapshot.connection);
            operation.finish(&snapshot.connection, Ok(())).unwrap();
            assert!(cost > 0);
            for left in [cost, cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&snapshot.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&snapshot.connection, work - left).unwrap();
                let result = snapshot.virtual_alias_proposal(intent, &input);
                assert_eq!(result.is_ok(), left == cost);
                if left != cost {
                    assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
                }
                assert_eq!(
                    operation.finish(&snapshot.connection, result).is_ok(),
                    left == cost
                );
                assert_eq!(state(&store.connection).unwrap(), before);
            }
            assert!(snapshot.virtual_alias_proposal(intent, &input).is_ok());
            let mut expired = Snapshot::open(&path, &p).unwrap();
            expired.opened_at = Instant::now()
                - Duration::from_millis(p.limit("reader_lifetime_ms").unwrap() as u64 + 1);
            assert!(matches!(
                expired.virtual_alias_proposal(intent, &input),
                Err(Error("ARTIFACT_DEADLINE"))
            ));
            let mut receipt = None;
            for (id, record) in proposal.members() {
                receipt = Some(
                    store
                        .register_asset_record(&store.stamp(), id, record)
                        .unwrap(),
                );
            }
            let receipt = receipt.unwrap();
            let reply = proposal.into_reply(receipt.clone()).unwrap();
            let mut exact = profile();
            exact.query_bytes = canonical(&reply, &p).unwrap().len();
            let replay = Snapshot::open(&path, &exact)
                .unwrap()
                .virtual_alias_proposal(intent, &input)
                .unwrap();
            assert_eq!(replay.into_reply(receipt.clone()).unwrap(), reply);
            exact.query_bytes -= 1;
            assert!(matches!(
                Snapshot::open(&path, &exact)
                    .unwrap()
                    .virtual_alias_proposal(intent, &input),
                Err(Error("RESOURCE_LIMIT"))
            ));
            let snapshot = Snapshot::open(&path, &p).unwrap();
            for (field, value) in [
                ("intent_id", Value::String("wrong".into())),
                ("record_id", Value::Null),
                ("incarnation", Value::String("wrong".into())),
                ("owner_generation", Value::String("0".into())),
                ("committed_sequence", Value::String("invalid".into())),
            ] {
                let mut invalid = receipt.clone();
                invalid[field] = value;
                assert_eq!(
                    snapshot
                        .virtual_alias_proposal(intent, &input)
                        .unwrap()
                        .into_reply(invalid),
                    Err(Error("ALIAS_RECEIPT_MISMATCH"))
                );
            }
        }
        std::fs::remove_dir_all(path).unwrap();
    }
}
