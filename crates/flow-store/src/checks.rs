//! Independent full-value checks over exact registered native materializations.
//! The existing fenced immutable registry records both failures and passes.
use super::*;
use flow_model::{
    asset::AssetPayload,
    check::{CheckContract, CheckEvidence, CheckSubject, EvaluationContext},
};
use std::collections::BTreeMap;

fn contract(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<CheckContract, Error> {
    let record = context_records::read(c, p, owner, cut, id, context_records::Kind::CheckContract)?;
    CheckContract::parse(&record["payload"], p.limits)
}

pub(super) fn derive(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    contract_id: &str,
    subject_ids: &BTreeMap<String, String>,
    context: EvaluationContext,
) -> Result<CheckEvidence, Error> {
    let cut = context
        .read_cut
        .parse::<i64>()
        .map_err(|_| Error("INVALID_CHECK_CONTEXT"))?;
    if context.profile_id != p.profile_id {
        return Err(Error("PROFILE_CONFLICT"));
    }
    let declared = contract(c, p, owner, cut, contract_id)?;
    if subject_ids.keys().ne(declared.subjects.iter()) {
        return Err(Error("CHECK_SUBJECT_MISMATCH"));
    }
    let mut subjects = BTreeMap::new();
    let mut results = BTreeMap::new();
    let mut bytes = 0usize;
    for (name, id) in subject_ids {
        read_operation::step(c, 1)?;
        let record = context_records::read(
            c,
            p,
            owner,
            cut,
            id,
            context_records::Kind::Asset("materialization"),
        )?;
        let parsed = flow_model::asset::parse_record(&record, p.limits)?;
        assets::validate_closure(c, p, owner, cut, &parsed)?;
        let AssetPayload::Materialization(materialized) = parsed else {
            return Err(Error("INVALID_CHECK_SUBJECTS"));
        };
        let result = assets::native_result(c, p, cut, &materialized.result_id)?;
        bytes = bytes
            .checked_add(canonical(&record, p)?.len())
            .and_then(|n| n.checked_add(canonical(&result, p).ok()?.len()))
            .filter(|n| *n <= p.limits.bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        subjects.insert(
            name.clone(),
            CheckSubject {
                materialization_id: id.clone(),
                result_id: materialized.result_id,
            },
        );
        results.insert(name.clone(), result);
    }
    Ok(CheckEvidence {
        kind: flow_model::check::EVIDENCE_KIND.to_owned(),
        contract_id: contract_id.to_owned(),
        implementation_id: flow_core::check::implementation_id(p.limits)?,
        subjects,
        context,
        sampling: "FULL".to_owned(),
        verdict: flow_core::check::evaluate(&declared, &results, p.limits)?,
    })
}

pub(super) fn validate_evidence(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    record: &Value,
) -> Result<(), Error> {
    flow_model::check::validate_record(record, p.limits)?;
    let evidence = CheckEvidence::parse(&record["payload"], p.limits)?;
    if evidence.implementation_id != flow_core::check::implementation_id(p.limits)? {
        return Err(Error("UNSUPPORTED_CHECK_IMPLEMENTATION"));
    }
    let evaluated_cut = evidence
        .context
        .read_cut
        .parse::<i64>()
        .map_err(|_| Error("INVALID_CHECK_CONTEXT"))?;
    if evaluated_cut > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let ids = evidence
        .subjects
        .iter()
        .map(|(name, subject)| (name.clone(), subject.materialization_id.clone()))
        .collect();
    if derive(
        c,
        p,
        owner,
        &evidence.contract_id,
        &ids,
        evidence.context.clone(),
    )? != evidence
    {
        return Err(Error("CHECK_EVIDENCE_PROVENANCE_MISMATCH"));
    }
    Ok(())
}

impl Store<'_> {
    pub fn register_check_contract(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            flow_model::check::validate_record(record, self.profile.limits)?;
            if record["record_type"] != "contract" {
                return Err(Error("INVALID_CHECK_CONTRACT"));
            }
            self.register_context_record(expected, intent, record, "contract")
        })();
        operation.finish(&self.connection, result)
    }

    pub fn run_native_check(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        contract_id: &str,
        subject_ids: &BTreeMap<String, String>,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.run_native_check_inner(expected, intent, contract_id, subject_ids);
        operation.finish(&self.connection, result)
    }

    fn run_native_check_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        contract_id: &str,
        subject_ids: &BTreeMap<String, String>,
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        flow_model::asset::content_ref(contract_id, "contract")?;
        if subject_ids.len() > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // Bound constructed maps before cloning IDs or following references.
        canonical(
            &object!({"contract_id":contract_id,"subjects":subject_ids}),
            self.profile,
        )?;
        let cut = state(&self.connection)?["last_sequence"]
            .as_str()
            .and_then(|text| text.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let prior:Option<(String,Option<Vec<u8>>)> = self.connection.query_row(
            "SELECT operation,CASE WHEN length(receipt_body)<=?2 THEN receipt_body ELSE NULL END FROM intents WHERE intent_id=?1",
            params![intent,self.profile.limits.bytes as i64],|row|Ok((row.get(0)?,row.get(1)?)))
            .optional().map_err(db_error)?;
        let record = if let Some((operation, bytes)) = prior {
            if operation != "register_native_check_evidence" {
                return Err(Error("INTENT_COLLISION"));
            }
            let bytes = bytes.ok_or(Error("RESOURCE_LIMIT"))?;
            let receipt = json::parse(&bytes, self.profile.limits)?;
            let id = receipt["record_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let record = context_records::read(
                &self.connection,
                self.profile,
                &self.stamp,
                cut,
                id,
                context_records::Kind::CheckEvidence,
            )?;
            validate_evidence(&self.connection, self.profile, &self.stamp, cut, &record)?;
            let evidence = CheckEvidence::parse(&record["payload"], self.profile.limits)?;
            if evidence.contract_id != contract_id
                || evidence
                    .subjects
                    .iter()
                    .map(|(name, subject)| (name.clone(), subject.materialization_id.clone()))
                    .collect::<BTreeMap<_, _>>()
                    != *subject_ids
            {
                return Err(Error("INTENT_COLLISION"));
            }
            record.into_owned(&self.connection)?
        } else {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| Error("CLOCK_UNAVAILABLE"))?
                .as_millis();
            let context = EvaluationContext {
                profile_id: self.profile.profile_id.clone(),
                read_cut: cut.to_string(),
                evaluated_at_ms: now.to_string(),
            };
            derive(
                &self.connection,
                self.profile,
                &self.stamp,
                contract_id,
                subject_ids,
                context,
            )?
            .record(self.profile.limits)?
        };
        let receipt = self.register_context_record_with_reply(
            expected,
            intent,
            &record,
            "check",
            ContextReply::CheckEvidence,
        )?;
        native_context_reply("check", &record, &receipt, ContextReply::CheckEvidence)
            .ok_or(Error("CORRUPT_STORE"))
    }
}

impl Snapshot<'_> {
    pub fn check_record(&self, id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.check_record_inner(id);
        operation.finish(&self.connection, result)
    }

    fn check_record_inner(&self, id: &str) -> Result<Value, Error> {
        self.asset_reader_live()?;
        let header = self.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: header["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: header["generation"]
                .as_str()
                .and_then(|text| text.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let kind = if id.starts_with("contract:") {
            context_records::Kind::CheckContract
        } else {
            context_records::Kind::CheckEvidence
        };
        let record =
            context_records::read(&self.connection, self.profile, &owner, self.cut, id, kind)?;
        if id.starts_with("check:") {
            validate_evidence(&self.connection, self.profile, &owner, self.cut, &record).map_err(
                |error| {
                    if error == Error("UNSUPPORTED_CHECK_IMPLEMENTATION") {
                        error
                    } else {
                        Error("CORRUPT_STORE")
                    }
                },
            )?;
        }
        self.asset_reader_live()?;
        let mut data = object!({"read_cut":self.cut.to_string(),"publication":"NOT_PUBLISHED"});
        data["record"] = record.into_owned(&self.connection)?;
        read_operation::response(self.profile, &data)?;
        Ok(data)
    }
}
