//! Independent full-value checks over exact registered native materializations.
//! The existing fenced immutable registry records both failures and passes.
use super::*;
use flow_model::{
    asset::AssetPayload,
    check::{CheckEvidence, CheckSubject, EvaluationContext, Verdict},
    publication_policy::output_schema_check::{self, Declaration},
};
use std::{cell::OnceCell, collections::BTreeMap};

// The reviewed callable overlay changed a hashed input, not the legacy check
// semantics. Only this exact successor may rederive the monthly-base stamp.
const MONTHLY_LEGACY: &str =
    "fingerprint:sha256:ae4d3b5534e40ca40518ab1acc6c34026aec143e34149addc57aadc8d819aa7c";
const COMBINED_LEGACY: &str =
    "fingerprint:sha256:4018a7869121c6599ef38ee6a3dcc355f71d72128991536fda8f5d54d5c8b187";

fn recognizes_retained_stamp(current: &str, recorded: &str) -> bool {
    recorded == current || (current == COMBINED_LEGACY && recorded == MONTHLY_LEGACY)
}

struct RetainedStamp<'a>(&'a str);

enum Evaluator {
    Legacy(String),
    WithOutputSchema(String),
}

/// One lazy selection for a single workspace operation. Resolve it at the
/// existing stamp gate rather than ahead of subject and provenance admission.
#[derive(Default)]
pub(super) struct EvaluatorSelection(OnceCell<Evaluator>);

impl EvaluatorSelection {
    fn get(&self, c: &Connection, p: &OperationalProfile) -> Result<&Evaluator, Error> {
        if let Some(evaluator) = self.0.get() {
            return Ok(evaluator);
        }
        let evaluator = if schema_enabled(c, p)? {
            Evaluator::WithOutputSchema(flow_core::output_schema_check::implementation_id(
                p.limits,
            )?)
        } else {
            Evaluator::Legacy(flow_core::check::implementation_id(p.limits)?)
        };
        Ok(self.0.get_or_init(|| evaluator))
    }

    pub(super) fn implementation_id(
        &self,
        c: &Connection,
        p: &OperationalProfile,
    ) -> Result<&str, Error> {
        Ok(match self.get(c, p)? {
            Evaluator::Legacy(id) | Evaluator::WithOutputSchema(id) => id,
        })
    }

    fn recognize<'a>(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        recorded: &'a str,
    ) -> Result<RetainedStamp<'a>, Error> {
        let recognized = match self.get(c, p)? {
            Evaluator::Legacy(current) => recognizes_retained_stamp(current, recorded),
            Evaluator::WithOutputSchema(current) => recorded == current,
        };
        if !recognized {
            return Err(Error("UNSUPPORTED_CHECK_IMPLEMENTATION"));
        }
        Ok(RetainedStamp(recorded))
    }

    // A validation without required checks has no evidence to carry its stamp.
    pub(super) fn validate_retained_implementation(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        recorded: &str,
    ) -> Result<(), Error> {
        self.recognize(c, p, recorded).map(|_| ())
    }
}

/// The caller has already authenticated and rederived this evidence. The
/// validation must still carry its literal stamp, not an equivalent stamp.
pub(super) fn require_bound_pass(
    evidence: &CheckEvidence,
    contract_id: &str,
    subjects: &BTreeMap<String, CheckSubject>,
    context: &EvaluationContext,
    validation_stamp: &str,
) -> Result<(), Error> {
    if evidence.contract_id != contract_id
        || evidence.subjects != *subjects
        || evidence.context != *context
        || evidence.implementation_id != validation_stamp
    {
        return Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"));
    }
    if evidence.verdict != Verdict::Pass {
        return Err(Error("REQUIRED_CHECK_NOT_PASS"));
    }
    Ok(())
}

pub(super) fn contract(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<Declaration, Error> {
    let record = context_records::read(c, p, owner, cut, id, context_records::Kind::CheckContract)?;
    Declaration::parse(&record["payload"], p.limits)
}

fn schema_enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    expansion_families::capability(c, p, crate::storage_format::OUTPUT_SCHEMA_CHECKS)
}

pub(super) fn validate_contract(
    c: &Connection,
    p: &OperationalProfile,
    record: &Value,
) -> Result<(), Error> {
    output_schema_check::validate_record(record, p.limits)?;
    if output_schema_check::is_schema_contract(record) && !schema_enabled(c, p)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn derive(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    contract_id: &str,
    subject_ids: &BTreeMap<String, String>,
    context: EvaluationContext,
    selection: &EvaluatorSelection,
) -> Result<CheckEvidence, Error> {
    derive_in_context(
        c,
        p,
        owner,
        contract_id,
        subject_ids,
        context,
        Stamp::Fresh(selection),
    )
}

enum Stamp<'a> {
    Fresh(&'a EvaluatorSelection),
    Retained(RetainedStamp<'a>),
}

fn derive_in_context(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    contract_id: &str,
    subject_ids: &BTreeMap<String, String>,
    context: EvaluationContext,
    stamp: Stamp<'_>,
) -> Result<CheckEvidence, Error> {
    let cut = context
        .read_cut
        .parse::<i64>()
        .map_err(|_| Error("INVALID_CHECK_CONTEXT"))?;
    if context.profile_id != p.profile_id {
        return Err(Error("PROFILE_CONFLICT"));
    }
    let declared = contract(c, p, owner, cut, contract_id)?;
    if subject_ids.keys().ne(declared.subjects()) {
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
        implementation_id: match stamp {
            Stamp::Retained(stamp) => stamp.0.to_owned(),
            Stamp::Fresh(selection) => selection.implementation_id(c, p)?.to_owned(),
        },
        subjects,
        context,
        sampling: "FULL".to_owned(),
        verdict: match &declared {
            Declaration::Legacy(contract) => {
                flow_core::check::evaluate(contract, &results, p.limits)?
            }
            Declaration::OutputSchema(schema) => {
                read_operation::step(c, schema.fields().len())?;
                let result = results
                    .values()
                    .next()
                    .ok_or(Error("INVALID_CHECK_SUBJECTS"))?;
                flow_core::output_schema_check::evaluate(schema, result, p.limits)?
            }
        },
    })
}

pub(super) fn validate_evidence(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    record: &Value,
) -> Result<(), Error> {
    validate_evidence_with_selection(c, p, owner, cut, record, &EvaluatorSelection::default())
}

pub(super) fn validate_evidence_with_selection(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    record: &Value,
    selection: &EvaluatorSelection,
) -> Result<(), Error> {
    flow_model::check::validate_record(record, p.limits)?;
    let evidence = CheckEvidence::parse(&record["payload"], p.limits)?;
    let stamp = selection.recognize(c, p, &evidence.implementation_id)?;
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
    if derive_in_context(
        c,
        p,
        owner,
        &evidence.contract_id,
        &ids,
        evidence.context.clone(),
        Stamp::Retained(stamp),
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
            output_schema_check::validate_record(record, self.profile.limits)?;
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
                &EvaluatorSelection::default(),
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

#[cfg(test)]
mod tests {
    use super::*;

    const OTHER: &str =
        "fingerprint:sha256:0123456789012345678901234567890123456789012345678901234567890123";

    #[test]
    fn retained_alias_is_directional_and_exact() {
        assert!(recognizes_retained_stamp(COMBINED_LEGACY, MONTHLY_LEGACY));
        assert!(recognizes_retained_stamp(COMBINED_LEGACY, COMBINED_LEGACY));
        assert!(!recognizes_retained_stamp(COMBINED_LEGACY, OTHER));
        assert!(!recognizes_retained_stamp(OTHER, MONTHLY_LEGACY));
        assert!(!recognizes_retained_stamp(OTHER, COMBINED_LEGACY));
        assert!(!recognizes_retained_stamp(MONTHLY_LEGACY, COMBINED_LEGACY));
        assert!(recognizes_retained_stamp(OTHER, OTHER));
    }

    #[test]
    #[ignore = "requires the private exact-A writer fixture and profile"]
    fn retained_gates_with_native_history() {
        let path = std::env::var("FLOW_RETAINED_CHECK_WORKSPACE").unwrap();
        let id = std::env::var("FLOW_RETAINED_CHECK_ID").unwrap();
        let profile_path = std::env::var("FLOW_RETAINED_CHECK_PROFILE").unwrap();
        let profile =
            flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
        assert_eq!(
            flow_core::check::implementation_id(profile.limits).unwrap(),
            COMBINED_LEGACY
        );
        let snapshot = Snapshot::open(std::path::Path::new(&path), &profile).unwrap();
        let record = snapshot.check_record(&id).unwrap();
        let evidence = CheckEvidence::parse(&record["record"]["payload"], profile.limits).unwrap();
        assert_eq!(evidence.implementation_id, MONTHLY_LEGACY);
        assert_eq!(evidence.verdict, Verdict::Pass);

        let selection = EvaluatorSelection::default();
        let validate_stamp = |stamp| {
            selection.validate_retained_implementation(&snapshot.connection, &profile, stamp)
        };
        // Same late implementation gate used for empty-requirement validation.
        assert_eq!(
            validate_stamp(OTHER),
            Err(Error("UNSUPPORTED_CHECK_IMPLEMENTATION"))
        );
        validate_stamp(MONTHLY_LEGACY).unwrap();
        validate_stamp(COMBINED_LEGACY).unwrap();
        let bound_pass = |stamp| {
            require_bound_pass(
                &evidence,
                &evidence.contract_id,
                &evidence.subjects,
                &evidence.context,
                stamp,
            )
        };
        bound_pass(MONTHLY_LEGACY).unwrap();
        assert_eq!(
            bound_pass(COMBINED_LEGACY),
            Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"))
        );

        let header = snapshot.summary_fields().unwrap();
        let owner = OwnerStamp {
            incarnation: header["incarnation"].as_str().unwrap().into(),
            generation: header["generation"].as_str().unwrap().parse().unwrap(),
        };
        // Isolate the evaluator gate. The malformed candidate bodies exist
        // only in memory, never in a workspace, journal or public request.
        let validate = |body: CheckEvidence| {
            let operation = snapshot.read_operation().unwrap();
            let result = validate_evidence(
                &snapshot.connection,
                &profile,
                &owner,
                snapshot.cut,
                &body.record(profile.limits).unwrap(),
            );
            operation.finish(&snapshot.connection, result)
        };
        validate(evidence.clone()).unwrap();
        let mut unknown = evidence.clone();
        unknown.implementation_id = OTHER.into();
        assert_eq!(
            validate(unknown),
            Err(Error("UNSUPPORTED_CHECK_IMPLEMENTATION"))
        );
        let mut wrong_verdict = evidence.clone();
        wrong_verdict.verdict = Verdict::Fail;
        assert_eq!(
            validate(wrong_verdict),
            Err(Error("CHECK_EVIDENCE_PROVENANCE_MISMATCH"))
        );
        let mut wrong_result = evidence;
        wrong_result.subjects.get_mut("data").unwrap().result_id =
            format!("result:sha256:{}", "0".repeat(64));
        assert_eq!(
            validate(wrong_result),
            Err(Error("CHECK_EVIDENCE_PROVENANCE_MISMATCH"))
        );
    }

    #[test]
    #[ignore = "requires a private V3 native writer fixture and a PASS check"]
    fn opted_in_gates_with_native_history() {
        let path = std::env::var("FLOW_SCHEMA_CHECK_WORKSPACE").unwrap();
        let id = std::env::var("FLOW_SCHEMA_CHECK_ID").unwrap();
        let profile_path = std::env::var("FLOW_RETAINED_CHECK_PROFILE").unwrap();
        let profile =
            flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
        let snapshot = Snapshot::open(std::path::Path::new(&path), &profile).unwrap();
        let record = snapshot.check_record(&id).unwrap();
        let evidence = CheckEvidence::parse(&record["record"]["payload"], profile.limits).unwrap();
        assert_eq!(evidence.verdict, Verdict::Pass);
        let selection = EvaluatorSelection::default();
        let c = &snapshot.connection;
        let header = snapshot.summary_fields().unwrap();
        let owner = OwnerStamp {
            incarnation: header["incarnation"].as_str().unwrap().into(),
            generation: header["generation"].as_str().unwrap().parse().unwrap(),
        };
        let operation = snapshot.read_operation().unwrap();
        let stamp = selection.implementation_id(c, &profile).unwrap();
        assert_eq!(
            stamp,
            flow_core::output_schema_check::implementation_id(profile.limits).unwrap()
        );
        assert_eq!(stamp, evidence.implementation_id);
        selection
            .validate_retained_implementation(c, &profile, stamp)
            .unwrap();
        let validate = |body: &CheckEvidence| {
            validate_evidence_with_selection(
                c,
                &profile,
                &owner,
                snapshot.cut,
                &body.record(profile.limits).unwrap(),
                &selection,
            )
        };
        validate(&evidence).unwrap();
        for refused in [
            MONTHLY_LEGACY,
            COMBINED_LEGACY,
            OTHER,
            "fingerprint:sha256:df180c512e6f31b4d139ad7acffa5d1bbcbe9c69b6dcdebc42c16c4afbd5b489",
            "fingerprint:sha256:086880fbafba15ba292cd33f9481b948d45cd3762a27a83404b53aa31eaf3a3f",
        ] {
            assert_eq!(
                selection.validate_retained_implementation(c, &profile, refused),
                Err(Error("UNSUPPORTED_CHECK_IMPLEMENTATION"))
            );
            let mut alternative = evidence.clone();
            alternative.implementation_id = refused.into();
            assert_eq!(
                validate(&alternative),
                Err(Error("UNSUPPORTED_CHECK_IMPLEMENTATION"))
            );
        }

        // Isolate the exact, late acceptance gate from earlier provenance,
        // parent, journal and codec checks. None of these inputs are written.
        let eligible = |body: &CheckEvidence| {
            require_bound_pass(
                body,
                &evidence.contract_id,
                &evidence.subjects,
                &evidence.context,
                stamp,
            )
        };
        eligible(&evidence).unwrap();
        for verdict in [Verdict::Fail, Verdict::Error, Verdict::NotRun] {
            let mut alternative = evidence.clone();
            alternative.verdict = verdict;
            assert_eq!(
                eligible(&alternative),
                Err(Error("REQUIRED_CHECK_NOT_PASS"))
            );
        }
        for change in [
            "revision",
            "materialization",
            "result",
            "cut",
            "clock",
            "profile",
            "stamp",
        ] {
            let mut alternative = evidence.clone();
            match change {
                "revision" => {
                    alternative.contract_id = format!("contract:sha256:{}", "0".repeat(64))
                }
                "materialization" => {
                    alternative
                        .subjects
                        .values_mut()
                        .next()
                        .unwrap()
                        .materialization_id = format!("materialization:sha256:{}", "0".repeat(64))
                }
                "result" => {
                    alternative.subjects.values_mut().next().unwrap().result_id =
                        format!("result:sha256:{}", "0".repeat(64))
                }
                "cut" => alternative.context.read_cut = "0".into(),
                "clock" => alternative.context.evaluated_at_ms = "0".into(),
                "profile" => alternative.context.profile_id = "other".into(),
                "stamp" => alternative.implementation_id = COMBINED_LEGACY.into(),
                _ => unreachable!(),
            }
            assert_eq!(
                eligible(&alternative),
                Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH")),
                "{change}"
            );
        }
        operation.finish(c, Ok(())).unwrap();
    }
}
