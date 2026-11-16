//! Pure full-value predicates and exact evidence eligibility. No I/O or clock.
use flow_model::{
    Error, Limits,
    check::{CheckContract, CheckEvidence, CheckSubject, Predicate, Verdict},
    identity, value,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Bind this deterministic evaluator and its model contract, not a provider PASS.
/// This is source provenance, not a promise of cross-build reuse compatibility.
pub fn implementation_id(limits: Limits) -> Result<String, Error> {
    identity::content_id(
        "fingerprint",
        &json!({"kind":"native-full-value-check-v1",
            "evaluator":identity::blob_digest(include_bytes!("check.rs")),
            "dependency_lock":identity::blob_digest(include_bytes!("../../../Cargo.lock")),
        "contract":identity::blob_digest(include_bytes!("../../flow-model/src/check.rs")),
        "value":identity::blob_digest(include_bytes!("../../flow-model/src/value.rs")),
        "identity":identity::blob_digest(include_bytes!("../../flow-model/src/identity.rs")),
        "limits":identity::blob_digest(include_bytes!("../../flow-model/src/lib.rs")),
        "references":identity::blob_digest(include_bytes!("../../flow-model/src/asset.rs")),
        "unsigned":identity::blob_digest(include_bytes!("../../flow-model/src/worker.rs"))}),
        limits,
    )
}

pub fn evaluate(
    contract: &CheckContract,
    subjects: &BTreeMap<String, Value>,
    limits: Limits,
) -> Result<Verdict, Error> {
    contract.validate(limits)?;
    if subjects.keys().ne(contract.subjects.iter()) {
        return Err(Error("CHECK_SUBJECT_MISMATCH"));
    }
    identity::canonical(
        &serde_json::to_value(subjects).map_err(|_| Error("INVALID_CHECK_SUBJECTS"))?,
        limits,
    )?;
    for result in subjects.values() {
        flow_model::check::validate_result(result, limits)?;
    }
    // Unsupported codec/type is ERROR, never an inferred PASS or data mismatch.
    if subjects.values().any(|result| {
        result["payload"]["codec"] != "json"
            || result["payload"]["codec_version"] != "1"
            || !result["payload"]["blob_digest"].is_null()
            || !result["payload"]["schema_id"].is_null()
    }) {
        return Ok(Verdict::Error);
    }
    let mut values = BTreeMap::new();
    for (name, result) in subjects {
        value::validate(&result["payload"]["value"], limits)?;
        values.insert(name.as_str(), &result["payload"]["value"]);
    }
    let matches = match &contract.predicate {
        Predicate::ValueEquals { subject, expected } => values[subject.as_str()] == expected,
        Predicate::SubjectsEqual { left, right } => values[left.as_str()] == values[right.as_str()],
        Predicate::ValueTag { subject, tag } => values[subject.as_str()]["tag"] == *tag,
        Predicate::IntegerSumAtMost {
            left,
            right,
            maximum,
        } => {
            let left = values[left.as_str()];
            let right = values[right.as_str()];
            if left["tag"] != "int" || right["tag"] != "int" {
                return Ok(Verdict::Error);
            }
            let left = left["decimal"]
                .as_str()
                .ok_or(Error("INVALID_CHECK_RESULT"))?;
            let right = right["decimal"]
                .as_str()
                .ok_or(Error("INVALID_CHECK_RESULT"))?;
            Decimal::parse(left)
                .add(&Decimal::parse(right))
                .compare(&Decimal::parse(maximum))
                != std::cmp::Ordering::Greater
        }
    };
    Ok(if matches {
        Verdict::Pass
    } else {
        Verdict::Fail
    })
}

/// Every named subject matters, including secondary subjects. Callers supply the
/// required contract and context; evidence cannot choose its own acceptance rule.
pub fn require_exact_pass(
    evidence: &CheckEvidence,
    contract_id: &str,
    subjects: &BTreeMap<String, CheckSubject>,
    context: &flow_model::check::EvaluationContext,
    limits: Limits,
) -> Result<(), Error> {
    evidence.validate(limits)?;
    if evidence.contract_id != contract_id
        || evidence.subjects != *subjects
        || evidence.context != *context
        || evidence.implementation_id != implementation_id(limits)?
    {
        return Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"));
    }
    if evidence.verdict != Verdict::Pass {
        return Err(Error("REQUIRED_CHECK_NOT_PASS"));
    }
    Ok(())
}

/// Inputs have already passed the canonical typed-int validator. Arithmetic is
/// exact over that existing finite digit limit; a carry may need one extra
/// temporary digit, never an enlarged accepted input or a floating conversion.
struct Decimal {
    negative: bool,
    digits: Vec<u8>,
}
impl Decimal {
    fn parse(text: &str) -> Self {
        let (negative, text) = match text.strip_prefix('-') {
            Some(text) => (true, text),
            None => (false, text),
        };
        Self {
            negative,
            digits: text.bytes().rev().map(|byte| byte - b'0').collect(),
        }
    }
    fn magnitude(left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        left.len()
            .cmp(&right.len())
            .then_with(|| left.iter().rev().cmp(right.iter().rev()))
    }
    fn add(&self, other: &Self) -> Self {
        if self.negative == other.negative {
            let mut digits = Vec::new();
            let mut carry = 0;
            for index in 0..self.digits.len().max(other.digits.len()) {
                let sum = self.digits.get(index).copied().unwrap_or(0)
                    + other.digits.get(index).copied().unwrap_or(0)
                    + carry;
                digits.push(sum % 10);
                carry = sum / 10;
            }
            if carry != 0 {
                digits.push(carry);
            }
            return Self {
                negative: self.negative,
                digits,
            };
        }
        let (larger, smaller) = if Self::magnitude(&self.digits, &other.digits).is_lt() {
            (other, self)
        } else {
            (self, other)
        };
        let mut digits = Vec::new();
        let mut borrow = 0i16;
        for (index, digit) in larger.digits.iter().enumerate() {
            let mut difference = i16::from(*digit)
                - i16::from(smaller.digits.get(index).copied().unwrap_or(0))
                - borrow;
            if difference < 0 {
                difference += 10;
                borrow = 1;
            } else {
                borrow = 0;
            }
            digits.push(difference as u8);
        }
        while digits.len() > 1 && digits.last() == Some(&0) {
            digits.pop();
        }
        let zero = digits == [0];
        Self {
            negative: larger.negative && !zero,
            digits,
        }
    }
    fn compare(&self, other: &Self) -> std::cmp::Ordering {
        match (self.negative, other.negative) {
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (true, true) => Self::magnitude(&other.digits, &self.digits),
            (false, false) => Self::magnitude(&self.digits, &other.digits),
        }
    }
}
