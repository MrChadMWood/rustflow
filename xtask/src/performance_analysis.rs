//! Bounded exact math on declared inputs. Never approval or performance truth.
use crate::{
    evidence_io::{self, EvidenceRoot},
    performance,
    performance_probability::{self as probability, Bound},
};
use flow_model::{Error, Limits, identity, value::exact_fields};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::PathBuf,
    process::ExitCode,
};

pub fn manifest() -> Value {
    let files: &[(&str, &[u8])] = &[
        (
            "xtask/src/performance_analysis.rs",
            include_bytes!("performance_analysis.rs"),
        ),
        (
            "xtask/src/performance_probability.rs",
            include_bytes!("performance_probability.rs"),
        ),
        ("xtask/src/performance.rs", include_bytes!("performance.rs")),
        ("xtask/src/evidence_io.rs", include_bytes!("evidence_io.rs")),
        (
            "benchmarks/protocols/analysis-v1.md",
            include_bytes!("../../benchmarks/protocols/analysis-v1.md"),
        ),
    ];
    let references: Vec<_> = files
        .iter()
        .map(|(path, bytes)| {
            json!({"path":path,
        "sha256":&identity::blob_digest(bytes)[7..],"size_bytes":bytes.len()})
        })
        .collect();
    json!({"schema_version":1,"analysis_id":"B01_EXACT_ORDER_BOUNDS_V1",
        "artifact_kind":"ANALYSIS_SOURCE_MANIFEST_NOT_APPROVAL","source_files":references,
        "max_measurements":probability::MAX_SAMPLES,"probability_limbs":probability::LIMBS,
        "family_size":8,"familywise_alpha_numerator":1,"familywise_alpha_denominator":20,"local_risk_divisor":160})
}
fn artifact_identity() -> Result<String, Error> {
    let bytes = identity::canonical(
        &manifest(),
        Limits {
            bytes: evidence_io::JSON_CAP,
            depth: 32,
            nodes: 131072,
            integer_digits: 20,
        },
    )?;
    Ok(format!("analysis:{}", identity::blob_digest(&bytes)))
}
pub(crate) fn validate_artifact(
    root: &EvidenceRoot,
    reference: &Value,
    remaining: &mut usize,
) -> Result<(), Error> {
    let data = performance::json_reference(root, reference, remaining)?;
    if data != manifest() {
        return Err(Error("STALE_ANALYSIS_ARTIFACT"));
    }
    for file in data["source_files"]
        .as_array()
        .ok_or(Error("STALE_ANALYSIS_ARTIFACT"))?
    {
        performance::raw(root, file, remaining)?;
    }
    Ok(())
}
fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(
        value.as_object().ok_or(Error("INVALID_ANALYSIS_INPUT"))?,
        names,
    )
    .map_err(|_| Error("INVALID_ANALYSIS_INPUT"))
}
fn word(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("INVALID_ANALYSIS_INPUT"))
}
fn quantity(value: &Value) -> Result<u64, Error> {
    let value = word(value)?;
    if value.is_empty()
        || value.len() > 20
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(Error("INVALID_ANALYSIS_QUANTITY"));
    }
    value
        .parse()
        .map_err(|_| Error("INVALID_ANALYSIS_QUANTITY"))
}
fn proof(bound: &Bound) -> Value {
    json!({"rank":bound.rank,"coverage_numerator_hex":bound.coverage_numerator_hex,
        "coverage_denominator_hex":bound.coverage_denominator_hex,"target_confidence_numerator":159,"target_confidence_denominator":160})
}
#[derive(Clone, Copy)]
struct Pair {
    baseline: u64,
    candidate: u64,
}
impl Pair {
    fn value(self) -> Value {
        json!({"numerator":self.baseline.to_string(),"denominator":self.candidate.to_string()})
    }
    fn meets(self) -> bool {
        u128::from(self.baseline) >= 3 * u128::from(self.candidate)
    }
}

pub fn entry(args: Vec<OsString>) -> ExitCode {
    let mut args = args.into_iter();
    let (mut input, mut root) = (None, None);
    let (mut document, mut exploratory) = (false, false);
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--input") => &mut input,
            Some("--evidence-root") => &mut root,
            Some("--document-fixture") if !document => {
                document = true;
                continue;
            }
            Some("--exploratory") if !exploratory => {
                exploratory = true;
                continue;
            }
            _ => return usage(),
        };
        if slot.is_some() {
            return usage();
        }
        let Some(path) = args.next() else {
            return usage();
        };
        *slot = Some(PathBuf::from(path));
    }
    let (Some(input), Some(root)) = (input, root) else {
        return usage();
    };
    if document == exploratory {
        return usage();
    }
    let result = (|| {
        let bytes = evidence_io::read_bytes(&input, evidence_io::JSON_CAP)?;
        let input = evidence_io::parse(&bytes)?;
        let mut remaining = evidence_io::TOTAL_CAP
            .checked_sub(bytes.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut result = analyze(
            &input,
            &EvidenceRoot::open(&root)?,
            &mut remaining,
            document,
        )?;
        result["input_sha256"] = json!(&identity::blob_digest(&bytes)[7..]);
        Ok::<_, Error>(result)
    })();
    let (mut report, code) = match result {
        Ok(report) => (report, 0),
        Err(error) => (
            json!({"analysis_verdict":"INCONCLUSIVE","error":error.0}),
            1,
        ),
    };
    for key in [
        "performance_qualified",
        "confirmation_accepted",
        "b01_closed",
        "b02_closed",
        "assumptions_verified",
    ] {
        report[key] = json!(false);
    }
    report["scope"] = json!(if document {
        "DOCUMENT_FIXTURE_MATH_ONLY"
    } else {
        "EXPLORATORY_PILOT_MATH_ONLY"
    });
    println!("{report}");
    ExitCode::from(code)
}
fn usage() -> ExitCode {
    eprintln!(
        "usage: xtask performance analyze --input PATH --evidence-root PATH (--document-fixture | --exploratory)"
    );
    ExitCode::from(2)
}

fn analyze(
    input: &Value,
    root: &EvidenceRoot,
    remaining: &mut usize,
    document: bool,
) -> Result<Value, Error> {
    fields(
        input,
        &[
            "schema_version",
            "purpose",
            "synthetic",
            "metric",
            "warmup_trials",
            "measured_trials",
            "quantity_scope",
            "assumptions",
            "raw_sources",
            "samples",
        ],
    )?;
    if input["schema_version"] != 1
        || input["synthetic"] != document
        || input["purpose"]
            != if document {
                "DOCUMENT_FIXTURE"
            } else {
                "PILOT"
            }
    {
        return Err(Error("ANALYSIS_COHORT_NOT_EXPLORATORY"));
    }
    let metric = word(&input["metric"])?;
    let (unit, scope) = match metric {
        "startup" => ("ns", "PARENT_LAUNCH_TO_REAP_WALL_NS"),
        "planning" => ("ns", "END_TO_END_PLAN_WALL_NS"),
        "coordinator" | "mapping" => ("bytes", "COORDINATOR_PEAK_RSS_BYTES"),
        "handoff" => ("bytes", "PAIRED_COORDINATOR_PEAK_RSS_BYTES"),
        "distribution_native" | "distribution_web" => ("bytes", "COMPRESSED_DISTRIBUTION_BYTES"),
        "reuse_100_80" => ("ratio", "MATCHED_END_TO_END_PAIRED_NS"),
        _ => return Err(Error("UNKNOWN_ANALYSIS_METRIC")),
    };
    let budget = if metric == "reuse_100_80" {
        3
    } else {
        let direction = performance::METRICS
            .iter()
            .find(|row| row.0 == metric)
            .ok_or(Error("UNKNOWN_ANALYSIS_METRIC"))?;
        direction
            .2
            .checked_mul(if direction.4 == "ms" {
                1_000_000
            } else {
                1_048_576
            })
            .ok_or(Error("RESOURCE_LIMIT"))?
    };
    if input["quantity_scope"] != scope {
        return Err(Error("INVALID_QUANTITY_SCOPE"));
    }
    let warm = input["warmup_trials"]
        .as_u64()
        .filter(|n| *n <= 100)
        .ok_or(Error("UNSUPPORTED_ANALYSIS_COUNT"))?;
    let measured = input["measured_trials"]
        .as_u64()
        .filter(|n| *n > 0 && *n <= probability::MAX_SAMPLES as u64)
        .ok_or(Error("UNSUPPORTED_ANALYSIS_COUNT"))?;
    let assumptions = &input["assumptions"];
    fields(
        assumptions,
        &[
            "iid_stationary",
            "paired_randomized",
            "contracts_matched",
            "process_tree_accounted",
        ],
    )?;
    for key in [
        "iid_stationary",
        "paired_randomized",
        "contracts_matched",
        "process_tree_accounted",
    ] {
        if !assumptions[key].is_boolean() {
            return Err(Error("INVALID_ANALYSIS_ASSUMPTIONS"));
        }
    }
    let sources = input["raw_sources"]
        .as_array()
        .ok_or(Error("INVALID_ANALYSIS_INPUT"))?;
    if sources.is_empty() || sources.len() > 8 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for source in sources {
        performance::raw(root, source, remaining)?;
    }
    let samples = input["samples"]
        .as_array()
        .ok_or(Error("INVALID_ANALYSIS_INPUT"))?;
    if samples.len() as u64 != warm + measured {
        return Err(Error("INCOMPLETE_ANALYSIS_LEDGER"));
    }
    let mut seen = BTreeSet::new();
    let mut outcomes = BTreeMap::new();
    let mut values = Vec::new();
    let mut pairs = Vec::new();
    for sample in samples {
        fields(
            sample,
            &[
                "phase",
                "ordinal",
                "outcome",
                "invalidity_reason",
                "measurement",
            ],
        )?;
        let phase = word(&sample["phase"])?;
        let bound = match phase {
            "WARMUP" => warm,
            "MEASUREMENT" => measured,
            _ => return Err(Error("INVALID_ANALYSIS_SLOT")),
        };
        let ordinal = sample["ordinal"]
            .as_u64()
            .filter(|n| *n < bound)
            .ok_or(Error("INVALID_ANALYSIS_SLOT"))?;
        if !seen.insert((phase, ordinal)) {
            return Err(Error("DUPLICATE_ANALYSIS_SLOT"));
        }
        let outcome = word(&sample["outcome"])?;
        if ![
            "SUCCEEDED",
            "FAILED",
            "TIMED_OUT",
            "RESOURCE_LIMIT",
            "HARNESS_INVALID",
        ]
        .contains(&outcome)
        {
            return Err(Error("INVALID_ANALYSIS_OUTCOME"));
        }
        if outcome == "HARNESS_INVALID" {
            if ![
                "OBSERVER_FAULT",
                "MACHINE_BINDING_LOST",
                "BROKEN_CLOCK_PROBE",
            ]
            .contains(&word(&sample["invalidity_reason"])?)
            {
                return Err(Error("INVALID_HARNESS_EXCLUSION"));
            }
        } else if !sample["invalidity_reason"].is_null() {
            return Err(Error("INVALID_HARNESS_EXCLUSION"));
        }
        *outcomes.entry(outcome).or_insert(0_usize) += 1;
        let value = &sample["measurement"];
        if value.is_null() {
            if outcome == "SUCCEEDED" {
                return Err(Error("MISSING_ANALYSIS_QUANTITY"));
            }
            continue;
        }
        let mut scalar = None;
        let mut pair = None;
        if metric == "reuse_100_80" {
            fields(value, &["baseline_ns", "candidate_ns"])?;
            let data = Pair {
                baseline: quantity(&value["baseline_ns"])?,
                candidate: quantity(&value["candidate_ns"])?,
            };
            if data.baseline == 0 || data.candidate == 0 {
                return Err(Error("INVALID_ANALYSIS_QUANTITY"));
            }
            pair = Some(data);
        } else if metric == "handoff" {
            fields(value, &["small_bytes", "large_bytes"])?;
            scalar = Some(
                i128::from(quantity(&value["large_bytes"])?)
                    - i128::from(quantity(&value["small_bytes"])?),
            );
        } else {
            fields(value, &["value"])?;
            scalar = Some(i128::from(quantity(&value["value"])?));
        }
        if phase == "MEASUREMENT" && outcome == "SUCCEEDED" {
            if let Some(value) = scalar {
                values.push(value);
            }
            if let Some(value) = pair {
                pairs.push(value);
            }
        }
    }
    let mut result = json!({"analysis_identity":artifact_identity()?,"metric":metric,"quantity_scope":scope,
        "budget_value":budget.to_string(),"budget_unit":unit,"family_size":8,"local_risk_divisor":160,
        "retained_slots":seen.len(),"declared_outcomes":outcomes,"declared_assumptions":assumptions,
        "analysis_verdict":"INCONCLUSIVE","error":null});
    if ["FAILED", "TIMED_OUT", "RESOURCE_LIMIT"]
        .iter()
        .any(|key| outcomes.get(key).copied().unwrap_or(0) > 0)
    {
        result["analysis_verdict"] = json!("FAIL");
        result["reason"] = json!("PRODUCT_OUTCOME_RETAINED");
        return Ok(result);
    }
    if outcomes.get("HARNESS_INVALID").copied().unwrap_or(0) > 0 {
        result["reason"] = json!("HARNESS_INVALID_SLOT_RETAINED_NO_REPLACEMENT");
        return Ok(result);
    }
    if metric == "reuse_100_80" {
        pairs.sort_unstable_by(|a, b| {
            (u128::from(a.baseline) * u128::from(b.candidate))
                .cmp(&(u128::from(b.baseline) * u128::from(a.candidate)))
        });
        let rank = pairs.len().div_ceil(2);
        result["empirical_rank"] = json!(rank);
        result["empirical_value"] = pairs[rank - 1].value();
        let bound = probability::paired_median_lower(pairs.len())?;
        if let Some(bound) = &bound {
            result["bound"] = proof(bound);
            result["bound_value"] = pairs[bound.rank - 1].value();
        }
        result["claim_scope"] = json!("PAIRED_MEDIAN_LOG_RATIO_ON_DECLARATIONS");
        if !pairs[rank - 1].meets() {
            result["analysis_verdict"] = json!("FAIL");
            result["reason"] = json!("EMPIRICAL_MEDIAN_BELOW_MARGIN");
        } else if [
            "iid_stationary",
            "paired_randomized",
            "contracts_matched",
            "process_tree_accounted",
        ]
        .iter()
        .any(|key| assumptions[key] != true)
        {
            result["reason"] = json!("PAIRED_INFERENCE_ASSUMPTIONS_NOT_ESTABLISHED");
        } else if let Some(bound) = bound {
            if pairs[bound.rank - 1].meets() {
                result["analysis_verdict"] = json!("WITHIN_DECLARED_BOUND");
            } else {
                result["reason"] = json!("LOWER_BOUND_CROSSES_MARGIN");
            }
        } else {
            result["reason"] = json!("INSUFFICIENT_FINITE_MEDIAN_BOUND");
        }
    } else {
        values.sort_unstable();
        if unit == "ns" {
            let rank = (19 * values.len()).div_ceil(20);
            result["empirical_rank"] = json!(rank);
            result["empirical_value"] = json!(values[rank - 1].to_string());
            result["claim_scope"] = json!("P95_POPULATION_BOUND_ON_IID_DECLARATIONS");
            let bound = probability::p95_upper(values.len(), 160)?;
            if let Some(bound) = &bound {
                result["bound"] = proof(bound);
                result["bound_value"] = json!(values[bound.rank - 1].to_string());
            }
            if values[rank - 1] > i128::from(budget) {
                result["analysis_verdict"] = json!("FAIL");
                result["reason"] = json!("EMPIRICAL_P95_EXCEEDS_BUDGET");
            } else if assumptions["iid_stationary"] != true
                || assumptions["process_tree_accounted"] != true
            {
                result["reason"] = json!("P95_ASSUMPTIONS_NOT_ESTABLISHED");
            } else if let Some(bound) = bound {
                if values[bound.rank - 1] <= i128::from(budget) {
                    result["analysis_verdict"] = json!("WITHIN_DECLARED_BOUND");
                } else {
                    result["reason"] = json!("UPPER_BOUND_CROSSES_BUDGET");
                }
            } else {
                result["reason"] = json!("INSUFFICIENT_FINITE_P95_BOUND");
            }
        } else {
            let maximum = *values.last().ok_or(Error("MISSING_ANALYSIS_QUANTITY"))?;
            result["observed_maximum"] = json!(maximum.to_string());
            let packaging = metric.starts_with("distribution_");
            result["claim_scope"] = json!(if packaging {
                "EXACT_DECLARED_ARTIFACT_ONLY"
            } else {
                "OBSERVED_PEAK_ONLY_NOT_POPULATION_BOUND"
            });
            if maximum > i128::from(budget) {
                result["analysis_verdict"] = json!("FAIL");
                result["reason"] = json!("OBSERVED_VALUE_EXCEEDS_BUDGET");
            } else if packaging && (measured != 1 || warm != 0) {
                result["reason"] = json!("DISTRIBUTION_REQUIRES_SINGLE_ARTIFACT");
            } else if !packaging && assumptions["process_tree_accounted"] != true {
                result["reason"] = json!("FULL_ACCOUNTING_NOT_ESTABLISHED");
            } else {
                result["analysis_verdict"] = json!("WITHIN_DECLARED_BOUND");
            }
        }
    }
    Ok(result)
}
