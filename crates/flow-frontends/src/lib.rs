//! Pure static frontend. Callers supply admitted bytes and own physical enforcement.
//! Proposed steps syntax is a labeled candidate, never a complete Definition.
#![forbid(unsafe_code)]

mod asset_authoring;
mod asset_fragments;
pub mod batch;
pub mod blueprint;
pub mod document;
mod ordinary_yaml;
mod project_yaml;
pub mod scalar_locations;
pub mod schema;
mod schema_number;
mod schema_ref;
mod structure_yaml;
pub mod typed_scalar;
pub mod yaml;
pub use ordinary_yaml::{validate_named_yaml, validate_ordinary_yaml};
/// Bytes of one YAML DAG file or `--assets` file (`yaml_source_bytes` in the
/// native limits table).
pub const YAML_SOURCE_BYTES: usize = 64 * 1024;
/// Nesting depth of one YAML DAG file or `--assets` file
/// (`yaml_nesting_depth`).
pub const YAML_NESTING_DEPTH: usize = 16;
/// Producers of one YAML DAG file (`yaml_producers`).
pub const YAML_PRODUCERS: usize = ordinary_yaml::MAX_TASKS;
/// Inputs of one producer of a YAML DAG file (`yaml_producer_inputs`).
pub const YAML_PRODUCER_INPUTS: usize = ordinary_yaml::MAX_INPUTS;
pub use project_yaml::{PROJECT_YAML_BYTES, read_project_yaml};
pub use structure_yaml::validate_assets_yaml;
pub use yaml::{Backend, Limits, Location, Rejection, Report, inspect};
pub(crate) use yaml::{fail, inspect_capture};

// Private same-image transport; these ordinals are not durable/public identities.
const CODES: &[&str] = &[
    "BATCH_EMPTY_FRAME",
    "BATCH_INVALID_COUNT",
    "BATCH_TRUNCATED_INPUT",
    "BATCH_TRAILING_BYTES",
    "INVALID_UTF8",
    "INVALID_FRONTEND_REPORT",
    "INVALID_LIMITS",
    "INVALID_PORTABLE_SCHEMA",
    "INVALID_SCHEMA_REFERENCE",
    "INVALID_VALIDATOR_REFERENCE",
    "RESOURCE_LIMIT",
    "SCHEMA_CONST_MISMATCH",
    "SCHEMA_ENUM_MISMATCH",
    "SCHEMA_EXPECTED_NUMBER",
    "SCHEMA_FALSE",
    "SCHEMA_NONFINITE_NUMBER",
    "SCHEMA_NUMBER_MISMATCH",
    "SCHEMA_REFERENCE_CYCLE",
    "SCHEMA_REMOTE_REFERENCE_FORBIDDEN",
    "SCHEMA_REQUEST_REQUIRED_FIELD",
    "SCHEMA_REQUEST_UNKNOWN_FIELD",
    "SCHEMA_REQUIRED_FIELD",
    "SCHEMA_SIZE_MISMATCH",
    "SCHEMA_TYPE_MISMATCH",
    "SOURCE_COORDINATE_UNQUALIFIED",
    "UNSUPPORTED_DEPTH",
    "UNSUPPORTED_IDENTIFIER_PROFILE",
    "UNSUPPORTED_SCHEMA_DIALECT",
    "UNSUPPORTED_SCHEMA_KEYWORD",
    "UNSUPPORTED_SCHEMA_REFERENCE",
    "UNSUPPORTED_YAML_DEFAULTS",
    "UNSUPPORTED_YAML_IMPLEMENTATION",
    "UNSUPPORTED_YAML_SCHEDULE",
    "UNSUPPORTED_YAML_SCHEMA_VERSION",
    "YAML_AMBIGUOUS_NUMERIC",
    "YAML_AMBIGUOUS_SCALAR",
    "YAML_CONTROL_CHARACTER",
    "YAML_CONTROL_CYCLE",
    "YAML_DIRECTIVE_FORBIDDEN",
    "YAML_DUPLICATE_DEPENDENCY",
    "YAML_DUPLICATE_KEY",
    "YAML_EMPTY_OR_INCOMPLETE_DOCUMENT",
    "YAML_EVENT_CORRESPONDENCE",
    "YAML_EXPECTED_MAPPING",
    "YAML_EXPECTED_SEQUENCE",
    "YAML_EXPECTED_TEXT",
    "YAML_INVALID_CALLABLE",
    "YAML_INVALID_VALIDATOR_REFERENCE",
    "YAML_MERGE_FORBIDDEN",
    "YAML_MULTIPLE_DOCUMENTS",
    "YAML_NONFINITE_SCALAR",
    "YAML_REFERENCE_FORBIDDEN",
    "YAML_REQUIRED_FIELD",
    "YAML_ROOT_MAPPING_REQUIRED",
    "YAML_STRING_KEY_REQUIRED",
    "YAML_SYNTAX",
    "YAML_TAG_FORBIDDEN",
    "YAML_TREE_INCOMPLETE",
    "YAML_UNKNOWN_DEPENDENCY",
    "YAML_UNKNOWN_FIELD",
    "YAML_UNSUPPORTED_NUMERIC",
    "YAML_UNSUPPORTED_STYLE",
    "INVALID_ASSET_DECLARATION",
    "DUPLICATE_ASSET_DECLARATION",
    "INVALID_KEYED_EXPANSIONS",
    "CONFLICTING_PREDECESSOR_MAPPING",
    "INVALID_ASSET_REFERENCE",
    "INVALID_ASSET_STRUCTURE",
    "DUPLICATE_ASSET_STRUCTURE",
    "INVALID_ASSET_BINDING",
];
pub fn rejection_index(code: &str) -> Option<u32> {
    CODES
        .iter()
        .position(|candidate| *candidate == code)
        .and_then(|index| u32::try_from(index).ok())
}
pub fn rejection_at(index: u32) -> Option<&'static str> {
    CODES.get(index as usize).copied()
}

#[derive(Clone, Copy, Debug)]
pub enum Mode {
    CandidateSteps,
    AssetWorkflow,
    PortableSchema,
}

#[derive(Clone, Copy, Debug)]
pub struct Admission {
    pub parser: Limits,
    pub integer_digits: usize,
    pub retained_bytes: usize,
    pub nodes: usize,
    pub response_bytes: usize,
    pub schema_work: usize,
}

#[derive(Debug)]
pub struct Failure {
    pub code: &'static str,
    pub diagnostic: Option<String>,
}
impl From<document::Error> for Failure {
    fn from(error: document::Error) -> Self {
        Self {
            code: error.code,
            diagnostic: None,
        }
    }
}

/// Bounded atomic report. This grants no import, execution, apply or publication.
pub fn validate(source: &str, mode: Mode, admission: Admission) -> Result<String, Failure> {
    let fail = |code| Failure {
        code,
        diagnostic: None,
    };
    if admission.parser.depth > 64 {
        return Err(fail("UNSUPPORTED_DEPTH"));
    }
    if [
        admission.integer_digits,
        admission.retained_bytes,
        admission.nodes,
        admission.response_bytes,
        admission.schema_work,
    ]
    .contains(&0)
    {
        return Err(fail("INVALID_LIMITS"));
    }
    let document_failure = |error: document::Error| Failure {
        code: error.code,
        diagnostic: document::error_report(&error, admission.response_bytes).ok(),
    };
    let (mut root, mut budget, _) = document::construct_admitted(
        source,
        admission.parser,
        admission.integer_digits,
        admission.retained_bytes,
        admission.nodes,
    )
    .map_err(document_failure)?;
    let parser_remaining = budget.remaining;
    budget.remaining = budget.remaining.min(admission.schema_work);
    render(&mut root, mode, &mut budget, admission, parser_remaining)
}

pub(crate) fn render(
    root: &mut document::Node,
    mode: Mode,
    budget: &mut typed_scalar::Budget,
    admission: Admission,
    parser_remaining: usize,
) -> Result<String, Failure> {
    let fail = |code| Failure {
        code,
        diagnostic: None,
    };
    let document_failure = |error: document::Error| Failure {
        code: error.code,
        diagnostic: document::error_report(&error, admission.response_bytes).ok(),
    };
    let schema_start = budget.remaining;
    let response_limit = |remaining: usize| {
        admission
            .response_bytes
            .min(parser_remaining.saturating_sub(schema_start.saturating_sub(remaining)))
    };
    let report = match mode {
        Mode::AssetWorkflow => {
            asset_fragments::merge(root, budget)
                .map_err(|error| document_failure(document::anchor_error(root, error, budget)))?;
            asset_authoring::report(
                root,
                budget,
                response_limit(budget.remaining),
                flow_model::Limits {
                    bytes: admission.retained_bytes,
                    depth: admission.parser.depth,
                    nodes: admission.nodes,
                    integer_digits: admission.integer_digits,
                },
            )
            .map_err(|error| document_failure(document::anchor_error(root, error, budget)))?
        }
        Mode::CandidateSteps => {
            let checked = document::validate(root, budget)
                .map_err(|error| document_failure(document::anchor_error(root, error, budget)))?;
            document::report(root, Some(&checked), response_limit(budget.remaining))?
        }
        Mode::PortableSchema => {
            let checked = schema::validate_request(root, budget, admission.parser.depth).map_err(
                |error| Failure {
                    code: error.code,
                    diagnostic: schema::error_report(
                        &error,
                        root,
                        budget,
                        admission.response_bytes,
                    )
                    .ok(),
                },
            )?;
            schema::report(&checked, response_limit(budget.remaining))?
        }
    };
    if report.len() > response_limit(budget.remaining) {
        return Err(fail("RESOURCE_LIMIT"));
    }
    // The output is the product's shared tagged Value, not a parallel numeric
    // codec. Editor schema is an exact JSON string to preserve large integers.
    let limits = flow_model::Limits {
        bytes: admission.response_bytes,
        depth: 64,
        nodes: admission.parser.work,
        integer_digits: admission.integer_digits,
    };
    let parsed =
        flow_model::json::parse(report.as_bytes(), limits).map_err(|error| fail(error.0))?;
    if matches!(mode, Mode::AssetWorkflow) {
        for producer in parsed["manifest"]["producers"]
            .as_array()
            .ok_or_else(|| fail("INVALID_FRONTEND_REPORT"))?
        {
            for binding in producer["bindings"]
                .as_object()
                .ok_or_else(|| fail("INVALID_FRONTEND_REPORT"))?
                .values()
            {
                if binding["kind"] == "literal" {
                    flow_model::value::validate(&binding["value"], limits)
                        .map_err(|error| fail(error.0))?;
                }
            }
        }
        return Ok(report);
    }
    let value = parsed
        .get(match mode {
            Mode::CandidateSteps => "value",
            Mode::PortableSchema => "instance",
            Mode::AssetWorkflow => return Err(fail("INVALID_FRONTEND_REPORT")),
        })
        .ok_or_else(|| fail("INVALID_FRONTEND_REPORT"))?;
    flow_model::value::validate(value, limits).map_err(|error| fail(error.0))?;
    Ok(report)
}
