use super::{Error, Result};
use flow_model::check::Verdict;
use flow_model::{
    identity::{blob_digest, hex},
    native_task::valid_digest,
    ordinary_retry::{RetryBackoff, RetryPolicy},
    partition::window::WeekStart,
    preview_submission::PreviewBudgets,
    release::decode_hex,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::{
    keyed_children::KeyedChildTemplate,
    local_preview::{ROUTE_TASKS, valid_preview_asset_key},
    mapped_window_sink::MAX_MAPPED_DAYS,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    marker::PhantomData,
};

// One complete ordinary plan request: the source (and an optional repair
// source) plus every task declaration up to the plan ceiling.
pub(super) const MAX_RUN_BYTES: usize = 64 * 1024 * 1024;
/// Source bound of the specialized single-source routes (typed configuration,
/// capture workspaces and YAML materialization).
pub(super) const MAX_SOURCE_BYTES: usize = 64 * 1024;
/// Source bound of one ordinary plan. On the execution engine an attempt
/// imports the plan's module from its worker's bundle cache (compiled once
/// per worker process); the module's top level still runs per attempt.
pub(super) const MAX_PLAN_SOURCE_BYTES: usize = 8 * 1024 * 1024;
/// One bounded wire message other than a whole plan (repair proposals,
/// worker replies).
pub(super) const WIRE_BYTES: usize = 512 * 1024;
pub const MAX_REQUEST_BYTES: usize = MAX_PLAN_SOURCE_BYTES + WIRE_BYTES;
/// Deployment setting for the configured ordinary plan task limit.
pub(super) const PLAN_TASKS_ENV: &str = "RUSTFLOW_MAX_PLAN_TASKS";

/// The configured task limit of one ordinary plan: `RUSTFLOW_MAX_PLAN_TASKS`
/// (a decimal integer from 1 to the hard ceiling) or the default.
pub(super) fn configured_task_limit() -> Result<usize> {
    use flow_model::preview_submission::{DEFAULT_PLAN_TASKS, MAX_PLAN_TASKS};
    let Some(raw) = std::env::var_os(PLAN_TASKS_ENV) else {
        return Ok(DEFAULT_PLAN_TASKS);
    };
    raw.to_str()
        .filter(|text| {
            !text.is_empty() && text.len() <= 6 && text.bytes().all(|b| b.is_ascii_digit())
        })
        .and_then(|text| text.parse::<usize>().ok())
        .filter(|limit| (1..=MAX_PLAN_TASKS).contains(limit))
        .ok_or(Error::PlanLimitConfig)
}
pub const MAX_ARTIFACT_BYTES: usize = 2048;
// Hex output bytes plus envelope. The mapped v3 slot reply adds up to 31
// day keys and one whole-asset key, about 50 bytes of framing per slot.
pub const MAX_REPLY_BYTES: usize = 2 * MAX_ARTIFACT_BYTES + 2048;

use flow_model::ordinary_object::{
    AttemptFailure, CodecId, ObjectCodec, ObjectFailure, ObjectPlan, ResourceFailure,
};

fn is_false(value: &bool) -> bool {
    !value
}

/// Serde's derived struct visitor also accepts positional arrays by default.
/// The wire requires JSON objects at every struct boundary.
pub(super) struct Object<T>(pub(super) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct MapOnly<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> de::Visitor<'de> for MapOnly<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                T::deserialize(de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        d.deserialize_map(MapOnly(PhantomData))
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub name: String,
    #[serde(deserialize_with = "unique_inputs")]
    pub inputs: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "unique_resources",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub resources: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "unique_slots",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub input_slots: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "named_codecs",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub named_outputs: BTreeMap<String, ObjectCodec>,
    #[serde(
        default,
        deserialize_with = "unique_after",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub after: Vec<String>,
    #[serde(
        default,
        deserialize_with = "present_trigger_rule",
        skip_serializing_if = "Option::is_none"
    )]
    pub trigger_rule: Option<TriggerRule>,
    /// Input parameters declared optional (`x: T | None = None`). A task
    /// whose trigger rule tolerates a predecessor that did not succeed
    /// receives `None` for them (D6); every other input must be required.
    #[serde(
        default,
        deserialize_with = "unique_optional",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub optional_inputs: Vec<String>,
    #[serde(
        default,
        deserialize_with = "present_retry",
        skip_serializing_if = "Option::is_none"
    )]
    pub retry: Option<TaskRetry>,
    #[serde(
        default,
        deserialize_with = "present_loss_policy",
        skip_serializing_if = "Option::is_none"
    )]
    pub loss_policy: Option<AuthoredLossPolicy>,
    #[serde(
        default,
        deserialize_with = "present_codec",
        skip_serializing_if = "Option::is_none"
    )]
    pub output_codec: Option<ObjectCodec>,
    #[serde(
        default,
        deserialize_with = "present_deadline",
        skip_serializing_if = "Option::is_none"
    )]
    pub deadline_at_ms: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_deferral"
    )]
    pub deferral: Option<DeferralContract>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_semantic_yield"
    )]
    pub semantic_yield: Option<SemanticYield>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assets: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub subsettable: bool,
    /// On `rflow run`, record the declared assets as this task's outputs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub record_assets: bool,
    /// Named checks over this task's recorded assets.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub checks: BTreeMap<String, AssetCheck>,
    /// Declared once-only (manual recovery) write scopes. Present only when
    /// declared; canonical sorted order without duplicates. `"once": true`
    /// (an empty list here) declares a consumer task's applications its
    /// once targets (CAP-04): the engine takes it, never an old route.
    #[serde(
        default,
        deserialize_with = "present_once",
        serialize_with = "serialize_once",
        skip_serializing_if = "Option::is_none"
    )]
    pub once: Option<Vec<OnceScope>>,
    /// Structural columns: parameter to the asset whose structure it
    /// receives. The asset's roles are in the plan's `assets`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bind: BTreeMap<String, Bind>,
    /// The task's resolved order (`rflow._order.resolve`): what makes it
    /// wait for the previous unit of its stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<serde_json::Value>,
    /// The task's evidence gate (`rflow._order.gate`), canonical JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<serde_json::Value>,
    /// The function this task runs, when it is not the function of the
    /// task's own name: one function backs several tasks
    /// (`name = function.bind(...)`, or several YAML producers naming one
    /// callable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    /// The source the task captures from: the parameter whose default is
    /// `source(...)` (YAML `inputs: {P: {source: NAME}}`) and the name it
    /// gives, if any (`flow_engine::sources`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<flow_engine::sources::SourceSpec>,
}

/// One bound parameter: the asset key, the roles the task says it uses for
/// what, and who said so (`python`, `yaml` or `none`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bind {
    pub asset: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub uses: BTreeMap<String, Vec<String>>,
    pub uses_origin: flow_engine::structure::UsesOrigin,
}

/// One declared check over a recorded asset; severity defaults to error.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetCheck {
    pub asset: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<flow_model::result_bundle::CheckSeverity>,
}

/// Bounds of the ordinary recorded-asset route.
pub const MAX_RECORDED_ASSETS: usize =
    flow_store::native_task::preview_materialization::MAX_ORDINARY_OUTPUTS;
pub const MAX_ASSET_CHECKS: usize = 16;

/// One asset or asset partition the task's effect covers.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnceScope {
    pub asset: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
}

pub const MAX_ONCE_SCOPES: usize = 8;

/// In a once partition key of a schedule-admitted ordinary root, replaced by
/// the occurrence's period on the schedule clock (epoch day, or epoch hour on
/// an hourly schedule) when the occurrence is bound. A key without it names
/// one scope shared by every occurrence.
pub const ONCE_OCCURRENCE_TOKEN: &str = "occurrence.period";

#[derive(Deserialize)]
#[serde(untagged)]
enum OnceWire {
    Applications(bool),
    Scopes(Vec<OnceScope>),
}

fn serialize_once<S: Serializer>(
    once: &Option<Vec<OnceScope>>,
    s: S,
) -> std::result::Result<S::Ok, S::Error> {
    match once {
        Some(scopes) if scopes.is_empty() => s.serialize_bool(true),
        Some(scopes) => scopes.serialize(s),
        None => s.serialize_none(),
    }
}

fn present_once<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Vec<OnceScope>>, D::Error> {
    let scopes = match OnceWire::deserialize(d)? {
        OnceWire::Applications(true) => return Ok(Some(Vec::new())),
        OnceWire::Applications(false) => {
            return Err(de::Error::custom("invalid once-only scopes"));
        }
        OnceWire::Scopes(scopes) => scopes,
    };
    let valid = |key: &str| flow_model::native_task::valid_key(key);
    if scopes.is_empty()
        || scopes.len() > MAX_ONCE_SCOPES
        || !scopes.windows(2).all(|pair| pair[0] < pair[1])
        || !scopes
            .iter()
            .all(|scope| valid(&scope.asset) && scope.partition.as_deref().is_none_or(valid))
    {
        return Err(de::Error::custom("invalid once-only scopes"));
    }
    Ok(Some(scopes))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SemanticYield {
    BytesV1,
}

impl Task {
    /// The task records its declared assets with its accepted success: on
    /// the execution engine every task that declares assets does, and
    /// `record_assets` restates it.
    pub fn records(&self) -> bool {
        self.record_assets || !self.assets.is_empty()
    }
}

fn present_semantic_yield<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<SemanticYield>, D::Error> {
    SemanticYield::deserialize(d).map(Some)
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeferralContract {
    CheckpointV1,
}

fn present_deferral<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<DeferralContract>, D::Error> {
    DeferralContract::deserialize(d).map(Some)
}

fn present_codec<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<ObjectCodec>, D::Error> {
    let Object(codec): Object<ObjectCodec> = Object::deserialize(d)?;
    if !codec.is_valid() {
        return Err(de::Error::custom("invalid output codec"));
    }
    Ok(Some(codec))
}

use flow_model::preview_submission::TerminalRule;

/// An authored trigger rule. `all_done` and the two hooks are the old
/// scalar routes' terminal rules; the four others exist only on the
/// execution engine (the admission table refuses them on an old route).
/// Every rule lowers onto the engine ([`TriggerRule::engine`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerRule {
    AllDone,
    OnSuccess,
    OnFailure,
    AllSuccess,
    OneSuccess,
    NoneFailed,
    NoneFailedMinOneSuccess,
}

impl TriggerRule {
    /// The old routes' terminal rule, when this is one.
    pub fn terminal(self) -> Option<TerminalRule> {
        match self {
            Self::AllDone => Some(TerminalRule::AllDone),
            Self::OnSuccess => Some(TerminalRule::OnSuccess),
            Self::OnFailure => Some(TerminalRule::OnFailure),
            _ => None,
        }
    }

    pub fn is_hook(self) -> bool {
        matches!(self, Self::OnSuccess | Self::OnFailure)
    }

    /// The execution engine's rule.
    pub fn engine(self) -> flow_store_api::TriggerRule {
        use flow_store_api::TriggerRule as E;
        match self {
            Self::AllDone => E::AllDone,
            Self::AllSuccess => E::AllSuccess,
            Self::OneSuccess => E::OneSuccess,
            Self::NoneFailed => E::NoneFailed,
            Self::NoneFailedMinOneSuccess => E::NoneFailedMinOneSuccess,
            Self::OnSuccess => E::OnSuccess,
            Self::OnFailure => E::OnFailure,
        }
    }

    /// Whether the rule can run the task after a predecessor that did not
    /// succeed, so a data input from it may be absent (D6).
    pub fn tolerates_non_success(self) -> bool {
        !matches!(self, Self::AllSuccess | Self::OnSuccess)
    }
}

fn present_deadline<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<i64>, D::Error> {
    let deadline = i64::deserialize(d)?;
    if deadline <= 0 {
        return Err(serde::de::Error::custom(
            "expected positive Unix milliseconds",
        ));
    }
    Ok(Some(deadline))
}

fn present_trigger_rule<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<TriggerRule>, D::Error> {
    TriggerRule::deserialize(d).map(Some)
}

impl Task {
    /// The old routes' terminal rule. The admission table refuses an
    /// engine-only rule on an old route, so this is `None` only without one.
    pub fn terminal_rule(&self) -> Option<TerminalRule> {
        self.trigger_rule.and_then(TriggerRule::terminal)
    }

    /// Required-success predecessors, independent of the worker's input bindings.
    pub fn predecessors(&self) -> Vec<String> {
        self.after
            .iter()
            .chain(self.inputs.values())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect()
    }
}

fn unique_after<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<String>, D::Error> {
    unique_names(d, "after")
}

fn unique_optional<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<String>, D::Error> {
    unique_names(d, "optional_inputs")
}

/// A list of distinct task or parameter identifiers. Its length is bounded
/// by the request frame here and by `TASK_PREDECESSORS_LIMIT` in the wire
/// rules, which names the task, the count and the bound.
fn unique_names<'de, D: Deserializer<'de>>(
    d: D,
    field: &'static str,
) -> std::result::Result<Vec<String>, D::Error> {
    struct Names(&'static str);
    impl<'de> de::Visitor<'de> for Names {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}: an array of distinct identifiers", self.0)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut names = BTreeSet::new();
            while let Some(name) = seq.next_element::<String>()? {
                if !identifier(&name) {
                    return Err(de::Error::custom(format!(
                        "{}: {name:?} is not an identifier",
                        self.0
                    )));
                }
                if !names.insert(name) {
                    return Err(de::Error::custom(format!("{}: a name is repeated", self.0)));
                }
            }
            Ok(names.into_iter().collect())
        }
    }
    d.deserialize_seq(Names(field))
}

fn present_retry<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<TaskRetry>, D::Error> {
    Object::<TaskRetry>::deserialize(d).map(|Object(retry)| Some(retry))
}

fn one_retry() -> u64 {
    1
}

fn is_one_retry(value: &u64) -> bool {
    *value == 1
}

fn is_fixed(value: &RetryBackoff) -> bool {
    *value == RetryBackoff::Fixed
}

fn is_no_jitter(value: &f64) -> bool {
    *value == 0.0
}

/// An authored retry policy: the execution engine's `RetryPolicy` range.
/// The SDK writes it canonically, omitting each default; every value is
/// decoded wide so the admission table can name the key that is out of
/// range. A plan an old route takes is held to that route's bounds
/// ([`TaskRetry::legacy`], `RETRY_ROUTE_RANGE`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskRetry {
    pub delay_ms: u64,
    #[serde(default = "one_retry", skip_serializing_if = "is_one_retry")]
    pub max_retries: u64,
    #[serde(default, skip_serializing_if = "is_fixed")]
    pub backoff: RetryBackoff,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay_ms: Option<u64>,
    /// Up to this fraction of each delay is subtracted, in steps of 0.001.
    #[serde(default, skip_serializing_if = "is_no_jitter")]
    pub jitter: f64,
    /// Raised exception types the worker classifies as retryable beside
    /// `RetryTask` ([`valid_error_name`]); strictly ascending.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on: Vec<String>,
}

/// Most names in a retry's `on` list: the engine's class bound.
pub const MAX_RETRY_ERRORS: usize = flow_engine::retry::MAX_CLASSES;

/// A raised exception type a retry may name: a builtin's bare name, or a
/// class's defining module and qualified name joined by dots
/// (`requests.exceptions.ConnectionError`), ASCII identifiers only, at most
/// 128 bytes, and a builtin never through `builtins.`. Whether it names a
/// class is decided when an attempt raises.
pub fn valid_error_name(name: &str) -> bool {
    name.len() <= 128
        && !name.starts_with("builtins.")
        && name.split('.').all(|part| {
            part.bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

impl TaskRetry {
    pub const MAX_RETRIES: u64 = flow_engine::retry::MAX_RETRIES as u64;
    pub const MAX_DELAY_MS: u64 = flow_engine::retry::MAX_DELAY_MS;

    pub fn max_retries_valid(&self) -> bool {
        (1..=Self::MAX_RETRIES).contains(&self.max_retries)
    }

    pub fn delay_valid(&self) -> bool {
        (1..=Self::MAX_DELAY_MS).contains(&self.delay_ms)
    }

    pub fn max_delay_valid(&self) -> bool {
        self.max_delay_ms
            .is_none_or(|cap| (1..=Self::MAX_DELAY_MS).contains(&cap))
    }

    /// The jitter in thousandths, when it is a fraction from 0 to 1 in
    /// steps of 0.001 (the SDK's check is the same arithmetic).
    pub fn jitter_permille(&self) -> Option<u16> {
        let scaled = self.jitter * 1000.0;
        let permille = scaled.round();
        ((0.0..=1000.0).contains(&permille) && (scaled - permille).abs() <= 1e-9)
            .then_some(permille as u16)
    }

    /// One to [`MAX_RETRY_ERRORS`] valid names, strictly ascending, or none.
    pub fn on_valid(&self) -> bool {
        self.on.len() <= MAX_RETRY_ERRORS
            && self.on.iter().all(|name| valid_error_name(name))
            && self.on.windows(2).all(|pair| pair[0] < pair[1])
    }

    pub fn is_valid(&self) -> bool {
        self.max_retries_valid()
            && self.delay_valid()
            && self.max_delay_valid()
            && self.jitter_permille().is_some()
            && self.on_valid()
    }

    /// The same policy on an old route, which takes one to three retries
    /// of at most 60 s each, without a cap, jitter or named exceptions.
    pub fn legacy(&self) -> Option<RetryPolicy> {
        let policy = RetryPolicy {
            delay_ms: u32::try_from(self.delay_ms).ok()?,
            max_retries: u8::try_from(self.max_retries).ok()?,
            backoff: self.backoff,
        };
        (policy.is_valid()
            && self.max_delay_ms.is_none()
            && self.jitter == 0.0
            && self.on.is_empty())
        .then_some(policy)
    }

    /// More than one fixed retry of at most 60 s.
    pub fn is_extended(&self) -> bool {
        self.legacy().is_none_or(|policy| policy.is_extended())
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthoredLossPolicy {
    RetrySafe,
}

fn present_loss_policy<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<AuthoredLossPolicy>, D::Error> {
    AuthoredLossPolicy::deserialize(d).map(Some)
}

/// Data inputs of one task. Their count is bounded by the request frame here
/// and by `TASK_PREDECESSORS_LIMIT` in the wire rules.
fn unique_inputs<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error> {
    unique_map(d, usize::MAX, "inputs")
}

fn unique_slots<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error> {
    unique_map(d, usize::MAX, "input_slots")
}

fn unique_resources<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error> {
    unique_map(d, usize::MAX, "resources")
}

/// Named output slots of one task: the execution engine's
/// `PlanLimits::max_output_slots`. The frozen named route still takes only
/// its two stock slots (`named_graph`).
const MAX_NAMED_OUTPUTS: usize = 64;

fn named_codecs<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<BTreeMap<String, ObjectCodec>, D::Error> {
    unique_map::<_, Object<ObjectCodec>>(d, MAX_NAMED_OUTPUTS, "named_outputs").map(|map| {
        map.into_iter()
            .map(|(key, Object(codec))| (key, codec))
            .collect()
    })
}

fn unique_map<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
    limit: usize,
    field: &'static str,
) -> std::result::Result<BTreeMap<String, T>, D::Error> {
    struct Inputs<T>(usize, &'static str, PhantomData<T>);
    impl<'de, T: Deserialize<'de>> de::Visitor<'de> for Inputs<T> {
        type Value = BTreeMap<String, T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}: an object of distinct names", self.1)
        }

        fn visit_map<A: de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut inputs = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, T>()? {
                if inputs.len() == self.0 {
                    return Err(de::Error::custom(format!(
                        "{}: more than {} entries",
                        self.1, self.0
                    )));
                }
                if inputs.contains_key(&key) {
                    return Err(de::Error::custom(format!(
                        "{}: {key:?} is repeated",
                        self.1
                    )));
                }
                inputs.insert(key, value);
            }
            Ok(inputs)
        }
    }
    d.deserialize_map(Inputs(limit, field, PhantomData))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    version: u8,
    pub source: String,
    #[serde(deserialize_with = "task_objects")]
    pub tasks: Vec<Task>,
    // The ordinary graph digest keeps its existing encoding. A validated
    // monthly envelope commits to that digest and its window pin separately.
    #[serde(default, skip_serializing, deserialize_with = "present_monthly_window")]
    pub monthly_window: Option<BoundWindow>,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub repair_source: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub artifacts: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) codec_origins: Vec<(String, String)>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_keyed_child"
    )]
    pub(super) keyed_child: Option<KeyedChildTemplate>,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub requested_asset: Option<String>,
    #[serde(
        default,
        deserialize_with = "present_asset_pair",
        skip_serializing_if = "Option::is_none"
    )]
    pub requested_assets: Option<[String; 2]>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub completed_empty: bool,
    #[serde(
        default,
        deserialize_with = "present_string",
        skip_serializing_if = "Option::is_none"
    )]
    pub empty_asset: Option<String>,
    /// Plan-wide task, exchange and staging budgets. Omitted means the
    /// defaults; a present value is part of the plan revision.
    #[serde(
        default,
        deserialize_with = "present_budgets",
        skip_serializing_if = "Option::is_none"
    )]
    pub budgets: Option<PreviewBudgets>,
    /// Structural columns: asset key to its declared roles.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assets: BTreeMap<String, flow_engine::structure::AssetStructure>,
    /// How the execution engine names the plan's code: the module the SDK
    /// read `source` from, or an installed module. Old routes ignore it and
    /// re-execute `source`; it is not part of their graph digest.
    #[serde(default, skip_serializing, deserialize_with = "present_code")]
    pub code: Option<CodeName>,
    /// The partition facet the SDK lowered (`rflow._partitions.facet`): the
    /// domains and bindings of the partitioned assets the plan records.
    /// `engine::lower` copies it into `PlanSpec.partitions`; only the
    /// execution engine runs a plan that has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<flow_engine::partition::PlanPartitions>,
}

/// The SDK's code naming of a plan (`Plan::code`).
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CodeName {
    /// The module the tasks are functions of.
    pub module: String,
    /// The source has module-level statements besides imports, functions
    /// and the literal `infer_inputs`/`budgets` settings. Only the execution
    /// engine imports a module; old routes refuse it.
    #[serde(default)]
    pub open_scope: bool,
    /// The module is installed in the workers' environment rather than
    /// carried by the plan as a source bundle.
    #[serde(default, deserialize_with = "present_installed")]
    pub installed: Option<InstalledModule>,
}

/// An installed module: the lowercase hex SHA-256 of its source file at
/// submission, and its distribution when known.
#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InstalledModule {
    pub sha256: String,
    #[serde(default)]
    pub distribution: Option<flow_runtime::exec::python::Distribution>,
}

fn present_code<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<CodeName>, D::Error> {
    Object::<CodeName>::deserialize(d).map(|Object(code)| Some(code))
}

fn present_installed<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<InstalledModule>, D::Error> {
    Object::<InstalledModule>::deserialize(d).map(|Object(installed)| Some(installed))
}

fn present_keyed_child<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<KeyedChildTemplate>, D::Error> {
    Object::<KeyedChildTemplate>::deserialize(d).map(|Object(template)| Some(template))
}

/// The mapped selection is parsed by the shared wire; only the SQLite
/// execution route can admit it and validate its mapping.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BoundWindow {
    pub(super) profile: MappedWindowProfile,
    pub(super) window_pin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) exact_input_pin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) publication_pin: Option<String>,
    pub(super) plan_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) publication_profile: Option<std::path::PathBuf>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MappedWindowProfile {
    pub(super) version: u8,
    pub(super) consumer: String,
    pub(super) tzif_hex: String,
    pub(super) horizon_start_utc: i64,
    pub(super) horizon_end_utc: i64,
    pub(super) anchor_local_seconds: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub(super) preceding_months: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub(super) week_start: Option<WeekStart>,
    pub(super) members: Vec<MonthlyWindowMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) registered_source: Option<MonthlyRegisteredSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) exact_input: Option<MonthlyExactInput>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_publication"
    )]
    pub(super) selected_publication: Option<MonthlyPublication>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_mixed_publication"
    )]
    pub(super) selected_mixed_publication: Option<MonthlyMixedPublication>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_two_day_publication"
    )]
    pub(super) selected_two_day_publication: Option<MonthlyTwoDayPublication>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub(super) publication_month_start_local_seconds: Option<i64>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MonthlyTwoDayPublication {
    pub(super) civil: MonthlyPublication,
    pub(super) second_day_start_local_seconds: i64,
    /// Optional later days of the same civil asset, after the second day.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) further_day_start_local_seconds: Vec<i64>,
    pub(super) unpartitioned_asset: String,
}

fn present_two_day_publication<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<MonthlyTwoDayPublication>, D::Error> {
    Object::deserialize(d).map(|Object(publication)| Some(publication))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MonthlyMixedPublication {
    pub(super) civil: MonthlyPublication,
    pub(super) unpartitioned_asset: String,
}

fn present_mixed_publication<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<MonthlyMixedPublication>, D::Error> {
    Object::deserialize(d).map(|Object(publication)| Some(publication))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MonthlyPublication {
    pub(super) asset: String,
    pub(super) day_start_local_seconds: i64,
}

fn present_publication<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<MonthlyPublication>, D::Error> {
    Object::deserialize(d).map(|Object(publication)| Some(publication))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MonthlyRegisteredSource {
    pub(super) registry: String,
    pub(super) workspace_id: String,
    pub(super) space_revision: String,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum MonthlyExactInput {
    Partitioned {
        input: String,
        producer: String,
        source_partition: String,
        target_partition: String,
    },
    Unpartitioned {
        input: String,
        producer: String,
        kind: UnpartitionedInputKind,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum UnpartitionedInputKind {
    Unpartitioned,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MonthlyWindowMember {
    pub(super) utc_seconds: i64,
    pub(super) producer: String,
    pub(super) input: String,
}

impl MappedWindowProfile {
    pub(super) fn scalar_revision(
        &self,
        graph_revision: &str,
        window_pin: &str,
        exact_input_pin: Option<&str>,
    ) -> String {
        let grain = if self.week_start.is_some() {
            "weekly"
        } else {
            "monthly"
        };
        let declaration = match exact_input_pin {
            Some(pin) => format!(
                "rustflow/ordinary-{grain}-with-exact-input-plan/v1\0{graph_revision}\0{window_pin}\0{pin}"
            ),
            None => format!("rustflow/ordinary-{grain}-plan/v1\0{graph_revision}\0{window_pin}"),
        };
        blob_digest(declaration.as_bytes())
    }
}

fn present_monthly_window<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<BoundWindow>, D::Error> {
    Object::deserialize(d).map(|Object(window)| Some(window))
}

fn present_asset_pair<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<[String; 2]>, D::Error> {
    let pair = <[String; 2]>::deserialize(d)?;
    if pair[0] >= pair[1] || !pair.iter().all(|key| valid_preview_asset_key(key)) {
        return Err(de::Error::custom("expected two distinct sorted asset keys"));
    }
    Ok(Some(pair))
}

fn present_budgets<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<PreviewBudgets>, D::Error> {
    Object::<PreviewBudgets>::deserialize(d).map(|Object(budgets)| Some(budgets))
}

fn present_string<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

fn task_objects<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<Task>, D::Error> {
    Ok(Vec::<Object<Task>>::deserialize(d)?
        .into_iter()
        .map(|Object(task)| task)
        .collect())
}

#[path = "wire/rules.rs"]
pub(super) mod rules;
#[cfg(test)]
#[path = "wire/rules_tests.rs"]
mod rules_tests;

/// The refusal of the first diagnostic of an ordered table phase, as the
/// error the ordered checks it replaced returned.
pub(super) fn refuse(diagnostics: Vec<rules::Diagnostic>) -> Result<()> {
    refuse_at(diagnostics, configured_task_limit().ok())
}

fn refuse_at(diagnostics: Vec<rules::Diagnostic>, limit: Option<usize>) -> Result<()> {
    use rules::Kind;
    let Some(first) = diagnostics.first() else {
        return Ok(());
    };
    Err(match first.kind {
        Kind::PlanLimitConfig => Error::PlanLimitConfig,
        Kind::PlanTooLarge => limit.map_or(Error::PlanLimitConfig, Error::PlanTooLarge),
        Kind::RouteTooLarge => Error::RouteTooLarge,
        Kind::BudgetsInvalid => Error::BudgetsInvalid,
        Kind::BudgetsUnsupported => Error::BudgetsUnsupported,
        // Admission kinds are mapped by the run command itself.
        Kind::Contract | Kind::ObjectStoreUnsupported | Kind::Usage | Kind::RepairMismatch => {
            Error::Plan(diagnostics)
        }
    })
}

pub fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// A task of an engine run as a command names it: a declared task, or a
/// keyed child (`LEAF:` and the 32 hex digits a run report's
/// `keyed_children` shows).
pub fn task_name(name: &str) -> bool {
    identifier(flow_engine::expansion::member_name(name))
}

#[derive(Clone, Copy)]
pub(super) enum OrdinaryExecution {
    Sqlite,
    Postgres,
}

impl Plan {
    pub fn read(stdin: impl Read) -> Result<Self> {
        Self::read_inner(stdin, false, false, None, false, false)
    }

    /// One schedule-admitted ordinary root. Its once scopes may reference
    /// the occurrence period with [`ONCE_OCCURRENCE_TOKEN`].
    pub fn read_scheduled_root(stdin: impl Read) -> Result<Self> {
        Self::read_inner(stdin, false, false, None, false, true)
    }

    /// Ordinary SQLite execution allows RetrySafe and cooperative checkpoints.
    pub fn read_ordinary_sqlite(stdin: impl Read) -> Result<Self> {
        Self::read_inner(
            stdin,
            false,
            false,
            Some(OrdinaryExecution::Sqlite),
            false,
            false,
        )
    }

    pub fn read_ordinary_postgres(stdin: impl Read) -> Result<Self> {
        Self::read_inner(
            stdin,
            false,
            false,
            Some(OrdinaryExecution::Postgres),
            false,
            false,
        )
    }

    /// Ordinary run and resume: decode the plan, let `engine` decide whether
    /// the execution engine takes it, then apply that route's wire rows.
    pub fn read_ordinary_routed(
        stdin: impl Read,
        postgres: bool,
        engine: impl FnOnce(&Self) -> bool,
    ) -> Result<(Self, bool)> {
        let mut plan = Self::parse(stdin)?;
        let mut read = Self::ordinary_read(postgres);
        read.engine = engine(&plan);
        refuse(plan.diagnose(read, None, None, rules::Phase::Wire))?;
        plan.normalize();
        Ok((plan, read.engine))
    }

    fn normalize(&mut self) {
        for task in &mut self.tasks {
            task.assets.sort_unstable();
        }
        self.tasks.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    }

    pub fn read_linked(stdin: impl Read) -> Result<Self> {
        // The linked runner also checks the retained codec plan and verifies
        // the exact body-only edit before admitting any worker.
        Self::read_inner(stdin, false, true, None, true, false)
    }

    pub fn read_materialization(stdin: impl Read) -> Result<Self> {
        Self::read_inner(stdin, true, false, None, false, false)
    }

    fn read_inner(
        stdin: impl Read,
        materialization: bool,
        allow_object_repair: bool,
        ordinary_execution: Option<OrdinaryExecution>,
        allow_linked_named: bool,
        scheduled_root: bool,
    ) -> Result<Self> {
        let mut plan = Self::parse(stdin)?;
        let read = rules::Read {
            materialization,
            allow_object_repair,
            ordinary: ordinary_execution,
            allow_linked_named,
            scheduled_root,
            engine: false,
        };
        refuse(plan.diagnose(read, None, None, rules::Phase::Wire))?;
        plan.normalize();
        Ok(plan)
    }

    /// Decode one bounded plan frame without admitting it. A frame that does
    /// not decode is refused with `PLAN_MALFORMED`, naming the task and the
    /// decoder's reason.
    pub(super) fn parse(stdin: impl Read) -> Result<Self> {
        Self::decode(stdin).map_err(|diagnostic| Error::Plan(vec![diagnostic]))
    }

    fn decode(stdin: impl Read) -> std::result::Result<Self, rules::Diagnostic> {
        let mut raw = Vec::new();
        stdin
            .take(MAX_RUN_BYTES as u64 + 1)
            .read_to_end(&mut raw)
            .map_err(|_| rules::malformed(None, "the request could not be read".into()))?;
        if raw.len() > MAX_RUN_BYTES {
            return Err(rules::malformed(
                None,
                format!("the request is larger than {MAX_RUN_BYTES} bytes"),
            ));
        }
        let text = std::str::from_utf8(&raw)
            .map_err(|_| rules::malformed(None, "the request is not UTF-8".into()))?;
        match serde_json::from_str::<Object<Self>>(text) {
            Ok(Object(plan)) => Ok(plan),
            Err(error) => Err(Self::malformed_task(text)
                .unwrap_or_else(|| rules::malformed(None, error.to_string()))),
        }
    }

    /// The first task declaration that does not decode on its own, with its
    /// index, name (when it has one) and the decoder's reason.
    fn malformed_task(text: &str) -> Option<rules::Diagnostic> {
        let serde_json::Value::Object(document) = serde_json::from_str(text).ok()? else {
            return None;
        };
        let serde_json::Value::Array(tasks) = document.get("tasks")? else {
            return None;
        };
        tasks.iter().enumerate().find_map(|(index, task)| {
            let error = serde_json::from_value::<Object<Task>>(task.clone()).err()?;
            let name = task
                .get("name")
                .and_then(serde_json::Value::as_str)
                .filter(|name| identifier(name))
                .map(str::to_owned);
            Some(rules::malformed(Some((index, name)), error.to_string()))
        })
    }

    /// Evaluate one phase of the admission table against this plan.
    pub(super) fn diagnose(
        &self,
        read: rules::Read,
        request: Option<&rules::Request>,
        window_sink: Option<bool>,
        phase: rules::Phase,
    ) -> Vec<rules::Diagnostic> {
        rules::check(
            phase,
            &rules::Input {
                plan: self,
                read,
                task_limit: configured_task_limit().ok(),
                request,
                window_sink,
            },
        )
    }

    /// The reader flags of ordinary run and resume on one backend.
    pub(super) fn ordinary_read(postgres: bool) -> rules::Read {
        rules::Read {
            materialization: false,
            allow_object_repair: false,
            ordinary: Some(if postgres {
                OrdinaryExecution::Postgres
            } else {
                OrdinaryExecution::Sqlite
            }),
            allow_linked_named: false,
            scheduled_root: false,
            engine: false,
        }
    }

    /// The reader flags of linked reruns and linked resume.
    pub(super) fn linked_read() -> rules::Read {
        rules::Read {
            materialization: false,
            allow_object_repair: true,
            ordinary: None,
            allow_linked_named: true,
            scheduled_root: false,
            engine: false,
        }
    }

    /// `flow-local plan check`: every table row for this request, in order,
    /// without opening any store. A malformed frame is one diagnostic.
    pub(super) fn check_request(
        stdin: impl Read,
        request: &rules::Request,
        window_sink: impl FnOnce(&Self) -> Option<bool>,
        engine: impl FnOnce(&Self) -> bool,
    ) -> Vec<rules::Diagnostic> {
        let plan = match Self::decode(stdin) {
            Ok(plan) => plan,
            Err(diagnostic) => return vec![diagnostic],
        };
        let mut read = match request.command {
            rules::Command::Run | rules::Command::Resume => Self::ordinary_read(request.postgres),
            _ => Self::linked_read(),
        };
        read.engine = engine(&plan);
        let sink = window_sink(&plan);
        let mut phases = vec![rules::Phase::Request, rules::Phase::Wire];
        if matches!(
            request.command,
            rules::Command::Run | rules::Command::Resume
        ) {
            phases.extend([rules::Phase::Window, rules::Phase::Admission]);
        }
        phases
            .into_iter()
            .flat_map(|phase| plan.diagnose(read, Some(request), sink, phase))
            .collect()
    }

    /// The plan declares structural columns: asset roles or bound parameters.
    pub fn has_structure(&self) -> bool {
        !self.assets.is_empty()
            || self
                .tasks
                .iter()
                .any(|task| !task.bind.is_empty() || task.function.is_some())
    }

    pub fn has_recorded_assets(&self) -> bool {
        self.tasks.iter().any(|task| task.record_assets)
    }

    /// `loss_policy` on the deferral root permits only re-entry from its
    /// committed checkpoint after a lost continuation: an unconfigured
    /// scalar root on SQLite or PostgreSQL, with no classified retry or
    /// deadline. No other task in
    /// the plan may declare it.
    fn checkpoint_reentry(&self, ordinary: Option<OrdinaryExecution>) -> bool {
        let mut opted_in = self.tasks.iter().filter(|task| task.loss_policy.is_some());
        let (Some(root), None) = (opted_in.next(), opted_in.next()) else {
            return false;
        };
        root.deferral.is_some()
            && root.retry.is_none()
            && root.deadline_at_ms.is_none()
            && match ordinary {
                // Unconfigured SQLite records the scalar root with the plan.
                Some(_) => !self.artifacts,
                None => false,
            }
    }

    /// The size and budget rows of the table at an explicit task limit.
    #[cfg(test)]
    fn check_size_with(&self, limit: usize, materialization: bool) -> Result<()> {
        const SIZE: [&str; 5] = [
            "PLAN_LIMIT_INVALID",
            "PLAN_TOO_LARGE",
            "PLAN_TOO_LARGE_FOR_ROUTE",
            "BUDGETS_INVALID",
            "BUDGETS_UNSUPPORTED",
        ];
        let mut read = Self::linked_read();
        read.materialization = materialization;
        let input = rules::Input {
            plan: self,
            read,
            task_limit: Some(limit),
            request: None,
            window_sink: None,
        };
        let diagnostics = rules::check(rules::Phase::Wire, &input)
            .into_iter()
            .filter(|diagnostic| SIZE.contains(&diagnostic.code))
            .collect();
        refuse_at(diagnostics, Some(limit))
    }

    /// Routes that read, stage or verify their whole graph per attempt keep
    /// the measured specialized-route bound.
    pub fn specialized_route(&self, materialization: bool) -> bool {
        materialization
            || self.has_named()
            || self.has_deferral()
            || self.keyed_child.is_some()
            || self.monthly_window.is_some()
            || self.repair_source.is_some()
            || self.requested_asset.is_some()
            || self.requested_assets.is_some()
            || self.completed_empty
            || self.empty_asset.is_some()
            || self.tasks.iter().any(|task| {
                task.once.is_some()
                    || !task.assets.is_empty()
                    || task.subsettable
                    || task.semantic_yield.is_some()
                    || task.loss_policy.is_some()
            })
    }

    pub fn has_deferral(&self) -> bool {
        self.tasks.iter().any(|task| task.deferral.is_some())
    }

    pub fn has_all_done(&self) -> bool {
        self.tasks.iter().any(|task| task.trigger_rule.is_some())
    }

    pub fn has_objects(&self) -> bool {
        self.tasks.iter().any(|task| task.output_codec.is_some())
    }

    pub fn has_named(&self) -> bool {
        self.tasks
            .iter()
            .any(|task| !task.named_outputs.is_empty() || !task.input_slots.is_empty())
    }

    pub(super) fn named_graph(&self) -> Result<(&Task, Vec<&Task>)> {
        if !(2..=3).contains(&self.tasks.len()) {
            return Err(Error::Contract);
        }
        let (producers, consumers): (Vec<_>, Vec<_>) = self
            .tasks
            .iter()
            .partition(|task| !task.named_outputs.is_empty());
        let [producer] = producers.as_slice() else {
            return Err(Error::Contract);
        };
        if !flow_store::native_task::SqliteTaskStore::supports_stock_named_slots(
            &producer.named_outputs,
        ) || !producer.inputs.is_empty()
            || !producer.input_slots.is_empty()
            || producer
                .named_outputs
                .keys()
                .any(|slot| !identifier(slot) || slot == "result")
            || consumers.iter().any(|consumer| {
                consumer.input_slots.len() != 1
                    || consumer.inputs.len() != 1
                    || !consumer.input_slots.iter().all(|(parameter, slot)| {
                        consumer.inputs.get(parameter) == Some(&producer.name)
                            && producer.named_outputs.contains_key(slot)
                    })
            })
        {
            return Err(Error::Contract);
        }
        Ok((producer, consumers))
    }

    pub fn is_json_object_plan(&self) -> bool {
        self.artifacts
            && self.has_objects()
            && self.tasks.iter().all(|task| {
                task.output_codec
                    .as_ref()
                    .is_none_or(|codec| codec.id == CodecId::Json)
            })
    }

    /// Local managed-object handoff accepts built-in JSON and trusted
    /// pickle v1, and packaged custom codecs with verified origins, on both
    /// local backends.
    pub fn is_local_object_plan(&self) -> bool {
        self.artifacts && self.object_plan().is_some_and(|objects| objects.is_valid())
    }

    fn valid_codec_origins(&self, execution: Option<OrdinaryExecution>) -> bool {
        let modules: BTreeSet<_> = if execution.is_some() {
            self.tasks
                .iter()
                .flat_map(|task| {
                    task.named_outputs.values().chain(
                        // PostgreSQL pins custom codec origins on its
                        // object route.
                        task.output_codec
                            .iter()
                            .filter(|_| matches!(execution, Some(OrdinaryExecution::Postgres))),
                    )
                })
                .filter_map(|codec| codec.module.as_deref())
                .collect()
        } else {
            BTreeSet::new()
        };
        self.codec_origins
            .iter()
            .map(|(module, _)| module.as_str())
            .eq(modules)
            && self
                .codec_origins
                .iter()
                .all(|(_, digest)| valid_digest(digest))
    }

    pub fn object_plan(&self) -> Option<ObjectPlan> {
        self.has_objects().then(|| ObjectPlan {
            outputs: self
                .tasks
                .iter()
                .filter_map(|task| {
                    task.output_codec
                        .clone()
                        .map(|codec| (task.name.clone(), codec))
                })
                .collect(),
        })
    }

    /// An unconfigured object graph on either local backend may add
    /// control-only `all_done` joins and absolute task cutoffs, in one plan
    /// and beside classified retries (the scalar route keeps joins and
    /// cutoffs apart). Linked and repaired revisions, named
    /// outputs, deferral and asset declarations keep their own routes.
    fn is_scheduled_object_plan(&self, ordinary: Option<OrdinaryExecution>) -> bool {
        ordinary.is_some()
            && self.has_objects()
            && self.repair_source.is_none()
            && self.keyed_child.is_none()
            && !self.has_named()
            && !self.has_deferral()
            && self.tasks.iter().all(|task| {
                task.assets.is_empty()
                    && task.loss_policy.is_none()
                    && task.once.is_none()
                    && task.trigger_rule.is_none_or(|rule| !rule.is_hook())
            })
    }

    pub fn has_deadlines(&self) -> bool {
        self.tasks.iter().any(|task| task.deadline_at_ms.is_some())
    }

    pub fn has_once(&self) -> bool {
        self.tasks.iter().any(|task| task.once.is_some())
    }

    pub fn has_extended_retry(&self) -> bool {
        self.tasks
            .iter()
            .any(|task| task.retry.as_ref().is_some_and(|retry| retry.is_extended()))
    }

    pub fn asset_producers(&self) -> Result<BTreeMap<&str, &str>> {
        let mut producers = BTreeMap::new();
        for task in &self.tasks {
            for key in &task.assets {
                if producers.len() >= 64
                    || producers.insert(key.as_str(), task.name.as_str()).is_some()
                {
                    return Err(Error::Contract);
                }
            }
        }
        Ok(producers)
    }

    /// Repeated ascending-name passes, each emitting every task whose
    /// upstreams were emitted earlier (including earlier in the same pass).
    /// Computed in linear time so a plan at the configured limit stays cheap.
    pub fn topological(&self) -> Result<Vec<&Task>> {
        let by_name = self
            .tasks
            .iter()
            .map(|task| (task.name.as_str(), task))
            .collect::<BTreeMap<_, _>>();
        if by_name.len() != self.tasks.len() {
            return Err(Error::Contract);
        }
        let mut waiting = BTreeMap::new();
        let mut successors = BTreeMap::<&str, Vec<&str>>::new();
        let mut now = BTreeSet::new();
        for (name, task) in &by_name {
            let upstreams = task
                .predecessors()
                .into_iter()
                .map(|upstream| {
                    by_name
                        .get_key_value(upstream.as_str())
                        .map(|(key, _)| *key)
                        .ok_or(Error::Contract) // missing upstream
                })
                .collect::<Result<BTreeSet<_>>>()?;
            if upstreams.is_empty() {
                now.insert(*name);
            }
            for upstream in &upstreams {
                successors.entry(*upstream).or_default().push(*name);
            }
            waiting.insert(*name, upstreams.len());
        }
        let mut order = Vec::with_capacity(by_name.len());
        let mut next = BTreeSet::new();
        while let Some(name) = now.pop_first().or_else(|| {
            now = std::mem::take(&mut next);
            now.pop_first()
        }) {
            order.push(by_name[name]);
            for successor in successors.get(name).into_iter().flatten() {
                let count = waiting.get_mut(successor).ok_or(Error::Contract)?;
                *count -= 1;
                if *count == 0 {
                    // Later in this pass, or at its position in the next one.
                    if *successor > name {
                        now.insert(*successor);
                    } else {
                        next.insert(*successor);
                    }
                }
            }
        }
        if order.len() != by_name.len() {
            return Err(Error::Contract); // cycle
        }
        Ok(order)
    }

    pub fn digest(&self) -> Result<String> {
        let graph_revision = self.graph_revision()?;
        Ok(match &self.monthly_window {
            Some(window) => window.profile.scalar_revision(
                &graph_revision,
                &window.window_pin,
                window.exact_input_pin.as_deref(),
            ),
            None => graph_revision,
        })
    }

    pub fn graph_revision(&self) -> Result<String> {
        let mut bytes = b"rustflow/local-preview/plan/v1\0".to_vec();
        serde_json::to_writer(&mut bytes, self).map_err(|_| Error::Contract)?;
        Ok(blob_digest(&bytes))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum Scalar {
    Null,
    Bool(bool),
    Integer(i64),
}

impl<'de> Deserialize<'de> for Scalar {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Inline;
        impl de::Visitor<'_> for Inline {
            type Value = Scalar;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("null, a boolean or a signed 64-bit integer")
            }

            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(Scalar::Null)
            }

            fn visit_bool<E: de::Error>(self, value: bool) -> std::result::Result<Self::Value, E> {
                Ok(Scalar::Bool(value))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<Self::Value, E> {
                Ok(Scalar::Integer(value))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<Self::Value, E> {
                i64::try_from(value)
                    .map(Scalar::Integer)
                    .map_err(|_| de::Error::custom("worker integer exceeds range"))
            }
        }
        // Serde's untagged unit variant also accepts an empty object; only
        // explicit null may represent this scalar here.
        d.deserialize_any(Inline)
    }
}

impl Scalar {
    pub fn from_bundle(bundle: &ResultBundle) -> Result<Self> {
        if !bundle.is_inline_ordinary() {
            return Err(Error::Native);
        }
        match bundle.proposal() {
            ProposedOutcome::Succeeded {
                returned: Some(value),
                ..
            } => Self::from_return(value),
            _ => Err(Error::Native),
        }
    }

    pub fn from_return(value: &ReturnValue) -> Result<Self> {
        match value {
            ReturnValue::Null => Ok(Self::Null),
            ReturnValue::Bool(value) => Ok(Self::Bool(*value)),
            ReturnValue::Integer(value) => Ok(Self::Integer(*value)),
            ReturnValue::Artifact(_) => Err(Error::Native),
        }
    }

    pub fn into_return(self) -> ReturnValue {
        match self {
            Self::Null => ReturnValue::Null,
            Self::Bool(value) => ReturnValue::Bool(value),
            Self::Integer(value) => ReturnValue::Integer(value),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum WireValue {
    Scalar(Scalar),
    Bytes(BytesValue),
}

impl WireValue {
    pub fn bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_ARTIFACT_BYTES {
            return Err(Error::Contract);
        }
        Ok(Self::Bytes(BytesValue {
            bytes: bytes.to_vec(),
        }))
    }

    pub fn into_bytes(self) -> Option<Vec<u8>> {
        match self {
            Self::Bytes(value) => Some(value.bytes),
            Self::Scalar(_) => None,
        }
    }
}

/// Inline transport only: no artifact reference, path, or URL is accepted here.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BytesValue {
    #[serde(rename = "bytes_hex", serialize_with = "serialize_hex")]
    bytes: Vec<u8>,
}

impl std::fmt::Debug for BytesValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BytesValue")
            .field("len", &self.bytes.len())
            .finish()
    }
}

impl BytesValue {
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

fn serialize_hex<S: Serializer>(bytes: &[u8], s: S) -> std::result::Result<S::Ok, S::Error> {
    s.serialize_str(&hex(bytes))
}

impl<'de> Deserialize<'de> for BytesValue {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Hex {
            bytes_hex: String,
        }

        let Object(Hex { bytes_hex }) = Object::deserialize(d)?;
        if bytes_hex.len() > 2 * MAX_ARTIFACT_BYTES {
            return Err(de::Error::custom("worker bytes value exceeds limit"));
        }
        let bytes = decode_hex(&bytes_hex).map_err(|_| de::Error::custom("invalid worker hex"))?;
        Ok(Self { bytes })
    }
}

#[derive(Serialize)]
pub struct Request<'a> {
    pub version: u8,
    pub source: &'a str,
    pub task: &'a str,
    pub inputs: BTreeMap<&'a str, WireValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_io: Option<ObjectIo<'a>>,
    #[serde(skip_serializing_if = "is_false")]
    pub artifacts: bool,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    pub materialization_assets: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialization_slots: Option<&'a BTreeMap<String, &'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_asset: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_assets: Option<&'a [String]>,
    #[serde(skip_serializing_if = "is_false")]
    pub completed_empty: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub empty_asset: Option<&'a str>,
    /// An ordinary recorded-asset task: its declared keys and check names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded_assets: Option<RecordedAssets<'a>>,
}

#[derive(Serialize)]
pub struct RecordedAssets<'a> {
    pub assets: &'a [String],
    pub subset: bool,
    pub checks: Vec<&'a str>,
}

#[derive(Serialize)]
pub struct ObjectIo<'a> {
    pub inputs: BTreeMap<&'a str, ObjectFile<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<ObjectFile<'a>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub outputs: BTreeMap<&'a str, ObjectFile<'a>>,
    #[serde(skip_serializing_if = "<[(String, String)]>::is_empty")]
    pub codec_origins: &'a [(String, String)],
}

#[derive(Serialize)]
pub struct ObjectFile<'a> {
    pub slot: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    pub codec: &'a ObjectCodec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    version: u8,
    status: Status,
    #[serde(default, deserialize_with = "present_failure")]
    stage: Option<AttemptFailure>,
    #[serde(default, deserialize_with = "present_size")]
    size: Option<u64>,
    #[serde(default, deserialize_with = "present_sizes")]
    sizes: Option<BTreeMap<String, u64>>,
    #[serde(default, deserialize_with = "present_value")]
    value: Option<WireValue>,
    #[serde(default, deserialize_with = "present_outputs")]
    outputs: Option<OutputBytes>,
    #[serde(default, deserialize_with = "present_string")]
    asset: Option<String>,
    #[serde(default, deserialize_with = "present_string")]
    empty_asset: Option<String>,
    #[serde(default, deserialize_with = "present_recorded")]
    recorded: Option<OutputBytes>,
    #[serde(default, deserialize_with = "present_checks")]
    checks: Option<BTreeMap<String, Verdict>>,
}

fn present_recorded<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<OutputBytes>, D::Error> {
    struct Recorded;
    impl<'de> de::Visitor<'de> for Recorded {
        type Value = OutputBytes;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded map of recorded asset keys to bytes")
        }

        fn visit_map<A: de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut outputs = BTreeMap::new();
            let mut total = 0;
            while let Some((key, value)) = map.next_entry::<String, BytesValue>()? {
                total += value.bytes.len();
                if outputs.len() == MAX_RECORDED_ASSETS
                    || total > MAX_ARTIFACT_BYTES
                    || !valid_preview_asset_key(&key)
                    || outputs.insert(key, value.bytes).is_some()
                {
                    return Err(de::Error::custom("invalid recorded outputs"));
                }
            }
            if outputs.is_empty() {
                return Err(de::Error::custom("a recorded reply needs an output"));
            }
            Ok(outputs)
        }
    }
    d.deserialize_map(Recorded).map(Some)
}

/// A reported check result: the predicate passed, failed, or could not be
/// evaluated. An unreported declared check is recorded as not run.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireVerdict {
    Pass,
    Fail,
    Error,
}

fn present_checks<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<BTreeMap<String, Verdict>>, D::Error> {
    let checks: BTreeMap<String, Verdict> = BTreeMap::<String, WireVerdict>::deserialize(d)?
        .into_iter()
        .map(|(name, verdict)| {
            let verdict = match verdict {
                WireVerdict::Pass => Verdict::Pass,
                WireVerdict::Fail => Verdict::Fail,
                WireVerdict::Error => Verdict::Error,
            };
            (name, verdict)
        })
        .collect();
    if checks.len() > MAX_ASSET_CHECKS || !checks.keys().all(|name| identifier(name)) {
        return Err(de::Error::custom("invalid check results"));
    }
    Ok(Some(checks))
}

fn present_sizes<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<BTreeMap<String, u64>>, D::Error> {
    unique_map(d, 2, "sizes").map(Some)
}
fn present_failure<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<AttemptFailure>, D::Error> {
    AttemptFailure::deserialize(d).map(Some)
}

fn present_size<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<u64>, D::Error> {
    u64::deserialize(d).map(Some)
}

type OutputBytes = BTreeMap<String, Vec<u8>>;

fn present_outputs<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<OutputBytes>, D::Error> {
    d.deserialize_map(Outputs::<false>).map(Some)
}

struct Outputs<const BY_SLOT: bool>;
impl<'de, const BY_SLOT: bool> de::Visitor<'de> for Outputs<BY_SLOT> {
    type Value = OutputBytes;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a bounded map of exact output keys to bytes")
    }

    fn visit_map<A: de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let max_slots = if BY_SLOT { MAX_MAPPED_DAYS + 1 } else { 4 };
        let min_slots = if BY_SLOT { 3 } else { 2 };
        let mut outputs = BTreeMap::new();
        let mut total = 0;
        while let Some((key, value)) = map.next_entry::<String, BytesValue>()? {
            total += value.bytes.len();
            if outputs.len() == max_slots
                || total > MAX_ARTIFACT_BYTES
                // Slot keys are instead compared with the full pinned set
                // by parse_mapped_slots_reply.
                || (!BY_SLOT && !valid_preview_asset_key(&key))
                || outputs.insert(key, value.bytes).is_some()
            {
                return Err(de::Error::custom("invalid materialization outputs"));
            }
        }
        if outputs.len() < min_slots {
            return Err(de::Error::custom(if BY_SLOT {
                "mapped materialization requires at least three exact slots"
            } else {
                "materialization batch requires at least two outputs"
            }));
        }
        Ok(outputs)
    }
}

fn exact_slots<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<OutputBytes, D::Error> {
    d.deserialize_map(Outputs::<true>)
}

/// Only the v3 mapped request can enable this reply decoder.
pub(super) fn parse_mapped_slots_reply(
    bytes: &[u8],
    expected: &BTreeMap<String, &str>,
) -> Result<AttemptReply> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SlotsReply {
        version: u8,
        status: SlotsStatus,
        #[serde(deserialize_with = "exact_slots")]
        slots: OutputBytes,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum SlotsStatus {
        Succeeded,
    }
    if bytes.len() > MAX_REPLY_BYTES {
        return Err(Error::Child);
    }
    let Object(SlotsReply {
        version: 3,
        status: SlotsStatus::Succeeded,
        slots,
    }) = serde_json::from_slice(bytes).map_err(|_| Error::Child)?
    else {
        return Err(Error::Child);
    };
    if !slots.keys().eq(expected.keys()) {
        return Err(Error::Child);
    }
    Ok(AttemptReply::Materialized(slots))
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Succeeded,
    Object,
    NamedObjects,
    ObjectFailed,
    ResourceFailed,
    CompletedEmpty,
    Mixed,
    Failed,
    Retryable,
}

fn present_value<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<WireValue>, D::Error> {
    WireValue::deserialize(d).map(Some)
}

#[derive(Debug, PartialEq, Eq)]
pub enum AttemptReply {
    Succeeded(WireValue),
    Object(u64),
    NamedObjects(BTreeMap<String, u64>),
    ObjectFailed(ObjectFailure),
    ResourceFailed(ResourceFailure),
    CompletedEmpty,
    Mixed {
        asset: String,
        empty_asset: String,
        bytes: BytesValue,
    },
    Materialized(OutputBytes),
    /// Recorded asset outputs with reported check verdicts by check name.
    Recorded(OutputBytes, BTreeMap<String, Verdict>),
    Failed,
    Retryable,
    Deferred {
        delay_ms: u32,
        bytes: Vec<u8>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeferredReply<'a> {
    version: u8,
    status: DeferredStatus,
    delay_ms: u32,
    checkpoint_hex: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum DeferredStatus {
    Deferred,
}

/// Only the first checkpoint segment can return a cooperative end.
pub(super) fn parse_checkpoint_reply(bytes: &[u8]) -> Result<AttemptReply> {
    if bytes.len() > MAX_REPLY_BYTES {
        return Err(Error::Child);
    }
    if let Ok(Object(DeferredReply {
        version: 1,
        status: DeferredStatus::Deferred,
        delay_ms,
        checkpoint_hex,
    })) = serde_json::from_slice(bytes)
    {
        if !(2..=2 * flow_store::native_task::local_preview::MAX_AUTHORED_CHECKPOINT_BYTES)
            .contains(&checkpoint_hex.len())
        {
            return Err(Error::Child);
        }
        return Ok(AttemptReply::Deferred {
            delay_ms,
            bytes: decode_hex(checkpoint_hex).map_err(|_| Error::Child)?,
        });
    }
    parse_reply(bytes)
}

/// Set only for a directly launched plain worker; it then appends its report.
pub(super) const WORKER_REPORT_ENV: &str = "FLOW_LOCAL_WORKER_REPORT";

/// Optional worker report on a second line after the reply object. The
/// instants are the worker's own wall clock, not the coordinator clock.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct WireReport {
    started_at_ms: i64,
    finished_at_ms: i64,
    #[serde(default)]
    cpu_ms: Option<i64>,
    #[serde(default)]
    peak_rss_bytes: Option<i64>,
    #[serde(default)]
    error: Option<WireError>,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct WireError {
    #[serde(rename = "type")]
    class: String,
    message: String,
}

impl WireReport {
    /// The stored report. Failure text is kept only for an attempt that did
    /// not finish, and always passes the redaction rule first.
    pub(super) fn attempt_report(
        &self,
        failed: bool,
    ) -> flow_model::native_lifecycle::AttemptReport {
        flow_model::native_lifecycle::AttemptReport {
            started_at_ms: Some(self.started_at_ms),
            finished_at_ms: Some(self.finished_at_ms),
            cpu_ms: self.cpu_ms,
            peak_rss_bytes: self.peak_rss_bytes,
            failure_message: self.error.as_ref().filter(|_| failed).map(|error| {
                flow_model::native_lifecycle::redact_failure(&error.class, &error.message)
            }),
            limits: Vec::new(),
            consumption: None,
        }
    }
}

thread_local! {
    // The child exchange runs on its worker's thread; the runner takes the
    // report after the attempt body returns.
    static REPORT: std::cell::RefCell<Option<WireReport>> = const { std::cell::RefCell::new(None) };
}

/// Take the report of the last exchange on this thread, if any.
pub(super) fn take_report() -> Option<WireReport> {
    REPORT.with(|report| report.borrow_mut().take())
}

/// Split an optional report line from a reply. Compact reply JSON has no raw
/// newline. A malformed report is dropped: telemetry never decides an outcome.
pub(super) fn split_report(mut reply: Vec<u8>) -> Vec<u8> {
    let report = reply.iter().position(|&byte| byte == b'\n').map(|at| {
        let line = reply.split_off(at);
        serde_json::from_slice::<Object<WireReport>>(&line[1..])
            .ok()
            .map(|Object(report)| report)
    });
    REPORT.with(|slot| *slot.borrow_mut() = report.flatten());
    reply
}

/// A well-formed known failure is distinct from an uncertain exchange.
pub fn parse_reply(bytes: &[u8]) -> Result<AttemptReply> {
    if bytes.len() > MAX_REPLY_BYTES {
        return Err(Error::Child);
    }
    let Object(reply): Object<Reply> = serde_json::from_slice(bytes).map_err(|_| Error::Child)?;
    if matches!(reply.status, Status::NamedObjects) || reply.sizes.is_some() {
        return match (reply.status, reply.sizes) {
            (Status::NamedObjects, Some(sizes))
                if reply.version == 1
                    && reply.stage.is_none()
                    && reply.size.is_none()
                    && reply.value.is_none()
                    && reply.outputs.is_none()
                    && reply.recorded.is_none()
                    && reply.checks.is_none()
                    && reply.asset.is_none()
                    && reply.empty_asset.is_none()
                    && sizes.len() == 2
                    && sizes
                        .keys()
                        .all(|name| identifier(name) && name != "result") =>
            {
                Ok(AttemptReply::NamedObjects(sizes))
            }
            _ => Err(Error::Child),
        };
    }
    match (reply.status, reply.size) {
        (Status::Object, Some(size)) => {
            return if reply.version == 1
                && reply.stage.is_none()
                && reply.value.is_none()
                && reply.outputs.is_none()
                && reply.recorded.is_none()
                && reply.checks.is_none()
                && reply.asset.is_none()
                && reply.empty_asset.is_none()
            {
                Ok(AttemptReply::Object(size))
            } else {
                Err(Error::Child)
            };
        }
        (Status::Object, None) | (_, Some(_)) => return Err(Error::Child),
        _ => {}
    }
    if matches!(reply.status, Status::ObjectFailed | Status::ResourceFailed)
        || reply.stage.is_some()
    {
        return match (
            reply.version,
            reply.status,
            reply.stage,
            reply.value,
            reply.outputs,
            reply.asset,
            reply.empty_asset,
        ) {
            (
                1,
                Status::ObjectFailed,
                Some(AttemptFailure::Object(stage)),
                None,
                None,
                None,
                None,
            ) => Ok(AttemptReply::ObjectFailed(stage)),
            (
                1,
                Status::ResourceFailed,
                Some(AttemptFailure::Resource(stage)),
                None,
                None,
                None,
                None,
            ) => Ok(AttemptReply::ResourceFailed(stage)),
            _ => Err(Error::Child),
        };
    }
    if matches!(reply.status, Status::Mixed) {
        return match (
            reply.version,
            reply.asset,
            reply.empty_asset,
            reply.value,
            reply.outputs,
        ) {
            (1, Some(asset), Some(empty_asset), Some(WireValue::Bytes(bytes)), None)
                if asset != empty_asset
                    && valid_preview_asset_key(&asset)
                    && valid_preview_asset_key(&empty_asset) =>
            {
                Ok(AttemptReply::Mixed {
                    asset,
                    empty_asset,
                    bytes,
                })
            }
            _ => Err(Error::Child),
        };
    }
    if reply.asset.is_some() || reply.empty_asset.is_some() {
        return Err(Error::Child);
    }
    if reply.recorded.is_some() || reply.checks.is_some() {
        return match (
            reply.version,
            reply.status,
            reply.value,
            reply.outputs,
            reply.recorded,
        ) {
            (1, Status::Succeeded, None, None, Some(outputs)) => Ok(AttemptReply::Recorded(
                outputs,
                reply.checks.unwrap_or_default(),
            )),
            _ => Err(Error::Child),
        };
    }
    match (reply.version, reply.status, reply.value, reply.outputs) {
        (1, Status::Succeeded, Some(value), None) => Ok(AttemptReply::Succeeded(value)),
        (1, Status::Succeeded, None, Some(outputs)) => Ok(AttemptReply::Materialized(outputs)),
        (1, Status::CompletedEmpty, None, None) => Ok(AttemptReply::CompletedEmpty),
        (1, Status::Failed, None, None) => Ok(AttemptReply::Failed),
        (1, Status::Retryable, None, None) => Ok(AttemptReply::Retryable),
        _ => Err(Error::Child),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_line_is_split_redacted_and_never_decides_the_outcome() {
        let reply = br#"{"version":1,"status":"failed"}"#;
        let mut framed = reply.to_vec();
        framed.extend_from_slice(
            br#"
{"started_at_ms":10,"finished_at_ms":12,"cpu_ms":1,"peak_rss_bytes":4096,"error":{"type":"ValueError","message":"bad\npassword=hunter2"}}"#,
        );
        assert_eq!(split_report(framed), reply);
        assert!(matches!(parse_reply(reply).unwrap(), AttemptReply::Failed));
        let report = take_report().unwrap();
        assert!(take_report().is_none());
        let failed = report.attempt_report(true);
        assert!(failed.is_valid());
        assert_eq!(
            failed.failure_message.as_deref(),
            Some("ValueError: bad password=[REDACTED]")
        );
        assert_eq!(report.attempt_report(false).failure_message, None);
        // No line, a malformed line, or unknown fields leave no report.
        for tail in [
            &b""[..],
            b"\n{",
            b"\n{\"started_at_ms\":1,\"finished_at_ms\":2,\"extra\":0}",
        ] {
            let mut framed = reply.to_vec();
            framed.extend_from_slice(tail);
            assert_eq!(split_report(framed), reply);
            assert!(take_report().is_none());
        }
    }

    fn read_tasks(tasks: &str) -> Result<Plan> {
        Plan::read(format!(r#"{{"version":1,"source":"...","tasks":[{tasks}]}}"#).as_bytes())
    }

    #[test]
    fn recorded_assets_share_a_fresh_ordinary_graph_with_objects_only() {
        let read = |tasks: &str, artifacts: bool, sqlite: bool| {
            let raw = format!(
                r#"{{"version":1,"source":"...","artifacts":{artifacts},"tasks":[{tasks}]}}"#
            );
            if sqlite {
                Plan::read_ordinary_sqlite(raw.as_bytes())
            } else {
                Plan::read_ordinary_postgres(raw.as_bytes())
            }
        };
        let object = r#"{"name":"load","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":1024}}"#;
        let publish = r#"{"name":"publish","inputs":{"rows":"load"},"assets":["s:b","s:a"],"record_assets":true,"checks":{"positive":{"asset":"s:a","severity":"warn"}}}"#;
        let subset = r#"{"name":"regions","inputs":{},"assets":["s:c","s:d"],"record_assets":true,"subsettable":true}"#;
        let follow = r#"{"name":"done","inputs":{},"after":["publish","regions"]}"#;
        for sqlite in [true, false] {
            let plan = read(
                &format!("{object},{publish},{subset},{follow}"),
                true,
                sqlite,
            )
            .unwrap();
            assert!(plan.has_recorded_assets());
            assert_eq!(
                plan.tasks
                    .iter()
                    .find(|t| t.name == "publish")
                    .unwrap()
                    .assets,
                ["s:a", "s:b"]
            );
            // Without a local artifact root the route is refused.
            assert!(read(&format!("{publish},{object}"), false, sqlite).is_err());
        }
        // The standalone and generic routes never admit a recording task.
        let raw = format!(r#"{{"version":1,"source":"...","artifacts":true,"tasks":[{subset}]}}"#);
        assert!(Plan::read_materialization(raw.as_bytes()).is_err());
        assert!(Plan::read(raw.as_bytes()).is_err());
        assert!(Plan::read_linked(raw.as_bytes()).is_err());
        for refused in [
            // A data input from a recording task, or a check on an undeclared key.
            format!(r#"{subset},{{"name":"sink","inputs":{{"v":"regions"}}}}"#),
            r#"{"name":"a","inputs":{},"assets":["s:a"],"record_assets":true,"checks":{"c":{"asset":"s:z"}}}"#.into(),
            // Checks or subset without recording; recording without assets.
            r#"{"name":"a","inputs":{},"assets":["s:a"],"checks":{"c":{"asset":"s:a"}}}"#.into(),
            r#"{"name":"a","inputs":{},"record_assets":true}"#.into(),
            r#"{"name":"a","inputs":{},"assets":["s:a"],"record_assets":true,"subsettable":true}"#.into(),
            // Recording tasks take no retry, codec or control rule; plain
            // declarations still cannot share an object graph.
            r#"{"name":"a","inputs":{},"assets":["s:a"],"record_assets":true,"retry":{"delay_ms":1}}"#.into(),
            r#"{"name":"a","inputs":{},"assets":["s:a"],"record_assets":true,"output_codec":{"id":"json","version":1,"max_bytes":1}}"#.into(),
            format!(r#"{object},{{"name":"a","inputs":{{}},"assets":["s:a"]}}"#),
            format!(r#"{subset},{{"name":"j","inputs":{{}},"after":["regions"],"trigger_rule":"all_done"}}"#),
            format!(r#"{subset},{{"name":"d","inputs":{{}},"deadline_at_ms":9999999999999}}"#),
        ] {
            assert!(read(&refused, true, true).is_err(), "{refused}");
        }
        let too_many = (0..17)
            .map(|n| format!(r#""s:k{n}""#))
            .collect::<Vec<_>>()
            .join(",");
        assert!(
            read(
                &format!(
                    r#"{{"name":"a","inputs":{{}},"assets":[{too_many}],"record_assets":true}}"#
                ),
                true,
                true
            )
            .is_err()
        );
    }

    #[test]
    fn recorded_replies_are_distinct_and_bounded() {
        let reply = parse_reply(
            br#"{"version":1,"status":"succeeded","recorded":{"s:a":{"bytes_hex":"6869"}},"checks":{"positive":"fail","other":"error"}}"#,
        )
        .unwrap();
        let AttemptReply::Recorded(outputs, checks) = reply else {
            panic!()
        };
        assert_eq!(outputs["s:a"], b"hi");
        assert_eq!(checks["positive"], Verdict::Fail);
        assert_eq!(checks["other"], Verdict::Error);
        for refused in [
            // No outputs, checks without outputs, a not-run report, a value
            // beside outputs, a bad key, and a non-success status.
            &br#"{"version":1,"status":"succeeded","recorded":{}}"#[..],
            br#"{"version":1,"status":"succeeded","value":1,"checks":{"c":"pass"}}"#,
            br#"{"version":1,"status":"succeeded","recorded":{"s:a":{"bytes_hex":"00"}},"checks":{"c":"not_run"}}"#,
            br#"{"version":1,"status":"succeeded","value":1,"recorded":{"s:a":{"bytes_hex":"00"}}}"#,
            br#"{"version":1,"status":"succeeded","recorded":{"bad":{"bytes_hex":"00"}}}"#,
            br#"{"version":1,"status":"failed","recorded":{"s:a":{"bytes_hex":"00"}}}"#,
            br#"{"version":1,"status":"object","size":1,"recorded":{"s:a":{"bytes_hex":"00"}}}"#,
        ] {
            assert!(parse_reply(refused).is_err(), "{}", String::from_utf8_lossy(refused));
        }
        let oversized = format!(
            r#"{{"version":1,"status":"succeeded","recorded":{{"s:a":{{"bytes_hex":"{}"}}}}}}"#,
            "00".repeat(MAX_ARTIFACT_BYTES + 1)
        );
        assert!(parse_reply(oversized.as_bytes()).is_err());
    }

    #[test]
    fn object_descriptor_requires_managed_artifacts_and_pins_identity() {
        let raw = r#"{"version":1,"source":"...","artifacts":true,"tasks":[{"name":"root","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":1048576}}]}"#;
        let plan = Plan::read(raw.as_bytes()).unwrap();
        let contract = plan.object_plan().unwrap();
        assert!(contract.is_valid());
        assert_eq!(contract.outputs["root"].max_bytes, 1_048_576);
        let changed = raw.replace("1048576", "1048577");
        let replacement = Plan::read(changed.as_bytes()).unwrap();
        assert_ne!(plan.digest().unwrap(), replacement.digest().unwrap());
        assert_ne!(
            contract.digest(),
            replacement.object_plan().unwrap().digest()
        );
        for invalid in [
            raw.replace("\"artifacts\":true", "\"artifacts\":false"),
            raw.replace("1048576", "67108865"),
            raw.replace("\"id\":\"json\"", "\"id\":\"custom\""),
        ] {
            assert!(Plan::read(invalid.as_bytes()).is_err());
        }
        assert!(Plan::read_materialization(raw.as_bytes()).is_err());
    }

    #[test]
    fn object_repair_frame_is_only_read_by_linked_mode() {
        let raw = br#"{"version":1,"source":"old","repair_source":"new","artifacts":true,"tasks":[{"name":"root","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":64}}]}"#;
        assert!(Plan::read(raw.as_slice()).is_err());
        assert!(Plan::read_materialization(raw.as_slice()).is_err());
        let linked = Plan::read_linked(raw.as_slice()).unwrap();
        assert_eq!(linked.source, "old");
        assert_eq!(linked.repair_source.as_deref(), Some("new"));
        assert!(linked.has_objects());
    }

    #[test]
    fn object_reply_carries_only_a_fixed_failure_or_a_logical_size() {
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"object","size":0}"#).unwrap(),
            AttemptReply::Object(0)
        );
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"object_failed","stage":"decode"}"#).unwrap(),
            AttemptReply::ObjectFailed(ObjectFailure::Decode)
        );
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"object_failed","stage":"input_read"}"#).unwrap(),
            AttemptReply::ObjectFailed(ObjectFailure::InputRead)
        );
        for bad in [
            br#"{"version":1,"status":"object","path":"/tmp/file"}"#.as_slice(),
            br#"{"version":1,"status":"object","size":0,"value":null}"#,
            br#"{"version":1,"status":"object"}"#,
            br#"{"version":1,"status":"object","size":null}"#,
            br#"{"version":1,"status":"object","size":true}"#,
            br#"{"version":1,"status":"object","size":-1}"#,
            br#"{"version":1,"status":"object","size":0,"size":1}"#,
            br#"{"version":1,"status":"succeeded","value":1,"size":0}"#,
            br#"{"version":1,"status":"object_failed","stage":"unrecognized"}"#,
            br#"{"version":1,"status":"object_failed","stage":null}"#,
        ] {
            assert!(parse_reply(bad).is_err());
        }
    }

    #[test]
    fn resource_reply_carries_only_a_fixed_resource_stage() {
        assert_eq!(
            parse_reply(
                br#"{"version":1,"status":"resource_failed","stage":"resource_setup_and_cleanup"}"#
            )
            .unwrap(),
            AttemptReply::ResourceFailed(ResourceFailure::SetupAndCleanup)
        );
        for bad in [
            br#"{"version":1,"status":"resource_failed","stage":"decode"}"#.as_slice(),
            br#"{"version":1,"status":"resource_failed","stage":"resource_setup","value":null}"#,
            br#"{"version":1,"status":"resource_failed","stage":"resource_setup","error":"secret"}"#,
            br#"{"version":1,"status":"object_failed","stage":"resource_cleanup"}"#,
        ] {
            assert!(parse_reply(bad).is_err());
        }
    }

    #[test]
    fn mixed_reply_requires_two_distinct_keys_and_only_bytes() {
        let reply = |asset: &str, value: &str| {
            format!(
                r#"{{"version":1,"status":"mixed","asset":"{asset}","empty_asset":"ns:b","value":{value}}}"#
            )
        };
        assert!(matches!(
            parse_reply(reply("ns:a", r#"{"bytes_hex":""}"#).as_bytes()),
            Ok(AttemptReply::Mixed { asset, empty_asset, bytes })
                if asset == "ns:a" && empty_asset == "ns:b" && bytes.bytes.is_empty()
        ));
        assert!(parse_reply(reply("ns:b", r#"{"bytes_hex":""}"#).as_bytes()).is_err());
        assert!(parse_reply(reply("ns:a", "null").as_bytes()).is_err());
        assert!(parse_reply(br#"{"version":1,"status":"failed","empty_asset":"ns:b"}"#).is_err());
    }

    #[test]
    fn completed_empty_reply_cannot_carry_a_value_or_bytes() {
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"completed_empty"}"#).unwrap(),
            AttemptReply::CompletedEmpty,
        );
        for bad in [
            br#"{"version":1,"status":"completed_empty","value":null}"#.as_slice(),
            br#"{"version":1,"status":"completed_empty","value":{"bytes_hex":""}}"#,
            br#"{"version":1,"status":"completed_empty","outputs":{"ns:a":{"bytes_hex":""},"ns:b":{"bytes_hex":""}}}"#,
        ] {
            assert!(parse_reply(bad).is_err());
        }
    }

    #[test]
    fn exact_output_wire_rejects_ambiguous_and_oversized_batches() {
        let reply =
            |outputs: &str| format!(r#"{{"version":1,"status":"succeeded","outputs":{outputs}}}"#);
        let exact = reply(&format!(
            r#"{{"ns:b":{{"bytes_hex":""}},"ns:a":{{"bytes_hex":"{}"}}}}"#,
            "00".repeat(MAX_ARTIFACT_BYTES)
        ));
        assert!(
            matches!(parse_reply(exact.as_bytes()), Ok(AttemptReply::Materialized(rows))
            if rows.keys().map(String::as_str).eq(["ns:a", "ns:b"])
                && rows["ns:a"].len() == MAX_ARTIFACT_BYTES)
        );
        let over = reply(&format!(
            r#"{{"ns:b":{{"bytes_hex":"00"}},"ns:a":{{"bytes_hex":"{}"}}}}"#,
            "00".repeat(MAX_ARTIFACT_BYTES)
        ));
        assert!(parse_reply(over.as_bytes()).is_err());
        for invalid in [
            r#"{"ns:a":{"bytes_hex":"00"},"ns:a":{"bytes_hex":"01"}}"#,
            r#"{"ns:a":{"bytes_hex":"00"}}"#,
            r#"{"ns:a":{"bytes_hex":"00"},"ns:b":{"path":"secret"}}"#,
            "null",
        ] {
            assert!(parse_reply(reply(invalid).as_bytes()).is_err());
        }
        assert!(parse_reply(br#"{"version":1,"status":"succeeded","value":null,"outputs":{"ns:a":{"bytes_hex":""},"ns:b":{"bytes_hex":""}}}"#).is_err());
    }

    #[test]
    fn mapped_slots_reply_is_exact_duplicate_aware_and_byte_bounded() {
        let expected = BTreeMap::from([
            ("civil-day:1730592000".into(), "daily:total"),
            ("civil-day:1730764800".into(), "daily:total"),
            ("whole-asset".into(), "summary:total"),
        ]);
        let first = r#""civil-day:1730592000":{"bytes_hex":"01"}"#;
        let second = r#""civil-day:1730764800":{"bytes_hex":"02"}"#;
        let whole = r#""whole-asset":{"bytes_hex":"03"}"#;
        let frame = |entries: &str| {
            format!(r#"{{"version":3,"status":"succeeded","slots":{{{entries}}}}}"#)
        };
        let exact = frame(&format!("{whole},{second},{first}"));
        assert!(matches!(
            parse_mapped_slots_reply(exact.as_bytes(), &expected),
            Ok(AttemptReply::Materialized(rows))
                if rows.values().map(Vec::as_slice).eq([&[1][..], &[2], &[3]])
        ));
        assert!(parse_reply(exact.as_bytes()).is_err());
        for invalid in [
            frame(&format!("{first},{whole}")),
            frame(&format!("{first},{first},{second},{whole}")),
            frame(&format!(
                "{first},{},{whole}",
                second.replace("1730764800", "1730678400")
            )),
            frame(&format!(
                "{first},{second},{}",
                whole.replace("03", &"00".repeat(MAX_ARTIFACT_BYTES - 1))
            )),
            exact.replace("\"version\":3", "\"version\":1"),
        ] {
            assert!(parse_mapped_slots_reply(invalid.as_bytes(), &expected).is_err());
        }
    }

    #[test]
    fn a_full_month_of_mapped_day_slots_fits_the_reply_bound() {
        // Thirty-one days and the whole asset, with every inline byte used.
        let mut expected: BTreeMap<String, &str> = (0..MAX_MAPPED_DAYS as i64)
            .map(|day| {
                (
                    format!("civil-day:{}", 1730419200 + day * 86400),
                    "daily:total",
                )
            })
            .collect();
        expected.insert("whole-asset".into(), "summary:total");
        let entries = |share: usize| {
            expected
                .keys()
                .enumerate()
                .map(|(index, key)| {
                    let size = if index == 0 { share } else { 0 };
                    format!(r#""{key}":{{"bytes_hex":"{}"}}"#, "00".repeat(size))
                })
                .collect::<Vec<_>>()
                .join(",")
        };
        let frame = |share| {
            format!(
                r#"{{"version":3,"status":"succeeded","slots":{{{}}}}}"#,
                entries(share)
            )
        };
        let full = frame(MAX_ARTIFACT_BYTES);
        assert!(full.len() <= MAX_REPLY_BYTES);
        assert!(matches!(
            parse_mapped_slots_reply(full.as_bytes(), &expected),
            Ok(AttemptReply::Materialized(rows)) if rows.len() == MAX_MAPPED_DAYS + 1
        ));
        assert!(
            parse_mapped_slots_reply(frame(MAX_ARTIFACT_BYTES + 1).as_bytes(), &expected).is_err()
        );
        // A thirty-third slot is refused even when every key is well formed.
        let mut extra = expected.clone();
        extra.insert("civil-day:1733097600".into(), "daily:total");
        let over = frame(0).replace(
            r#""whole-asset""#,
            r#""civil-day:1733097600":{"bytes_hex":""},"whole-asset""#,
        );
        assert!(parse_mapped_slots_reply(over.as_bytes(), &extra).is_err());
    }

    #[test]
    fn asset_producer_bindings_are_unique_and_pin_the_plan() {
        let plain = read_tasks(r#"{"name":"a","inputs":{}}"#).unwrap();
        let left = read_tasks(r#"{"name":"a","inputs":{},"assets":["ns:z","ns:a/x"]}"#).unwrap();
        let right = read_tasks(r#"{"name":"a","inputs":{},"assets":["ns:a/x","ns:z"]}"#).unwrap();
        assert_ne!(left.digest().unwrap(), plain.digest().unwrap());
        assert_eq!(left.digest().unwrap(), right.digest().unwrap());
        for tasks in [
            r#"{"name":"a","inputs":{},"assets":["ns:z","ns:z"]}"#,
            r#"{"name":"a","inputs":{},"assets":["ns:z"]},{"name":"b","inputs":{},"assets":["ns:z"]}"#,
            r#"{"name":"a","inputs":{},"assets":["ns:z@2026"]}"#,
        ] {
            assert!(read_tasks(tasks).is_err());
        }
    }

    #[test]
    fn after_requires_a_bounded_array_of_unique_identifiers() {
        for after in [
            "null",
            "{}",
            "true",
            r#""producer""#,
            "[null]",
            "[1]",
            "[[]]",
            r#"[""]"#,
            r#"["has-hyphen"]"#,
            r#"["1producer"]"#,
            r#"["é"]"#,
            r#"["producer","\u0070roducer"]"#,
        ] {
            assert!(
                read_tasks(&format!(
                    r#"{{"name":"consumer","inputs":{{}},"after":{after}}}"#
                ))
                .is_err(),
                "{after}"
            );
        }
        assert!(read_tasks(r#"{"name":"consumer","inputs":{},"after":[],"after":[]}"#).is_err());

        let read_after = |after| {
            read_tasks(&format!(
                r#"{{"name":"consumer","inputs":{{}},"after":{after}}}"#
            ))
        };
        let names: Vec<_> = (0..=64).map(|i| format!("_producer{i:02}")).collect();
        let array = |count| serde_json::to_string(&names[..count]).unwrap();
        assert_eq!(read_after(array(64)).unwrap().tasks[0].after, names[..64]);
        assert!(read_after(array(65)).is_err());
        assert!(read_after(format!("[\"{}\"]", "a".repeat(65))).is_err());
    }

    #[test]
    fn topological_uses_the_deduplicated_data_and_control_union() {
        let plan = read_tasks(
            r#"{"name":"a_join","inputs":{"left":"z_data","right":"z_data"},"after":["z_data","b_gate"]},
               {"name":"b_gate","inputs":{},"after":["root"]},
               {"name":"z_data","inputs":{"value":"root"}},
               {"name":"root","inputs":{}}"#,
        )
        .unwrap();
        let order = plan.topological().unwrap();
        assert_eq!(order.first().unwrap().name, "root");
        let join = order.last().unwrap();
        assert_eq!(join.name, "a_join");
        assert_eq!(join.predecessors(), ["b_gate", "z_data"]);
        assert_eq!(join.inputs.len(), 2);
    }

    fn chain_plan(count: usize, extra: &str) -> Plan {
        Plan::read(chain_raw(count, extra).as_bytes()).unwrap()
    }

    fn chain_raw(count: usize, extra: &str) -> String {
        let tasks = (0..count)
            .map(|i| {
                let after = if i == 0 {
                    String::new()
                } else {
                    format!(r#""t{}""#, i - 1)
                };
                format!(r#"{{"name":"t{i}","inputs":{{}},"after":[{after}]}}"#)
            })
            .collect::<Vec<_>>()
            .join(",");
        format!(r#"{{"version":1,"source":"...","tasks":[{tasks}]{extra}}}"#)
    }

    #[test]
    fn plan_size_is_refused_above_the_limit_never_truncated() {
        let plan = chain_plan(300, "");
        assert!(plan.check_size_with(300, false).is_ok());
        assert!(matches!(
            plan.check_size_with(299, false),
            Err(Error::PlanTooLarge(299))
        ));
        // A specialized route keeps the 64-task bound.
        assert!(matches!(
            plan.check_size_with(300, true),
            Err(Error::RouteTooLarge)
        ));
        assert!(chain_plan(64, "").check_size_with(300, true).is_ok());
        let message = Error::PlanTooLarge(299).message();
        assert!(message.starts_with("PLAN_TOO_LARGE: the plan has more than 299 tasks"));
        assert_eq!(plan.topological().unwrap().len(), 300);
    }

    #[test]
    fn plan_budgets_are_validated_pinned_and_route_limited() {
        let budgets = r#","budgets":{"task_ms":2000,"exchange_ms":1000,"staging_ms":6000}"#;
        let plan = chain_plan(3, budgets);
        assert_eq!(
            plan.budgets,
            Some(PreviewBudgets {
                task_ms: 2_000,
                exchange_ms: 1_000,
                staging_ms: 6_000
            })
        );
        assert!(plan.check_size_with(10, false).is_ok());
        assert_ne!(plan.digest().unwrap(), chain_plan(3, "").digest().unwrap());
        // Omitted budgets keep the v1 bytes and digest.
        assert!(
            !serde_json::to_string(&chain_plan(3, ""))
                .unwrap()
                .contains("budgets")
        );
        for invalid in [
            r#","budgets":{"task_ms":2000,"exchange_ms":1000,"staging_ms":6001}"#,
            r#","budgets":{"task_ms":999,"exchange_ms":1000,"staging_ms":10}"#,
            r#","budgets":{"task_ms":2000,"exchange_ms":60001,"staging_ms":10}"#,
        ] {
            assert!(matches!(
                Plan::read(chain_raw(3, invalid).as_bytes()),
                Err(Error::BudgetsInvalid)
            ));
        }
        for malformed in [
            r#","budgets":{"task_ms":2000,"exchange_ms":1000}"#,
            r#","budgets":{"task_ms":2000,"exchange_ms":1000,"staging_ms":10,"x":1}"#,
            r#","budgets":[2000,1000,10]"#,
            r#","budgets":null"#,
        ] {
            let tasks = r#"{"name":"t0","inputs":{}}"#;
            let raw = format!(r#"{{"version":1,"source":"...","tasks":[{tasks}]{malformed}}}"#);
            assert!(Plan::read(raw.as_bytes()).is_err(), "{malformed}");
        }
        assert!(matches!(
            plan.check_size_with(10, true),
            Err(Error::BudgetsUnsupported)
        ));
    }

    /// The former fixed-point passes, kept as the order oracle.
    fn passes(plan: &Plan) -> Vec<String> {
        let mut pending = plan
            .tasks
            .iter()
            .map(|task| (task.name.clone(), task.predecessors()))
            .collect::<BTreeMap<_, _>>();
        let mut order = vec![];
        let mut seen = BTreeSet::new();
        while !pending.is_empty() {
            pending.retain(|name, predecessors| {
                if predecessors.iter().all(|upstream| seen.contains(upstream)) {
                    seen.insert(name.clone());
                    order.push(name.clone());
                    false
                } else {
                    true
                }
            });
        }
        order
    }

    #[test]
    fn linear_topological_order_matches_the_pass_order() {
        // Deterministic pseudo-random DAGs: edges only from a hidden rank
        // order that differs from name order, so passes interleave.
        let mut state = 0x2545_f491_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for _ in 0..200 {
            let size = 1 + next(40) as usize;
            let names = (0..size)
                .map(|_| format!("t{:03}_{}", next(1000), next(1000)))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let mut ranked = names.clone();
            for i in (1..ranked.len()).rev() {
                ranked.swap(i, next(i as u64 + 1) as usize);
            }
            let tasks = ranked
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let after = (0..i)
                        .filter(|_| next(4) == 0)
                        .map(|j| format!("{:?}", ranked[j]))
                        .collect::<Vec<_>>()
                        .join(",");
                    format!(r#"{{"name":"{name}","inputs":{{}},"after":[{after}]}}"#)
                })
                .collect::<Vec<_>>()
                .join(",");
            let plan = read_tasks(&tasks).unwrap();
            let linear = plan
                .topological()
                .unwrap()
                .into_iter()
                .map(|task| task.name.clone())
                .collect::<Vec<_>>();
            assert_eq!(linear, passes(&plan), "{tasks}");
        }
    }

    #[test]
    fn topological_rejects_invalid_control_and_mixed_graphs() {
        for tasks in [
            r#"{"name":"a","inputs":{},"after":["missing"]}"#,
            r#"{"name":"a","inputs":{},"after":["a"]}"#,
            r#"{"name":"a","inputs":{},"after":["b"]},{"name":"b","inputs":{},"after":["a"]}"#,
            r#"{"name":"a","inputs":{},"after":["b"]},{"name":"b","inputs":{"value":"a"}}"#,
        ] {
            assert!(read_tasks(tasks).unwrap().topological().is_err(), "{tasks}");
        }
    }

    #[test]
    fn omitted_and_empty_control_lists_preserve_v1_bytes_and_digest() {
        let canonical = r#"{"version":1,"source":"...","tasks":[{"name":"extract","inputs":{}},{"name":"join","inputs":{"value":"extract"},"retry":{"delay_ms":1000}}]}"#;
        let explicit = canonical.replace(r#""retry":"#, r#""after":[],"retry":"#);
        for raw in [canonical, explicit.as_str()] {
            let plan = Plan::read(raw.as_bytes()).unwrap();
            assert_eq!(serde_json::to_vec(&plan).unwrap(), canonical.as_bytes());
            assert_eq!(
                plan.digest().unwrap(),
                "sha256:a99a3b4260b82b8233565416f49f7c398dab794802208ebcb99324b6da6b3917"
            );
        }
    }

    #[test]
    fn artifacts_false_preserves_scalar_plan_and_request_wire() {
        let scalar = r#"{"version":1,"source":"...","tasks":[{"name":"root","inputs":{}}]}"#;
        let read =
            |flag| Plan::read(format!("{},{flag}}}", &scalar[..scalar.len() - 1]).as_bytes());
        let plan = Plan::read(scalar.as_bytes()).unwrap();
        let off = read(r#""artifacts":false"#).unwrap();
        assert!(!plan.artifacts && !off.artifacts);
        assert_eq!(serde_json::to_vec(&off).unwrap(), scalar.as_bytes());
        assert_eq!(off.digest().unwrap(), plan.digest().unwrap());
        let on = read(r#""artifacts":true"#).unwrap();
        assert!(on.artifacts);
        assert_ne!(on.digest().unwrap(), plan.digest().unwrap());
        for flag in [
            r#""artifacts":1"#,
            r#""artifacts":null"#,
            r#""artifacts":false,"artifacts":true"#,
        ] {
            assert!(read(flag).is_err(), "{flag}");
        }

        let mut request = Request {
            version: 1,
            source: "...",
            task: "input",
            inputs: BTreeMap::from([("value", WireValue::Scalar(Scalar::Bool(false)))]),
            object_io: None,
            artifacts: false,
            materialization_assets: &[],
            materialization_slots: None,
            requested_asset: None,
            requested_assets: None,
            completed_empty: false,
            empty_asset: None,
            recorded_assets: None,
        };
        assert_eq!(
            serde_json::to_string(&request).unwrap(),
            r#"{"version":1,"source":"...","task":"input","inputs":{"value":false}}"#
        );
        request.artifacts = true;
        request
            .inputs
            .insert("value", WireValue::bytes(&[0, 255]).unwrap());
        assert_eq!(
            serde_json::to_string(&request).unwrap(),
            r#"{"version":1,"source":"...","task":"input","inputs":{"value":{"bytes_hex":"00ff"}},"artifacts":true}"#
        );
    }

    #[test]
    fn control_list_order_does_not_affect_digest_but_edge_presence_does() {
        let digest = |after| {
            read_tasks(&format!(
                r#"{{"name":"join","inputs":{{"value":"data"}},"after":{after}}},
                   {{"name":"gate","inputs":{{}}}},{{"name":"data","inputs":{{}}}}"#,
            ))
            .unwrap()
            .digest()
            .unwrap()
        };
        assert_eq!(digest(r#"["gate","data"]"#), digest(r#"["data","gate"]"#));
        assert_ne!(digest(r#"["data","gate"]"#), digest(r#"["gate"]"#));
        assert_ne!(digest(r#"["gate"]"#), digest("[]"));
    }

    #[test]
    fn absolute_deadline_is_an_exact_positive_integer_execution_pin() {
        let task = r#"{"name":"root","inputs":{}}"#;
        let baseline = read_tasks(task).unwrap().digest().unwrap();
        let prefix = task.strip_suffix('}').unwrap();
        let pin = |deadline: &str| format!(r#"{prefix},"deadline_at_ms":{deadline}}}"#);
        let read = |deadline: &str| read_tasks(&pin(deadline));
        let absolute = "1800000000000";
        let plan = read(absolute).unwrap();
        assert!(plan.has_deadlines());
        assert_ne!(plan.digest().unwrap(), baseline);
        assert_ne!(plan.digest().unwrap(), read("1").unwrap().digest().unwrap());
        assert!(read("9223372036854775807").is_ok());
        let postgres = |tasks: &str| {
            Plan::read_ordinary_postgres(
                format!(r#"{{"version":1,"source":"...","tasks":[{tasks}]}}"#).as_bytes(),
            )
        };
        let cutoff = pin(absolute);
        assert_eq!(
            postgres(&cutoff).unwrap().digest().unwrap(),
            plan.digest().unwrap()
        );
        let retry = r#""retry":{"delay_ms":1}"#;
        assert!(postgres(&format!("{},{retry}}}", cutoff.trim_end_matches('}'))).is_err());
        assert!(
            postgres(&format!(
                r#"{cutoff},{{"name":"other","inputs":{{}},{retry}}}"#
            ))
            .is_ok()
        );
        for invalid in ["0", "-1", "true", "null", "1.0", "9223372036854775808"] {
            assert!(read(invalid).is_err(), "{invalid}");
        }
        let with_deadline = pin(absolute);
        for unsupported in [
            r#"{"name":"join","inputs":{},"after":["root"],"trigger_rule":"all_done"}"#,
            r#"{"name":"publish","inputs":{},"assets":["ns:key"]}"#,
        ] {
            assert!(read_tasks(&format!("{with_deadline},{unsupported}")).is_err());
        }
    }

    #[test]
    fn object_plans_pin_joins_cutoffs_and_retries_together() {
        let plan = |extra: &str| {
            format!(
                r#"{{"version":1,"source":"...","artifacts":true,"tasks":[
                {{"name":"root","inputs":{{}},"deadline_at_ms":1800000000000,
                  "output_codec":{{"id":"json","version":1,"max_bytes":64}}}},
                {{"name":"flaky","inputs":{{}},"retry":{{"delay_ms":1,"max_retries":2}},
                  "output_codec":{{"id":"pickle","version":1,"max_bytes":64}}}},
                {{"name":"join","inputs":{{}},"after":["flaky","root"],"trigger_rule":"all_done",
                  "deadline_at_ms":1800000000001}}]{extra}}}"#
            )
        };
        let combined = plan("");
        for read in [Plan::read_ordinary_sqlite, Plan::read_ordinary_postgres] {
            let read = read(combined.as_bytes()).unwrap();
            assert!(read.has_all_done() && read.has_deadlines());
        }
        // The scalar route keeps joins and cutoffs apart, and PostgreSQL
        // keeps a cutoff task without retry.
        let scalar = combined.replace(
            r#","output_codec":{"id":"json","version":1,"max_bytes":64}"#,
            "",
        );
        let scalar = scalar.replace(
            r#","output_codec":{"id":"pickle","version":1,"max_bytes":64}"#,
            "",
        );
        let scalar = scalar.replace(r#""artifacts":true,"#, "");
        assert!(Plan::read_ordinary_sqlite(scalar.as_bytes()).is_err());
        let both = combined.replace(
            r#""inputs":{},"retry""#,
            r#""inputs":{},"deadline_at_ms":1,"retry""#,
        );
        assert!(Plan::read_ordinary_sqlite(both.as_bytes()).is_ok());
        assert!(Plan::read_ordinary_postgres(both.as_bytes()).is_err());
    }

    #[test]
    fn postgres_pins_custom_object_origins() {
        let plan = r#"{
            "version":1, "source":"...", "artifacts":true,
            "tasks":[{"name":"a","inputs":{},"output_codec":{
                "id":"custom","module":"pkg.codec","version":1,"max_bytes":1024
            }}]
        }"#;
        let pin = blob_digest(b"origin");
        let pinned = plan.replace(
            r#""tasks":"#,
            &format!(r#""codec_origins":[["pkg.codec","{pin}"]], "tasks":"#),
        );
        let original = Plan::read_ordinary_postgres(pinned.as_bytes()).unwrap();
        let changed = pinned.replace(&pin, &blob_digest(b"another origin"));
        let changed = Plan::read_ordinary_postgres(changed.as_bytes()).unwrap();
        assert_ne!(original.digest().unwrap(), changed.digest().unwrap());
        assert!(Plan::read_linked(pinned.as_bytes()).is_err());
        let crossed = pinned.replace(r#"["pkg.codec","sha256:"#, r#"["pkg.wrong","sha256:"#);
        assert!(Plan::read_ordinary_postgres(crossed.as_bytes()).is_err());
        // PostgreSQL pins the custom output codec's origin; unconfigured
        // SQLite objects derive no such pin.
        assert!(Plan::read_ordinary_sqlite(pinned.as_bytes()).is_err());
        assert!(Plan::read_ordinary_postgres(plan.as_bytes()).is_err());
    }

    #[test]
    fn a_task_names_up_to_the_engine_slot_limit() {
        let frame = |slots: usize| {
            let outputs: serde_json::Map<_, _> = (0..slots)
                .map(|slot| {
                    let codec = serde_json::json!({"id": "json", "version": 1, "max_bytes": 64});
                    (format!("s{slot}"), codec)
                })
                .collect();
            serde_json::to_vec(&serde_json::json!({
                "version": 1, "source": "...",
                "tasks": [{"name": "split", "inputs": {}, "named_outputs": outputs}],
            }))
            .unwrap()
        };
        let three = Plan::parse(&frame(3)[..]).unwrap();
        assert_eq!(three.tasks[0].named_outputs.len(), 3);
        assert!(Plan::parse(&frame(MAX_NAMED_OUTPUTS)[..]).is_ok());
        assert!(Plan::parse(&frame(MAX_NAMED_OUTPUTS + 1)[..]).is_err());
    }

    #[test]
    fn object_checkpoints_have_no_route() {
        let mut plan = serde_json::json!({
            "version": 1, "source": "...", "artifacts": true,
            "codec_origins": [["pkg.codec", blob_digest(b"origin")]],
            "tasks": [
                {"name": "producer", "inputs": {}, "output_codec": {
                    "id": "custom", "module": "pkg.codec", "version": 1, "max_bytes": 1024
                }},
                {"name": "consumer", "inputs": {"value": "producer"}, "deferral": "checkpoint_v1"}
            ],
        });
        let bytes = |plan: &serde_json::Value| serde_json::to_vec(plan).unwrap();
        let frame = bytes(&plan);
        for read in [
            Plan::read_ordinary_sqlite,
            Plan::read_ordinary_postgres,
            Plan::read_linked,
        ] {
            assert!(read(&frame[..]).is_err());
        }
        // A JSON (not custom) input is not an object checkpoint either.
        plan["tasks"][0]["output_codec"] =
            serde_json::json!({"id": "json", "version": 1, "max_bytes": 1024});
        plan.as_object_mut().unwrap().remove("codec_origins");
        assert!(Plan::read_ordinary_sqlite(&bytes(&plan)[..]).is_err());
        assert!(Plan::read_ordinary_postgres(&bytes(&plan)[..]).is_err());
        let reply = br#"{"version":1,"status":"deferred","delay_ms":100,"checkpoint_hex":"7b7d"}"#;
        assert!(parse_reply(reply).is_err());
        assert_eq!(
            parse_checkpoint_reply(reply).unwrap(),
            AttemptReply::Deferred {
                delay_ms: 100,
                bytes: b"{}".to_vec()
            },
        );
        assert!(parse_checkpoint_reply(
            br#"{"version":1,"status":"deferred","delay_ms":100,"checkpoint_hex":"7b7d","value":42}"#
        ).is_err());
    }

    #[test]
    fn checkpoint_reentry_is_only_the_deferral_roots_loss_policy() {
        let object = serde_json::json!({
            "version": 1, "source": "...", "artifacts": true,
            "codec_origins": [["pkg.codec", blob_digest(b"origin")]],
            "tasks": [
                {"name": "producer", "inputs": {}, "output_codec": {
                    "id": "custom", "module": "pkg.codec", "version": 1, "max_bytes": 1024
                }},
                {"name": "consumer", "inputs": {"value": "producer"},
                 "deferral": "checkpoint_v1", "loss_policy": "retry_safe"}
            ],
        });
        let bytes = |plan: &serde_json::Value| serde_json::to_vec(plan).unwrap();
        // Object roots do not re-enter.
        assert!(Plan::read_ordinary_sqlite(&bytes(&object)[..]).is_err());
        assert!(Plan::read_ordinary_postgres(&bytes(&object)[..]).is_err());

        let scalar = serde_json::json!({
            "version": 1, "source": "...",
            "tasks": [
                {"name": "root", "inputs": {}, "deferral": "checkpoint_v1",
                 "loss_policy": "retry_safe"},
                {"name": "child", "inputs": {}, "after": ["root"]}
            ],
        });
        // Scalar roots re-enter on either store; the unconfigured SQLite
        // root is recorded with the plan.
        assert!(Plan::read_ordinary_postgres(&bytes(&scalar)[..]).is_ok());
        assert!(Plan::read_ordinary_sqlite(&bytes(&scalar)[..]).is_ok());
        assert!(Plan::read(&bytes(&scalar)[..]).is_err());
        let mut artifacts = scalar.clone();
        artifacts["artifacts"] = serde_json::json!(true);
        assert!(Plan::read_ordinary_sqlite(&bytes(&artifacts)[..]).is_err());
        for (task, field, value) in [
            (0, "retry", serde_json::json!({"delay_ms": 10})),
            (
                0,
                "deadline_at_ms",
                serde_json::json!(4_000_000_000_000_i64),
            ),
            (1, "loss_policy", serde_json::json!("retry_safe")),
        ] {
            let mut refused = scalar.clone();
            refused["tasks"][task][field] = value;
            assert!(Plan::read_ordinary_sqlite(&bytes(&refused)[..]).is_err());
            assert!(Plan::read_ordinary_postgres(&bytes(&refused)[..]).is_err());
        }
    }

    #[test]
    fn loss_policy_requires_ordinary_scalar_execution_and_is_an_exact_plan_pin() {
        let raw = r#"{"version":1,"source":"...","tasks":[{"name":"root","inputs":{},"loss_policy":"retry_safe"}]}"#;
        let baseline = raw.replace(r#","loss_policy":"retry_safe""#, "");
        let plan = Plan::read_ordinary_sqlite(raw.as_bytes()).unwrap();
        assert!(matches!(
            plan.tasks[0].loss_policy,
            Some(AuthoredLossPolicy::RetrySafe)
        ));
        assert_ne!(
            plan.digest().unwrap(),
            Plan::read(baseline.as_bytes()).unwrap().digest().unwrap()
        );
        assert!(Plan::read(raw.as_bytes()).is_err());
        assert_eq!(
            Plan::read_ordinary_postgres(raw.as_bytes())
                .unwrap()
                .digest()
                .unwrap(),
            plan.digest().unwrap(),
        );
        assert!(Plan::read_linked(raw.as_bytes()).is_err());
        assert!(Plan::read_materialization(raw.as_bytes()).is_err());
        for value in [r#""hold""#, "null", "true", "1"] {
            let invalid = raw.replace(r#""retry_safe""#, value);
            assert!(Plan::read_ordinary_sqlite(invalid.as_bytes()).is_err());
            assert!(Plan::read_ordinary_postgres(invalid.as_bytes()).is_err());
        }
        for field in [
            r#""assets":["catalog:root"],"#,
            r#""retry":{"delay_ms":1},"#,
            r#""deadline_at_ms":1,"#,
        ] {
            let invalid = raw.replace(r#""loss_policy":"#, &format!(r#"{field}"loss_policy":"#));
            assert!(Plan::read_ordinary_sqlite(invalid.as_bytes()).is_err());
            assert!(Plan::read_ordinary_postgres(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn only_a_scheduled_root_may_reference_its_occurrence_in_a_once_partition() {
        let plan = |scope: &str| {
            format!(
                r#"{{"version":1,"source":"...","tasks":[{{"name":"root","inputs":{{}},"once":[{scope}]}}]}}"#
            )
        };
        let token = plan(r#"{"asset":"wh:orders","partition":"day-occurrence.period"}"#);
        let fixed = plan(r#"{"asset":"wh:orders","partition":"d1"}"#);
        assert!(Plan::read_scheduled_root(token.as_bytes()).is_ok());
        assert!(Plan::read_scheduled_root(fixed.as_bytes()).is_ok());
        assert!(Plan::read_ordinary_sqlite(fixed.as_bytes()).is_ok());
        assert!(Plan::read_ordinary_sqlite(token.as_bytes()).is_err());
        assert!(Plan::read(token.as_bytes()).is_err());
        assert!(Plan::read(fixed.as_bytes()).is_err());
        let asset = plan(r#"{"asset":"wh:occurrence.period"}"#);
        assert!(Plan::read_scheduled_root(asset.as_bytes()).is_err());
        // Scheduled roots keep the other once route restrictions.
        let retry_safe = token.replace(
            r#""inputs":{},"#,
            r#""inputs":{},"loss_policy":"retry_safe","#,
        );
        assert!(Plan::read_scheduled_root(retry_safe.as_bytes()).is_err());
    }

    #[test]
    fn once_scopes_are_exact_plan_pins_on_the_unconfigured_scalar_routes() {
        let raw = r#"{"version":1,"source":"...","tasks":[{"name":"root","inputs":{},"retry":{"delay_ms":5},"once":[{"asset":"wh:audit"},{"asset":"wh:orders","partition":"d1"}]}]}"#;
        let plan = Plan::read_ordinary_sqlite(raw.as_bytes()).unwrap();
        assert_eq!(plan.tasks[0].once.as_ref().unwrap().len(), 2);
        assert_eq!(
            Plan::read_linked(raw.as_bytes()).unwrap().digest().unwrap(),
            plan.digest().unwrap()
        );
        let edited = raw.replace(r#""d1""#, r#""d2""#);
        assert_ne!(
            Plan::read_ordinary_sqlite(edited.as_bytes())
                .unwrap()
                .digest()
                .unwrap(),
            plan.digest().unwrap()
        );
        assert_eq!(
            Plan::read_ordinary_postgres(raw.as_bytes())
                .unwrap()
                .digest()
                .unwrap(),
            plan.digest().unwrap()
        );
        for reader in [Plan::read, Plan::read_materialization] {
            assert!(reader(raw.as_bytes()).is_err());
        }
        for invalid in [
            // Unsorted, duplicate, overlapping, empty, malformed or unknown fields.
            r#""once":[{"asset":"wh:orders","partition":"d1"},{"asset":"wh:audit"}]"#,
            r#""once":[{"asset":"a"},{"asset":"a"}]"#,
            r#""once":[]"#,
            r#""once":[{"asset":"a b"}]"#,
            r#""once":[{"asset":"a","slice":"p"}]"#,
            r#""once":{"asset":"a"}"#,
        ] {
            let raw = format!(
                r#"{{"version":1,"source":"...","tasks":[{{"name":"root","inputs":{{}},{invalid}}}]}}"#
            );
            assert!(
                Plan::read_ordinary_sqlite(raw.as_bytes()).is_err(),
                "{invalid}"
            );
            assert!(
                Plan::read_ordinary_postgres(raw.as_bytes()).is_err(),
                "{invalid}"
            );
        }
        let overlap = r#"{"version":1,"source":"...","tasks":[{"name":"a","inputs":{},"once":[{"asset":"wh"}]},{"name":"b","inputs":{},"once":[{"asset":"wh","partition":"p"}]}]}"#;
        assert!(Plan::read_ordinary_sqlite(overlap.as_bytes()).is_err());
        assert!(Plan::read_ordinary_postgres(overlap.as_bytes()).is_err());
        for field in [
            r#""loss_policy":"retry_safe","#,
            r#""deadline_at_ms":1,"#,
            r#""assets":["catalog:root"],"#,
            r#""retry":{"delay_ms":5,"max_retries":2},"#,
        ] {
            let invalid = raw
                .replace(r#""retry":{"delay_ms":5},"#, "")
                .replace(r#""once":"#, &format!(r#"{field}"once":"#));
            assert!(
                Plan::read_ordinary_sqlite(invalid.as_bytes()).is_err(),
                "{field}"
            );
            assert!(
                Plan::read_ordinary_postgres(invalid.as_bytes()).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn retry_budget_and_strategy_are_exact_plan_pins() {
        let read = |policy: &str| {
            read_tasks(&format!(
                r#"{{"name":"root","inputs":{{}},"retry":{policy}}}"#
            ))
        };
        let baseline = read(r#"{"delay_ms":250}"#).unwrap();
        let explicit_default =
            read(r#"{"delay_ms":250,"max_retries":1,"backoff":"fixed"}"#).unwrap();
        let fixed = read(r#"{"delay_ms":250,"max_retries":3}"#).unwrap();
        let exponential =
            read(r#"{"delay_ms":250,"max_retries":3,"backoff":"exponential"}"#).unwrap();
        assert!(!baseline.has_extended_retry());
        assert_eq!(
            baseline.digest().unwrap(),
            explicit_default.digest().unwrap()
        );
        assert!(fixed.has_extended_retry() && exponential.has_extended_retry());
        assert_ne!(baseline.digest().unwrap(), fixed.digest().unwrap());
        assert_ne!(fixed.digest().unwrap(), exponential.digest().unwrap());
        for policy in [
            r#"{"delay_ms":250,"max_retries":4}"#,
            r#"{"delay_ms":250,"max_retries":0}"#,
            r#"{"delay_ms":250,"backoff":null}"#,
            r#"{"delay_ms":250,"backoff":"jitter"}"#,
        ] {
            assert!(read(policy).is_err(), "{policy}");
        }
    }

    #[test]
    fn all_done_is_a_distinct_control_only_execution_pin() {
        let parents = r#"{"name":"root","inputs":{}}"#;
        let default = r#"{"name":"join","inputs":{},"after":["root"]}"#;
        let plan = |join: &str| read_tasks(&format!("{parents},{join}"));
        let pin = |rule: &str| {
            let prefix = default.strip_suffix('}').unwrap();
            format!(r#"{prefix},"trigger_rule":{rule}}}"#)
        };
        let tolerant = plan(&pin(r#""all_done""#)).unwrap();
        assert!(tolerant.has_all_done());
        assert_ne!(
            tolerant.digest().unwrap(),
            plan(default).unwrap().digest().unwrap()
        );
        for rule in ["null", r#""always""#, "true"] {
            assert!(plan(&pin(rule)).is_err());
        }
        let join = pin(r#""all_done""#);
        assert!(plan(&join.replace(r#"["root"]"#, "[]")).is_err());
        assert!(plan(&join.replace(r#""inputs":{}"#, r#""inputs":{"x":"root"}"#)).is_err());
    }

    #[test]
    fn reply_distinguishes_scalars_and_explicit_null_from_absent() {
        for (raw, scalar) in [
            ("null", Scalar::Null),
            ("false", Scalar::Bool(false)),
            ("0", Scalar::Integer(0)),
            ("true", Scalar::Bool(true)),
            ("1", Scalar::Integer(1)),
        ] {
            assert_eq!(
                value_reply(raw).unwrap(),
                AttemptReply::Succeeded(WireValue::Scalar(scalar))
            );
        }
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"failed"}"#).unwrap(),
            AttemptReply::Failed
        );
        assert_eq!(
            parse_reply(br#"{"version":1,"status":"retryable"}"#).unwrap(),
            AttemptReply::Retryable
        );
        for raw in [
            r#"[1,"succeeded",null]"#,
            r#"{"version":1,"status":"succeeded"}"#,
            r#"{"version":1,"status":"succeeded","value":1.0}"#,
            r#"{"version":1,"status":"succeeded","value":9223372036854775808}"#,
            r#"{"version":1,"status":"succeeded","value":null,"value":false}"#,
            r#"{"version":1,"status":"succeeded","value":"secret"}"#,
            r#"{"version":1,"status":"failed","value":null}"#,
            r#"{"version":1,"status":"retryable","value":null}"#,
            r#"{"version":1,"status":"retryable","reason":"secret"}"#,
            r#"{"version":2,"status":"retryable"}"#,
            r#"{"version":1,"status":"failed"} {}"#,
        ] {
            assert!(parse_reply(raw.as_bytes()).is_err(), "{raw}");
        }
    }

    fn value_reply(value: &str) -> Result<AttemptReply> {
        parse_reply(format!(r#"{{"version":1,"status":"succeeded","value":{value}}}"#).as_bytes())
    }

    #[test]
    fn reply_bytes_are_exact_bounded_hex_objects() {
        for content in [vec![], vec![0, 10, 255], vec![255; MAX_ARTIFACT_BYTES]] {
            let value = WireValue::bytes(&content).unwrap();
            let AttemptReply::Succeeded(recovered) =
                value_reply(&serde_json::to_string(&value).unwrap()).unwrap()
            else {
                panic!("bytes reply did not succeed");
            };
            assert_eq!(recovered.into_bytes(), Some(content));
        }
        assert!(WireValue::bytes(&[0; MAX_ARTIFACT_BYTES + 1]).is_err());
        assert!(WireValue::Scalar(Scalar::Null).into_bytes().is_none());
        assert!(
            value_reply(&format!(
                r#"{{"bytes_hex":"{}"}}"#,
                "00".repeat(MAX_ARTIFACT_BYTES + 1)
            ))
            .is_err()
        );
        for bad in [
            r#"["00"]"#,
            "[]",
            "{}",
            r#"{"bytes_hex":null}"#,
            r#"{"bytes_hex":"f"}"#,
            r#"{"bytes_hex":"FF"}"#,
            r#"{"bytes_hex":"00\t"}"#,
            r#"{"bytes_hex":"ｆｆ"}"#,
            r#"{"bytes_hex":"00","bytes_hex":"00"}"#,
            r#"{"bytes_hex":"00","path":"/dev/null"}"#,
        ] {
            assert!(value_reply(bad).is_err(), "{bad}");
        }
        assert!(
            parse_reply(br#"{"version":1,"status":"retryable","value":{"bytes_hex":""}}"#).is_err()
        );
    }
}
