//! Backfills (AU-07): an operator campaign over a bounded membership,
//! admitted lazily through [`super::admit`].
//!
//! [`Engine::create_backfill`] writes one `automation` row of kind
//! `backfill` that pins the target flow's current revision, the membership,
//! the reprocess rule, `order`, `on-failure`, `batch` and `max-active`. A
//! *range* (a schedule's ticks, or a fixed interval on the UTC axis, between
//! two instants) is stored as a few values and has no row per member until
//! that member is admitted; a *list* of keys is written once, in pages,
//! and the campaign is sealed (its cursor set) only after the last page, so
//! a repeated `create` continues an interrupted one and nothing is ever
//! regenerated.
//!
//! Each evaluation is one transaction under the row lock: it records the
//! outcome of finished member runs ([`admit::track`]), examines at most
//! [`SCAN`] members after the cursor, decides each by the reprocess rule,
//! admits through [`admit::admit`] and moves the cursor past what it
//! consumed. Dispatch submits a member as run `NAME:KEY` of the pinned
//! revision ([`Engine::submit_request`]).
//!
//! The reprocess rule compares a member's key with the requests of its
//! *sources*: the schedule a range follows, and the earlier backfills of the
//! same flow recorded at creation (`prior`, at most [`PRIORS`]). `missing`
//! runs only a key no source ran; `failed` also a key whose latest runs all
//! failed or were cancelled; `all` every key. A key some source ran
//! successfully is recorded `skipped: already_succeeded`; a key whose run
//! is still open elsewhere, or (under `missing`) failed, is passed over
//! without a row and counted in the cursor's `consumed`.
//!
//! The cursor is canonical JSON `{"after": P, "consumed": N, "last": K}`:
//! the position consumed through (a tick's UTC second, or a member
//! ordinal), how many members were consumed, and the latest admitted key
//! (the predecessor `order: sequential` reads). Cancellation adds
//! `"cancel": {"at_ms", "reason", "runs"}`.

use super::admit::{self, Member, OnFailure, Order, Policy, Stop};
use super::schedule::{self, Step};
use crate::project::{Value as Setting, canonical, duration_ms, retired, stored_values};
use crate::*;
use flow_core::slices::Selection;
use flow_core::tick::{self, Offsets, Schedule, Spec, Tick, TickError};
use flow_model::identity::blob_digest;
use serde_json::{Value as Json, json};

/// The default `max-active`.
pub const DEFAULT_MAX_ACTIVE: u32 = 4;
/// The largest `max-active` and `batch`.
pub const MAX_ACTIVE: u32 = MAX_DISCOVERY_PAGE;
/// The most keys a list membership holds.
pub const MAX_KEYS: usize = 1_000_000;
/// Members a creation transaction writes.
pub const MEMBER_PAGE: usize = 256;
/// Members one evaluation examines at most.
pub const SCAN: usize = 64;
/// The fallback due time of an evaluation that found no room or waits for
/// its members' outcomes. It is not the normal path: the transaction that
/// ends a member run makes the backfill due at once ([`super::wake`]), so
/// this only bounds a wait no member run ends (a key passed over while
/// another run of it is open, a run ended by a path that reports nothing).
pub const RETRY_MS: i64 = 10_000;
/// How long a backfill whose target flow is retired or missing waits.
pub const TARGET_RETRY_MS: i64 = 60_000;
/// How long a backfill that cannot be evaluated waits.
pub const FAILURE_RETRY_MS: i64 = 3_600_000;
/// Earlier backfills of the same flow a new one compares keys with.
pub const PRIORS: usize = 16;
/// The longest cancellation reason.
pub const MAX_REASON_BYTES: usize = 1024;
/// Most bytes of task names a backfill excludes (each member's run context
/// lists them).
pub const MAX_EXCLUDED_BYTES: usize = 2048;

pub const BACKFILL_INVALID: &str = "BACKFILL_INVALID";
pub const BACKFILL_CONFLICT: &str = "BACKFILL_CONFLICT";
pub const BACKFILL_NOT_FOUND: &str = "BACKFILL_NOT_FOUND";
pub const BACKFILL_ENDED: &str = "BACKFILL_ENDED";
pub const BACKFILL_UNSEALED: &str = "BACKFILL_UNSEALED";
pub const BACKFILL_NOT_REPAIRABLE: &str = "BACKFILL_NOT_REPAIRABLE";
pub const BACKFILL_SCHEDULE_NOT_FOUND: &str = "BACKFILL_SCHEDULE_NOT_FOUND";
/// A listed key that gives an ordered task of the flow no position: not an
/// interval position `YYYYMMDDTHHMMSSZ` for a task ordered by its run's
/// interval, or any key for a dense interval order, whose previous position
/// only a calendar gives.
pub const BACKFILL_KEY_UNORDERED: &str = "BACKFILL_KEY_UNORDERED";

const SOURCE: &str = "rflow backfills create";

/// Which keys of the membership run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reprocess {
    Missing,
    Failed,
    /// A partition campaign only: partitions an output is stale at.
    Stale,
    All,
}

impl Reprocess {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "missing" => Some(Self::Missing),
            "failed" => Some(Self::Failed),
            "stale" => Some(Self::Stale),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Failed => "failed",
            Self::Stale => "stale",
            Self::All => "all",
        }
    }
}

fn order_str(order: Order) -> &'static str {
    match order {
        Order::Any => "any",
        Order::Sequential => "sequential",
    }
}

fn on_failure_str(on_failure: OnFailure) -> &'static str {
    match on_failure {
        OnFailure::Wait => "wait",
        OnFailure::Skip => "skip",
        OnFailure::Fail => "fail",
    }
}

/// What a backfill covers. Instants are Unix milliseconds on whole
/// seconds; a range is `[from, to)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Membership {
    /// The ticks of an applied schedule, from its definition as it is at
    /// creation.
    Schedule {
        schedule: String,
        from_ms: i64,
        to_ms: i64,
    },
    /// Every `every_ms` on the UTC axis (multiples of it from the epoch).
    Every {
        every_ms: i64,
        from_ms: i64,
        to_ms: i64,
    },
    /// Explicit keys, in order.
    Keys(Vec<String>),
    /// A span of one partition domain (R32-M4-01 section 6.3,
    /// [`super::slices`]): `domain` may be left out when the flow's assets
    /// use one; `chunk` partitions per member (default 1); `assets`
    /// (`--asset`) narrows the outputs the reprocess rule reads and the
    /// assets each member's run selects.
    Partitions {
        domain: Option<String>,
        selection: Selection,
        chunk: Option<u32>,
        assets: Vec<String>,
    },
}

/// Who started a backfill (`rflow backfills list`'s `started by`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartedBy {
    Operator,
    /// An automatic backfill policy (AU-10), by name.
    Policy(String),
}

impl StartedBy {
    pub fn label(&self) -> String {
        match self {
            Self::Operator => "operator".to_owned(),
            Self::Policy(name) => format!("policy {name}"),
        }
    }
}

/// A backfill to create. `None` takes the default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillSpec {
    /// Default: derived from the flow and the spec's digest, so the same
    /// command replays.
    pub name: Option<String>,
    pub flow: String,
    pub membership: Membership,
    pub reprocess: Option<Reprocess>,
    pub order: Option<Order>,
    pub on_failure: Option<OnFailure>,
    pub max_active: Option<u32>,
    /// Default: `max-active`.
    pub batch: Option<u32>,
    pub started_by: StartedBy,
    /// Tasks no member runs, nor any dependant of them: each member's run
    /// carries them as its context's `exclude` (`link::exclude`). An
    /// automatic policy passes the flow's tasks marked `backfill: false`.
    pub exclude: Vec<String>,
}

impl BackfillSpec {
    pub fn operator(flow: &str, membership: Membership) -> Self {
        Self {
            name: None,
            flow: flow.to_owned(),
            membership,
            reprocess: None,
            order: None,
            on_failure: None,
            max_active: None,
            batch: None,
            started_by: StartedBy::Operator,
            exclude: Vec::new(),
        }
    }
}

/// What [`Engine::create_backfill`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created {
    pub name: String,
    /// The pinned flow revision.
    pub revision: String,
    /// The backfill existed, sealed, with this spec: nothing was written.
    pub replayed: bool,
    /// Listed members written by this call (a continued creation writes
    /// only the pages left).
    pub members_written: u64,
}

/// A stored backfill definition, as the evaluator reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct Definition {
    pub flow: String,
    pub pinned: Pinned,
    pub reprocess: Reprocess,
    pub order: Order,
    pub on_failure: OnFailure,
    pub max_active: u32,
    pub batch: u32,
    /// The schedule a range follows: the first source of the reprocess
    /// rule.
    pub schedule: Option<String>,
    pub prior: Vec<String>,
    pub started_by: String,
    pub spec_digest: String,
    /// Tasks no member runs (`exclude`).
    pub exclude: Vec<String>,
    /// A listed campaign whose keys are interval positions (the pinned flow
    /// has a task ordered by its run's interval): each member's context
    /// carries its key's instant as `scheduled_at`.
    pub interval_keys: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pinned {
    Ticks {
        schedule: Schedule,
        from_s: i64,
        to_s: i64,
    },
    Keys {
        count: u64,
    },
    Partitions(super::slices::Campaign),
}

impl Definition {
    fn sources(&self) -> impl Iterator<Item = &String> {
        self.schedule.iter().chain(self.prior.iter())
    }

    /// The cursor of a new, sealed backfill.
    fn start(&self) -> Cursor {
        Cursor {
            after: match self.pinned {
                Pinned::Ticks { from_s, .. } => from_s - 1,
                Pinned::Keys { .. } | Pinned::Partitions(_) => -1,
            },
            consumed: 0,
            last: None,
            cancel: None,
            slice: None,
            kept: BTreeMap::new(),
        }
    }
}

/// A backfill's cursor.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Cursor {
    pub after: i64,
    pub consumed: u64,
    pub last: Option<String>,
    pub cancel: Option<Json>,
    /// A partition campaign: the key at position `after`, where the next
    /// page of the membership starts.
    pub slice: Option<String>,
    /// A partition campaign: partitions consumed without a run, by why
    /// (`current`, `in_progress`, `nonexistent`, ...).
    pub kept: BTreeMap<String, u64>,
}

impl Cursor {
    pub fn parse(text: &str) -> Option<Self> {
        let value: Json = serde_json::from_str(text).ok()?;
        Some(Self {
            after: value.get("after")?.as_i64()?,
            consumed: value.get("consumed")?.as_u64()?,
            last: match value.get("last") {
                None | Some(Json::Null) => None,
                Some(last) => Some(last.as_str()?.to_owned()),
            },
            cancel: value.get("cancel").filter(|c| !c.is_null()).cloned(),
            slice: match value.get("slice") {
                None | Some(Json::Null) => None,
                Some(slice) => Some(slice.as_str()?.to_owned()),
            },
            kept: match value.get("kept") {
                None => BTreeMap::new(),
                Some(kept) => serde_json::from_value(kept.clone()).ok()?,
            },
        })
    }

    pub fn text(&self) -> String {
        let mut value = json!({"after": self.after, "consumed": self.consumed, "last": self.last});
        if let Some(cancel) = &self.cancel {
            value["cancel"] = cancel.clone();
        }
        if let Some(slice) = &self.slice {
            value["slice"] = json!(slice);
        }
        if !self.kept.is_empty() {
            value["kept"] = json!(self.kept);
        }
        canonical(&value)
    }
}

/// Read a stored backfill definition document.
pub fn definition(document: &str) -> std::result::Result<Definition, String> {
    let values = stored_values(document).ok_or("the definition is not a value document")?;
    let get = |path: &str| {
        values
            .iter()
            .find(|value| value.path == path)
            .map(|value| &value.value)
            .filter(|value| !value.is_null())
    };
    let text = |path: &str| {
        get(path)
            .and_then(Json::as_str)
            .ok_or_else(|| format!("{path} is missing"))
    };
    let int = |path: &str| {
        get(path)
            .and_then(Json::as_i64)
            .ok_or_else(|| format!("{path} is missing"))
    };
    let bound = |path: &str| -> std::result::Result<u32, String> {
        u32::try_from(int(path)?)
            .ok()
            .filter(|n| (1..=MAX_ACTIVE).contains(n))
            .ok_or_else(|| format!("{path} is out of range"))
    };
    let instant = |path: &str| -> std::result::Result<i64, String> {
        tick::parse_rfc3339(text(path)?).ok_or_else(|| format!("{path} is not an instant"))
    };
    let (pinned, schedule) = match text("membership.kind")? {
        "schedule" => {
            let pinned = get("membership.definition").ok_or("membership.definition is missing")?;
            let definition = schedule::definition(&canonical(pinned))?;
            (
                Pinned::Ticks {
                    schedule: definition.schedule,
                    from_s: instant("membership.from")?,
                    to_s: instant("membership.to")?,
                },
                Some(text("membership.schedule")?.to_owned()),
            )
        }
        "every" => {
            let every = duration_ms(text("membership.every")?)
                .flatten()
                .filter(|ms| *ms >= 1000 && ms % 1000 == 0)
                .ok_or("membership.every is not a duration")?;
            (
                Pinned::Ticks {
                    schedule: Schedule {
                        spec: Spec::Every {
                            interval_s: every / 1000,
                        },
                        offsets: Offsets::Fixed,
                    },
                    from_s: instant("membership.from")?,
                    to_s: instant("membership.to")?,
                },
                None,
            )
        }
        "keys" => (
            Pinned::Keys {
                count: u64::try_from(int("membership.count")?).map_err(|_| "bad count")?,
            },
            None,
        ),
        "partitions" => (
            Pinned::Partitions(super::slices::campaign(&|path| get(path).cloned())?),
            None,
        ),
        other => return Err(format!("unknown membership kind {other}")),
    };
    let prior = match get("prior") {
        None => Vec::new(),
        Some(prior) => prior
            .as_array()
            .and_then(|names| {
                names
                    .iter()
                    .map(|name| name.as_str().map(str::to_owned))
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or("prior is not a list of names")?,
    };
    let exclude = match get("exclude") {
        None => Vec::new(),
        Some(names) => names
            .as_array()
            .and_then(|names| {
                names
                    .iter()
                    .map(|name| name.as_str().map(str::to_owned))
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or("exclude is not a list of tasks")?,
    };
    let reprocess = Reprocess::parse(text("reprocess")?).ok_or("bad reprocess")?;
    let partitioned = matches!(pinned, Pinned::Partitions(_));
    if reprocess == Reprocess::Stale && !partitioned {
        return Err("bad reprocess for the membership".to_owned());
    }
    Ok(Definition {
        exclude,
        interval_keys: get("membership.positions").and_then(Json::as_str) == Some("interval"),
        flow: text("flow")?.to_owned(),
        pinned,
        reprocess,
        order: Order::parse(text("order")?).ok_or("bad order")?,
        on_failure: OnFailure::parse(text("on-failure")?).ok_or("bad on-failure")?,
        max_active: bound("max-active")?,
        batch: bound("batch")?,
        schedule,
        prior,
        started_by: text("started-by")?.to_owned(),
        spec_digest: text("spec-digest")?.to_owned(),
    })
}

/// `YYYY-MM-DDTHH:MM:SSZ`, or a date `YYYY-MM-DD` (its UTC midnight), as
/// Unix milliseconds.
pub fn parse_instant(text: &str) -> Option<i64> {
    let full = if text.len() == 10 {
        format!("{text}T00:00:00Z")
    } else {
        text.to_owned()
    };
    tick::parse_rfc3339(&full).map(|at_s| at_s * 1000)
}

fn invalid(message: impl Into<String>) -> Error {
    project::refusal(BACKFILL_INVALID, message)
}

fn not_found(name: &str) -> Error {
    project::refusal(
        BACKFILL_NOT_FOUND,
        format!("no backfill {name} in this deployment"),
    )
}

fn keys_digest(keys: &[String]) -> String {
    blob_digest(format!("rflow/backfill-keys/v1\0{}", keys.join("\n")).as_bytes())
}

/// The longest backfill name: run ids `NAME:KEY` stay valid keys.
pub const MAX_NAME_BYTES: usize = 63;

/// Check what can be checked without the store, and return the spec's
/// values with their origins (without name, revision or priors).
fn spec_values(spec: &BackfillSpec) -> Result<Vec<Setting>> {
    require(valid_key(&spec.flow))?;
    let explicit = |path: &str, value: Json| Setting {
        path: path.to_owned(),
        value,
        origin: "explicit".to_owned(),
        source: SOURCE.to_owned(),
    };
    let default = |path: &str, value: Json| Setting {
        path: path.to_owned(),
        value,
        origin: "default".to_owned(),
        source: "builtin".to_owned(),
    };
    let either = |path: &str, given: Option<Json>, fallback: Json| match given {
        Some(value) => explicit(path, value),
        None => default(path, fallback),
    };
    let mut values = vec![explicit("flow", json!(spec.flow))];
    let range = |from_ms: i64, to_ms: i64| -> Result<(String, String)> {
        if from_ms % 1000 != 0 || to_ms % 1000 != 0 || from_ms >= to_ms {
            return Err(invalid(
                "a range needs --from before --to, on whole seconds",
            ));
        }
        Ok((tick::rfc3339(from_ms / 1000), tick::rfc3339(to_ms / 1000)))
    };
    match &spec.membership {
        Membership::Schedule {
            schedule,
            from_ms,
            to_ms,
        } => {
            require(valid_key(schedule))?;
            let (from, to) = range(*from_ms, *to_ms)?;
            values.push(explicit("membership.kind", json!("schedule")));
            values.push(explicit("membership.schedule", json!(schedule)));
            values.push(explicit("membership.from", json!(from)));
            values.push(explicit("membership.to", json!(to)));
        }
        Membership::Every {
            every_ms,
            from_ms,
            to_ms,
        } => {
            if *every_ms < 1000 || every_ms % 1000 != 0 {
                return Err(invalid("--every must be whole seconds, at least 1s"));
            }
            let (from, to) = range(*from_ms, *to_ms)?;
            values.push(explicit("membership.kind", json!("every")));
            values.push(explicit(
                "membership.every",
                json!(format!("{}s", every_ms / 1000)),
            ));
            values.push(explicit("membership.from", json!(from)));
            values.push(explicit("membership.to", json!(to)));
        }
        Membership::Keys(keys) => {
            if keys.is_empty() || keys.len() > MAX_KEYS {
                return Err(invalid(format!(
                    "a key list holds 1 to {MAX_KEYS} keys, not {}",
                    keys.len()
                )));
            }
            if let Some(bad) = keys.iter().find(|key| !valid_key(key) || key.len() > 64) {
                return Err(invalid(format!(
                    "{bad:?} is not a key (at most 64 bytes of letters, digits, _-.:)"
                )));
            }
            let mut sorted: Vec<&String> = keys.iter().collect();
            sorted.sort();
            if let Some(pair) = sorted.windows(2).find(|pair| pair[0] == pair[1]) {
                return Err(invalid(format!("key {} is listed twice", pair[0])));
            }
            values.push(explicit("membership.kind", json!("keys")));
            values.push(explicit("membership.count", json!(keys.len())));
            values.push(explicit("membership.digest", json!(keys_digest(keys))));
        }
        Membership::Partitions {
            domain,
            selection,
            chunk,
            assets,
        } => {
            if let Some(domain) = domain
                && !crate::partition::valid_domain_name(domain)
            {
                return Err(invalid(format!(
                    "{domain:?} is not a partition domain name"
                )));
            }
            super::slices::check_selection(selection)?;
            if let Some(n) = chunk
                && !(1..=super::slices::MAX_CHUNK).contains(n)
            {
                return Err(invalid(format!(
                    "--chunk must be 1 to {}",
                    super::slices::MAX_CHUNK
                )));
            }
            let mut assets = assets.clone();
            assets.sort();
            assets.dedup();
            if let Some(bad) = assets
                .iter()
                .find(|asset| !structure::valid_asset_key(asset))
            {
                return Err(invalid(format!("{bad:?} is not an asset key")));
            }
            values.push(explicit("membership.kind", json!("partitions")));
            if let Some(domain) = domain {
                values.push(explicit("membership.domain", json!(domain)));
            }
            values.push(explicit("membership.selection", selection.to_json()));
            if !assets.is_empty() {
                values.push(explicit("membership.select", json!(assets)));
            }
            values.push(either(
                "chunk",
                chunk.map(|n| json!(n)),
                json!(super::slices::DEFAULT_CHUNK),
            ));
        }
    }
    let partitioned = matches!(spec.membership, Membership::Partitions { .. });
    match spec.reprocess {
        Some(Reprocess::Stale) if !partitioned => {
            return Err(invalid(
                "--reprocess stale is for a partition backfill (--partitions)",
            ));
        }
        _ => {}
    }
    let bounded = |n: Option<u32>, what: &str| -> Result<Option<u32>> {
        match n {
            Some(n) if !(1..=MAX_ACTIVE).contains(&n) => {
                Err(invalid(format!("{what} must be 1 to {MAX_ACTIVE}")))
            }
            other => Ok(other),
        }
    };
    let max_active = bounded(spec.max_active, "--max-active")?;
    let batch = bounded(spec.batch, "--batch")?;
    let reprocess = spec.reprocess.map(|r| json!(r.as_str()));
    values.push(either("reprocess", reprocess, json!("missing")));
    values.push(either(
        "order",
        spec.order.map(|o| json!(order_str(o))),
        json!("any"),
    ));
    values.push(either(
        "on-failure",
        spec.on_failure.map(|o| json!(on_failure_str(o))),
        json!("wait"),
    ));
    let active = max_active.unwrap_or(DEFAULT_MAX_ACTIVE);
    values.push(either(
        "max-active",
        max_active.map(|n| json!(n)),
        json!(DEFAULT_MAX_ACTIVE),
    ));
    values.push(either("batch", batch.map(|n| json!(n)), json!(active)));
    values.push(Setting {
        path: "started-by".to_owned(),
        value: json!(spec.started_by.label()),
        origin: "derived".to_owned(),
        source: SOURCE.to_owned(),
    });
    if let StartedBy::Policy(policy) = &spec.started_by {
        require(valid_key(policy))?;
    }
    if !spec.exclude.is_empty() {
        let mut exclude = spec.exclude.clone();
        exclude.sort();
        exclude.dedup();
        let bytes: usize = exclude.iter().map(|task| task.len() + 3).sum();
        if bytes > MAX_EXCLUDED_BYTES || !exclude.iter().all(|task| valid_key(task)) {
            return Err(invalid(format!(
                "exclude names tasks of the flow, at most {MAX_EXCLUDED_BYTES} bytes of names"
            )));
        }
        values.push(explicit("exclude", json!(exclude)));
    }
    Ok(values)
}

fn value_json(value: &Setting) -> Json {
    json!({"path": value.path, "value": value.value, "origin": value.origin, "source": value.source})
}

fn spec_digest(values: &[Setting]) -> String {
    let pairs: Vec<Json> = values
        .iter()
        .map(|value| json!([value.path, value.value]))
        .collect();
    blob_digest(format!("rflow/backfill-spec/v1\0{}", canonical(&Json::Array(pairs))).as_bytes())
}

fn default_name(flow: &str, digest: &str) -> String {
    let hex = digest.strip_prefix("sha256:").unwrap_or(digest);
    let named = format!("{flow}.bf-{}", &hex[..12]);
    if named.len() <= MAX_NAME_BYTES {
        named
    } else {
        format!("bf-{}", &hex[..16])
    }
}

/// The run context of a member: why its run started.
pub fn context(name: &str, definition: &Definition, key: &str, tick: Option<&Tick>) -> String {
    let mut document = json!({"automation": name, "kind": "backfill", "key": key});
    if let Some(schedule) = &definition.schedule {
        document["schedule"] = json!(schedule);
    }
    if !definition.exclude.is_empty() {
        document[crate::link::EXCLUDE] = json!(definition.exclude);
    }
    if let (Some(tick), Pinned::Ticks { schedule, .. }) = (tick, &definition.pinned) {
        let at = tick::rfc3339(tick.at_s);
        let previous = schedule.before(tick.at_s).ok().flatten();
        document["scheduled_at"] = json!(at);
        document["interval"] = json!({
            "start": previous.map(|previous| tick::rfc3339(previous.at_s)),
            "end": at,
        });
    } else if definition.interval_keys
        && let Some(at_s) = interval_position(key)
    {
        // A listed interval position: its instant, without a calendar to
        // give the previous one (only `after: recorded` orders by it).
        document["scheduled_at"] = json!(tick::rfc3339(at_s));
    }
    // Bounded fields only (names, a key, timestamps, at most
    // MAX_EXCLUDED_BYTES of task names): below 4096 bytes.
    crate::context_document(&document).expect("a member context is a small object")
}

/// The instant of `key` when it is an interval position
/// `YYYYMMDDTHHMMSSZ`, written canonically.
fn interval_position(key: &str) -> Option<i64> {
    tick::parse_key(key).filter(|at_s| tick::key(*at_s) == key)
}

/// The ordered tasks of the plan at `revision`.
fn ordered_tasks<T: Tx>(tx: &mut T, revision: &str) -> Result<Vec<(String, order::OrderSpec)>> {
    let document = tx
        .load_plan(revision)?
        .ok_or_else(|| StoreError::Corrupt(format!("plan {revision}")))?;
    let plan = PlanSpec::parse(&document)
        .ok_or_else(|| StoreError::Corrupt(format!("plan {revision}")))?;
    Ok(plan
        .order
        .iter()
        .filter_map(|(task, declared)| {
            order::OrderSpec::parse(declared)
                .ok()
                .map(|spec| (task.clone(), spec))
        })
        .collect())
}

fn unordered(message: impl Into<String>) -> Error {
    project::refusal(BACKFILL_KEY_UNORDERED, message)
}

/// `keys` in admission order for a flow whose plan orders `tasks`: by
/// position, so no admitted member waits on an earlier one that is never
/// admitted, with every key a position of each ordered task. A flow
/// without ordered tasks keeps the listed order.
fn order_keys(tasks: &[(String, order::OrderSpec)], keys: &[String]) -> Result<Vec<String>> {
    for (task, spec) in tasks {
        match (spec.source, spec.relation) {
            (order::Source::Interval, order::Relation::Previous) => {
                return Err(unordered(format!(
                    "task {task} is ordered by its run's interval after the previous \
                     position, which only a calendar gives, and a key list has none: \
                     backfill the ticks with --schedule S or --every DURATION and \
                     --from A --to B"
                )));
            }
            (order::Source::Interval, order::Relation::Recorded) => {
                if let Some(key) = keys.iter().find(|key| interval_position(key).is_none()) {
                    return Err(unordered(format!(
                        "key {key} is not an interval position YYYYMMDDTHHMMSSZ, which \
                         task {task} is ordered by"
                    )));
                }
            }
            (order::Source::Explicit, _) => {}
        }
    }
    let mut sorted = keys.to_vec();
    if !tasks.is_empty() {
        // Interval positions and explicit keys both order by their bytes.
        sorted.sort();
    }
    Ok(sorted)
}

/// Where an earlier record leaves a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Prior {
    Missing,
    Succeeded,
    Failed,
    Open,
}

fn prior<T: Tx>(tx: &mut T, definition: &Definition, key: &str, now_ms: i64) -> Result<Prior> {
    let (mut failed, mut open) = (false, false);
    for source in definition.sources() {
        let Some(request) = tx.load_request(source, key)? else {
            continue;
        };
        match (request.state, &request.run) {
            (RequestState::Skipped, _) => {}
            (RequestState::Pending, _) => open = true,
            (RequestState::Dispatched, run) => {
                let outcome = match (request.outcome, run) {
                    (Some(outcome), _) => Some(outcome),
                    (None, Some(run)) => admit::run_outcome(tx, run, now_ms)?.map(|(o, _)| o),
                    (None, None) => None,
                };
                match outcome {
                    Some(RunOutcome::Succeeded) => return Ok(Prior::Succeeded),
                    Some(RunOutcome::Failed | RunOutcome::Cancelled) => failed = true,
                    None => open = true,
                }
            }
        }
    }
    Ok(if open {
        Prior::Open
    } else if failed {
        Prior::Failed
    } else {
        Prior::Missing
    })
}

/// The members after a cursor, decided by the reprocess rule as they are
/// pulled: a passed-over member is not yielded, only recorded.
struct Source<'a, T: Tx> {
    tx: &'a mut T,
    name: &'a str,
    definition: &'a Definition,
    now_ms: i64,
    /// The position scanned through.
    at: i64,
    scanned: usize,
    /// Listed members read ahead.
    page: std::collections::VecDeque<AutomationMemberRow>,
    /// The membership has no member after `at`.
    ended: bool,
    /// Members yielded, by position.
    yielded: Vec<i64>,
    /// Members passed over: position, key and why.
    passed: Vec<(i64, String, Prior)>,
}

/// Why pulling a member failed: a tick past the pinned calendar fails the
/// evaluation; anything else is the store's.
enum Pulled {
    Tick(TickError),
    Engine(Error),
}

impl From<Error> for Pulled {
    fn from(error: Error) -> Self {
        Self::Engine(error)
    }
}

impl From<StoreError> for Pulled {
    fn from(error: StoreError) -> Self {
        Self::Engine(error.into())
    }
}

impl<T: Tx> Source<'_, T> {
    fn pull(&mut self) -> std::result::Result<Option<(i64, String, Option<Tick>)>, Pulled> {
        match &self.definition.pinned {
            Pinned::Ticks { schedule, to_s, .. } => match schedule.next_after(self.at) {
                Ok(Some(tick)) if tick.at_s < *to_s => {
                    Ok(Some((tick.at_s, tick::key(tick.at_s), Some(tick))))
                }
                Ok(_) => Ok(None),
                Err(error) => Err(Pulled::Tick(error)),
            },
            // Paged by [`super::slices`], never by this source.
            Pinned::Partitions(_) => Ok(None),
            Pinned::Keys { .. } => {
                if self.page.is_empty() {
                    self.page.extend(self.tx.load_members(
                        self.name,
                        Some(self.at),
                        SCAN as u32,
                    )?);
                }
                Ok(self
                    .page
                    .pop_front()
                    .map(|member| (member.ordinal, member.key, None)))
            }
        }
    }

    fn next_member(&mut self) -> std::result::Result<Option<Member>, Pulled> {
        loop {
            if self.scanned >= SCAN {
                return Ok(None);
            }
            let Some((at, key, tick)) = self.pull()? else {
                self.ended = true;
                return Ok(None);
            };
            self.at = at;
            self.scanned += 1;
            let prior = match self.definition.reprocess {
                Reprocess::All => Prior::Missing,
                _ => prior(self.tx, self.definition, &key, self.now_ms)?,
            };
            let skip = match (prior, self.definition.reprocess) {
                (Prior::Missing, _) | (Prior::Failed, Reprocess::Failed) => None,
                (Prior::Succeeded, _) => Some(RequestReason::AlreadySucceeded),
                (Prior::Open | Prior::Failed, _) => {
                    self.passed.push((at, key, prior));
                    continue;
                }
            };
            self.yielded.push(at);
            return Ok(Some(Member {
                context: context(self.name, self.definition, &key, tick.as_ref()),
                key,
                flow: self.definition.flow.clone(),
                ordinal: matches!(self.definition.pinned, Pinned::Keys { .. }).then_some(at),
                skip,
            }));
        }
    }
}

impl<T: Tx> Iterator for Source<'_, T> {
    type Item = std::result::Result<Member, Pulled>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_member().transpose()
    }
}

/// Why a member tick cannot be computed, for people: for a schedule
/// membership outside the pinned calendar, the horizon's range and how to
/// move it ([`super::schedule::tick_error`]).
fn tick_error(definition: &Definition, error: TickError) -> String {
    let why = match (&definition.pinned, &definition.schedule) {
        (Pinned::Ticks { schedule, .. }, Some(name)) => {
            super::schedule::tick_error(name, schedule, error)
        }
        _ => error.to_string(),
    };
    format!("a backfill tick cannot be computed: {why}")
}

/// Evaluate the locked, due, active backfill `row` at `now_ms`, admitting
/// at most `items` requests.
pub(crate) fn evaluate<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    items: u32,
) -> Result<Step> {
    let name = row.name.as_str();
    let mut next = row.clone();
    next.last_evaluated_at_ms = Some(now_ms);
    let finish = |mut mutations: Vec<Mutation>,
                  mut next: AutomationRow,
                  result: Option<EvaluationResult>,
                  explanation: Option<(Json, i64)>,
                  requested: u32| {
        if let Some((explanation, requests)) = explanation {
            next.evaluation = row.evaluation + 1;
            mutations.push(Mutation::InsertEvaluation(AutomationEvaluationRow {
                automation: name.to_owned(),
                evaluation: next.evaluation,
                at_ms: now_ms,
                result: result.expect("an evaluation has a result"),
                revision_before: row.revision,
                revision_after: next.revision,
                requests,
                cut: Some(canonical(&json!({"at_ms": now_ms, "cursor": row.cursor}))),
                explanation: canonical(&explanation),
                run: None,
            }));
        }
        if result.is_some() {
            next.last_result = result;
        }
        mutations.push(Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next,
        });
        Step {
            mutations,
            result,
            requested,
        }
    };
    let changed = |result: EvaluationResult| row.last_result != Some(result);
    let parsed = definition(&row.document).and_then(|definition| {
        let cursor = row
            .cursor
            .as_deref()
            .map(|text| Cursor::parse(text).ok_or("the cursor is malformed".to_owned()))
            .transpose()?;
        Ok((definition, cursor))
    });
    let (definition, cursor) = match parsed {
        Ok((definition, Some(cursor))) => (definition, cursor),
        Ok((_, None)) => {
            // Not sealed: never due until its last page is written.
            next.due_at_ms = None;
            return Ok(finish(Vec::new(), next, None, None, 0));
        }
        Err(why) => {
            next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
            let result = EvaluationResult::Failed;
            let explanation = changed(result).then(|| (json!({"failed": why}), 0));
            return Ok(finish(Vec::new(), next, Some(result), explanation, 0));
        }
    };
    let (mut mutations, standing) = admit::track(
        tx,
        name,
        now_ms,
        definition.max_active,
        cursor.last.as_deref(),
    )?;
    // The target: a retired or missing flow admits no run. Members wait;
    // a reactivated flow resumes the campaign where it stood.
    let target = match tx.load_flow(&definition.flow)? {
        None => Some(EvaluationResult::TargetMissing),
        Some(flow) if flow.state == FlowState::Retired => Some(EvaluationResult::TargetRetired),
        Some(_) => None,
    };
    if let Some(result) = target {
        next.due_at_ms = Some(now_ms + TARGET_RETRY_MS);
        let explanation = changed(result).then(|| (json!({"target": definition.flow}), 0));
        return Ok(finish(mutations, next, Some(result), explanation, 0));
    }
    let policy = Policy {
        order: definition.order,
        on_failure: definition.on_failure,
        batch: definition.batch.min(items.max(1)),
        max_outstanding: definition.max_active,
    };
    let evaluation = row.evaluation + 1;
    let (admitted, new_cursor, done, passed) =
        if let Pinned::Partitions(campaign) = &definition.pinned {
            let revision = row.pinned_revision.clone().ok_or_else(|| {
                StoreError::Corrupt(format!("backfill {name} without a revision"))
            })?;
            let admitted = super::slices::admit_chunks(
                tx,
                name,
                &revision,
                &definition,
                campaign,
                &cursor,
                now_ms,
                &policy,
                standing,
                evaluation,
            );
            match admitted {
                Ok(admitted) => admitted,
                Err(Error::Invalid(found)) => {
                    next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
                    let result = EvaluationResult::Failed;
                    let why = found
                        .iter()
                        .map(|found| found.message.clone())
                        .collect::<Vec<_>>()
                        .join("; ");
                    let explanation = changed(result).then(|| (json!({"failed": why}), 0));
                    return Ok(finish(mutations, next, Some(result), explanation, 0));
                }
                Err(error) => return Err(error),
            }
        } else {
            let mut source = Source {
                tx,
                name,
                definition: &definition,
                now_ms,
                at: cursor.after,
                scanned: 0,
                page: Default::default(),
                ended: false,
                yielded: Vec::new(),
                passed: Vec::new(),
            };
            let admitted =
                match admit::admit(name, evaluation, now_ms, &policy, standing, &mut source) {
                    Ok(admitted) => admitted,
                    Err(Pulled::Tick(error)) => {
                        next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
                        let result = EvaluationResult::Failed;
                        let explanation = changed(result)
                            .then(|| (json!({"failed": tick_error(&definition, error)}), 0));
                        return Ok(finish(mutations, next, Some(result), explanation, 0));
                    }
                    Err(Pulled::Engine(error)) => return Err(error),
                };
            let Source {
                yielded,
                passed,
                ended,
                at: scanned_through,
                ..
            } = source;
            // Consumed: everything scanned before the first member admit did
            // not take; with every yielded member taken, everything scanned.
            let taken = admitted.requests.len();
            let (through, all_scanned) = match yielded.get(taken) {
                Some(untaken) => (*untaken - 1, false),
                None => (scanned_through, true),
            };
            let passed: Vec<_> = passed
                .into_iter()
                .filter(|(at, ..)| *at <= through)
                .collect();
            let consumed = (taken + passed.len()) as u64;
            let mut new_cursor = cursor.clone();
            if consumed > 0 {
                // The position consumed through: the last taken or passed
                // member.
                let last_taken = taken.checked_sub(1).map(|i| yielded[i]);
                let last_passed = passed.last().map(|(at, ..)| *at);
                new_cursor.after = last_taken.max(last_passed).unwrap_or(cursor.after);
                new_cursor.consumed += consumed;
                if let Some(last) = &admitted.last {
                    new_cursor.last = Some(last.key.clone());
                }
            }
            let passed: Vec<Json> = passed
                .iter()
                .map(|(_, key, prior)| {
                    json!({"key": key, "prior": match prior {
                        Prior::Open => "in_progress",
                        _ => "failed",
                    }})
                })
                .collect();
            (admitted, new_cursor, ended && all_scanned, passed)
        };
    let moved = new_cursor != cursor;
    let pending = admitted.pending() as u32;
    next.cursor = Some(new_cursor.text());
    next.revision = row.revision + i64::from(moved);
    let completed = done && standing.outstanding == 0 && pending == 0;
    if completed {
        next.state = AutomationState::Completed;
        next.due_at_ms = None;
        next.changed_at_ms = now_ms;
    } else {
        next.due_at_ms = Some(match admitted.stopped {
            Some(Stop::Batch) => now_ms,
            None if !done => now_ms,
            _ => now_ms + RETRY_MS,
        });
    }
    let result = if pending > 0 {
        EvaluationResult::Requested
    } else if moved || completed {
        EvaluationResult::Advanced
    } else {
        EvaluationResult::BacklogFull
    };
    let mut explanation = json!({
        "reprocess": definition.reprocess.as_str(),
        "after": cursor.after,
        "through": new_cursor.after,
        "requested": admitted.requests.iter()
            .filter(|row| row.state == RequestState::Pending)
            .map(|row| row.key.clone()).collect::<Vec<_>>(),
    });
    let skipped: Vec<Json> = admitted
        .requests
        .iter()
        .filter(|row| row.state == RequestState::Skipped)
        .map(|row| json!({"key": row.key, "reason": row.reason.map(RequestReason::as_str)}))
        .collect();
    if !skipped.is_empty() {
        explanation["skipped"] = json!(skipped);
    }
    if !passed.is_empty() {
        explanation["passed_over"] = json!(passed);
    }
    if let Some(stop) = admitted.stopped {
        explanation["stopped"] = json!(match stop {
            Stop::Batch => "batch",
            Stop::Backlog => "backlog",
            Stop::PredecessorFailed => "predecessor_failed",
        });
    }
    if completed {
        explanation["completed"] = json!(true);
    }
    // An evaluation that only repeats "no room" records nothing new.
    let record = moved || completed || changed(result);
    let count = admitted.requests.len() as i64;
    mutations.extend(admitted.requests.into_iter().map(Mutation::InsertRequest));
    Ok(finish(
        mutations,
        next,
        Some(result),
        record.then_some((explanation, count)),
        pending,
    ))
}

/// What [`Engine::cancel_backfill`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cancelled {
    pub row: AutomationRow,
    /// The backfill was already cancelled.
    pub replayed: bool,
    /// Pending requests recorded `skipped: cancelled`.
    pub skipped: u32,
    /// With `runs`: each outstanding run and what its cancellation did.
    pub runs: Vec<(String, RunCancellation)>,
}

/// What [`Engine::repair_backfill`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repaired {
    /// The failed run, kept.
    pub parent: String,
    /// The linked rerun that now stands for the member.
    pub run: String,
    pub replayed: bool,
}

/// A backfill with its coverage (`rflow backfills show`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillView {
    pub view: project::AutomationView,
    pub cursor: Option<Cursor>,
    pub coverage: admit::Coverage,
    /// A partition campaign's coverage by slice.
    pub slices: Option<super::slices::SliceCoverage>,
    /// Where the campaign stands.
    pub outcome: Outcome,
}

/// Where a campaign stands (`rflow backfills show` `outcome`, and what
/// `rflow backfills wait` reports).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Active: members are admitted, running or due.
    Running,
    /// Active, `order: sequential` with `on-failure: wait`, nothing
    /// outstanding and the latest member (`key`) failed or was cancelled:
    /// only `rflow backfills repair` or `cancel` moves it.
    Waiting {
        key: String,
    },
    /// Created, but its creation stopped before the last member page: a
    /// repeated `create` seals it.
    Unsealed,
    Paused,
    /// Completed, and no member failed, was cancelled or was recorded
    /// skipped behind a failure.
    Succeeded,
    /// Completed with a member that failed, was cancelled, or was recorded
    /// skipped behind a failure (`on-failure: fail`).
    Failed,
    Cancelled,
}

impl Outcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Waiting { .. } => "waiting",
            Self::Unsealed => "unsealed",
            Self::Paused => "paused",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether the campaign has ended.
    pub fn ended(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

/// What a campaign waits for by a stored time
/// ([`Engine::backfill_due`]): what keeps `rflow backfills wait` working.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillDue {
    /// Store time of the read.
    pub now_ms: i64,
    /// [`Outcome`] without the coverage: `Succeeded` stands for any end
    /// other than `Cancelled` (completed).
    pub outcome: Outcome,
    /// The earliest stored time after which something of the campaign may
    /// move: the backfill's own due time when no member is outstanding (or
    /// it is due now), a pending member's dispatch time, and, of each open
    /// member run, its earliest timed wait ([`Engine::run_due`]) and the
    /// lease end of each running attempt. `None` while the campaign has
    /// ended, is paused, unsealed or waiting, or nothing of it waits for a
    /// time (held work, a limit only an operator moves, or work no worker
    /// may take now).
    pub due_ms: Option<i64>,
    /// Limits paused with no end, and limits whose every slot a recovery
    /// hold retains, that open member runs are parked for.
    pub paused: Vec<String>,
    pub held: Vec<String>,
}

/// The outcome of a campaign whose coverage was read, with its latest
/// member's standing (for `Waiting`).
fn outcome_of(
    row: &AutomationRow,
    coverage: Option<&admit::Coverage>,
    waiting: Option<String>,
) -> Outcome {
    match row.state {
        AutomationState::Cancelled => Outcome::Cancelled,
        AutomationState::Paused => Outcome::Paused,
        AutomationState::Completed => match coverage {
            Some(coverage)
                if coverage.failed > 0
                    || coverage.cancelled > 0
                    || coverage
                        .skipped
                        .get(RequestReason::PredecessorFailed.as_str())
                        .is_some_and(|n| *n > 0) =>
            {
                Outcome::Failed
            }
            _ => Outcome::Succeeded,
        },
        _ if row.cursor.is_none() => Outcome::Unsealed,
        _ => match waiting {
            Some(key) => Outcome::Waiting { key },
            None => Outcome::Running,
        },
    }
}

/// The latest member's key when an active, sealed campaign waits behind
/// it (`order: sequential`, `on-failure: wait`, nothing outstanding, and
/// it failed or was cancelled), with the campaign's outstanding count.
/// Reads only; locks nothing under a read transaction.
fn standing<T: Tx>(tx: &mut T, row: &AutomationRow, now_ms: i64) -> Result<(Option<String>, u32)> {
    let (Ok(definition), Some(cursor)) = (
        definition(&row.document),
        row.cursor.as_deref().and_then(Cursor::parse),
    ) else {
        return Ok((None, 0));
    };
    let (_, standing) = admit::track(
        tx,
        &row.name,
        now_ms,
        definition.max_active,
        cursor.last.as_deref(),
    )?;
    let waiting = (definition.order == Order::Sequential
        && definition.on_failure == OnFailure::Wait
        && standing.outstanding == 0
        && matches!(
            standing.previous,
            Some(RunOutcome::Failed | RunOutcome::Cancelled)
        ))
    .then(|| cursor.last.clone())
    .flatten();
    Ok((waiting, standing.outstanding))
}

/// The run id of the repair after `run` of member `key`: `NAME:KEY.rN`
/// (or, for a key too long for that, `NAME:H.rN` with `H` from the key's
/// digest).
fn repair_id(name: &str, key: &str, run: &str) -> String {
    let base = format!("{name}:{key}");
    let previous = if run == base {
        0
    } else {
        run.rsplit_once(".r")
            .and_then(|(_, n)| n.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let suffix = format!(".r{}", previous + 1);
    if base.len() + suffix.len() <= 128 {
        return format!("{base}{suffix}");
    }
    let digest = blob_digest(key.as_bytes());
    let hex = digest.strip_prefix("sha256:").unwrap_or(&digest);
    let room = 128 - name.len() - 1 - suffix.len();
    format!("{name}:{}{suffix}", &hex[..room.min(hex.len())])
}

/// Read in `tx` what a new campaign pins, adding it to `values`: the
/// flow's revision (the flow must be active), the definition of the
/// schedule a range follows, and the latest [`PRIORS`] earlier backfills of
/// the flow. Returns the revision.
fn pin<T: Tx>(
    tx: &mut T,
    spec: &BackfillSpec,
    values: &mut Vec<Setting>,
    digest: &str,
) -> Result<String> {
    let flow = match tx.load_flow(&spec.flow)? {
        Some(row) if row.state == FlowState::Active => row,
        Some(_) => return Err(retired(&spec.flow)),
        None => {
            return Err(project::refusal(
                "FLOW_NOT_REGISTERED",
                format!("no applied project registers flow {}", spec.flow),
            ));
        }
    };
    if let Membership::Schedule { schedule, .. } = &spec.membership {
        let found = tx
            .load_automation(schedule)?
            .filter(|row| row.kind == AutomationKind::Schedule);
        let Some(found) = found else {
            return Err(project::refusal(
                BACKFILL_SCHEDULE_NOT_FOUND,
                format!("no schedule {schedule} in this deployment"),
            ));
        };
        if found.flow.as_deref() != Some(spec.flow.as_str()) {
            return Err(invalid(format!(
                "schedule {schedule} targets flow {}, not {}",
                found.flow.unwrap_or_default(),
                spec.flow
            )));
        }
        schedule::definition(&found.document)
            .map_err(|why| invalid(format!("schedule {schedule}: {why}")))?;
        let pinned: Json =
            serde_json::from_str(&found.document).map_err(|_| invalid("bad schedule"))?;
        values.push(Setting {
            path: "membership.definition".to_owned(),
            value: pinned,
            origin: "derived".to_owned(),
            source: format!("schedule {schedule}"),
        });
    }
    if let Membership::Partitions {
        domain,
        selection,
        assets,
        ..
    } = &spec.membership
    {
        let mut assets = assets.clone();
        assets.sort();
        assets.dedup();
        super::slices::pin(
            tx,
            &flow.revision,
            domain.as_deref(),
            selection,
            &assets,
            values,
        )?;
        // The reprocess rule reads partition status, and under `failed`
        // the member runs of the earlier campaigns recorded below.
    }
    if let Membership::Keys(keys) = &spec.membership {
        let tasks = ordered_tasks(tx, &flow.revision)?;
        if order_keys(&tasks, keys)? != *keys {
            return Err(invalid(
                "the flow's order changed while the backfill was created: repeat the command",
            ));
        }
        if tasks
            .iter()
            .any(|(_, spec)| spec.source == order::Source::Interval)
        {
            values.push(derived("membership.positions", json!("interval")));
        }
    }
    // The earlier backfills of the flow, latest first.
    let mut prior: Vec<(i64, String)> = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_automations(after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.last().map(|row| row.name.clone());
        for row in page {
            if row.kind == AutomationKind::Backfill
                && row.flow.as_deref() == Some(spec.flow.as_str())
            {
                let created = stored_values(&row.document)
                    .and_then(|values| {
                        values
                            .into_iter()
                            .find(|value| value.path == "created-at")
                            .and_then(|value| value.value.as_i64())
                    })
                    .unwrap_or(row.changed_at_ms);
                prior.push((created, row.name));
            }
        }
        if !full {
            break;
        }
    }
    prior.sort_by(|a, b| b.cmp(a));
    prior.truncate(PRIORS);
    values.push(derived(
        "prior",
        json!(prior.into_iter().map(|(_, name)| name).collect::<Vec<_>>()),
    ));
    values.push(derived("spec-digest", json!(digest)));
    Ok(flow.revision)
}

fn derived(path: &str, value: Json) -> Setting {
    Setting {
        path: path.to_owned(),
        value,
        origin: "derived".to_owned(),
        source: SOURCE.to_owned(),
    }
}

/// The new automation row of a campaign whose `values` are pinned.
fn new_row(
    name: &str,
    spec: &BackfillSpec,
    mut values: Vec<Setting>,
    revision: &str,
    now_ms: i64,
) -> Result<AutomationRow> {
    values.push(derived("created-at", json!(now_ms)));
    values.sort_by(|a, b| a.path.cmp(&b.path));
    let document = canonical(&Json::Array(values.iter().map(value_json).collect()));
    let definition = definition(&document).map_err(invalid)?;
    let listed = matches!(spec.membership, Membership::Keys(_));
    Ok(AutomationRow {
        name: name.to_owned(),
        kind: AutomationKind::Backfill,
        flow: Some(spec.flow.clone()),
        state: AutomationState::Active,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: MANAGED_DIRECT.to_owned(),
        changed_generation: 0,
        pinned_revision: Some(revision.to_owned()),
        cursor: (!listed).then(|| definition.start().text()),
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: (!listed).then_some(now_ms),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: now_ms,
    })
}

/// The row of a new range campaign named `spec.name`, created inside the
/// caller's transaction (an automatic policy's evaluation, which holds the
/// deployment lock): what [`Engine::create_backfill`] would insert. `None`
/// when a backfill of that name and spec exists already; another spec
/// under the name is `BACKFILL_CONFLICT`.
pub(crate) fn create_in<T: Tx>(
    tx: &mut T,
    spec: &BackfillSpec,
    now_ms: i64,
) -> Result<Option<AutomationRow>> {
    let name = spec
        .name
        .clone()
        .filter(|name| valid_key(name) && name.len() <= MAX_NAME_BYTES)
        .ok_or_else(|| invalid("an automatic backfill needs a valid name"))?;
    if matches!(spec.membership, Membership::Keys(_)) {
        return Err(invalid("an automatic backfill is a range"));
    }
    let mut values = spec_values(spec)?;
    let digest = spec_digest(&values);
    if let Some(row) = tx.load_automation(&name)? {
        let same = row.kind == AutomationKind::Backfill
            && definition(&row.document).is_ok_and(|d| d.spec_digest == digest);
        return if same {
            Ok(None)
        } else {
            Err(project::refusal(
                BACKFILL_CONFLICT,
                format!("automation {name} exists with another definition"),
            ))
        };
    }
    let revision = pin(tx, spec, &mut values, &digest)?;
    new_row(&name, spec, values, &revision, now_ms).map(Some)
}

impl<S: Store> Engine<S> {
    /// Create a backfill: one `automation` row that pins `spec.flow`'s
    /// current revision, and for a list its members in pages of
    /// [`MEMBER_PAGE`]. Idempotent by name and spec: the same spec under
    /// the same name continues an interrupted creation or replays; another
    /// spec under the name is `BACKFILL_CONFLICT`.
    pub fn create_backfill(&mut self, spec: &BackfillSpec) -> Result<Created> {
        // A listed campaign of an ordered flow admits its keys by position.
        let positioned;
        let spec = match &spec.membership {
            Membership::Keys(keys) if valid_key(&spec.flow) => {
                let mut tx = self.store.begin(Intent::Read)?;
                let tasks = match tx.load_flow(&spec.flow)? {
                    Some(row) => ordered_tasks(&mut tx, &row.revision)?,
                    None => Vec::new(),
                };
                drop(tx);
                positioned = BackfillSpec {
                    membership: Membership::Keys(order_keys(&tasks, keys)?),
                    ..spec.clone()
                };
                &positioned
            }
            _ => spec,
        };
        let mut values = spec_values(spec)?;
        let digest = spec_digest(&values);
        let name = match &spec.name {
            Some(name) => name.clone(),
            None => default_name(&spec.flow, &digest),
        };
        if !valid_key(&name) || name.len() > MAX_NAME_BYTES {
            return Err(invalid(format!(
                "{name:?} is not a backfill name (at most {MAX_NAME_BYTES} bytes of letters, \
                 digits, _-.:)"
            )));
        }
        // Read what the campaign pins.
        let mut tx = self.store.begin(Intent::Read)?;
        if let Some(row) = tx.load_automation(&name)? {
            drop(tx);
            return self.continue_creation(spec, &name, row, &digest);
        }
        let revision = pin(&mut tx, spec, &mut values, &digest)?;
        drop(tx);
        // Insert the row.
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        if let Some(row) = tx.load_automation(&name)? {
            drop(tx);
            return self.continue_creation(spec, &name, row, &digest);
        }
        let listed = matches!(spec.membership, Membership::Keys(_));
        let row = new_row(&name, spec, values, &revision, now_ms)?;
        tx.apply(vec![Mutation::InsertAutomation(row.clone())])?;
        committed(tx)?;
        if listed {
            return self.continue_creation(spec, &name, row, &digest);
        }
        Ok(Created {
            name,
            revision,
            replayed: false,
            members_written: 0,
        })
    }

    /// Write the pages a listed backfill still lacks and seal it.
    fn continue_creation(
        &mut self,
        spec: &BackfillSpec,
        name: &str,
        row: AutomationRow,
        digest: &str,
    ) -> Result<Created> {
        let same = row.kind == AutomationKind::Backfill
            && definition(&row.document).is_ok_and(|d| d.spec_digest == digest);
        if !same {
            return Err(project::refusal(
                BACKFILL_CONFLICT,
                format!("automation {name} exists with another definition"),
            ));
        }
        let revision = row.pinned_revision.clone().unwrap_or_default();
        if row.cursor.is_some() {
            return Ok(Created {
                name: name.to_owned(),
                revision,
                replayed: true,
                members_written: 0,
            });
        }
        let Membership::Keys(keys) = &spec.membership else {
            return Err(
                StoreError::Corrupt(format!("range backfill {name} without a cursor")).into(),
            );
        };
        let mut written = 0u64;
        for (page, chunk) in keys.chunks(MEMBER_PAGE).enumerate() {
            let first = (page * MEMBER_PAGE) as i64;
            let mut tx = self.store.begin(Intent::Write)?;
            let (deployment, _) = tx.load_deployment()?;
            Self::active(&self.deployment, &deployment)?;
            let Some(stored) = tx.load_automation(name)? else {
                return Err(not_found(name));
            };
            if stored.cursor.is_some() {
                break;
            }
            let present = tx
                .load_members(name, (first > 0).then_some(first - 1), 1)?
                .first()
                .is_some_and(|member| member.ordinal == first);
            if present {
                continue;
            }
            tx.apply(
                chunk
                    .iter()
                    .enumerate()
                    .map(|(i, key)| {
                        Mutation::InsertMember(AutomationMemberRow {
                            automation: name.to_owned(),
                            ordinal: first + i as i64,
                            key: key.clone(),
                        })
                    })
                    .collect(),
            )?;
            committed(tx)?;
            written += chunk.len() as u64;
        }
        // Seal: the cursor makes it due.
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(stored) = tx.load_automation(name)? else {
            return Err(not_found(name));
        };
        if stored.cursor.is_none() {
            let definition = definition(&stored.document).map_err(invalid)?;
            let mut sealed = stored.clone();
            sealed.cursor = Some(definition.start().text());
            sealed.revision += 1;
            sealed.due_at_ms = Some(now_ms);
            sealed.changed_at_ms = now_ms;
            tx.apply(vec![Mutation::UpdateAutomation {
                expect_revision: stored.revision,
                expect_evaluation: stored.evaluation,
                row: sealed,
            }])?;
            committed(tx)?;
        }
        Ok(Created {
            name: name.to_owned(),
            revision,
            replayed: false,
            members_written: written,
        })
    }

    /// Lock a backfill for an operator command.
    fn load_backfill<T: Tx>(tx: &mut T, name: &str) -> Result<AutomationRow> {
        require(valid_key(name))?;
        tx.load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Backfill)
            .ok_or_else(|| not_found(name))
    }

    fn change_state(&mut self, name: &str, to: AutomationState) -> Result<AutomationRow> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let row = Self::load_backfill(&mut tx, name)?;
        if row.cursor.is_none() {
            return Err(project::refusal(
                BACKFILL_UNSEALED,
                format!("backfill {name} is still being created; repeat its create command"),
            ));
        }
        if row.state == to {
            return Ok(row);
        }
        if row.state.ended() {
            return Err(project::refusal(
                BACKFILL_ENDED,
                format!("backfill {name} is {}", row.state.as_str()),
            ));
        }
        let mut next = row.clone();
        next.state = to;
        next.changed_at_ms = now_ms;
        match to {
            AutomationState::Paused => {
                next.paused_at_ms = Some(now_ms);
                next.due_at_ms = None;
            }
            _ => {
                next.paused_at_ms = None;
                next.due_at_ms = Some(now_ms);
            }
        }
        tx.apply(vec![Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next.clone(),
        }])?;
        committed(tx)?;
        Ok(next)
    }

    /// Stop admitting members; outstanding runs continue. Repeating it
    /// changes nothing.
    pub fn pause_backfill(&mut self, name: &str) -> Result<AutomationRow> {
        self.change_state(name, AutomationState::Paused)
    }

    /// Admit members again from where the campaign stood.
    pub fn resume_backfill(&mut self, name: &str) -> Result<AutomationRow> {
        self.change_state(name, AutomationState::Active)
    }

    /// Stop admission for good: pending requests are recorded `skipped:
    /// cancelled`; with `runs`, cancellation of each outstanding run is
    /// requested through [`Engine::cancel_run`] (held work stays held).
    /// Admitted members and their history are kept.
    pub fn cancel_backfill(&mut self, name: &str, runs: bool, reason: &str) -> Result<Cancelled> {
        if reason.trim().is_empty() || reason.len() > MAX_REASON_BYTES {
            return Err(invalid(format!(
                "--reason is required, at most {MAX_REASON_BYTES} bytes"
            )));
        }
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let row = Self::load_backfill(&mut tx, name)?;
        let replayed = row.state == AutomationState::Cancelled;
        if !replayed && row.state.ended() {
            return Err(project::refusal(
                BACKFILL_ENDED,
                format!("backfill {name} is {}", row.state.as_str()),
            ));
        }
        let open = tx.load_open_requests(name, MAX_DISCOVERY_PAGE)?;
        let mut skipped = 0u32;
        let mut row = row;
        if !replayed {
            let mut mutations = Vec::new();
            for request in open.iter().filter(|r| r.state == RequestState::Pending) {
                let mut set = request.update();
                set.state = RequestState::Skipped;
                set.reason = Some(RequestReason::Cancelled);
                mutations.push(Mutation::UpdateRequest {
                    automation: name.to_owned(),
                    key: request.key.clone(),
                    expect_state: RequestState::Pending,
                    set,
                });
                skipped += 1;
            }
            let mut cursor = row
                .cursor
                .as_deref()
                .and_then(Cursor::parse)
                .unwrap_or_default();
            cursor.cancel = Some(json!({"at_ms": now_ms, "reason": reason, "runs": runs}));
            let mut next = row.clone();
            next.state = AutomationState::Cancelled;
            next.due_at_ms = None;
            next.cursor = Some(cursor.text());
            next.revision += 1;
            next.changed_at_ms = now_ms;
            mutations.push(Mutation::UpdateAutomation {
                expect_revision: row.revision,
                expect_evaluation: row.evaluation,
                row: next.clone(),
            });
            tx.apply(mutations)?;
            committed(tx)?;
            row = next;
        } else {
            drop(tx);
        }
        let mut cancelled = Vec::new();
        if runs {
            for request in open.iter().filter(|r| r.state == RequestState::Dispatched) {
                if let Some(run) = &request.run {
                    cancelled.push((run.clone(), self.cancel_run(run)?));
                }
            }
        }
        Ok(Cancelled {
            row,
            replayed,
            skipped,
            runs: cancelled,
        })
    }

    /// Repair a failed member: a linked rerun of its failed run (`rflow
    /// rerun --parent`: every task that did not succeed and its
    /// dependants re-execute, retained successes are bound) that then
    /// stands for the member, reopening only that member. The failed run
    /// and the request's history are kept; under `order: sequential` with
    /// `on-failure: wait` the members behind it resume once it succeeds.
    pub fn repair_backfill(&mut self, name: &str, key: &str) -> Result<Repaired> {
        require(valid_key(key))?;
        let (row, request, now_ms) = {
            let mut tx = self.store.begin(Intent::Read)?;
            let (_, now_ms) = tx.load_deployment()?;
            let row = Self::load_backfill(&mut tx, name)?;
            let request = tx.load_request(name, key)?;
            (row, request, now_ms)
        };
        if row.state == AutomationState::Cancelled {
            return Err(project::refusal(
                BACKFILL_ENDED,
                format!("backfill {name} is cancelled"),
            ));
        }
        let not_repairable = |why: &str| {
            project::refusal(
                BACKFILL_NOT_REPAIRABLE,
                format!("member {key} of backfill {name} {why}"),
            )
        };
        let Some(request) = request else {
            return Err(not_repairable("was never admitted"));
        };
        let Some(parent) = request.run.clone() else {
            return Err(not_repairable("has no run"));
        };
        let outcome = match request.outcome {
            Some(outcome) => Some(outcome),
            None => {
                let mut tx = self.store.begin(Intent::Read)?;
                admit::run_outcome(&mut tx, &parent, now_ms)?.map(|(o, _)| o)
            }
        };
        if outcome.is_none() {
            // A repeated repair while its rerun is still open replays.
            if let Some((link, _)) = self.run_link(&parent)?
                && parent == repair_id(name, key, &link.parent)
            {
                return Ok(Repaired {
                    parent: link.parent,
                    run: parent,
                    replayed: true,
                });
            }
        }
        if !matches!(outcome, Some(RunOutcome::Failed | RunOutcome::Cancelled)) {
            return Err(not_repairable("did not fail"));
        }
        let run = repair_id(name, key, &parent);
        let revision = row
            .pinned_revision
            .clone()
            .ok_or_else(|| StoreError::Corrupt(format!("backfill {name} without a revision")))?;
        let plan = self
            .plan_document(&revision)?
            .and_then(|document| PlanSpec::parse(&document))
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision} of backfill {name}")))?;
        let mut seeds = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self.run_page(&parent, after.as_deref(), MAX_DISCOVERY_PAGE)?;
            let full = page.tasks.len() == MAX_DISCOVERY_PAGE as usize;
            after = page.tasks.last().map(|(inv, _)| inv.id.task.clone());
            seeds.extend(
                page.tasks
                    .into_iter()
                    .filter(|(inv, _)| inv.state != InvocationState::Succeeded)
                    // A task the campaign excludes is not repaired.
                    .filter(|(inv, _)| {
                        !(inv.state == InvocationState::Skipped
                            && inv.failure.as_deref() == Some(crate::link::NOT_SELECTED))
                    })
                    .map(|(inv, _)| inv.id.task),
            );
            if !full {
                break;
            }
        }
        let rerun = Rerun {
            parent: parent.clone(),
            seeds,
            downstream: true,
            upstream: true,
            partitions: None,
        };
        let (submitted, _) = self.rerun(
            &plan,
            &RunRequest::with_context(Some(run.clone()), request.context.clone()),
            &rerun,
        )?;
        // Point the member at the repair, if it still names the failed run.
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let row = Self::load_backfill(&mut tx, name)?;
        let Some(stored) = tx.load_request(name, key)? else {
            return Err(not_repairable("was never admitted"));
        };
        if stored.run.as_deref() == Some(run.as_str()) {
            return Ok(Repaired {
                parent,
                run,
                replayed: true,
            });
        }
        if stored.run.as_deref() != Some(parent.as_str()) {
            return Err(Rejection::Conflict.into());
        }
        let mut set = stored.update();
        set.run = Some(run.clone());
        set.revision = Some(submitted.revision);
        set.dispatched_at_ms = Some(now_ms);
        set.outcome = None;
        set.finished_at_ms = None;
        let mut mutations = vec![Mutation::UpdateRequest {
            automation: name.to_owned(),
            key: key.to_owned(),
            expect_state: RequestState::Dispatched,
            set,
        }];
        // A finished campaign is open again until the repair finishes; an
        // active one looks at once.
        if matches!(
            row.state,
            AutomationState::Completed | AutomationState::Active
        ) {
            let mut next = row.clone();
            next.state = AutomationState::Active;
            next.due_at_ms = Some(now_ms);
            next.changed_at_ms = now_ms;
            mutations.push(Mutation::UpdateAutomation {
                expect_revision: row.revision,
                expect_evaluation: row.evaluation,
                row: next,
            });
        }
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(Repaired {
            parent,
            run,
            replayed: submitted.replayed,
        })
    }

    /// One backfill, a page of its requests and its coverage, from one
    /// read; `None` when there is no backfill of that name.
    pub fn show_backfill(
        &mut self,
        name: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<BackfillView>> {
        let Some(view) = self
            .show_automation(name, after, limit)?
            .filter(|view| view.row.kind == AutomationKind::Backfill)
        else {
            return Ok(None);
        };
        let mut tx = self.store.begin(Intent::Read)?;
        let coverage = admit::coverage(&mut tx, name, view.now_ms, true)?;
        let cursor = view.row.cursor.as_deref().and_then(Cursor::parse);
        let slices = match definition(&view.row.document) {
            Ok(Definition {
                pinned: Pinned::Partitions(campaign),
                ..
            }) => {
                let kept = cursor.as_ref().map(|c| c.kept.clone()).unwrap_or_default();
                Some(super::slices::slice_coverage(
                    &mut tx,
                    name,
                    &campaign,
                    &kept,
                    view.now_ms,
                )?)
            }
            _ => None,
        };
        let waiting = if view.row.state == AutomationState::Active {
            standing(&mut tx, &view.row, view.now_ms)?.0
        } else {
            None
        };
        let outcome = outcome_of(&view.row, Some(&coverage), waiting);
        Ok(Some(BackfillView {
            view,
            cursor,
            coverage,
            slices,
            outcome,
        }))
    }

    /// What backfill `name` waits for by a stored time, for a worker that
    /// works until the campaign ends (`rflow backfills wait`). `None`: no
    /// such backfill. Read-only.
    pub fn backfill_due(&mut self, name: &str) -> Result<Option<BackfillDue>> {
        require(valid_key(name))?;
        let (row, now_ms, waiting, outstanding, open) = {
            let mut tx = self.store.begin(Intent::Read)?;
            let (_, now_ms) = tx.load_deployment()?;
            let Some(row) = tx
                .load_automation(name)?
                .filter(|row| row.kind == AutomationKind::Backfill)
            else {
                return Ok(None);
            };
            let (waiting, outstanding) = if row.state == AutomationState::Active {
                standing(&mut tx, &row, now_ms)?
            } else {
                (None, 0)
            };
            let open = tx.load_open_requests(name, MAX_DISCOVERY_PAGE)?;
            (row, now_ms, waiting, outstanding, open)
        };
        let outcome = outcome_of(&row, None, waiting);
        let mut due = BackfillDue {
            now_ms,
            outcome,
            due_ms: None,
            paused: Vec::new(),
            held: Vec::new(),
        };
        if due.outcome != Outcome::Running {
            return Ok(Some(due));
        }
        let mut earliest = |at: i64| {
            due.due_ms = Some(due.due_ms.map_or(at, |due| due.min(at)));
        };
        // Its own due time is what it waits for only with nothing
        // outstanding: otherwise a member's end wakes it.
        if let Some(at) = row.due_at_ms
            && (outstanding == 0 || at <= now_ms)
        {
            earliest(at);
        }
        let mut paused = std::collections::BTreeSet::new();
        let mut held = std::collections::BTreeSet::new();
        for request in open {
            let run = match (request.state, request.run) {
                (RequestState::Pending, _) => {
                    earliest(request.not_before_ms);
                    continue;
                }
                (RequestState::Dispatched, Some(run)) => run,
                _ => continue,
            };
            if let Some(waits) = self.run_due(&run)? {
                if let Some(at) = waits.due_ms {
                    earliest(at);
                }
                paused.extend(waits.paused);
                held.extend(waits.held);
            }
            let mut tx = self.store.begin(Intent::Read)?;
            let mut after: Option<String> = None;
            loop {
                let page = tx.load_run_page(&run, after.as_deref(), MAX_DISCOVERY_PAGE)?;
                for (row, attempt) in &page.tasks {
                    if row.state == InvocationState::Running
                        && let Some(attempt) = attempt
                    {
                        earliest(attempt.lease_until_ms);
                    }
                }
                match page.tasks.last() {
                    Some((last, _)) if page.tasks.len() == MAX_DISCOVERY_PAGE as usize => {
                        after = Some(last.id.task.clone());
                    }
                    _ => break,
                }
            }
        }
        due.paused = paused.into_iter().collect();
        due.held = held.into_iter().collect();
        Ok(Some(due))
    }

    /// Submit a request's run: of the pinned revision for a backfill's
    /// member, else of its flow's current revision. `pins` caches each
    /// automation's pinned revision for one dispatch pass.
    pub(crate) fn submit_request(
        &mut self,
        request: &AutomationRequestRow,
        pins: &mut BTreeMap<String, Option<String>>,
    ) -> Result<Submitted> {
        let pinned = match pins.get(&request.automation) {
            Some(pinned) => pinned.clone(),
            None => {
                let pinned = self
                    .store
                    .begin(Intent::Read)?
                    .load_automation(&request.automation)?
                    .and_then(|row| row.pinned_revision);
                pins.insert(request.automation.clone(), pinned.clone());
                pinned
            }
        };
        let run = super::request_run(request);
        match pinned {
            None => self.submit_flow(&request.flow, &run),
            Some(revision) => self.submit_flow_revision(&request.flow, &revision, &run),
        }
    }

    /// Admit a run of registered flow `flow` at plan `revision` (a
    /// backfill's pinned one), while the flow is active; a run that exists
    /// replays or continues as [`Engine::submit_flow`] does.
    pub fn submit_flow_revision(
        &mut self,
        flow: &str,
        revision: &str,
        request: &RunRequest,
    ) -> Result<Submitted> {
        require(valid_key(flow) && valid_key(revision))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let existing = match &request.run {
            Some(run) if valid_key(run) => tx.load_submit_context(run)?.run,
            _ => None,
        };
        match existing {
            Some(row) if row.flow.as_deref() != Some(flow) || row.revision != revision => {
                return Err(Rejection::Conflict.into());
            }
            Some(_) => {}
            None => match tx.load_flow(flow)? {
                Some(row) if row.state == FlowState::Active => {}
                Some(_) => return Err(retired(flow)),
                None => {
                    return Err(project::refusal(
                        "FLOW_NOT_REGISTERED",
                        format!("no applied project registers flow {flow}"),
                    ));
                }
            },
        }
        let document = tx
            .load_plan(revision)?
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision} of flow {flow}")))?;
        drop(tx);
        let plan = PlanSpec::parse(&document)
            .filter(|plan| plan.revision() == revision)
            .ok_or_else(|| StoreError::Corrupt(format!("plan {revision} of flow {flow}")))?;
        self.submit_linked(&plan, request, None, Some(flow))
            .map(|(submitted, _)| submitted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repair_ids_count_up_and_stay_keys() {
        assert_eq!(repair_id("b", "k", "b:k"), "b:k.r1");
        assert_eq!(repair_id("b", "k", "b:k.r1"), "b:k.r2");
        let name = "n".repeat(63);
        let key = "k".repeat(64);
        let first = repair_id(&name, &key, &format!("{name}:{key}"));
        assert!(valid_key(&first) && first.ends_with(".r1"), "{first}");
        assert!(repair_id(&name, &key, &first).ends_with(".r2"));
    }

    #[test]
    fn instants_and_cursors_round_trip() {
        assert_eq!(parse_instant("1970-01-02"), Some(86_400_000));
        assert_eq!(parse_instant("1970-01-01T00:00:01Z"), Some(1000));
        assert_eq!(parse_instant("1970-01-01T00:00:01"), None);
        let cursor = Cursor {
            after: 7,
            consumed: 3,
            last: Some("k".into()),
            cancel: None,
            slice: None,
            kept: BTreeMap::new(),
        };
        assert_eq!(Cursor::parse(&cursor.text()), Some(cursor));
    }

    #[test]
    fn a_member_tick_outside_the_horizon_names_the_schedules_range_and_its_remedy() {
        let at = |text: &str| tick::parse_rfc3339(text).unwrap();
        let schedule = Schedule {
            spec: Spec::Cron(flow_core::tick::Cron::parse("0 8 * * *").unwrap()),
            offsets: Offsets::table(vec![(
                at("2025-01-01T00:00:00Z"),
                at("2040-01-01T00:00:00Z"),
                0,
            )])
            .unwrap(),
        };
        let mut definition = Definition {
            flow: "f".into(),
            pinned: Pinned::Ticks {
                schedule,
                from_s: at("2024-03-01T00:00:00Z"),
                to_s: at("2024-04-01T00:00:00Z"),
            },
            reprocess: Reprocess::Missing,
            order: Order::Any,
            on_failure: OnFailure::Wait,
            max_active: 4,
            batch: 4,
            schedule: Some("nightly".into()),
            prior: Vec::new(),
            started_by: "operator".into(),
            spec_digest: String::new(),
            exclude: Vec::new(),
            interval_keys: false,
        };
        assert_eq!(
            tick_error(&definition, TickError::Horizon),
            "a backfill tick cannot be computed: outside the pinned calendar horizon of \
             schedule nightly (2025-01-01T00:00:00Z to 2040-01-01T00:00:00Z); set the \
             schedule's start earlier in the project file to reach further back (it is also \
             the first tick), and apply the project again to move the end forward"
        );
        // An `--every` range has no schedule to name.
        definition.schedule = None;
        assert_eq!(
            tick_error(&definition, TickError::Horizon),
            "a backfill tick cannot be computed: outside the pinned calendar horizon"
        );
    }

    #[test]
    fn a_spec_is_checked_before_the_store() {
        let range = |from_ms, to_ms| {
            BackfillSpec::operator(
                "f",
                Membership::Every {
                    every_ms: 3_600_000,
                    from_ms,
                    to_ms,
                },
            )
        };
        assert!(spec_values(&range(0, 3_600_000)).is_ok());
        assert!(spec_values(&range(3_600_000, 0)).is_err());
        assert!(spec_values(&range(1, 3_600_000)).is_err());
        let keys = |keys: &[&str]| {
            BackfillSpec::operator(
                "f",
                Membership::Keys(keys.iter().map(|k| (*k).to_owned()).collect()),
            )
        };
        assert!(spec_values(&keys(&["a", "b"])).is_ok());
        assert!(spec_values(&keys(&["a", "a"])).is_err());
        assert!(spec_values(&keys(&["a b"])).is_err());
        assert!(spec_values(&keys(&[])).is_err());
        let digest = |spec: &BackfillSpec| spec_digest(&spec_values(spec).unwrap());
        let mut wider = range(0, 3_600_000);
        wider.max_active = Some(8);
        assert_ne!(digest(&range(0, 3_600_000)), digest(&wider));
        assert_eq!(digest(&range(0, 3_600_000)), digest(&range(0, 3_600_000)));
    }
}
