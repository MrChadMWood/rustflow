//! The one table of plan admission rules.
//!
//! Every feature-combination refusal of an ordinary execution request is a
//! row here: its stable diagnostic code, the phase that evaluates it, the
//! legacy error it still maps to, the migration stage that removes it (or the
//! semantic reason it stays), a message, a hint and a total predicate over the
//! parsed plan and the request. `check` evaluates rows in table order, so the
//! first diagnostic of a phase is the refusal the ordered checks it replaced
//! returned. `docs/reference/refusals.tsv` is generated from [`RULES`].
//!
//! Rows removed by a completed migration stage ([`COMPLETED_STAGE`]) are
//! lifted for every plan the dispatcher sends to the execution engine
//! (`Read::engine`); they still guard the frozen old routes (D3) for plans
//! that a legacy facet keeps there, and they leave the ledger.
//!
//! Phases:
//! - `Request`: the SDK request matrix (backend, storage, placement,
//!   attempts, workers, authoring). `flow-local plan check` evaluates it; the
//!   SDK calls that check before launching any execution command.
//! - `Wire`: the plan reader (`Plan::read*`), for every command.
//! - `Mapping`, `Window`, `Admission`: the ordinary run/resume command after
//!   the plan reader and before any state is opened.

use super::{
    CodecId, MAX_ASSET_CHECKS, MAX_PLAN_SOURCE_BYTES, MAX_RECORDED_ASSETS, ONCE_OCCURRENCE_TOKEN,
    OnceScope, OrdinaryExecution, Plan, ROUTE_TASKS, Task, identifier, valid_preview_asset_key,
};
use flow_model::native_task::MAX_PREDECESSORS;
use flow_store::native_task::keyed_children::MAX_KEYED_CHILD_BYTES;
use serde::Serialize;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Phase {
    Request,
    Wire,
    Mapping,
    Window,
    Admission,
}

impl Phase {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Wire => "wire",
            Self::Mapping => "mapping",
            Self::Window => "window",
            Self::Admission => "admission",
        }
    }
}

/// The legacy error a refusal still maps to. Only `Contract` refusals now
/// render their diagnostic code; the others keep their established messages.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Contract,
    PlacementUnsupported,
    PlanLimitConfig,
    PlanTooLarge,
    RouteTooLarge,
    BudgetsInvalid,
    BudgetsUnsupported,
    ObjectStoreUnsupported,
    Usage,
    RepairMismatch,
}

/// The migration stage (`PLAN.md`) that removes a refusal, or the semantic
/// reason (DESIGN.md section 6, or plain input validity) that keeps it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Removal {
    Stage(u8),
    Semantic(&'static str),
}

/// The last migration stage whose refusals are lifted on the execution engine.
pub const COMPLETED_STAGE: u8 = 2;

impl Removal {
    /// Whether a completed stage removed this refusal for engine plans.
    pub const fn lifted(self) -> bool {
        matches!(self, Self::Stage(stage) if stage <= COMPLETED_STAGE)
    }

    pub fn render(self) -> String {
        match self {
            Self::Stage(stage) => format!("stage {stage}"),
            Self::Semantic(reason) => format!("semantic: {reason}"),
        }
    }
}

/// The SDK and command request a plan is checked against. Fields not known
/// to a command (authoring facts) default to the Python, unconfigured value.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Command {
    Run,
    Resume,
    ResumeLinked,
    Rerun,
    RerunPostgres,
}

#[derive(Clone, Copy, Debug)]
pub struct Request {
    pub command: Command,
    pub postgres: bool,
    pub artifact_root: bool,
    pub object_store: bool,
    pub workers: usize,
    pub max_attempts: bool,
    pub expected_incarnation: bool,
    pub environment: bool,
    /// The plan was lowered from an ordinary YAML DAG.
    pub yaml: bool,
    /// The plan was lowered with a typed configuration snapshot.
    pub config: bool,
    /// Rerun selected at least one asset seed.
    pub asset_seeds: bool,
    /// Rerun repair task count.
    pub repair_tasks: usize,
}

/// How the plan reader admits the plan (the former `read_inner` flags).
#[derive(Clone, Copy)]
pub struct Read {
    pub materialization: bool,
    pub allow_object_repair: bool,
    pub ordinary: Option<OrdinaryExecution>,
    pub allow_linked_named: bool,
    pub scheduled_root: bool,
    /// The dispatcher sends this plan to the execution engine: rows of
    /// completed stages are lifted and the engine's own rows apply.
    pub engine: bool,
}

pub struct Input<'a> {
    pub plan: &'a Plan,
    pub read: Read,
    /// The configured plan task limit, or `None` when its setting is invalid.
    pub task_limit: Option<usize>,
    pub request: Option<&'a Request>,
    /// Whether a monthly window envelope validated as a mapped sink; `None`
    /// when not evaluated or invalid.
    pub window_sink: Option<bool>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    pub path: String,
    /// A table row's fixed sentence, or a structure refusal that names the
    /// asset, role or parameter.
    pub message: std::borrow::Cow<'static, str>,
    pub hint: &'static str,
    #[serde(skip)]
    pub kind: Kind,
}

impl Diagnostic {
    /// One line: `CODE: message (task T)`.
    pub fn line(&self) -> String {
        match &self.task {
            Some(task) => format!("{}: {} (task {task})", self.code, self.message),
            None => format!("{}: {}", self.code, self.message),
        }
    }
}

/// Where a refusal applies: a task index (or none) and a JSON pointer.
pub struct Site {
    task: Option<usize>,
    path: String,
}

pub struct Rule {
    pub code: &'static str,
    pub phase: Phase,
    pub kind: Kind,
    pub removal: Removal,
    pub message: &'static str,
    pub hint: &'static str,
    check: fn(&Input) -> Option<Site>,
}

/// Evaluate every row of `phase` in table order.
pub fn check(phase: Phase, input: &Input) -> Vec<Diagnostic> {
    RULES
        .iter()
        .filter(|rule| rule.phase == phase && !(input.read.engine && rule.removal.lifted()))
        .filter_map(|rule| {
            (rule.check)(input).map(|site| Diagnostic {
                code: rule.code,
                task: site
                    .task
                    .and_then(|index| input.plan.tasks.get(index))
                    .map(|task| task.name.clone()),
                path: site.path,
                message: rule.message.into(),
                hint: rule.hint,
                kind: rule.kind,
            })
        })
        .collect()
}

/// The engine dispatcher's run-selection refusal (`ENGINE_RUN_REQUIRED`).
pub fn run_required() -> &'static Rule {
    RULES
        .iter()
        .find(|rule| rule.code == "ENGINE_RUN_REQUIRED")
        .expect("the ENGINE_RUN_REQUIRED row")
}

#[cfg(test)]
pub fn rule(code: &str) -> Option<&'static Rule> {
    RULES.iter().find(|rule| rule.code == code)
}

/// The generated refusal ledger (`docs/reference/refusals.tsv`).
/// The ledger; with `all`, also the lifted rows that guard only old routes.
pub fn ledger_with(all: bool) -> String {
    let mut out = format!(
        "# Generated by `flow-local plan rules --tsv` from the native plan admission table.\n\
         # One row per feature-combination refusal; `removed_by` names the PLAN.md stage\n\
         # that removes it, or `semantic:` with the reason it stays; `hint` says what to do.\n\
         # Rows removed by stages 0-{COMPLETED_STAGE} are omitted: they no longer refuse a plan\n\
         # that runs on the execution engine (`--all` lists them).\n\
         code\tphase\tremoved_by\tmessage\thint\n",
    );
    for rule in RULES.iter().filter(|rule| all || !rule.removal.lifted()) {
        out.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\n",
            rule.code,
            rule.phase.name(),
            rule.removal.render(),
            rule.message,
            rule.hint
        ));
    }
    out
}

fn at(condition: bool, path: &str) -> Option<Site> {
    condition.then(|| Site {
        task: None,
        path: path.to_owned(),
    })
}

fn task_at<'a>(
    plan: &'a Plan,
    field: &str,
    predicate: impl FnMut(&'a Task) -> bool,
) -> Option<Site> {
    plan.tasks.iter().position(predicate).map(|index| Site {
        task: Some(index),
        path: if field.is_empty() {
            format!("/tasks/{index}")
        } else {
            format!("/tasks/{index}/{field}")
        },
    })
}

fn has_extended_retry(task: &Task) -> bool {
    task.retry.is_some_and(|retry| retry.is_extended())
}

// ---- Wire helpers (the former `validate_deferral` and keyed shapes) ----

struct Deferral<'a> {
    root: &'a Task,
    root_index: usize,
    supported: bool,
    managed: bool,
    several: bool,
}

fn deferral<'a>(input: &Input<'a>) -> Option<Deferral<'a>> {
    let plan = input.plan;
    let ordinary = input.read.ordinary;
    let mut opted_in = plan
        .tasks
        .iter()
        .enumerate()
        .filter(|(_, task)| task.deferral.is_some());
    let (root_index, root) = opted_in.next()?;
    let supported = match ordinary {
        Some(OrdinaryExecution::Sqlite) => {
            flow_store::native_task::SqliteTaskStore::SUPPORTS_ORDINARY_DEFERRAL
        }
        Some(OrdinaryExecution::Postgres) => plan.tasks.iter().all(|task| task.retry.is_none()),
        None => false,
    };
    // A placed consumer of a custom-codec object, on SQLite or PostgreSQL
    // (local CAS only: configured S3 graphs exclude object checkpoints).
    let managed = ordinary.is_some()
        && plan.placement.is_some()
        && plan.artifacts
        && root.output_codec.is_none()
        && root.retry.is_none()
        && !root.inputs.contains_key("checkpoint")
        && root.inputs.values().any(|upstream| {
            plan.tasks.iter().any(|producer| {
                &producer.name == upstream
                    && producer
                        .output_codec
                        .as_ref()
                        .is_some_and(|codec| codec.id == CodecId::Custom)
            })
        });
    Some(Deferral {
        root,
        root_index,
        supported,
        managed,
        several: opted_in.next().is_some(),
    })
}

fn deferral_root_site(d: &Deferral, field: &str) -> Site {
    Site {
        task: Some(d.root_index),
        path: format!("/tasks/{}/{field}", d.root_index),
    }
}

fn once_scopes(plan: &Plan) -> impl Iterator<Item = &OnceScope> {
    plan.tasks
        .iter()
        .filter_map(|task| task.once.as_ref())
        .flatten()
}

fn keyed_producer(plan: &Plan) -> Option<&Task> {
    plan.keyed_child.as_ref()?;
    match plan.tasks.as_slice() {
        [producer] => Some(producer),
        _ => None,
    }
}

fn named_graph(input: &Input) -> Option<(usize, usize, bool)> {
    // (consumers, producer has a non-JSON slot, same-slot pair)
    let (producer, consumers) = input.plan.named_graph().ok()?;
    let same_slot = consumers.len() == 2
        && consumers[0].input_slots.values().next() == consumers[1].input_slots.values().next();
    Some((
        consumers.len(),
        usize::from(
            producer
                .named_outputs
                .values()
                .any(|codec| codec.id != CodecId::Json),
        ),
        same_slot,
    ))
}

fn recorded(plan: &Plan, name: &String) -> bool {
    plan.tasks
        .iter()
        .any(|task| task.record_assets && &task.name == name)
}

fn sqlite(input: &Input) -> bool {
    matches!(input.read.ordinary, Some(OrdinaryExecution::Sqlite))
}

// ---- Request helpers: the former SDK request matrix, in its own terms ----

struct Sdk<'a> {
    r: &'a Request,
    plan: &'a Plan,
}

impl Sdk<'_> {
    fn run_resume(&self) -> bool {
        matches!(self.r.command, Command::Run | Command::Resume)
    }
    fn linked_command(&self) -> bool {
        !self.run_resume()
    }
    /// The SDK's `artifact_root`: a local root or the object-store file.
    fn storage(&self) -> bool {
        self.r.artifact_root || self.r.object_store
    }
    fn placement(&self) -> bool {
        self.plan.placement.is_some()
    }
    fn unconfigured_scalar_sqlite(&self) -> bool {
        self.run_resume() && !self.r.postgres && !self.storage() && !self.placement()
    }
    fn unconfigured_scalar_postgres(&self) -> bool {
        self.run_resume() && self.r.postgres && !self.storage() && !self.placement()
    }
    fn placed_scalar(&self) -> bool {
        self.run_resume() && !self.storage() && self.placement()
    }
    fn unconfigured_object_sqlite(&self) -> bool {
        self.run_resume() && !self.r.postgres && self.storage() && !self.placement()
    }
    fn object_postgres(&self) -> bool {
        self.run_resume() && self.r.postgres && self.storage()
    }
    fn placed_objects(&self) -> bool {
        self.placement() && self.storage()
    }
    fn linked_objects(&self) -> bool {
        match self.r.command {
            Command::Run | Command::Resume => false,
            Command::ResumeLinked => self.storage(),
            Command::Rerun | Command::RerunPostgres => {
                self.storage()
                    && !self.r.asset_seeds
                    && (!self.r.postgres || self.r.repair_tasks <= 1)
            }
        }
    }
    /// The SDK's `_has_objects`: a single-output codec or named outputs.
    fn objects(&self) -> bool {
        self.plan
            .tasks
            .iter()
            .any(|task| task.output_codec.is_some() || !task.named_outputs.is_empty())
    }
    fn named(&self) -> bool {
        self.plan.has_named()
    }
    fn json_slots(&self) -> bool {
        self.plan
            .tasks
            .iter()
            .flat_map(|task| task.named_outputs.values())
            .all(|codec| codec.id == CodecId::Json)
    }
    fn recorded(&self) -> bool {
        self.plan.tasks.iter().any(|task| task.record_assets)
    }
    fn deferring(&self) -> bool {
        self.plan.has_deferral()
    }
    fn allow_deferral(&self) -> bool {
        (self.unconfigured_scalar_sqlite()
            || self.placed_scalar()
            || self.unconfigured_scalar_postgres()
            || (!self.r.yaml
                && !self.r.object_store
                && self.placement()
                && self.storage()
                && self.run_resume()))
            && !self.r.max_attempts
    }
    /// The SDK's `_checkpoint_reentry`.
    fn checkpoint_reentry(&self) -> bool {
        let mut opted = self
            .plan
            .tasks
            .iter()
            .filter(|task| task.loss_policy.is_some());
        match (opted.next(), opted.next()) {
            (Some(task), None) => {
                task.deferral.is_some() && task.retry.is_none() && task.deadline_at_ms.is_none()
            }
            _ => false,
        }
    }
    fn scheduled_objects(&self) -> bool {
        self.objects()
            && !self.named()
            && !self.placement()
            && self.run_resume()
            && (self.unconfigured_object_sqlite() || self.object_postgres())
    }
    /// `_check_restricted_execution_tasks` applies.
    fn restricted(&self) -> bool {
        !(self.unconfigured_scalar_sqlite()
            || (self.objects() && self.unconfigured_object_sqlite()))
    }
    fn restricted_scalar_postgres(&self) -> bool {
        self.unconfigured_scalar_postgres() || self.scheduled_objects()
    }
    fn restricted_extended_retry(&self) -> bool {
        (self.placed_objects() && !self.object_postgres())
            || self.unconfigured_scalar_postgres()
            || self.scheduled_objects()
            || (self.objects()
                && self.linked_objects()
                && matches!(
                    self.r.command,
                    Command::Rerun | Command::RerunPostgres | Command::ResumeLinked
                ))
    }
    fn restricted_all_done(&self) -> bool {
        (self.unconfigured_scalar_postgres() || self.scheduled_objects())
            && (!self.r.yaml || self.scheduled_objects())
            && !self.plan.tasks.iter().any(|task| !task.assets.is_empty())
    }
}

fn sdk<'a>(input: &Input<'a>) -> Option<Sdk<'a>> {
    input.request.map(|r| Sdk {
        r,
        plan: input.plan,
    })
}

// ---- Admission helpers: the run/resume matrix ----

struct Run<'a> {
    r: &'a Request,
    plan: &'a Plan,
}

impl Run<'_> {
    fn run_resume(&self) -> bool {
        matches!(self.r.command, Command::Run | Command::Resume)
    }
    fn has_storage(&self) -> bool {
        self.r.artifact_root || self.r.object_store
    }
    fn pg_local_json(&self) -> bool {
        self.r.postgres && self.plan.has_objects()
    }
    fn scheduled_objects(&self) -> bool {
        self.plan.has_objects() && self.plan.placement.is_none() && self.has_storage()
    }
    fn owned_domains(&self) -> bool {
        self.plan
            .placement
            .as_ref()
            .is_some_and(super::super::placement::Config::has_owned_domains)
    }
}

fn run<'a>(input: &Input<'a>) -> Option<Run<'a>> {
    input.request.map(|r| Run {
        r,
        plan: input.plan,
    })
}

/// The table. Order within a phase is the order of the checks it replaced.
pub static RULES: &[Rule] = &[
    // ---------------------------------------------------------------- Request
    // The SDK's former `_run_request` (run and resume only).
    Rule {
        code: "OBJECT_STORE_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "object_store requires PostgreSQL run or resume of a managed-object graph without artifact_root, config, keyed_child or expected_incarnation",
        hint: "use artifact_root for this graph, or remove config, keyed_child and expected_incarnation",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.run_resume()
                    && s.r.object_store
                    && (!s.r.postgres
                        || s.r.artifact_root
                        || s.r.config
                        || s.plan.keyed_child.is_some()
                        || s.r.expected_incarnation),
                "",
            )
        },
    },
    Rule {
        code: "KEYED_CHILD_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "keyed_child requires unconfigured Python SQLite with an artifact root",
        hint: "run the keyed producer from Python on SQLite with artifact_root and no placement, config or expected_incarnation",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.run_resume()
                    && s.plan.keyed_child.is_some()
                    && (s.r.postgres
                        || s.r.yaml
                        || !s.storage()
                        || s.placement()
                        || s.r.config
                        || s.r.expected_incarnation),
                "/keyed_child",
            )
        },
    },
    Rule {
        code: "EXPECTED_INCARNATION_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "expected_incarnation requires an unconfigured PostgreSQL JSON first run with its provisioned artifact root",
        hint: "pass expected_incarnation only to the first PostgreSQL run of a provisioned deployment",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.run_resume()
                    && s.r.expected_incarnation
                    && (s.r.command != Command::Run
                        || !s.r.postgres
                        || !s.storage()
                        || s.placement()
                        || s.r.max_attempts
                        || s.r.config),
                "",
            )
        },
    },
    Rule {
        code: "CONFIG_WITH_PLACEMENT",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "config requires unconfigured Python SQLite run or resume with artifact_root",
        hint: "remove placement, or bind configuration values as task inputs",
        check: |i| {
            let s = sdk(i)?;
            at(s.run_resume() && s.r.config && s.placement(), "/placement")
        },
    },
    Rule {
        code: "PLACEMENT_WITH_MAX_ATTEMPTS",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "placement with an artifact root or object store does not accept max_attempts",
        hint: "remove max_attempts or placement",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.run_resume() && s.placement() && s.storage() && s.r.max_attempts,
                "/placement",
            )
        },
    },
    Rule {
        code: "PLACEMENT_WITH_WORKERS",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "placement chooses the local workers; omit workers",
        hint: "leave workers at its default with placement",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.run_resume() && s.placement() && s.r.workers != 1,
                "/placement",
            )
        },
    },
    Rule {
        code: "PLACEMENT_DOMAINS_REQUIRE_POSTGRES",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "placement domains require dedicated PostgreSQL scalar or managed-object execution",
        hint: "run owned domains on PostgreSQL, or remove placement domains",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.run_resume()
                    && !s.r.postgres
                    && s.plan
                        .placement
                        .as_ref()
                        .is_some_and(super::super::placement::Config::has_owned_domains),
                "/placement/domains",
            )
        },
    },
    // The SDK's former `_execution_request` (every execution command).
    Rule {
        code: "CONFIG_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "config requires unconfigured Python SQLite run or resume with artifact_root",
        hint: "run on SQLite with artifact_root, without YAML, placement or repair",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.r.config
                    && (!s.run_resume()
                        || !s.unconfigured_object_sqlite()
                        || !s.storage()
                        || s.r.yaml
                        || s.placement()
                        || s.plan.repair_source.is_some()),
                "",
            )
        },
    },
    Rule {
        code: "YAML_WITH_REPAIR",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "YAML execution does not support repair",
        hint: "repair a Python DAG, or rerun the YAML DAG without a repair source",
        check: |i| {
            let s = sdk(i)?;
            at(s.r.yaml && s.plan.repair_source.is_some(), "/repair_source")
        },
    },
    Rule {
        code: "DEFERRAL_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "deferral requires a supported scalar run or resume",
        hint: "defer only on run or resume without max_attempts: a scalar plan, or a placed Python object consumer with a local artifact root",
        check: |i| {
            let s = sdk(i)?;
            if s.allow_deferral() {
                return None;
            }
            task_at(s.plan, "deferral", |task| task.deferral.is_some())
        },
    },
    Rule {
        code: "POSTGRES_DEFERRAL_WITH_RETRY",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "PostgreSQL checkpoint deferral does not support classified retry",
        hint: "remove retry from the plan, or defer on SQLite",
        check: |i| {
            let s = sdk(i)?;
            if !(s.r.postgres && s.deferring()) {
                return None;
            }
            task_at(s.plan, "retry", |task| task.retry.is_some())
        },
    },
    Rule {
        code: "YAML_TRIGGER_RULE_OUTSIDE_RUN",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "YAML trigger rules require flow run or resume",
        hint: "run or resume the YAML DAG",
        check: |i| {
            let s = sdk(i)?;
            if !(s.r.yaml && s.linked_command()) {
                return None;
            }
            task_at(s.plan, "trigger_rule", |task| task.trigger_rule.is_some())
        },
    },
    Rule {
        code: "YAML_RETRY_OUTSIDE_RUN",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "YAML retry policy requires flow run or resume",
        hint: "run or resume the YAML DAG",
        check: |i| {
            let s = sdk(i)?;
            if !(s.r.yaml && s.linked_command()) {
                return None;
            }
            task_at(s.plan, "retry", |task| task.retry.is_some())
        },
    },
    Rule {
        code: "NAMED_PLACEMENT_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "configured named outputs require local SQLite or dedicated-socket PostgreSQL, two JSON slots, distinct consumer slots, and an artifact root without max_attempts",
        hint: "select distinct JSON slots with an artifact root, or remove placement",
        check: |i| {
            let s = sdk(i)?;
            if !(s.named() && s.placement()) {
                return None;
            }
            let slots: Vec<_> = s
                .plan
                .tasks
                .iter()
                .flat_map(|task| task.input_slots.values())
                .collect();
            let distinct = slots
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len();
            at(
                !s.run_resume()
                    || !s.storage()
                    || s.r.max_attempts
                    || !s.json_slots()
                    || distinct != slots.len(),
                "/placement",
            )
        },
    },
    Rule {
        code: "NAMED_REQUEST_JSON_SLOTS",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "this named-output route requires two JSON slots",
        hint: "declare JSON named outputs",
        check: |i| {
            let s = sdk(i)?;
            let linked_named = s.linked_command()
                && s.linked_objects()
                && s.plan.repair_source.is_none()
                && !s.r.max_attempts;
            at(
                s.named()
                    && !s.placement()
                    && (s.object_postgres() || linked_named)
                    && !s.json_slots(),
                "",
            )
        },
    },
    Rule {
        code: "NAMED_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "named outputs require a supported unconfigured route with an artifact root",
        hint: "run named outputs with an artifact root and no configuration snapshot",
        check: |i| {
            let s = sdk(i)?;
            let linked_named = s.linked_command()
                && s.linked_objects()
                && s.plan.repair_source.is_none()
                && !s.r.max_attempts;
            at(
                s.named()
                    && !s.placement()
                    && !(s.object_postgres() || linked_named)
                    && (!s.unconfigured_object_sqlite() || s.r.config),
                "",
            )
        },
    },
    Rule {
        code: "YAML_STORAGE_MISMATCH",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "YAML requires --artifact-root exactly when output_codec or record_assets is declared",
        hint: "pass an artifact root exactly when the YAML DAG declares objects or recorded assets",
        check: |i| {
            let s = sdk(i)?;
            at(s.r.yaml && (s.objects() || s.recorded()) != s.storage(), "")
        },
    },
    Rule {
        code: "RECORD_ASSETS_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "record_assets requires a fresh unconfigured run or resume with --artifact-root",
        hint: "run with a local artifact root, without placement, keyed_child, repair, max_attempts, object store or config",
        check: |i| {
            let s = sdk(i)?;
            if !(s.recorded()
                && (!s.run_resume()
                    || !s.storage()
                    || s.placement()
                    || s.plan.keyed_child.is_some()
                    || s.plan.repair_source.is_some()
                    || s.r.max_attempts
                    || s.r.object_store
                    || s.r.config))
            {
                return None;
            }
            task_at(s.plan, "record_assets", |task| task.record_assets)
        },
    },
    Rule {
        code: "PLACED_STORAGE_WITHOUT_OBJECTS",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "placement with an artifact root requires managed objects (built-in JSON v1, trusted pickle or a packaged custom codec)",
        hint: "declare output_codec, or remove the artifact root",
        check: |i| {
            let s = sdk(i)?;
            at(s.placed_objects() && !s.objects(), "/placement")
        },
    },
    Rule {
        code: "LINKED_OBJECTS_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "linked output_codec requires built-in JSON or trusted SQLite pickle with --artifact-root, without assets; pickle does not support body repair, and PostgreSQL linked JSON supports at most one repair task",
        hint: "pass the artifact root of the original run, without asset seeds",
        check: |i| {
            let s = sdk(i)?;
            if !(s.objects() && s.linked_command()) {
                return None;
            }
            if !s.linked_objects() {
                return at(true, "");
            }
            let json_only = s.r.postgres || s.plan.repair_source.is_some();
            task_at(s.plan, "", |task| {
                let id = task
                    .output_codec
                    .as_ref()
                    .map_or(CodecId::Json, |codec| codec.id);
                !(id == CodecId::Json || (!json_only && id == CodecId::Pickle))
                    || !task.assets.is_empty()
            })
        },
    },
    Rule {
        code: "PLACED_POSTGRES_OBJECT_RETRY",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "placed PostgreSQL output_codec accepts only a fixed one-retry policy",
        hint: "use a single fixed-delay retry, or run without placement",
        check: |i| {
            let s = sdk(i)?;
            if !(s.objects()
                && s.run_resume()
                && s.object_postgres()
                && !s.named()
                && s.placed_objects())
            {
                return None;
            }
            task_at(s.plan, "retry", has_extended_retry)
        },
    },
    Rule {
        code: "OBJECTS_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "output_codec requires a supported object run/resume with --artifact-root",
        hint: "pass an artifact root (or an object store on PostgreSQL)",
        check: |i| {
            let s = sdk(i)?;
            at(
                s.objects()
                    && s.run_resume()
                    && !(s.object_postgres() && !s.named())
                    && !(s.unconfigured_object_sqlite()
                        || s.placed_objects()
                        || s.object_postgres()),
                "",
            )
        },
    },
    Rule {
        code: "MAX_ATTEMPTS_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "max_attempts requires output_codec with one worker",
        hint: "use one worker and a managed-object plan, or omit max_attempts",
        check: |i| {
            let s = sdk(i)?;
            at(s.r.max_attempts && (s.r.workers != 1 || !s.objects()), "")
        },
    },
    Rule {
        code: "CHECKPOINT_REENTRY_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "loss_policy on a checkpoint task requires a scalar root without an artifact root, or a placed object consumer with --artifact-root",
        hint: "remove the artifact root or object store, or place the object consumer",
        check: |i| {
            let s = sdk(i)?;
            if !(s.deferring() && s.checkpoint_reentry()) {
                return None;
            }
            if s.storage() && (!s.placement() || s.r.object_store) {
                return task_at(s.plan, "loss_policy", |task| task.loss_policy.is_some());
            }
            None
        },
    },
    Rule {
        code: "LOSS_POLICY_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "loss_policy requires unconfigured scalar SQLite or scalar PostgreSQL run or resume",
        hint: "run the plan without an artifact root, or remove loss_policy",
        check: |i| {
            let s = sdk(i)?;
            if s.deferring() && s.checkpoint_reentry() {
                return None;
            }
            if !(s.deferring()
                || !(s.unconfigured_scalar_sqlite()
                    || s.unconfigured_scalar_postgres()
                    || (s.r.postgres && s.placed_scalar())))
            {
                return None;
            }
            task_at(s.plan, "loss_policy", |task| task.loss_policy.is_some())
        },
    },
    Rule {
        code: "ONCE_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "once requires an unconfigured scalar SQLite or PostgreSQL run, resume or rerun, without assets, loss_policy, deadlines, control rules, checkpoints or managed outputs",
        hint: "run once-protected tasks without an artifact root or placement",
        check: |i| {
            let s = sdk(i)?;
            let rerun = matches!(s.r.command, Command::Rerun | Command::RerunPostgres)
                && !s.storage()
                && s.plan.repair_source.is_none()
                && !s.placement();
            if s.unconfigured_scalar_sqlite() || s.unconfigured_scalar_postgres() || rerun {
                return None;
            }
            task_at(s.plan, "once", |task| task.once.is_some())
        },
    },
    Rule {
        code: "POSTGRES_DEADLINE_WITH_RETRY",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "PostgreSQL deadline_at_ms and retry cannot be declared on the same task",
        hint: "remove retry or deadline_at_ms from the task",
        check: |i| {
            let s = sdk(i)?;
            if !(s.restricted() && s.restricted_scalar_postgres()) {
                return None;
            }
            task_at(s.plan, "deadline_at_ms", |task| {
                task.deadline_at_ms.is_some() && task.retry.is_some()
            })
        },
    },
    Rule {
        code: "DEADLINE_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "deadline_at_ms requires unconfigured scalar SQLite or PostgreSQL run or resume",
        hint: "run without placement or an artifact root, or remove deadline_at_ms",
        check: |i| {
            let s = sdk(i)?;
            if !(s.restricted() && !s.restricted_scalar_postgres()) {
                return None;
            }
            task_at(s.plan, "deadline_at_ms", |task| {
                task.deadline_at_ms.is_some()
            })
        },
    },
    Rule {
        code: "TRIGGER_RULE_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "all_done and on_success/on_failure hooks require unconfigured scalar run or resume on SQLite or dedicated-socket PostgreSQL (Python without asset declarations)",
        hint: "run without placement or an artifact root, or remove the trigger rule",
        check: |i| {
            let s = sdk(i)?;
            if !(s.restricted() && !s.restricted_all_done()) {
                return None;
            }
            task_at(s.plan, "trigger_rule", |task| task.trigger_rule.is_some())
        },
    },
    Rule {
        code: "EXTENDED_RETRY_REQUEST_SCOPE",
        phase: Phase::Request,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "extended retry requires unconfigured scalar SQLite or PostgreSQL run or resume, or supported SQLite object execution",
        hint: "use one fixed-delay retry here, or run unconfigured",
        check: |i| {
            let s = sdk(i)?;
            if !(s.restricted() && !s.restricted_extended_retry()) {
                return None;
            }
            task_at(s.plan, "retry", has_extended_retry)
        },
    },
    // ------------------------------------------------------------------- Wire
    // Plan size and budgets (the former `check_size`).
    Rule {
        code: "PLAN_LIMIT_INVALID",
        phase: Phase::Wire,
        kind: Kind::PlanLimitConfig,
        removal: Removal::Semantic("An invalid task limit setting cannot be applied."),
        message: "RUSTFLOW_MAX_PLAN_TASKS must be a decimal integer within the hard ceiling",
        hint: "unset RUSTFLOW_MAX_PLAN_TASKS or set it from 1 to the ceiling in `flow limits`",
        check: |i| at(i.task_limit.is_none(), ""),
    },
    Rule {
        code: "PLAN_TOO_LARGE",
        phase: Phase::Wire,
        kind: Kind::PlanTooLarge,
        removal: Removal::Semantic("Every plan stays within the configured task limit."),
        message: "the plan has more tasks than the configured limit",
        hint: "set RUSTFLOW_MAX_PLAN_TASKS or split the plan",
        check: |i| {
            at(
                i.task_limit.is_some_and(|limit| i.plan.tasks.len() > limit),
                "/tasks",
            )
        },
    },
    Rule {
        code: "PLAN_TOO_LARGE_FOR_ROUTE",
        phase: Phase::Wire,
        kind: Kind::RouteTooLarge,
        removal: Removal::Stage(6),
        message: "placement, named returns, deferral, once-only, keyed, mapped, materialization, repair, asset and retry-safe plans support at most 64 tasks",
        hint: "split the plan",
        check: |i| {
            at(
                i.task_limit
                    .is_some_and(|limit| i.plan.tasks.len() <= limit)
                    && i.plan.tasks.len() > ROUTE_TASKS as usize
                    && i.plan.specialized_route(i.read.materialization),
                "/tasks",
            )
        },
    },
    Rule {
        code: "BUDGETS_INVALID",
        phase: Phase::Wire,
        kind: Kind::BudgetsInvalid,
        removal: Removal::Semantic("Budgets outside their bounds cannot be enforced."),
        message: "budgets are outside their validated bounds",
        hint: "see `flow limits`",
        check: |i| {
            at(
                i.plan.budgets.is_some_and(|budgets| !budgets.is_valid()),
                "/budgets",
            )
        },
    },
    Rule {
        code: "BUDGETS_UNSUPPORTED",
        phase: Phase::Wire,
        kind: Kind::BudgetsUnsupported,
        removal: Removal::Stage(3),
        message: "configured budgets apply to unconfigured run and resume without placement, deferral, named returns or materialization",
        hint: "remove budgets",
        check: |i| {
            at(
                i.plan.budgets.is_some_and(|budgets| budgets.is_valid())
                    && (i.plan.specialized_route(i.read.materialization)
                        || (i.plan.artifacts && !i.plan.has_objects())),
                "/budgets",
            )
        },
    },
    Rule {
        code: "MAPPING_REQUIRES_SQLITE_RUN",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "monthly windows and all-partition mappings require SQLite run or resume",
        hint: "run the mapped plan on SQLite",
        check: |i| {
            at(
                (i.plan.monthly_window.is_some() || i.plan.all_mapping.is_some()) && !sqlite(i),
                "",
            )
        },
    },
    Rule {
        code: "MONTHLY_WINDOW_WITH_ALL_MAPPING",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a plan binds at most one of a monthly window and an all-partition mapping",
        hint: "bind one mapping",
        check: |i| {
            at(
                i.plan.monthly_window.is_some() && i.plan.all_mapping.is_some(),
                "",
            )
        },
    },
    // Checkpoint deferral (the former `validate_deferral`).
    Rule {
        code: "DEFERRAL_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "checkpoint deferral requires run or resume (on PostgreSQL without classified retry)",
        hint: "run or resume the plan; on PostgreSQL remove retry",
        check: |i| {
            let d = deferral(i)?;
            (!d.supported).then(|| deferral_root_site(&d, "deferral"))
        },
    },
    Rule {
        code: "DEFERRAL_WITH_INPUTS_OR_OBJECTS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "a checkpoint root takes no data inputs and the plan no managed objects or artifacts, except a placed consumer of a custom-codec object",
        hint: "make the deferral root a scalar root, or place the custom-object consumer",
        check: |i| {
            let d = deferral(i)?;
            (!d.managed && (!d.root.inputs.is_empty() || i.plan.has_objects() || i.plan.artifacts))
                .then(|| deferral_root_site(&d, "inputs"))
        },
    },
    Rule {
        code: "DEFERRAL_ROOT_AFTER",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "a checkpoint root has no control predecessors",
        hint: "remove after from the deferral root",
        check: |i| {
            let d = deferral(i)?;
            (!d.root.after.is_empty()).then(|| deferral_root_site(&d, "after"))
        },
    },
    Rule {
        code: "DEFERRAL_MULTIPLE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "at most one task in a plan declares deferral",
        hint: "keep one deferral root",
        check: |i| {
            let d = deferral(i)?;
            d.several.then(|| deferral_root_site(&d, "deferral"))
        },
    },
    Rule {
        code: "DEFERRAL_WITH_TRIGGER_RULE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "a deferral plan declares no trigger rules",
        hint: "remove all_done and hooks, or the deferral",
        check: |i| {
            deferral(i)?;
            task_at(i.plan, "trigger_rule", |task| task.trigger_rule.is_some())
        },
    },
    Rule {
        code: "DEFERRAL_WITH_REPAIR",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "a deferral plan cannot be repaired",
        hint: "rerun without a repair source",
        check: |i| {
            deferral(i)?;
            at(i.plan.repair_source.is_some(), "/repair_source")
        },
    },
    Rule {
        code: "DEFERRAL_WITH_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a deferral plan declares no assets",
        hint: "remove the asset declarations or the deferral",
        check: |i| {
            deferral(i)?;
            task_at(i.plan, "assets", |task| !task.assets.is_empty())
        },
    },
    Rule {
        code: "DEFERRAL_WITH_LOSS_POLICY",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "in a deferral plan only the deferral root may declare loss_policy, without retry or deadline",
        hint: "keep loss_policy only on the checkpoint root",
        check: |i| {
            deferral(i)?;
            if i.plan.checkpoint_reentry(i.read.ordinary) {
                return None;
            }
            task_at(i.plan, "loss_policy", |task| task.loss_policy.is_some())
        },
    },
    // Once-only scopes (the former `validate_once`).
    Rule {
        code: "ONCE_OCCURRENCE_OUTSIDE_SCHEDULE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("Only a scheduled run has an occurrence period."),
        message: "only a schedule-admitted root's once partition key may reference occurrence.period",
        hint: "use a literal partition key",
        check: |i| {
            let scheduled = i.read.scheduled_root;
            task_at(i.plan, "once", |task| {
                task.once.iter().flatten().any(|scope| {
                    scope.asset.contains(ONCE_OCCURRENCE_TOKEN)
                        || (!scheduled
                            && scope
                                .partition
                                .as_deref()
                                .is_some_and(|partition| partition.contains(ONCE_OCCURRENCE_TOKEN)))
                })
            })
        },
    },
    Rule {
        code: "ONCE_SCOPES_OVERLAP",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "Two overlapping once-only scopes in one plan could never both run.",
        ),
        message: "once scopes of different tasks in one plan must not overlap",
        hint: "give each task a distinct asset or partition",
        check: |i| {
            let mut seen: Vec<&OnceScope> = Vec::new();
            for scope in once_scopes(i.plan) {
                if seen.iter().any(|other| {
                    other.asset == scope.asset
                        && (other.partition.is_none()
                            || scope.partition.is_none()
                            || other.partition == scope.partition)
                }) {
                    return task_at(i.plan, "once", |task| {
                        task.once
                            .iter()
                            .flatten()
                            .any(|own| std::ptr::eq(own, scope))
                    });
                }
                seen.push(scope);
            }
            None
        },
    },
    Rule {
        code: "ONCE_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "once requires an unconfigured scalar run, resume or linked rerun without artifacts, placement, repair, keyed children or mappings",
        hint: "run once-protected tasks unconfigured without an artifact root",
        check: |i| {
            let plan = i.plan;
            if !plan.has_once() {
                return None;
            }
            let route =
                i.read.ordinary.is_some() || i.read.allow_object_repair || i.read.scheduled_root;
            at(
                !route
                    || plan.artifacts
                    || plan.placement.is_some()
                    || plan.repair_source.is_some()
                    || plan.keyed_child.is_some()
                    || plan.monthly_window.is_some()
                    || plan.all_mapping.is_some(),
                "",
            )
        },
    },
    Rule {
        code: "ONCE_WITH_LOSS_POLICY",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "A loss policy repeats a lost task, and a once-only task is never repeated without an operator's decision.",
        ),
        message: "a plan with once-only scopes declares no loss_policy",
        hint: "remove loss_policy: a once-protected task is never repeated without resolution",
        check: |i| {
            if !i.plan.has_once() {
                return None;
            }
            task_at(i.plan, "loss_policy", |task| task.loss_policy.is_some())
        },
    },
    Rule {
        code: "ONCE_WITH_FACET",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "a plan with once-only scopes declares no trigger rules, managed objects, named outputs, deadlines, deferral, extended retry, assets or asset selections",
        hint: "split the once-protected work into its own plan",
        check: |i| {
            let plan = i.plan;
            if !plan.has_once() {
                return None;
            }
            if plan.has_all_done()
                || plan.has_objects()
                || plan.has_named()
                || plan.has_deadlines()
                || plan.has_deferral()
                || plan.has_extended_retry()
            {
                return at(true, "");
            }
            if plan.requested_asset.is_some()
                || plan.requested_assets.is_some()
                || plan.completed_empty
                || plan.empty_asset.is_some()
            {
                return at(true, "");
            }
            task_at(plan, "", |task| {
                !task.assets.is_empty() || task.subsettable || task.semantic_yield.is_some()
            })
        },
    },
    // Keyed children.
    Rule {
        code: "KEYED_CHILD_SHAPE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a keyed child template needs exactly one root producer task and a distinct leaf with sorted, bounded identifier inputs",
        hint: "declare one producer with no inputs, resources or after, and a distinct leaf",
        check: |i| {
            let template = i.plan.keyed_child.as_ref()?;
            let Some(producer) = keyed_producer(i.plan) else {
                return at(true, "/tasks");
            };
            at(
                !identifier(template.task())
                    || template.task() == producer.name
                    || !template.inputs().iter().all(|name| identifier(name))
                    || template.inputs().len() > MAX_PREDECESSORS
                    || !template.inputs().windows(2).all(|pair| pair[0] < pair[1])
                    || !producer.inputs.is_empty()
                    || !producer.resources.is_empty()
                    || !producer.after.is_empty(),
                "/keyed_child",
            )
        },
    },
    Rule {
        code: "KEYED_CHILD_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "keyed children require SQLite run or resume with artifacts, without placement, mappings or repair",
        hint: "run the keyed producer unconfigured on SQLite with an artifact root",
        check: |i| {
            keyed_producer(i.plan)?;
            let plan = i.plan;
            at(
                !sqlite(i)
                    || !plan.artifacts
                    || plan.placement.is_some()
                    || plan.monthly_window.is_some()
                    || plan.all_mapping.is_some()
                    || plan.repair_source.is_some(),
                "/keyed_child",
            )
        },
    },
    Rule {
        code: "KEYED_CHILD_PRODUCER",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a keyed producer has no retry and returns bounded built-in JSON",
        hint: "declare a JSON output codec within the keyed byte bound and no retry",
        check: |i| {
            let producer = keyed_producer(i.plan)?;
            (producer.retry.is_some()
                || producer.output_codec.as_ref().is_none_or(|codec| {
                    codec.id != CodecId::Json || codec.max_bytes > MAX_KEYED_CHILD_BYTES as u64
                }))
            .then(|| Site {
                task: Some(0),
                path: "/tasks/0/output_codec".to_owned(),
            })
        },
    },
    // Recorded assets (the former `validate_recorded_assets`).
    Rule {
        code: "CHECKS_WITHOUT_RECORDED_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "asset checks require record_assets, and record_assets requires declared assets",
        hint: "declare assets and record_assets together with checks",
        check: |i| {
            task_at(i.plan, "", |task| {
                !task.checks.is_empty() && !task.record_assets
                    || task.record_assets && task.assets.is_empty()
            })
        },
    },
    Rule {
        code: "RECORDED_ASSETS_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "recorded assets require a fresh unconfigured run or resume with an artifact root and no other specialized facet",
        hint: "record assets in a plan without placement, repair, keyed children, mappings, named outputs, deferral, trigger rules, deadlines, once or asset selections",
        check: |i| {
            let plan = i.plan;
            if !plan.has_recorded_assets() {
                return None;
            }
            at(
                i.read.ordinary.is_none()
                    || i.read.materialization
                    || !plan.artifacts
                    || plan.placement.is_some()
                    || plan.repair_source.is_some()
                    || plan.keyed_child.is_some()
                    || plan.monthly_window.is_some()
                    || plan.all_mapping.is_some()
                    || plan.has_named()
                    || plan.has_deferral()
                    || plan.has_all_done()
                    || plan.has_deadlines()
                    || plan.has_once()
                    || plan.requested_asset.is_some()
                    || plan.requested_assets.is_some()
                    || plan.completed_empty
                    || plan.empty_asset.is_some(),
                "",
            )
        },
    },
    Rule {
        code: "RECORDED_ASSETS_TASK",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a recording task returns no value, declares bounded assets and checks over them, and no retry, loss_policy, codec, deadline, trigger rule, semantic yield, once or named outputs; other tasks declare no assets",
        hint: "keep recorded assets on plain tasks with no data consumers",
        check: |i| {
            let plan = i.plan;
            if !plan.has_recorded_assets() {
                return None;
            }
            task_at(plan, "", |task| {
                (task.subsettable && !task.record_assets)
                    || (!task.assets.is_empty() && !task.record_assets)
                    || task.inputs.values().any(|name| recorded(plan, name))
                    || task.input_slots.values().any(|name| recorded(plan, name))
                    || (task.record_assets
                        && (task.assets.len() > MAX_RECORDED_ASSETS
                            || (task.subsettable && task.assets.len() < 2)
                            || task.checks.len() > MAX_ASSET_CHECKS
                            || task.checks.iter().any(|(name, check)| {
                                !identifier(name) || !task.assets.contains(&check.asset)
                            })
                            || task.retry.is_some()
                            || task.loss_policy.is_some()
                            || task.output_codec.is_some()
                            || task.deadline_at_ms.is_some()
                            || task.trigger_rule.is_some()
                            || task.semantic_yield.is_some()
                            || task.once.is_some()
                            || !task.named_outputs.is_empty()))
            })
        },
    },
    // Named outputs.
    Rule {
        code: "NAMED_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "named outputs require run or resume (or a linked target) with artifacts, without repair or single-output codecs",
        hint: "run named outputs with an artifact root",
        check: |i| {
            let plan = i.plan;
            if !plan.has_named() {
                return None;
            }
            at(
                (i.read.ordinary.is_none() && !i.read.allow_linked_named)
                    || !plan.artifacts
                    || plan.repair_source.is_some()
                    || plan.has_objects(),
                "",
            )
        },
    },
    Rule {
        code: "NAMED_WITH_FACET",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "a named-output plan declares no retry, deadline, loss_policy, trigger rule, deferral, after, subsettable task, assets or asset selections",
        hint: "remove the other facets from the named-output plan",
        check: |i| {
            let plan = i.plan;
            if !plan.has_named() {
                return None;
            }
            if plan.requested_asset.is_some()
                || plan.requested_assets.is_some()
                || plan.completed_empty
                || plan.empty_asset.is_some()
            {
                return at(true, "");
            }
            task_at(plan, "", |task| {
                task.retry.is_some()
                    || task.deadline_at_ms.is_some()
                    || task.loss_policy.is_some()
                    || task.trigger_rule.is_some()
                    || task.deferral.is_some()
                    || !task.after.is_empty()
                    || task.subsettable
                    || !task.assets.is_empty()
            })
        },
    },
    Rule {
        code: "NAMED_GRAPH_SHAPE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "named outputs require one producer and one or two scalar consumers each selecting one exact slot",
        hint: "declare one producer with stock named slots and one or two consumers",
        check: |i| {
            at(
                i.plan.has_named() && i.plan.named_graph().is_err(),
                "/tasks",
            )
        },
    },
    Rule {
        code: "NAMED_PLACEMENT_SCOPE",
        phase: Phase::Wire,
        kind: Kind::PlacementUnsupported,
        removal: Removal::Stage(4),
        message: "configured named outputs require run or resume and distinct consumer slots",
        hint: "select distinct slots, or remove placement",
        check: |i| {
            if !i.plan.has_named() || i.plan.placement.is_none() {
                return None;
            }
            let (_, _, same_slot) = named_graph(i)?;
            at(
                i.read.ordinary.is_none() || i.read.allow_linked_named || same_slot,
                "/placement",
            )
        },
    },
    Rule {
        code: "NAMED_CODEC_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "placed, linked and PostgreSQL named outputs use built-in JSON slots; a linked named target has two consumers",
        hint: "declare JSON named outputs",
        check: |i| {
            if !i.plan.has_named() {
                return None;
            }
            let (consumers, non_json, _) = named_graph(i)?;
            at(
                (i.read.allow_linked_named && consumers != 2)
                    || ((i.plan.placement.is_some() || i.read.allow_linked_named || !sqlite(i))
                        && non_json == 1),
                "",
            )
        },
    },
    Rule {
        code: "SEMANTIC_YIELD_OUTSIDE_MATERIALIZATION",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "semantic_yield applies only to materialization",
        hint: "materialize the asset, or remove semantic_yield",
        check: |i| {
            if i.read.materialization {
                return None;
            }
            task_at(i.plan, "semantic_yield", |task| {
                task.semantic_yield.is_some()
            })
        },
    },
    // The plan envelope.
    Rule {
        code: "PLAN_VERSION",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("Plans of another version are not understood by this release."),
        message: "the plan version must be 1",
        hint: "rebuild the plan with this SDK",
        check: |i| at(i.plan.version != 1, "/version"),
    },
    Rule {
        code: "CODEC_ORIGINS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "codec origins must pin exactly the custom codec modules this route verifies",
        hint: "rebuild the plan with the installed codec package",
        check: |i| {
            at(
                !i.plan.valid_codec_origins(i.read.ordinary),
                "/codec_origins",
            )
        },
    },
    Rule {
        code: "PLAN_SOURCE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "the plan source (and any repair source) must be nonempty bounded text without NUL",
        hint: "check the source file and the source size limit in `flow limits`",
        check: |i| {
            let invalid = |source: &str| {
                source.is_empty() || source.len() > MAX_PLAN_SOURCE_BYTES || source.contains('\0')
            };
            if invalid(&i.plan.source) {
                return at(true, "/source");
            }
            at(
                i.plan.repair_source.as_deref().is_some_and(invalid),
                "/repair_source",
            )
        },
    },
    Rule {
        code: "PLAN_EMPTY",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("A plan without tasks has nothing to run."),
        message: "the plan declares no tasks",
        hint: "declare at least one task",
        check: |i| at(i.plan.tasks.is_empty(), "/tasks"),
    },
    Rule {
        code: "REQUESTED_ASSET_AND_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "select one of requested_asset and requested_assets",
        hint: "select one asset selection",
        check: |i| {
            at(
                i.plan.requested_asset.is_some() && i.plan.requested_assets.is_some(),
                "/requested_assets",
            )
        },
    },
    Rule {
        code: "LOSS_POLICY_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "loss_policy requires unconfigured scalar run or resume (or placed scalar PostgreSQL), without artifacts, repair, trigger rules, objects or assets, and not with retry or a deadline on the same task",
        hint: "run retry-safe tasks unconfigured without an artifact root",
        check: |i| {
            let plan = i.plan;
            let ordinary = i.read.ordinary;
            if !plan.tasks.iter().any(|task| task.loss_policy.is_some())
                || plan.checkpoint_reentry(ordinary)
            {
                return None;
            }
            if ordinary.is_none()
                || plan.artifacts
                || (plan.placement.is_some()
                    && !matches!(ordinary, Some(OrdinaryExecution::Postgres)))
                || plan.repair_source.is_some()
                || plan.has_all_done()
                || plan.has_objects()
            {
                return task_at(plan, "loss_policy", |task| task.loss_policy.is_some());
            }
            task_at(plan, "", |task| {
                !task.assets.is_empty()
                    || (task.loss_policy.is_some()
                        && (task.retry.is_some() || task.deadline_at_ms.is_some()))
            })
        },
    },
    Rule {
        code: "OBJECTS_WITHOUT_ARTIFACTS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "managed objects require artifact storage",
        hint: "pass an artifact root or object store",
        check: |i| at(i.plan.has_objects() && !i.plan.artifacts, ""),
    },
    Rule {
        code: "OBJECTS_IN_MATERIALIZATION",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "materialization does not take managed objects",
        hint: "remove output_codec from the materialized plan",
        check: |i| {
            if !(i.plan.has_objects() && i.read.materialization) {
                return None;
            }
            task_at(i.plan, "output_codec", |task| task.output_codec.is_some())
        },
    },
    Rule {
        code: "OBJECTS_PLACEMENT_SCOPE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "placed managed objects use built-in JSON, trusted pickle or a pinned custom codec on run or resume, and built-in JSON elsewhere",
        hint: "use a supported codec, or remove placement",
        check: |i| {
            let plan = i.plan;
            at(
                plan.has_objects()
                    && plan.placement.is_some()
                    && !(if i.read.ordinary.is_some() {
                        plan.is_placed_object_plan()
                    } else {
                        plan.is_json_object_plan()
                    }),
                "/placement",
            )
        },
    },
    Rule {
        code: "OBJECTS_WITH_TRIGGER_RULE_OR_DEADLINE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "managed objects combine with trigger rules and deadlines only in an unconfigured object graph without hooks, assets, loss_policy, once, named outputs or deferral",
        hint: "remove placement and the other facets, or the trigger rule and deadline",
        check: |i| {
            let plan = i.plan;
            at(
                plan.has_objects()
                    && (plan.has_all_done() || plan.has_deadlines())
                    && !plan.is_scheduled_object_plan(i.read.ordinary),
                "",
            )
        },
    },
    Rule {
        code: "OBJECTS_WITH_REPAIR",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(5),
        message: "a managed-object plan is repaired only through a linked rerun",
        hint: "use flow rerun with a repair source",
        check: |i| {
            at(
                i.plan.has_objects()
                    && i.plan.repair_source.is_some()
                    && !i.read.allow_object_repair,
                "/repair_source",
            )
        },
    },
    Rule {
        code: "OBJECTS_WITH_UNRECORDED_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a managed-object plan declares assets only on recording tasks",
        hint: "set record_assets, or remove the asset declarations",
        check: |i| {
            if !i.plan.has_objects() {
                return None;
            }
            task_at(i.plan, "assets", |task| {
                !task.assets.is_empty() && !task.record_assets
            })
        },
    },
    Rule {
        code: "DEADLINE_IN_MATERIALIZATION",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "materialization does not take deadlines",
        hint: "remove deadline_at_ms",
        check: |i| {
            if !(i.plan.has_deadlines() && i.read.materialization) {
                return None;
            }
            task_at(i.plan, "deadline_at_ms", |task| {
                task.deadline_at_ms.is_some()
            })
        },
    },
    Rule {
        code: "DEADLINE_WITH_BYTE_ARTIFACTS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "deadlines do not combine with byte artifacts",
        hint: "remove the artifact root, or the deadline",
        check: |i| {
            at(
                i.plan.has_deadlines() && i.plan.artifacts && !i.plan.has_objects(),
                "",
            )
        },
    },
    Rule {
        code: "DEADLINE_WITH_PLACEMENT",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "deadlines do not combine with placement",
        hint: "remove placement, or the deadline",
        check: |i| {
            at(
                i.plan.has_deadlines() && i.plan.placement.is_some(),
                "/placement",
            )
        },
    },
    Rule {
        code: "DEADLINE_WITH_TRIGGER_RULE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "scalar plans use either deadlines or trigger rules",
        hint: "remove one of them, or use a managed-object graph",
        check: |i| {
            at(
                i.plan.has_deadlines()
                    && i.plan.has_all_done()
                    && !i.plan.is_scheduled_object_plan(i.read.ordinary),
                "",
            )
        },
    },
    Rule {
        code: "POSTGRES_DEADLINE_RETRY_TASK",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "on PostgreSQL a task declares at most one of retry and deadline_at_ms",
        hint: "remove retry or deadline_at_ms from the task",
        check: |i| {
            if !matches!(i.read.ordinary, Some(OrdinaryExecution::Postgres)) {
                return None;
            }
            task_at(i.plan, "deadline_at_ms", |task| {
                task.deadline_at_ms.is_some() && task.retry.is_some()
            })
        },
    },
    Rule {
        code: "DEADLINE_WITH_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a plan with deadlines declares no assets",
        hint: "remove the asset declarations, or the deadline",
        check: |i| {
            if !i.plan.has_deadlines() {
                return None;
            }
            task_at(i.plan, "assets", |task| !task.assets.is_empty())
        },
    },
    Rule {
        code: "ASSET_SELECTION_OUTSIDE_MATERIALIZATION",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "asset selections, empty completions and subsettable tasks require materialization",
        hint: "use flow materialize",
        check: |i| {
            let plan = i.plan;
            if i.read.materialization {
                return None;
            }
            if plan.completed_empty
                || plan.empty_asset.is_some()
                || plan.requested_asset.is_some()
                || plan.requested_assets.is_some()
            {
                return at(true, "");
            }
            task_at(plan, "subsettable", |task| {
                task.subsettable && !task.record_assets
            })
        },
    },
    Rule {
        code: "TASK_NAME",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "Names must be identifiers so that tasks and inputs can be referenced.",
        ),
        message: "task names, function names and input names are ASCII identifiers",
        hint: "rename the task or input",
        check: |i| {
            task_at(i.plan, "", |task| {
                !identifier(&task.name)
                    || task
                        .function
                        .as_deref()
                        .is_some_and(|function| !identifier(function) || function == task.name)
                    || task
                        .inputs
                        .iter()
                        .any(|(key, value)| !identifier(key) || !identifier(value))
            })
        },
    },
    Rule {
        code: "RESOURCES_INVALID",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "An ambiguous or oversized resource binding cannot be resolved.",
        ),
        message: "a task binds at most 16 resources by distinct identifier parameter and factory names that are not data inputs",
        hint: "rename the resource parameter",
        check: |i| {
            task_at(i.plan, "resources", |task| {
                task.resources.len() > TASK_RESOURCES
                    || task.resources.iter().any(|(parameter, factory)| {
                        !identifier(parameter)
                            || !identifier(factory)
                            || task.inputs.contains_key(parameter)
                    })
            })
        },
    },
    Rule {
        code: "HOOK_WITH_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "hooks do not combine with asset declarations",
        hint: "remove the hook or the asset declarations",
        check: |i| {
            if !i.plan.tasks.iter().any(|task| !task.assets.is_empty()) {
                return None;
            }
            task_at(i.plan, "trigger_rule", |task| {
                task.trigger_rule.is_some_and(|rule| rule.is_hook())
            })
        },
    },
    Rule {
        code: "TRIGGER_RULE_WITHOUT_AFTER",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "A trigger rule decides when to run after predecessors, so a task without predecessors cannot use one.",
        ),
        message: "a trigger rule needs predecessors (after, or data inputs on the execution engine)",
        hint: "declare after on the task",
        check: |i| {
            task_at(i.plan, "trigger_rule", |task| {
                task.trigger_rule.is_some()
                    && task.after.is_empty()
                    && (!i.read.engine || task.inputs.is_empty())
            })
        },
    },
    Rule {
        code: "OPTIONAL_INPUT_UNBOUND",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("Only a parameter bound to an input can be optional."),
        message: "optional_inputs names only parameters bound by inputs",
        hint: "declare the parameter as an input, or drop it from optional_inputs",
        check: |i| {
            task_at(i.plan, "optional_inputs", |task| {
                task.optional_inputs
                    .iter()
                    .any(|name| !task.inputs.contains_key(name))
            })
        },
    },
    Rule {
        code: "ENGINE_TRIGGER_RULE_ON_OLD_ROUTE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(9),
        message: "all_success, one_success, none_failed and none_failed_min_one_success run only on the execution engine",
        hint: "use all_done or a hook, or run the plan on the execution engine (pass `--slots` or `--run-id`, and remove the features it does not run yet)",
        check: |i| {
            if i.read.engine {
                return None;
            }
            task_at(i.plan, "trigger_rule", |task| {
                task.trigger_rule.is_some() && task.terminal_rule().is_none()
            })
        },
    },
    Rule {
        code: "STRUCTURE_ROUTE_SCOPE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "Asset roles are delivered, and one function backs several tasks, only on the execution engine.",
        ),
        message: "asset roles, bound parameters and tasks that run another task's function run only on the execution engine",
        hint: "remove the features the execution engine does not run yet (such as `--artifact-root` or `output_codec`), or remove the assets, bind and function.bind declarations",
        check: |i| at(!i.read.engine && i.plan.has_structure(), "/assets"),
    },
    Rule {
        code: "MODULE_CODE_UNSUPPORTED_HERE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(9),
        message: "only plans that run on the execution engine support module-level code other than standard-library imports and function definitions, or an installed module",
        hint: "run the plan on the execution engine (pass `--slots` or `--run-id`, and remove the features it does not run yet), or keep only standard-library imports and function definitions at module scope",
        check: |i| {
            let named = i.plan.code.as_ref();
            at(
                !i.read.engine
                    && named.is_some_and(|code| code.open_scope || code.installed.is_some()),
                "/code",
            )
        },
    },
    Rule {
        code: "ENGINE_RUN_REQUIRED",
        phase: Phase::Request,
        kind: Kind::Usage,
        removal: Removal::Semantic(
            "a deployment holds many runs; a command without --run-id names none of them",
        ),
        message: "a command without --run-id cannot choose among this deployment's runs",
        hint: "name one with --run-id RUN (`flow runs list` lists them)",
        // Decided by the engine dispatcher from the deployment's runs
        // (`engine::select_run`), never from a plan frame.
        check: |_| None,
    },
    Rule {
        code: "REQUIRED_INPUT_FROM_TOLERATED_FAILURE",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic(
            "A predecessor that may fail leaves its input without a value, so the parameter must accept None.",
        ),
        message: "the trigger rule can run this task after a predecessor that did not succeed, so each data input must be declared optional",
        hint: "declare the parameter `x: T | None = None` (or `x: T | None = producer.output`); it then receives None",
        check: |i| {
            if !i.read.engine {
                return None;
            }
            task_at(i.plan, "inputs", |task| {
                task.trigger_rule
                    .is_some_and(super::TriggerRule::tolerates_non_success)
                    && task
                        .inputs
                        .keys()
                        .any(|name| task.optional_inputs.binary_search(name).is_err())
            })
        },
    },
    Rule {
        code: "TRIGGER_RULE_WITH_INPUTS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "a task with a trigger rule takes no data inputs",
        hint: "use after for its predecessors",
        check: |i| {
            task_at(i.plan, "inputs", |task| {
                task.trigger_rule.is_some() && !task.inputs.is_empty()
            })
        },
    },
    Rule {
        code: "TRIGGER_RULE_WITH_RETRY",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "a task with a trigger rule declares no retry",
        hint: "remove retry from the join",
        check: |i| {
            task_at(i.plan, "retry", |task| {
                task.trigger_rule.is_some() && task.retry.is_some()
            })
        },
    },
    Rule {
        code: "TRIGGER_RULE_WITH_ASSETS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a task with a trigger rule is not materialized, declares no assets and is not subsettable",
        hint: "remove the trigger rule from the asset task",
        check: |i| {
            task_at(i.plan, "trigger_rule", |task| {
                task.trigger_rule.is_some()
                    && (i.read.materialization || !task.assets.is_empty() || task.subsettable)
            })
        },
    },
    Rule {
        code: "RETRY_INVALID",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("A retry policy outside its bounds cannot be applied."),
        message: "a retry policy has delay_ms from 1 to 60000 and max_retries from 1 to 3",
        hint: "correct the retry policy",
        check: |i| {
            task_at(i.plan, "retry", |task| {
                task.retry.is_some_and(|retry| !retry.is_valid())
            })
        },
    },
    Rule {
        code: "ASSETS_PER_TASK",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("A task declares at most 16 assets, each with a valid key."),
        message: "a task declares at most 16 valid asset keys",
        hint: "split the task or correct the asset key",
        check: |i| {
            task_at(i.plan, "assets", |task| {
                task.assets.len() > ASSETS_PER_TASK
                    || task.assets.iter().any(|key| !valid_preview_asset_key(key))
            })
        },
    },
    Rule {
        code: "ASSET_PRODUCERS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a plan declares at most 64 assets",
        hint: "split the plan",
        check: |i| {
            let declared: usize = i.plan.tasks.iter().map(|task| task.assets.len()).sum();
            let distinct = i
                .plan
                .tasks
                .iter()
                .flat_map(|task| task.assets.iter())
                .collect::<std::collections::BTreeSet<_>>()
                .len();
            at(declared == distinct && declared > PLAN_ASSETS, "/tasks")
        },
    },
    Rule {
        code: "OVERLAPPING_PRODUCERS",
        phase: Phase::Wire,
        kind: Kind::Contract,
        removal: Removal::Semantic("Each asset has exactly one producer."),
        message: "two tasks (or one task twice) declare the same asset",
        hint: "give each asset one producer",
        check: |i| {
            let mut seen = std::collections::BTreeSet::new();
            task_at(i.plan, "assets", |task| {
                task.assets.iter().any(|key| !seen.insert(key.as_str()))
            })
        },
    },
    // --------------------------------------------------------------- Mapping
    Rule {
        code: "ALL_MAPPING_WITH_ARTIFACT_ROOT",
        phase: Phase::Mapping,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "an all-partition mapping run takes no artifact root",
        hint: "remove the artifact root",
        check: |i| {
            let r = i.request?;
            at(
                i.plan.all_mapping.is_some() && r.artifact_root,
                "/all_mapping",
            )
        },
    },
    // ---------------------------------------------------------------- Window
    Rule {
        code: "MONTHLY_WINDOW_WORKERS",
        phase: Phase::Window,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a mapped monthly window sink runs with one worker",
        hint: "use one worker",
        check: |i| {
            let r = i.request?;
            at(
                i.plan.monthly_window.is_some() && i.window_sink == Some(true) && r.workers != 1,
                "/monthly_window",
            )
        },
    },
    Rule {
        code: "MONTHLY_WINDOW_ARTIFACT_ROOT",
        phase: Phase::Window,
        kind: Kind::Contract,
        removal: Removal::Stage(6),
        message: "a monthly window plan without a mapped sink takes no artifact root",
        hint: "remove the artifact root",
        check: |i| {
            let r = i.request?;
            at(
                i.plan.monthly_window.is_some() && i.window_sink == Some(false) && r.artifact_root,
                "/monthly_window",
            )
        },
    },
    // ------------------------------------------------------------- Admission
    Rule {
        code: "OBJECT_STORE_SCOPE",
        phase: Phase::Admission,
        kind: Kind::ObjectStoreUnsupported,
        removal: Removal::Stage(3),
        message: "--object-store supports PostgreSQL run and resume of a managed-object graph",
        hint: "remove named outputs, deferral, keyed children, mappings, expected incarnation and owned domains",
        check: |i| {
            let a = run(i)?;
            let plan = a.plan;
            at(
                a.r.object_store
                    && (!a.run_resume()
                        || !plan.artifacts
                        || !plan.has_objects()
                        || plan.has_named()
                        || plan.has_deferral()
                        || plan.keyed_child.is_some()
                        || plan.monthly_window.is_some()
                        || plan.all_mapping.is_some()
                        || a.r.expected_incarnation
                        || a.owned_domains()),
                "",
            )
        },
    },
    Rule {
        code: "EXPECTED_INCARNATION_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(4),
        message: "--expect-incarnation applies to an unconfigured PostgreSQL managed-object run with artifacts",
        hint: "remove placement, or the expected incarnation",
        check: |i| {
            let a = run(i)?;
            at(
                a.r.expected_incarnation
                    && (!a.pg_local_json() || !a.plan.artifacts || a.plan.placement.is_some()),
                "",
            )
        },
    },
    Rule {
        code: "OBJECTS_WITHOUT_STORAGE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "managed objects and named outputs require an artifact root or object store",
        hint: "pass an artifact root or object store",
        check: |i| {
            let a = run(i)?;
            at(
                (a.plan.has_objects() || a.plan.has_named()) && !a.has_storage(),
                "",
            )
        },
    },
    Rule {
        code: "MAX_ATTEMPTS_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "--max-attempts 1 applies to object, named or mapped plans with one worker, not placed PostgreSQL objects",
        hint: "use one worker, or omit --max-attempts",
        check: |i| {
            let a = run(i)?;
            let plan = a.plan;
            at(
                a.r.max_attempts
                    && (!(plan.has_objects()
                        || plan.has_named()
                        || plan.monthly_window.is_some()
                        || plan.all_mapping.is_some())
                        || a.r.workers != 1
                        || (a.pg_local_json() && plan.placement.is_some())),
                "",
            )
        },
    },
    Rule {
        code: "POSTGRES_OBJECTS_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "PostgreSQL managed objects use built-in JSON, trusted pickle or a pinned custom codec on run or resume; placed graphs pin one fixed retry; a pre-provisioned first run takes no trigger rules or deadlines",
        hint: "adjust the retry policy or remove the expected incarnation",
        check: |i| {
            let a = run(i)?;
            let plan = a.plan;
            at(
                a.pg_local_json()
                    && (!a.run_resume()
                        || !(plan.is_json_object_plan() || plan.is_placed_object_plan())
                        || (plan.has_extended_retry() && plan.placement.is_some())
                        || (a.r.expected_incarnation
                            && (plan.has_all_done() || plan.has_deadlines()))),
                "",
            )
        },
    },
    Rule {
        code: "TRIGGER_RULE_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "trigger rules run unconfigured, without byte artifacts (except an unconfigured object graph), and on PostgreSQL without assets",
        hint: "remove placement or the artifact root",
        check: |i| {
            let a = run(i)?;
            let plan = a.plan;
            if !(plan.has_all_done()
                && (plan.placement.is_some()
                    || ((plan.artifacts || a.r.artifact_root) && !a.scheduled_objects())
                    || (a.r.postgres && plan.tasks.iter().any(|task| !task.assets.is_empty()))))
            {
                return None;
            }
            task_at(plan, "trigger_rule", |task| task.trigger_rule.is_some())
        },
    },
    Rule {
        code: "EXTENDED_RETRY_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(2),
        message: "an extended scalar retry budget runs unconfigured without artifacts",
        hint: "use one fixed retry, or remove placement and the artifact root",
        check: |i| {
            let a = run(i)?;
            let plan = a.plan;
            if !(plan.has_extended_retry()
                && !plan.has_objects()
                && (plan.placement.is_some() || plan.artifacts || a.r.artifact_root))
            {
                return None;
            }
            task_at(plan, "retry", has_extended_retry)
        },
    },
    Rule {
        code: "DEADLINE_STORAGE_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Contract,
        removal: Removal::Stage(3),
        message: "deadlines with storage require an unconfigured managed-object graph",
        hint: "remove placement or the storage",
        check: |i| {
            let a = run(i)?;
            at(
                a.plan.has_deadlines() && a.has_storage() && !a.scheduled_objects(),
                "",
            )
        },
    },
    Rule {
        code: "ENVIRONMENT_SCOPE",
        phase: Phase::Admission,
        kind: Kind::Usage,
        removal: Removal::Stage(4),
        message: "the launch environment report applies to unconfigured scalar, object and asset runs",
        hint: "omit --environment-json",
        check: |i| {
            let a = run(i)?;
            at(
                a.r.environment
                    && (a.plan.placement.is_some()
                        || a.plan.has_named()
                        || a.plan.keyed_child.is_some()),
                "",
            )
        },
    },
    Rule {
        code: "REPAIR_ON_RUN",
        phase: Phase::Admission,
        kind: Kind::RepairMismatch,
        removal: Removal::Stage(5),
        message: "repair applies only to a linked rerun",
        hint: "use flow rerun with a repair source",
        check: |i| {
            run(i)?;
            at(i.plan.repair_source.is_some(), "/repair_source")
        },
    },
    Rule {
        code: "OWNED_DOMAIN_SCOPE",
        phase: Phase::Admission,
        kind: Kind::PlacementUnsupported,
        removal: Removal::Stage(4),
        message: "owned domains require dedicated-socket PostgreSQL scalar or placed managed-object graphs",
        hint: "run owned domains on PostgreSQL without named outputs, deferral or --max-attempts",
        check: |i| {
            let a = run(i)?;
            let plan = a.plan;
            at(
                a.owned_domains()
                    && (!a.r.postgres
                        || plan.has_named()
                        || plan.has_deferral()
                        || a.r.max_attempts
                        || if plan.has_objects() {
                            !plan.is_placed_object_plan() || !a.r.artifact_root
                        } else {
                            plan.artifacts || a.r.artifact_root
                        }),
                "/placement/domains",
            )
        },
    },
];

/// One structure refusal of an engine plan (`engine::structure_refusals`),
/// checked after the table: the code says what, the message names the
/// asset, role or parameter.
pub fn structure(refusal: flow_engine::structure::Refusal, plan: &Plan) -> Diagnostic {
    let index = refusal
        .task
        .as_deref()
        .and_then(|task| plan.tasks.iter().position(|t| t.name == task));
    Diagnostic {
        code: refusal.code,
        path: index.map_or_else(
            || "/assets".to_owned(),
            |index| format!("/tasks/{index}/bind"),
        ),
        task: refusal.task,
        message: refusal.message.into(),
        hint: match refusal.code {
            "MISSING_STRUCTURAL_ROLE" => {
                "declare the role on the asset, or remove it from the task's Uses(...)"
            }
            "UNKNOWN_BOUND_ASSET" => {
                "declare the asset's roles with asset(...), in the YAML assets: block or in an --assets file"
            }
            _ => "correct the asset roles or bind declaration",
        },
        kind: Kind::Contract,
    }
}

/// A frame that does not decode as one bounded plan object.
pub fn malformed() -> Diagnostic {
    Diagnostic {
        code: "PLAN_MALFORMED",
        task: None,
        path: String::new(),
        message: "the request is not one bounded version-1 plan object".into(),
        hint: "rebuild the plan with the installed SDK",
        kind: Kind::Contract,
    }
}

/// Per-task asset declarations (the plan bound of one task).
pub const ASSETS_PER_TASK: usize =
    flow_store::native_task::preview_materialization::MAX_ORDINARY_OUTPUTS;
/// Declared assets of one plan.
pub const PLAN_ASSETS: usize = 64;
/// Resource bindings of one task.
pub const TASK_RESOURCES: usize = 16;
/// Source files the SDK hashes for one pinned custom-codec package.
pub const PLACED_CODEC_SOURCE_FILES: usize = 4096;

/// The static limits the SDK reads (generated into the native-limits block
/// of `python/flow_sdk/local.py`); `flow-local limits --json` adds the
/// effective configured plan task limit.
pub fn static_limits() -> std::collections::BTreeMap<&'static str, usize> {
    use flow_core::worker_policy::prebound;
    use flow_model::preview_submission::{DEFAULT_PLAN_TASKS, MAX_PLAN_TASKS};
    [
        ("artifact_bytes", super::MAX_ARTIFACT_BYTES),
        ("asset_checks", MAX_ASSET_CHECKS),
        ("assets_per_task", ASSETS_PER_TASK),
        ("keyed_child_bytes", MAX_KEYED_CHILD_BYTES),
        (
            "materialization_assets",
            flow_store::native_task::preview_materialization::MAX_OUTPUTS,
        ),
        ("once_scopes", super::MAX_ONCE_SCOPES),
        ("placed_codec_source_files", PLACED_CODEC_SOURCE_FILES),
        ("placement_facts", prebound::MAX_FACTS),
        ("placement_groups", prebound::MAX_GROUPS),
        ("placement_profiles", prebound::MAX_WORKERS),
        ("plan_assets", PLAN_ASSETS),
        ("plan_source_bytes", MAX_PLAN_SOURCE_BYTES),
        ("plan_tasks_ceiling", MAX_PLAN_TASKS),
        ("plan_tasks_default", DEFAULT_PLAN_TASKS),
        ("recorded_assets", MAX_RECORDED_ASSETS),
        ("request_bytes", super::MAX_RUN_BYTES),
        ("route_tasks", ROUTE_TASKS as usize),
        ("source_bytes", super::MAX_SOURCE_BYTES),
        ("task_inputs", MAX_PREDECESSORS),
        ("task_resources", TASK_RESOURCES),
        ("wire_bytes", super::WIRE_BYTES),
    ]
    .into_iter()
    .collect()
}

/// The generated native-limits block of `python/flow_sdk/local.py`.
#[cfg(test)]
pub fn python_limits() -> String {
    let mut out = String::from(
        "# BEGIN native limits: generated from `flow-local limits --json`; a flow-cli test\n\
         # checks this block against the native limits table. Do not edit by hand.\n\
         _LIMITS = {\n",
    );
    for (name, value) in static_limits() {
        out.push_str(&format!("    \"{name}\": {value},\n"));
    }
    out.push_str("}\n# END native limits\n");
    out
}
