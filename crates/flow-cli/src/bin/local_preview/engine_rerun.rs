//! `flow-local rerun --parent RUN` and `flow-local restore ...` on the
//! execution engine.
//!
//! `rerun --parent PARENT --run RUN --from TASK [--from TASK ...]
//! [--asset KEY ...] [--downstream] [--upstream] [--partition [DOMAIN=]KEY ... |
//! --partitions [DOMAIN=]FIRST..LAST] [--dry-run] (--db PATH | --postgres)
//! --python ABS [--slots N] [--max-attempts N] < plan frame` submits a linked
//! run of the plan (lowered exactly as `run` lowers it) and drives it; with
//! `--dry-run` it prints the decision and writes nothing. `--asset KEY`
//! selects the task that declares the key, as `--from` would. The partition
//! flags narrow the rerun to a subset of the parent's selection
//! (`Rerun.partitions`): only those slices re-execute. Every rule about
//! selection, reuse and refusal is `flow_engine::link`.
//!
//! `restore status | deactivate | copy | validate | activate` operate one
//! deployment: deactivate the source (`--expect-incarnation`), copy a SQLite
//! deployment to a new file (`--target-db`), validate the inactive copy and
//! activate it under a new incarnation (`--expect-incarnation` of the copy).
//! Every rule is `flow_engine` `validate_restore`/`activate_restored`. A
//! PostgreSQL restore is a dump restored into a fresh database that the
//! DSN then names; `copy` is SQLite only.
//!
//! The route-based `rerun --from-db` and `recovery-*` commands are untouched.

use super::super::deployment::{
    EngineJob, Profile, profile_args, with_engine as with_profile_engine,
};
use super::{
    EXECUTE_FLAGS, Executor, Job, JobMode, MAX_SLOTS, Outcome, Target, engine_error,
    keep_definitions, legacy_facets, lower, open_postgres, open_sqlite, report_with, run_plan,
};
use super::{Error, Plan, Result, wire};
use flow_engine::link::{Action, RerunDecision};
use flow_engine::{Engine, Rerun, RestoreReport};
use flow_model::native_task::{Recovery, valid_key};
use flow_store_api::{InvocationRow, Store};
use serde_json::{Value, json};
use std::ffi::OsString;
use std::io::Read;
use std::path::PathBuf;

const RESTORE_VERBS: &[&str] = &["status", "deactivate", "copy", "validate", "activate"];

/// Whether `rerun ...`/`restore ...` (verb included) is an engine command.
pub fn owns(args: &[OsString]) -> bool {
    match args.first().and_then(|verb| verb.to_str()) {
        Some("rerun") => args[1..].iter().any(|arg| arg == "--parent"),
        Some("restore") => args
            .get(1)
            .and_then(|verb| verb.to_str())
            .is_some_and(|verb| RESTORE_VERBS.contains(&verb)),
        _ => false,
    }
}

/// The accepted commit a linked run's succeeded invocation is bound to.
pub fn bound_commit<S: Store>(
    engine: &mut Engine<S>,
    invocation: &InvocationRow,
) -> Result<Option<String>> {
    Ok(engine
        .binding(&invocation.id.run, &invocation.id.task)
        .map_err(engine_error)?
        .map(|binding| binding.commit))
}

pub fn dispatch(
    verb: &str,
    args: Vec<OsString>,
    stdin: impl Read,
    linked: Option<&dyn Executor>,
) -> Result<Outcome> {
    match verb {
        "rerun" => rerun(args, stdin, linked),
        _ => restore(args),
    }
}

fn refused(what: &str, error: flow_engine::Error) -> Error {
    match error {
        flow_engine::Error::Invalid(found) => Error::Engine(format!(
            "ENGINE_{what}_REFUSED: {}; nothing was written",
            found
                .iter()
                .map(|d| match &d.task {
                    Some(task) => format!("[{}] {task}: {}", d.code, d.message),
                    None => format!("[{}] {}", d.code, d.message),
                })
                .collect::<Vec<_>>()
                .join(" ")
        )),
        other => engine_error(other),
    }
}

struct RerunOptions {
    parent: Option<String>,
    seeds: Vec<String>,
    downstream: bool,
    upstream: bool,
    dry_run: bool,
    rest: Vec<OsString>,
}

/// Split the rerun flags from the flags `run` takes.
fn rerun_options(args: Vec<OsString>) -> Result<RerunOptions> {
    let mut options = RerunOptions {
        parent: None,
        seeds: Vec::new(),
        downstream: false,
        upstream: false,
        dry_run: false,
        rest: Vec::new(),
    };
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let text = flag.to_str().unwrap_or_default();
        let set = |seen: &mut bool| {
            if std::mem::replace(seen, true) {
                Err(Error::Usage)
            } else {
                Ok(())
            }
        };
        match text {
            "--parent" => {
                let value = args.next().and_then(|v| v.into_string().ok());
                let value = value.filter(|v| valid_key(v)).ok_or(Error::Usage)?;
                if options.parent.replace(value).is_some() {
                    return Err(Error::Usage);
                }
            }
            "--from" | "--task" => {
                let value = args.next().and_then(|v| v.into_string().ok());
                let value = value.filter(|v| wire::identifier(v)).ok_or(Error::Usage)?;
                if options.seeds.contains(&value) {
                    return Err(Error::Usage);
                }
                options.seeds.push(value);
            }
            "--downstream" | "--include-downstream" => set(&mut options.downstream)?,
            "--upstream" | "--include-upstream" => set(&mut options.upstream)?,
            "--dry-run" => set(&mut options.dry_run)?,
            _ => {
                options.rest.push(flag.clone());
                if text.starts_with("--") && text != "--postgres" {
                    options.rest.extend(args.next());
                }
            }
        }
    }
    // `--asset KEY` seeds (taken with the partition flags) may stand in
    // for `--from`; the caller checks that one of them is given.
    if options.parent.is_none() {
        return Err(Error::Usage);
    }
    Ok(options)
}

fn decision_json(decision: &RerunDecision) -> Value {
    json!({
        "parent": decision.parent,
        "parent_revision": decision.parent_revision,
        "tasks": decision.tasks.iter().map(|task| {
            let mut entry = json!({
                "task": task.task,
                "action": task.action,
                "reason": task.reason,
            });
            if let (Some(run), Some(commit)) = (&task.source_run, &task.commit) {
                entry["source_run"] = run.clone().into();
                entry["commit"] = commit.clone().into();
            }
            entry
        }).collect::<Vec<_>>(),
        "counts": {
            "run": decision.count(Action::Run),
            "bind": decision.count(Action::Bind),
            "skip": decision.count(Action::Skip),
        },
    })
}

/// The deployment a linked rerun is submitted to: `--db PATH` or
/// `--postgres`, which this command also drives, or a profile's (`--target
/// T`, `--backend NAME`, `--profile FILE`), which the target's own worker
/// drives (`rflow rerun --target T` runs `rflow worker --once` after it).
enum Deployment {
    Local(Target),
    Profile(Box<Profile>),
}

impl Deployment {
    fn on<J: EngineJob>(&self, job: J) -> Result<J::Output> {
        match self {
            Self::Local(target) => with_engine!(target, false, |engine| job.run(engine))?,
            Self::Profile(profile) => with_profile_engine(profile, job),
        }
    }
}

/// The parent's plan, then the decision ([`Engine::preview_rerun`]) or the
/// linked run ([`Engine::rerun`]), on one engine.
struct Submit<'a> {
    plan: &'a Plan,
    rerun: &'a Rerun,
    /// The new run's key; `None` previews.
    run: Option<&'a str>,
    python: &'a std::path::Path,
    check: flow_engine::ArtifactCheck,
}

enum Submission {
    Preview(RerunDecision),
    Submitted {
        submitted: flow_engine::Submitted,
        decision: RerunDecision,
        /// A replay of a linked run that already settled: no work.
        settled: bool,
    },
}

impl EngineJob for Submit<'_> {
    type Output = Submission;

    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<Submission> {
        let mut lowered = lower(self.plan, self.run)?;
        // A task whose code is unchanged from the parent's plan keeps the
        // parent's definition, so an edit re-executes only what it touched.
        if let Some(earlier) = run_plan(engine, &self.rerun.parent)? {
            keep_definitions(&mut lowered, &earlier, Some(self.python));
        }
        engine.verify_artifacts_with(self.check);
        if self.run.is_none() {
            return engine
                .preview_rerun(&lowered.plan, self.rerun)
                .map(Submission::Preview)
                .map_err(|error| refused("RERUN", error));
        }
        let (submitted, decision) = engine
            .rerun(&lowered.plan, &lowered.request, self.rerun)
            .map_err(|error| refused("RERUN", error))?;
        let settled = submitted.replayed && {
            let state = report_with(engine, &submitted.run)?.json["state"].clone();
            state != "active" && state != "cancelling"
        };
        Ok(Submission::Submitted {
            submitted,
            decision,
            settled,
        })
    }
}

/// One run's report.
struct ReportOf<'a>(&'a str);

impl EngineJob for ReportOf<'_> {
    type Output = super::Report;

    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<super::Report> {
        report_with(engine, self.0)
    }
}

/// `rerun --asset KEY` named a key no task of the plan declares.
const RERUN_UNKNOWN_ASSET: &str = "RERUN_UNKNOWN_ASSET";

fn rerun(args: Vec<OsString>, stdin: impl Read, linked: Option<&dyn Executor>) -> Result<Outcome> {
    let selection = rerun_options(args)?;
    let mut selection = selection;
    let (partitions, rest) =
        super::partitions::Selection::take(std::mem::take(&mut selection.rest))?;
    if partitions.dry_run || (selection.seeds.is_empty() && partitions.assets().is_empty()) {
        return Err(Error::Usage);
    }
    let (profile, rest) = profile_args(rest)?;
    let options = match &profile {
        Some(_) => {
            let flags: Vec<&str> = EXECUTE_FLAGS
                .iter()
                .copied()
                .filter(|flag| !matches!(*flag, "--db" | "--postgres"))
                .collect();
            super::parse_options(rest.into_iter(), &flags, None)?
        }
        None => super::parse_options(rest.into_iter(), EXECUTE_FLAGS, None)?,
    };
    let postgres = match &profile {
        Some(profile) => profile.is_postgres(),
        None => options.postgres,
    };
    let mut raw = Vec::new();
    stdin
        .take(wire::MAX_RUN_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    let mut facets = Vec::new();
    let routed = Plan::read_ordinary_routed(&raw[..], postgres, |plan| {
        facets = legacy_facets(plan, postgres);
        facets.is_empty()
    });
    if !facets.is_empty() {
        return Err(Error::Engine(
            "ENGINE_ROUTE_UNAVAILABLE: a linked engine run takes only execution-engine plans; \
             use the route-based rerun (--from-db) for this plan"
                .to_owned(),
        ));
    }
    let (plan, _) = routed?;
    super::refuse_untrusted(&plan, options.storage.trusted)?;
    // A parent's external output binds only when its bytes verify in the
    // configured stores; without a check every one counts as damaged.
    let check = options.storage.stores()?.check();
    let deployment = match profile {
        Some(profile) => Deployment::Profile(Box::new(profile)),
        None => Deployment::Local(Target::from_backend(options.sqlite.clone(), postgres)?),
    };
    // `--asset KEY` selects the task that declares it, whole: what the
    // rerun records is the request's tasks.
    let mut seeds = selection.seeds;
    for key in partitions.assets() {
        let producers: Vec<&wire::Task> = plan
            .tasks
            .iter()
            .filter(|task| task.assets.contains(key))
            .collect();
        if producers.is_empty() {
            return Err(Error::Engine(format!(
                "ENGINE_RERUN_REFUSED: [{RERUN_UNKNOWN_ASSET}] no task of the plan declares \
                 asset {key}; nothing was written"
            )));
        }
        for producer in producers {
            if !seeds.contains(&producer.name) {
                seeds.push(producer.name.clone());
            }
        }
    }
    let rerun = Rerun {
        parent: selection.parent.unwrap_or_default(),
        seeds,
        downstream: selection.downstream,
        upstream: selection.upstream,
        partitions: partitions.context(plan.partitions.as_ref())?,
    };
    // The wire declarations must be exactly the source's, as on every route.
    let python = options.python.as_deref().ok_or(Error::Usage)?;
    // Unit tests send synthetic frames with no importable SDK; the installed
    // ordinary_repair lane checks this refusal on the wheel.
    if cfg!(not(test)) {
        crate::runner::child::verify_declarations(python, &plan)?;
    }
    let run = match selection.dry_run {
        true => None,
        false => Some(options.run.as_deref().ok_or(Error::Usage)?),
    };
    let slots = options.slots.unwrap_or(1);
    // A profile's deployment is driven by its own worker, never here.
    let local = match &deployment {
        Deployment::Local(target) => Some(target),
        Deployment::Profile(_) if run.is_some() && slots > 0 => return Err(Error::Usage),
        Deployment::Profile(_) => None,
    };
    if run.is_some() && (slots > MAX_SLOTS || (slots > 0 && linked.is_none())) {
        return Err(Error::Engine(
            "ENGINE_NOT_LINKED: this build does not include the execution engine's worker loop; \
             submit with --slots 0"
                .to_owned(),
        ));
    }
    let submission = deployment.on(Submit {
        plan: &plan,
        rerun: &rerun,
        run,
        python,
        check,
    })?;
    let (submitted, decision, settled) = match submission {
        Submission::Preview(decision) => {
            return Ok(Outcome::Reply(
                json!({
                    "version": 1,
                    "route": "engine",
                    "dry_run": true,
                    "decision": decision_json(&decision),
                }),
                0,
            ));
        }
        Submission::Submitted {
            submitted,
            decision,
            settled,
        } => (submitted, decision, settled),
    };
    if let (Some(executor), Some(target), true, false) = (linked, local, slots > 0, settled) {
        executor
            .run(&Job {
                target,
                run: &submitted.run,
                python,
                slots,
                stop_after_attempts: options.stop_after_attempts,
                mode: JobMode::Execute,
                artifacts: options.storage.stores()?,
                trusted: options.storage.trusted,
                lease_ms: super::lease_ms(&plan),
                stop: None,
            })
            .map_err(|message| Error::Engine(format!("ENGINE_EXECUTION: {message}")))?;
    }
    let report = deployment.on(ReportOf(&submitted.run))?;
    // Done when every re-executed task succeeded; bound and skipped tasks
    // were decided at submission.
    let done = decision.tasks.iter().all(|task| {
        task.action != Action::Run || report.json["tasks"][&task.task]["state"] == "succeeded"
    });
    Ok(Outcome::Reply(
        json!({
            "version": 1,
            "route": "engine",
            "dry_run": false,
            "replayed": submitted.replayed,
            "decision": decision_json(&decision),
            "report": report.json,
        }),
        u8::from(slots > 0 && !done),
    ))
}

#[derive(Default)]
struct RestoreOptions {
    sqlite: Option<PathBuf>,
    postgres: bool,
    expect: Option<String>,
    target: Option<PathBuf>,
    /// The stores whose bytes validate and activate verify external values
    /// in; without them every external value counts as damaged.
    storage: super::Storage,
}

fn restore_options(args: Vec<OsString>, allowed: &[&str]) -> Result<RestoreOptions> {
    let mut options = RestoreOptions::default();
    let mut seen: Vec<String> = Vec::new();
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let name = flag
            .to_str()
            .filter(|name| allowed.contains(name) && !seen.iter().any(|s| s == name))
            .ok_or(Error::Usage)?
            .to_owned();
        seen.push(name.clone());
        if name == "--postgres" {
            options.postgres = true;
            continue;
        }
        let value = args
            .next()
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        match name.as_str() {
            "--db" => options.sqlite = Some(PathBuf::from(value)),
            "--target-db" => options.target = Some(PathBuf::from(value)),
            "--artifact-root" => options.storage.artifact_root = Some(PathBuf::from(value)),
            "--object-store" => options.storage.object_store = Some(PathBuf::from(value)),
            "--artifact-s3" => {
                options.storage.artifact_s3 = Some(value.into_string().map_err(|_| Error::Usage)?);
            }
            "--expect-incarnation" => {
                options.expect = Some(
                    value
                        .into_string()
                        .ok()
                        .filter(|v| valid_key(v))
                        .ok_or(Error::Usage)?,
                );
            }
            _ => return Err(Error::Usage),
        }
    }
    Ok(options)
}

fn recovery_name(recovery: Recovery) -> &'static str {
    match recovery {
        Recovery::NotExpired => "not_expired",
        Recovery::Ready => "ready",
        Recovery::Held => "held",
        Recovery::ExclusionReleased => "exclusion_released",
    }
}

fn restore_json(namespace: &str, report: &RestoreReport) -> Value {
    json!({
        "version": 1,
        "route": "engine",
        "namespace": namespace,
        "incarnation": report.incarnation,
        "active": report.active,
        "runs": report.runs,
        "invocations": report.invocations,
        "bindings": report.bindings,
        "open_holds": report.open_holds,
        "expired": report.expired,
        "cutoffs": report.cutoffs.iter().map(|id| json!({"run": id.run, "task": id.task})).collect::<Vec<_>>(),
        "problems": report.problems,
        "recovered": report.recovered.iter().map(|(id, recovery)| json!({
            "run": id.run,
            "task": id.task,
            "recovery": recovery_name(*recovery),
        })).collect::<Vec<_>>(),
    })
}

fn expected<S: Store>(engine: &Engine<S>, expect: Option<&String>) -> Result<()> {
    match expect {
        Some(expect) if *expect == engine.deployment().incarnation => Ok(()),
        Some(_) => Err(Error::Engine(format!(
            "ENGINE_RESTORE_INCARNATION: the deployment's incarnation is {}, not the expected one; \
             nothing was written",
            engine.deployment().incarnation
        ))),
        None => Err(Error::Usage),
    }
}

fn status_json<S: Store>(engine: &mut Engine<S>) -> Result<Value> {
    let active = engine.deployment_active().map_err(engine_error)?;
    Ok(json!({
        "version": 1,
        "route": "engine",
        "namespace": engine.deployment().namespace,
        "incarnation": engine.deployment().incarnation,
        "active": active,
    }))
}

fn restore(args: Vec<OsString>) -> Result<Outcome> {
    let mut args = args.into_iter();
    let verb = args
        .next()
        .and_then(|verb| verb.into_string().ok())
        .ok_or(Error::Usage)?;
    let (profile, args) = profile_args(args.collect())?;
    if let Some(profile) = profile {
        return restore_on_profile(&profile, verb, args);
    }
    let backend = ["--db", "--postgres"];
    let options = match verb.as_str() {
        "status" => restore_options(args, &backend)?,
        "copy" => restore_options(args, &["--db", "--target-db", "--expect-incarnation"])?,
        "deactivate" => restore_options(args, &["--db", "--postgres", "--expect-incarnation"])?,
        "validate" | "activate" => restore_options(
            args,
            &[
                "--db",
                "--postgres",
                "--expect-incarnation",
                "--artifact-root",
                "--object-store",
                "--artifact-s3",
            ],
        )?,
        _ => return Err(Error::Usage),
    };
    if verb == "copy" {
        let (Some(source), Some(copy)) = (&options.sqlite, &options.target) else {
            return Err(Error::Usage);
        };
        let store = open_sqlite(source, false)?;
        let engine = Engine::open(store).map_err(engine_error)?;
        expected(&engine, options.expect.as_ref())?;
        let mut engine = engine;
        engine.store_mut().restore_copy(copy).map_err(|error| {
            Error::Engine(format!("ENGINE_RESTORE_COPY: {error}; nothing was written"))
        })?;
        let mut copied = Engine::open(open_sqlite(copy, false)?).map_err(engine_error)?;
        return Ok(Outcome::Reply(status_json(&mut copied)?, 0));
    }
    let target = Target::from_backend(options.sqlite.clone(), options.postgres)?;
    let (reply, code) = with_engine!(&target, false, |engine| restore_verb(
        engine, &verb, &options
    )?)?;
    Ok(Outcome::Reply(reply, code))
}

/// One restore verb on the deployment a backend profile names. `copy` is
/// SQLite only and takes `--db`. After `activate`, an owner command, the
/// profile's group roles are granted again: a restored schema has none.
fn restore_on_profile(profile: &Profile, verb: String, args: Vec<OsString>) -> Result<Outcome> {
    let options = match verb.as_str() {
        "status" => restore_options(args, &[])?,
        "deactivate" => restore_options(args, &["--expect-incarnation"])?,
        "validate" | "activate" => restore_options(
            args,
            &[
                "--expect-incarnation",
                "--artifact-root",
                "--object-store",
                "--artifact-s3",
            ],
        )?,
        _ => return Err(Error::Usage),
    };
    struct Verb {
        verb: String,
        options: RestoreOptions,
    }
    impl EngineJob for Verb {
        type Output = (Value, u8);
        fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<(Value, u8)> {
            restore_verb(engine, &self.verb, &self.options)
        }
    }
    let activate = verb == "activate";
    let (mut reply, code) = with_profile_engine(profile, Verb { verb, options })?;
    if activate && let Some(roles) = super::super::deployment::maintain_roles(profile) {
        reply["roles"] = roles;
    }
    Ok(Outcome::Reply(reply, code))
}

fn restore_verb<S: Store>(
    engine: &mut Engine<S>,
    verb: &str,
    options: &RestoreOptions,
) -> Result<(Value, u8)> {
    let namespace = engine.deployment().namespace.clone();
    if verb == "status" {
        return Ok((status_json(engine)?, 0));
    }
    expected(engine, options.expect.as_ref())?;
    engine.verify_artifacts_with(options.storage.stores()?.check());
    match verb {
        "deactivate" => {
            engine.deactivate().map_err(engine_error)?;
            Ok((status_json(engine)?, 0))
        }
        "validate" => {
            let report = engine
                .validate_restore()
                .map_err(|error| refused("RESTORE", error))?;
            let clean = report.problems.is_empty() && report.cutoffs.is_empty();
            Ok((restore_json(&namespace, &report), u8::from(!clean)))
        }
        _ => {
            let report = engine
                .activate_restored()
                .map_err(|error| refused("RESTORE", error))?;
            Ok((restore_json(&namespace, &report), 0))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(words: &[&str]) -> Vec<OsString> {
        words.iter().map(OsString::from).collect()
    }

    #[test]
    fn only_engine_shapes_are_owned_and_the_route_based_rerun_is_untouched() {
        assert!(owns(&args(&["rerun", "--parent", "p", "--from", "b"])));
        assert!(!owns(&args(&[
            "rerun",
            "--from-db",
            "x.sqlite",
            "--task",
            "b"
        ])));
        for verb in RESTORE_VERBS {
            assert!(owns(&args(&["restore", verb, "--db", "x"])));
        }
        assert!(!owns(&args(&["restore", "artifact", "--db", "x"])));
        assert!(!owns(&args(&["restore"])));
    }

    #[test]
    fn rerun_flags_are_split_from_run_flags_and_checked() {
        let parsed = rerun_options(args(&[
            "--parent",
            "p",
            "--from",
            "b",
            "--db",
            "x",
            "--downstream",
            "--postgres",
            "--from",
            "c",
            "--slots",
            "2",
        ]))
        .unwrap();
        assert_eq!(parsed.parent.as_deref(), Some("p"));
        assert_eq!(parsed.seeds, ["b", "c"]);
        assert!(parsed.downstream && !parsed.upstream && !parsed.dry_run);
        assert_eq!(
            parsed.rest,
            args(&["--db", "x", "--postgres", "--slots", "2"])
        );
        // `--asset KEY` may stand in for `--from` (rerun() requires one).
        let parsed = rerun_options(args(&["--parent", "p", "--asset", "s:a"])).unwrap();
        assert!(parsed.seeds.is_empty());
        assert_eq!(parsed.rest, args(&["--asset", "s:a"]));
        for refused in [
            &["--from", "b"][..],
            &["--parent", "p", "--from", "b", "--from", "b"],
            &["--parent", "p", "--from", "b", "--dry-run", "--dry-run"],
            &["--parent", "p p", "--from", "b"],
        ] {
            assert!(rerun_options(args(refused)).is_err(), "{refused:?}");
        }
    }
}
