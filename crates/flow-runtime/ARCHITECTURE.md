# The worker loop (`flow_runtime::exec`)

`exec` is the execution side of the single task lifecycle: one worker loop over
`flow_engine::Engine<S>` for any `flow_store_api::Store`. It is a library; the CLI submits
a run with `Engine::submit` and then calls `execute`. The rest of this crate is the
route-based runtime, which is frozen and unrelated to this module.

```
loop (one coordinator thread, owns the engine handle):
  complete finished bodies         one transaction each; Unknown is resolved by lookup
  renew leases that are due        the only renewal mechanism
  claim while a slot is free       one transaction each; with the completions, one commit group
  resolve program, fetch inputs    outside any transaction, once the group committed
  bounded control work             expiry recovery, readiness propagation, reconcile when idle
  hand the attempt to a slot       the body runs on a slot thread, never on the coordinator
  wait: a finished body, the next renewal, or a bounded poll
```

| File | Owns |
| --- | --- |
| `src/exec/mod.rs` | The public entry points, options and reports |
| `src/exec/worker.rs` | The loop: completion, renewal, control work, claim, dispatch, exit conditions |
| `src/exec/program.rs` | `Program`/`Programs`, `Attempt`, `Outcome`, `Stop` |
| `src/exec/child.rs` | The one child launch: process group, one request frame, one reply frame |
| `src/exec/python.rs` | `CodeRef` (a plan's code reference: source bundle or installed module), `PythonPrograms` and its per-process bundle cache, and the `rflow._engine_worker` exchange |
| `src/exec/trace.rs` | The opt-in phase trace (`RUSTFLOW_ATTEMPT_TRACE`): one JSON line per claim, preparation, slot, child exchange, completion, renewal and control step, for [the attempt overhead bench](../../benchmarks/attempt-overhead.md); off, nothing is measured |

## Commit groups

On a store whose writers hold one lock for the whole deployment (SQLite), the completions
one loop pass settles and the claims after them share one durable commit
(`Engine::group`, `Engine::commit_group`): each command is a savepoint of one
`BEGIN IMMEDIATE`, decides exactly what it would alone, and sees what the commands before
it wrote, so a completion and the dependant's claim it makes possible, or a fan's several
claims, cost one commit. A group carries at most 16 commands (`GROUP_COMMANDS`) and ends
before anything else the loop does: a renewal, a deferral, a lookup, automation or control
work commits the open group first and then commits on its own. Nothing the group decided is
acted on before its commit returns: its claims are started, and its completions counted, only
then. A worker that stops first loses the whole group, exactly as if it had stopped before
its first command. After an unknown group commit each completion is decided by lookup, and
each claim by renewing its fence: a renewed claim is started, a stale one never took effect
and its task is claimable again. PostgreSQL takes row locks in the canonical order, which a
group would hold across commands, so it does not group: every command commits on its own.
The engine conformance cases in `flow-engine/src/conformance/commit_groups.rs` prove the
atomicity, stop and unknown-commit rules on every backend;
`each_completion_commits_with_the_claims_it_makes_possible` counts commits through the
test store's hook.

## Public API

```rust
// Submit first (the caller owns plan lowering):
//   let submitted = engine.submit(&plan, &request)?;
pub fn execute<S: Store>(engine: &mut Engine<S>, programs: &dyn Programs, run: &str,
                         options: &ExecOptions) -> Result<RunReport, ExecError>;
pub fn resume<S: Store>(engine: &mut Engine<S>, programs: &dyn Programs, run: &str,
                        options: &ExecOptions) -> Result<RunReport, ExecError>;
pub fn serve<S: Store>(engine: &mut Engine<S>, programs: &dyn Programs,
                       options: &ExecOptions) -> Result<WorkerReport, ExecError>;
pub fn run_status<S: Store>(engine: &mut Engine<S>, run: &str)
                       -> Result<Option<RunStatus>, ExecError>;

pub struct ExecOptions {
    pub slots: usize,                    // concurrent task bodies; default 1
    pub lease_ms: u32,                   // default 15_000; renewed at a third of it
    pub poll: Duration,                  // longest idle wait; default 50 ms
    pub deadline: Option<Duration>,      // bound on this call, not on the run
    pub max_attempts: Option<u64>,       // claim at most this many, then Exit::AttemptLimit
    pub idle_exit: Option<Duration>,     // serve only: return after this long with no work
    pub stop: Option<Arc<AtomicBool>>,   // set to interrupt (SIGINT handler, tests)
    pub queues: Vec<String>,             // empty serves every queue
    pub worker: String, pub host: String, // registration labels
    pub on_stall: Option<StallHook>,     // called when the coordinator is stuck past a held lease
}
pub struct RunReport { pub status: RunStatus, pub exit: Exit, pub worker: WorkerReport }
pub struct RunStatus { pub run: String, pub revision: String, pub state: RunState,
                       pub sealed: bool, pub cancel_requested: bool, pub tasks: u64,
                       pub counts: Counts }      // Counts: invocations per state
pub enum RunState { Active, Succeeded, Failed, Cancelled, Blocked }
pub enum Exit { Settled, Deadline, Interrupted, Idle, AttemptLimit, Drained, Bounded }
pub struct WorkerReport { pub incarnation: String, pub claimed: u64, pub succeeded: u64,
                          pub failed: u64, pub lost: u64, pub released: u64,
                          pub abandoned: u64,
                          pub renewals: u64, pub recovered_ready: u64,
                          pub recovered_held: u64, pub unknown_commits: u64,
                          pub unknown_claims: u64 }   // of this call only
pub enum ExecError { Options(&'static str), RunNotFound(String), RunNotSealed(String),
                     Inactive, Engine(flow_engine::Error) }
```

- `execute` registers a fresh worker incarnation, runs the loop and returns when `run` is
  settled: every invocation terminal (`Succeeded`, `Failed`, `Cancelled`), or nothing is
  ready, running or waiting for a retry and something is `held` (`Blocked`, or `Cancelled`
  when the run's cancellation was requested). It does not submit. A run that does not
  exist or is not sealed is `ExecError::RunNotFound` / `RunNotSealed`. With `stop` or
  `deadline` it returns earlier with `Exit::Interrupted` / `Exit::Deadline` and the status
  at that moment.
- `resume` is the same loop on an existing run and exists so the CLI has a distinct call
  that can never submit. Nothing is reset: successes are never rerun, retry budgets and
  deadlines are the stored ones, and an attempt left by a dead worker is settled by the
  engine's recovery rule once its lease has ended (`RetrySafe` returns to `ready`, the
  default `Hold` becomes `held`). Resume therefore waits up to one lease for such attempts.
- `serve` is the loop without a followed run, for a resident worker: until `stop`,
  `deadline` or `idle_exit`. An idle exit also needs the store to show nothing the
  worker may do: after a due automation's pass, one control step and then one claim,
  each with a definite answer (a busy store, an unknown commit or a claim scan that passed
  a task another transaction was deciding is looked at again). A worker that finished
  tasks since its last such look first makes every active trigger due
  (`Engine::wake_triggers`), so that pass evaluates what their runs may have made true,
  whatever the trigger's `every`.
  `idle_exit: Some(ZERO)` (`rflow worker --once`) exits on that look alone.
- The registered `capability` is parsed as a `WorkerProfile` (an unreadable one is
  `ExecError::Options`). A worker without the `tasks` role claims no task. Its `bounds`
  stop claiming: at `max_wall_ms` since the loop started, or after `max_items` claims
  (task attempts plus maintenance steps; also the cap of one step's batch). A bounded
  worker drains what it holds and returns `Exit::Bounded`, even while work is ready.
- `run_status` is one read; `rflow runs`/`inspect` can use it for the summary line.

`RunState` is a summary, not an exit code policy. `Failed` means every invocation is
terminal and at least one is `failed` or `upstream_failed`; a tolerant join that succeeded
after a failed branch still leaves the run `Failed`, with the counts showing what
happened. `Cancelled` means a cancellation was requested and nothing can move, or every
invocation is terminal and one is `cancelled`. `Blocked` means held work needs an
operator; other tasks may still be waiting behind it. The CLI decides exit codes from
`state` and `counts`.

## A worker serves the deployment, not a run

`claim` has no run filter and the design wants none: a worker claims tasks of any run in
its queues. The in-process worker `rflow run` starts will therefore also run ready tasks of
other runs in the same deployment, and two `rflow run`/`rflow resume` processes on one
deployment help each other. When the followed run settles, `execute` stops claiming and
waits for the bodies it already started before it returns.

For that to work a worker must be able to obtain the code of any run it claims from. The
code reference travels in the stored plan:

- `PlanSpec.code: Option<String>` is an opaque program description, part of the plan
  document and so of the revision digest. The kernel never reads it.
- The worker loads the plan document of an unknown revision once (`Engine::plan_document`)
  and asks the caller's `Programs` to turn it into a `Program`:

```rust
pub trait Programs {
    fn load(&self, plan: &PlanSpec) -> Result<Arc<dyn Program>, String>;
}
pub trait Program: Send + Sync {
    /// One attempt body, on a slot thread, outside any transaction. Must return soon
    /// after `stop.reason()` becomes `Some`.
    fn run(&self, attempt: &Attempt, stop: &Stop) -> Outcome;
}
```

  A plan whose program cannot be loaded fails its attempts with class
  `program_unavailable` and `body_started = No`; it is never silently skipped.
- `exec::python::PythonPrograms::new(python)` is the shipped implementation. `code` is a
  code reference (`CodeRef`), never the plan source to re-read:
  - `{"kind":"python-bundle/1","module":M,"digest":D,"files":{path:text}}`: a
    content-addressed source bundle. `D` is `bundle_digest(files)`; a reference whose
    files do not match it does not parse. A single-file plan is the one-file bundle
    `<M>.py`.
  - `{"kind":"python-installed/1","module":M,"sha256":H,"distribution":{"name","version"}?}`:
    a module importable in the worker's environment whose source file had sha256 `H`
    at submission. The distribution is optional metadata.
  - `{"kind":"python-plan/1","code":<ref>,"kept":[{"code":<ref>,"tasks":[T,...]}]}`
    (`PlanCode`): a linked run whose tasks do not all run one reference. A task whose
    code did not change keeps its parent's definition, which commits to the parent's
    code identity, so it also runs the parent's reference; every other task runs
    `code`. Each kept reference appears once, differs from `code`, and lists sorted,
    disjoint tasks. A plan without kept code stores the plain reference.

  `CodeRef::identity()` (the bundle digest, or a digest of the installed reference) is
  what a lowering commits to in each task's definition digest, so other code is another
  definition and another plan revision. `PythonPrograms` writes each bundle once per
  worker process into a private cache directory (`$TMPDIR/rustflow-code-<pid>-...`, mode
  0700, keyed by digest, removed when the programs are dropped); nothing is shared
  between workers or hosts. Each attempt still runs in a fresh interpreter,
  `<python> -I -m rflow._engine_worker`, with the request
  `{"version":1,"code":<ref>,"task":<task key>,"inputs":{...},"retry":bool}` where the
  child's `ref` is `{"kind":"bundle","path":DIR,"module":M}` or
  `{"kind":"installed","module":M,"sha256":H}`. The child puts `DIR` first on
  `sys.path` and imports `M` with `importlib`, so Python's bytecode cache in `DIR`
  compiles the module once per worker process and later attempts unmarshal it; the
  module's top level runs once per attempt. The reply is `succeeded` + `value`,
  `failed`, `retryable` (or `deferred`, below), plus the report line. An installed
  module that is missing or whose file no longer has `H` replies `unavailable`, which
  the worker records as `program_unavailable` with `body_started = No`. The task key is
  the function name.

## Values (inline only in this stage)

A task has output slots (`TaskSpec.outputs`). An output value is the bytes the program
returned for the slot, stored inline under the slot's declared codec contract; the worker
fills in the contract from the plan. The one exception is the default codec: under
`generate.observed-schema` the worker hands a tagged `arrow/1` or `npy/1` value to
`flow_engine::observed::observe`, which reads only the stream's schema and batch headers
(or the npy header), and sends the observation with the output; no value buffer is read. `PythonPrograms` uses one
slot, `return`, whose bytes are the compact JSON of the scalar reply value.

For each edge the body receives an `InputValue`. A data edge whose predecessor succeeded
carries that predecessor's output bytes for the edge's slot. An **optional** data edge
whose predecessor did not succeed carries `None`, and `PythonPrograms` passes Python `None`.
A required data edge without a value fails the attempt before the body with class
`input_unavailable` and `body_started = No`; the validator is expected to have refused
such a plan. Control edges carry no value and are not passed to the function.

## Outcome and failure classes

A program returns `Outcome::Succeeded { outputs, report, checks }`,
`Outcome::Failed { class, body_started, report }`,
`Outcome::Deferred { delay_ms, checkpoint, report }` or, when `stop.reason()` made it give
up, `Outcome::Stopped(reason)`. The class is what the task's retry policy classifies.
`report` is a `flow_model::native_lifecycle::AttemptReport` (the child's clock and usage,
and failure text already passed through `redact_failure`); it is stored as JSON with the
attempt, bounded by `Limits::report_bytes`, and never decides anything. `checks` are
the verdicts a `record_assets` task reported for its declared checks (`pass`, `fail`,
`error`); the child receives `assets` (slot to asset key) and the declared check names,
and a reply naming an undeclared check is a `child_protocol` failure. The worker puts
the verdicts on the envelope; the engine records them, with `not_run` for a declared
check without one.

Partitions: the claim's `Admission.output_slices` names, per keyed slot, the slices
the attempt produces (with each time slice's window), and `Admission.asset_inputs` the
invocation's pinned input slices; the worker reads each bound slice's value (inline, or
from the artifact store as a data input is) into `Attempt::asset_inputs`. `Succeeded`
carries one output per produced slice, named `SLOT@KEY`, and `empty`, the instances the
body reported intentionally empty; checks over a partitioned asset name their slice.
Before `satisfies`, the worker refuses (as `output_contract`) a success that names a
slice twice, a key the run did not request (outside a `reported` port), or leaves a
requested slice of a required keyed slot without a value or an empty report, so the
store never sees an envelope it would reject. Classes the worker itself produces:

| Class | When | `body_started` |
| --- | --- | --- |
| `task` | the body raised or returned an unsupported value (child `failed`) | Yes |
| `retryable` | the body asked for a retry (child `retryable`) | Yes |
| `timeout` | the per-attempt timeout elapsed; the process group was killed | Yes |
| `deadline` | the absolute deadline is about to pass; stopped 200 ms before it so the failure is normally recorded under a live lease. A report that reaches the store after the lease the deadline ended is still accepted, and the worker never recovers such an attempt of its own, so the outcome does not depend on scheduling. The kernel never retries this class | Yes |
| `output_contract`, `output_too_large` | a success without a required slot, with an undeclared slot, or over the inline limit | Yes |
| `child_protocol` | the child exited without a well-formed reply | Unknown |
| `input_unavailable`, `program_unavailable`, `launch`, `checkpoint_unavailable` | the body never started | No |
| `deferral_refused` | the body asked to defer and could not: the task declares no checkpoint, the delay or checkpoint is out of bounds, or the wake would not come before the task's deadline | Yes |

A body stopped because its lease was lost (the fence is stale: cancellation, expiry
recovery by another worker, a new incarnation) is never completed; the engine already
settled that invocation. A body stopped by `stop`/`deadline` of the call is abandoned the
same way a killed worker abandons it: its lease runs out and the loss policy decides.

## Deferral and checkpoints

`Attempt::resumable` says the task declares a checkpoint (`TaskSpec::checkpoint`) and
`Attempt::checkpoint` holds the latest committed checkpoint of the invocation: `None` on
a dispatch that no deferral preceded, the exact committed bytes on every later one. The
slot thread reads an external checkpoint from the artifact store and verifies it before
the body starts; when that fails the attempt fails with `checkpoint_unavailable` and the
body does not start (a checkpoint is not an input of the plan, so no unavailability
record is opened).

A body that returns `Outcome::Deferred` ends its dispatch with `Engine::defer`. The
checkpoint is placed like an output value, on the slot thread: inline up to
`Limits::inline_bytes`, otherwise written once to the publication store. The commit id
is derived from the attempt id, so a deferral whose commit is unknown is simply sent
again (`WorkerReport::unknown_commits`); `WorkerReport::deferred` counts accepted ones.
A deferral the deployment refuses leaves the dispatch live, so the worker records the
attempt as failed with `deferral_refused`. A deferred invocation is active work: a worker
following the run keeps polling and claims the re-entry when the deployment's clock
reaches the wake time. Bound the call with `ExecOptions::deadline` when the wake may be
far away.

For Python, a task authored with `deferral="checkpoint_v1"` receives the keyword
`checkpoint` and may return `rflow.local.defer(delay_ms=, checkpoint=)` from any
dispatch. For such a task the request adds `"checkpoint":true`, and
`"checkpoint_hex"` on a re-entry; the reply may be
`{"version":1,"status":"deferred","delay_ms":...,"checkpoint_hex":...}`. Checkpoints are at
most 1 MiB.

## Leases, deadlines, cancellation

- One renewal mechanism: the coordinator renews every running attempt at a third of the
  lease. A renewal answered `Stale` or `Inactive` sets the attempt's stop reason to
  `LeaseLost`; so does a lease the worker could not renew in time (it stops before the
  lease ends by its own clock). A long task keeps its lease for as long as the worker lives.
  An attempt is held from its claim: its program, selection and input values are read
  before the body starts (one read per producing commit, a thousand for a thousand-input
  fan-in), and each such read, each claim of a pass and each completion of a batch first
  renews what is due, this attempt included, so neither preparing a wide fan-in nor a pass
  that claims or completes many attempts outlasts a lease.
- A lease can still end before the body starts, when a commit (the claim's, or its group's)
  or the preparation took longer than the lease. The worker then starts no body (and no
  process) and calls `Engine::release_unstarted` under the attempt's fence: the task is
  ready again with no hold (`WorkerReport::released`). When a recovery settled the attempt
  first the release is `Stale` and the attempt counts in `lost`. An unknown commit of the
  release is simply repeated; it is idempotent per fence.
- `rflow restore deactivate` (and `recovery-deactivate` on an engine deployment) refuses
  every later write as `Inactive`. The worker's next renewal stops the body as above; a
  control step refused first ends the loop with `ExecError::Inactive`, which interrupts
  it. Either way the body is killed and nothing is completed. The spec leaves physical
  stop to the executor (PROTOCOLS 4.6); this one stops what it runs.
- The body's `Stop` also carries the lease end on the worker's clock, moved by each
  renewal, so a body stops when its lease ends even while the coordinator is blocked (a
  store call that does not return). `ExecOptions::on_stall` names a hook a guard thread
  calls once the coordinator has stayed inside one step for a whole lease and a lease it
  held ended `STALL_GRACE` (5 s) ago; the CLI ends the command there (`ENGINE_EXECUTION`,
  exit 2, no report) and the run stays resumable. The step is counted only while the
  process runs: when the guard's own look comes a second or more late (the whole process
  was stopped, say by `SIGSTOP`, or not scheduled), it counts from that look, so a
  coordinator that resumes after its leases ended begins its next step before it could be
  reported.
- `rflow cancel` is `Engine::cancel`/`cancel_run` from any process. The worker observes it
  at the next renewal, kills the body and does not complete. Never-dispatched tasks become
  `cancelled`; dispatched ones are `held` with the cancel flag (the engine's rule).
- The absolute deadline and the attempt timeout are enforced by the worker on its
  monotonic clock from the backend time at claim.

## Commit resolution

The envelope is built and retained before `complete`. `Error::CommitUnknown` moves it to a
pending list: each tick looks the commit up; a stored receipt decides it, and when there is
none the identical envelope is completed again (replay-safe by commit id). A definite
`Stale` or `Conflict` drops it and is counted in `WorkerReport.lost`. The commit id is
derived from the attempt id, so a repeated completion of one attempt always names the
same commit.

## Capacity

Bodies run only on slot threads. Completion, renewal, expiry recovery and propagation run
on the coordinator, which never executes a body and never waits longer than the next
renewal, so task bodies cannot starve them. Each control step is bounded
(`CONTROL_RECOVERIES` expired attempts, `CONTROL_PROPAGATION` propagation pages, one
reconcile page when idle).

## What the kernel gained for this

- `PlanSpec.code` (above).
- `Tx::load_plan(revision)` and `Engine::plan_document(revision)`.
- `Tx::load_run_summary(run)` and `Engine::run_summary(run)`: the run row and the number
  of invocations per state.
- `Admission.outputs`: the declared output slots, so the worker fills in codec contracts
  and checks required slots without reading the plan.
- A failure reported with class `deadline` is final (`decide::next_state`). Without it a
  retry policy would spend its budget inside the 200 ms the worker stops early.

## Tests

`tests/exec_cases/` holds the backend-independent cases; `tests/exec_memory.rs`,
`tests/exec_sqlite.rs` and `tests/exec_postgres.rs` (ignored, docker `postgres:16.4`,
registered in `tools/native_postgres_cases.py`) run them. They run on real time with short
leases; the memory store's manual clock is moved with the wall clock by `TickingMemory`.
The killed-worker case on SQLite and PostgreSQL starts the test binary again as the
worker and sends it SIGKILL. `tests/exec_child.rs` covers the child launch (reply bound,
exact environment, process-group kill) and the Python runner through a private venv that
imports `python/rflow` in isolated mode. `exec_sqlite` also holds the ignored
100,000-task measurement.

## Known limits

- A killed worker's child processes are not killed with it; they end when they finish or
  notice the closed pipes. Their attempt can no longer complete (the fence is stale once
  recovered), so this costs compute, not correctness.
- A resumed run waits for a dead worker's lease to end (up to `lease_ms`) before the loss
  policy settles its attempts. A `held` task stays held until an operator resolves it
  (`rflow recovery resolve`, `flow-cli/src/bin/local_preview/engine_recovery.rs`).
- On SQLite the single writer lock is not fair: a second worker can wait behind a worker
  whose bodies are shorter than a commit.
- The Python request carries no attempt number or run parameters (protocol version 1).
