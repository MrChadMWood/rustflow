# The worker loop (`flow_runtime::exec`)

`exec` is the execution side of the single task lifecycle: one worker loop over
`flow_engine::Engine<S>` for any `flow_store_api::Store`. It is a library; the CLI submits
a run with `Engine::submit` and then calls `execute`. The rest of this crate is the
route-based runtime, which is frozen and unrelated to this module.

```
loop (one coordinator thread, owns the engine handle):
  complete finished bodies         one transaction each; Unknown is resolved by lookup
  renew leases that are due        the only renewal mechanism
  bounded control work             expiry recovery, readiness propagation, reconcile when idle
  claim while a slot is free       one transaction each
  resolve program, fetch inputs    outside any transaction
  hand the attempt to a slot       the body runs on a slot thread, never on the coordinator
  wait: a finished body, the next renewal, or a bounded poll
```

| File | Owns |
| --- | --- |
| `src/exec/mod.rs` | The public entry points, options and reports |
| `src/exec/worker.rs` | The loop: completion, renewal, control work, claim, dispatch, exit conditions |
| `src/exec/program.rs` | `Program`/`Programs`, `Attempt`, `Outcome`, `Stop` |
| `src/exec/child.rs` | The one child launch: process group, one request frame, one reply frame |
| `src/exec/python.rs` | `PythonSource`: the existing `flow_sdk._local_worker` version 1 scalar exchange |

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
    pub idle_exit: Option<Duration>,     // serve only: return after this long with no work
    pub stop: Option<Arc<AtomicBool>>,   // set to interrupt (SIGINT handler, tests)
    pub queues: Vec<String>,             // empty serves every queue
    pub worker: String, pub host: String // registration labels
}
pub struct RunReport { pub status: RunStatus, pub exit: Exit, pub worker: WorkerReport }
pub struct RunStatus { pub run: String, pub revision: String, pub state: RunState,
                       pub cancel_requested: bool, pub tasks: u64, pub counts: Counts }
pub enum RunState { Active, Succeeded, Failed, Cancelled, Blocked }
pub enum Exit { Settled, Deadline, Interrupted, Idle }
```

- `execute` registers a fresh worker incarnation, runs the loop and returns when `run` is
  settled: every invocation terminal (`Succeeded`, `Failed`, `Cancelled`), or nothing can
  move without an operator (`Blocked`: held work, with everything else waiting behind
  it). It does not submit. A run that does not exist or is not sealed is
  `ExecError::RunNotFound` / `RunNotSealed`.
- `resume` is the same loop on an existing run and exists so the CLI has a distinct call
  that can never submit. Nothing is reset: successes are never rerun, retry budgets and
  deadlines are the stored ones, and an attempt left by a dead worker is settled by the
  engine's recovery rule once its lease has ended (`RetrySafe` returns to `ready`, the
  default `Hold` becomes `held`). Resume therefore waits up to one lease for such attempts.
- `serve` is the loop without a followed run, for a resident worker: until `stop`,
  `deadline` or `idle_exit`.
- `run_status` is one read; `flow runs`/`inspect` can use it for the summary line.

`RunState` is a summary, not an exit code policy. `Failed` means at least one invocation
is `failed` or `upstream_failed`; a tolerant join that succeeded after a failed branch
still leaves the run `Failed`, with the counts showing what happened. `Cancelled` means a
run cancellation was requested and nothing is active. The CLI decides exit codes from
`counts` (open question, see the hand-back).

## A worker serves the deployment, not a run

`claim` has no run filter and the design wants none: a worker claims tasks of any run in
its queues. The in-process worker `flow run` starts will therefore also run ready tasks of
other runs in the same deployment, and two `flow run`/`flow resume` processes on one
deployment help each other. When the followed run settles, `execute` stops claiming and
waits for the bodies it already started before it returns.

For that to work a worker must be able to obtain the code of any run it claims from. Until
code references and bundles exist (stage 3), the code travels in the stored plan:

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
- `exec::python::PythonPrograms { python }` is the shipped implementation. It expects
  `code` to be `{"kind":"python-source/1","source":"<module text>"}` and runs each attempt
  as `<python> -I -m flow_sdk._local_worker` with the existing version 1 request
  `{"version":1,"source":...,"task":<task key>,"inputs":{<parameter>:<value>}}` and reply
  (`succeeded` + `value`, `failed`, `retryable`), plus the optional report line. The task
  key is the function name. Nothing new was added to the Python side.

## Values (inline only in this stage)

A task has output slots (`TaskSpec.outputs`). An output value is the bytes the program
returned for the slot, stored inline under the slot's declared codec contract; the worker
fills in the contract from the plan and never inspects the bytes. `PythonSource` uses one
slot, `return`, whose bytes are the compact JSON of the scalar reply value.

For each edge the body receives an `InputValue`. A data edge whose predecessor succeeded
carries that predecessor's output bytes for the edge's slot. An **optional** data edge
whose predecessor did not succeed carries `None`, and `PythonSource` passes Python `None`
(D6). A required data edge without a value fails the attempt before the body with class
`input_unavailable` and `body_started = No`; the validator is expected to have refused
such a plan. Control edges carry no value and are not passed to the function.

## Outcome and failure classes

`Outcome::Succeeded { outputs }` or `Outcome::Failed { class, body_started, message }`.
The class is what the task's retry policy classifies. Classes the worker itself produces:

| Class | When | `body_started` |
| --- | --- | --- |
| `task` | the body raised or returned an unsupported value (child `failed`) | Yes |
| `retryable` | the body asked for a retry (child `retryable`) | Yes |
| `timeout` | the per-attempt timeout elapsed; the process group was killed | Yes |
| `deadline` | the absolute deadline is about to pass; killed 200 ms before it so the failure is recorded under a live lease | Yes |
| `child_protocol` | the child exited without a well-formed reply | Unknown |
| `input_unavailable`, `program_unavailable`, `launch` | the body never started | No |

A body stopped because its lease was lost (the fence is stale: cancellation, expiry
recovery by another worker, a new incarnation) is never completed; the engine already
settled that invocation. A body stopped by `stop`/`deadline` of the call is abandoned the
same way a killed worker abandons it: its lease runs out and the loss policy decides.

## Leases, deadlines, cancellation

- One renewal mechanism: the coordinator renews every running attempt at a third of the
  lease. A renewal answered `Stale` sets the attempt's stop reason to `LeaseLost`; so does
  a lease the worker could not renew in time (it stops before the lease ends by its own
  clock). A long task keeps its lease for as long as the worker lives.
- `flow cancel` is `Engine::cancel`/`cancel_run` from any process. The worker observes it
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

## Tests

`tests/exec_cases/` holds the backend-independent cases; `tests/exec_memory.rs`,
`tests/exec_sqlite.rs` and `tests/exec_postgres.rs` (ignored, docker `postgres:16.4`,
registered in `tools/native_postgres_cases.py`) run them. The killed-worker case on SQLite
and PostgreSQL kills a real worker process.
