> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native startup observations — LF-T053 development slice

`rflow help`, `rflow --help`, `rflow version` and `rflow --version` dispatch through
`crates/flow-cli/src/bootstrap.rs`: constant native text, no workspace/config
resolver, Python worker, cloud-client or pool construction. Other commands retain
their existing dispatch. This does not implement cloud support or workflow CLI
execution.

```sh
CARGO_HOME="$PWD/.cargo-home" cargo build --locked --offline -p flow-cli
target/debug/rflow version --json --startup-observation
target/debug/rflow version --json --startup-observation --no-startup-timing
```

The optional observation appears under the ordinary terminal CommandResult's
`data.startup_observation`; stdout remains one JSON envelope. These flags require
help/version and `--json`, with no duplicates. `--no-startup-timing` requires the
observation flag. Invalid combinations reject before workspace command execution.

## Fields and finite accounting

Observation schema version is 1; scope is `HELP_VERSION_DISPATCH_ONLY`.
`operation_counters` has fixed names, decimal-string u64 counts and no dynamic
labels or event queue: dispatches, workspace_opens, python_starts, network_calls,
cloud_clients, async_pools, blocking_pools, essential_records and essential_bytes.
It also reports failed, storage_bytes and essential_limit_bytes. Current host
storage is 88 bytes, independent of operation count. No observer thread is started.

`OperationCounters` uses checked arithmetic. Overflow/essential-capacity failure
is sticky and explicit, never wraparound, saturation or silent disablement.
Essential record count and byte total can change only through atomic
`record_essential`; generic increments cannot bypass admission. A zero essential
budget is refused. Turning off optional timing leaves essential accounting active.

These constant help/version terminal responses use an internal **candidate**
16,384-byte bound. It is not a B02-approved general operational profile or a
performance target. Essential bytes count the primary terminal response including
its newline, before optional diagnostic augmentation; optional data plus primary
output must also fit that bound. Failure returns RESOURCE_LIMIT instead of
dropping evidence. A real closed-stdout-pipe control verifies IO exit 10 rather
than silent success. This is terminal response accounting, not durable metadata
or general execution evidence logging.

`elapsed_ns` is a decimal string or null. Its scope is exactly
`POST_ARGUMENT_PARSE_THROUGH_PRIMARY_RESPONSE_CONSTRUCTION`, excluding loader,
argument parsing, observation serialization and final output/exit. It must not be
called end-to-end startup latency. With `--no-startup-timing`, timing_enabled is
false and elapsed_ns is null. The baseline without diagnostic output remains
available and still accounts for its essential response.

## Observations and evidence limits

The counters identify their source as
`INSTRUMENTED_DISPATCH_NOT_OS_SYSCALL_OBSERVATION`. Help/version's isolated constant
path has no heavy-operation call sites. These zero counters do not establish
independent absence of every syscall/process/thread or constructor, and do not
cover other commands. Future relevant call sites must be instrumented before
extending this scope.

An independent [Linux own-child syscall lane](../../benchmarks/startup/README.md)
now observes all 16 help/version modes and real negative controls, including
parent-loss cleanup. Its header-bound ptrace records are separate from these
self-reported counters and from untraced latency samples. The observer never
approves a denied/unsupported trace or hides an attempted forbidden syscall.

`tools/tests/test_startup.py` executes actual fresh native processes with Python
absent from PATH, a self-referential workspace symlink and cloud credential/config
FIFO paths. Plain/JSON and timing-on/off paths retain all outputs and reaped direct
child outcomes. A separate explicitly labeled Python **harness negative control**
really blocks opening the FIFO and is killed/reaped; it is not a native-startup
sample. The current CLI has no cloud configuration resolver, and tripwire success
does not prove such a client works. Scratch cleanup is confined to the fixture's
TemporaryDirectory.

Parent wall observations include spawn/capture/wait overhead. CPU observations are
rounded differences of RUSAGE_CHILDREN accounting, not process-tree peak/integral
memory or raw per-child wait4 records. Cache regime is explicitly uncontrolled
filesystem cache with fresh processes, neither qualified cold nor warm. Retain
ordering and failures; no p95, speedup or release-budget result is inferred.

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_startup.py -v
CARGO_HOME="$PWD/.cargo-home" cargo test --locked --offline -p flow-runtime --test metrics
```

The initial named startup flag control failed on INVALID_ARGUMENTS and the
counter test could not import the missing metrics module. A later counter-control
failure exposed generic updates bypassing essential-record admission and was fixed.

`tools/record_startup_progress.py --out <new qualification/progress/LF-T053 directory>`
returns `4/BLOCKED` on the maintained checkout. The historical recipe at the
recorded cut builds fresh, retains CLI/counter-test binaries, four shared raw manifests,
ordered samples and full relevant checks. Progress JSON is a task-development
receipt, not a fabricated LF/VT qualification record for RP/PB IDs. Later LF
qualification records can reference these immutable raw bytes through the existing
evidence mechanism. Separate trace packets and the observer self-review are
retained by digest. PB-01 remains INCONCLUSIVE: the observed syscall lane is only
this local Linux x86-64 candidate, not general process-tree/host qualification;
controlled regimes, prospective B01 protocol, approved B02 targets and the full
LF-T008/LF-T042 workflow/install prerequisites remain open. strace/perf were not
found; the own-child observer uses prepared Python/ctypes without installing a
tracing package. Traced wall measurements are explicitly not latency samples.

The [untraced exploratory runner](../../benchmarks/startup/README.md#bounded-untraced-exploratory-runner)
now records per-child wait4 CPU, ordered modes, preparation/spawn/reap/EOF/cleanup
costs and read-only hardware/cache facts. It preserves failing/unattempted slots,
verifies essential response accounting and invalidates changed executable bytes.
Its native inner timer retains its smaller scope. These exploratory records do
not approve a numerical budget or make the full PB-01 procedure complete.

The internal CLI → existing runtime dependency edge changes the actual local lock
graph. Its successor 38-package inventory is
`qualification/candidates/native-startup/workspace-inventory.json`; earlier receipts
are historical and do not automatically qualify the new binary.
