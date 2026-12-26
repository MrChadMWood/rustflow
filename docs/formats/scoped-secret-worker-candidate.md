> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Scoped ephemeral secret worker candidate

LF-T009 component; D03.3/D04/D12/D15, CFG-1, LF-SEC-004 and partial
VT-SEC-004 / VT-PLN-016. Linux prepared fresh-worker candidate, not task exit
or external-effect/provider qualification.

## Declaration and explicit grant

```python
from rflow import DAG, task, secret_ref

@task
def consume(credential):
    # The handle has a safe repr and explicit reveal_text(). Use credentials
    # only with the intended trusted boundary; return None in this candidate.
    assert credential.reveal_text()

with DAG("scoped") as workflow:
    consume(secret_ref("credential", "account-a"))
```

The existing prepared SOURCE command accepts a repeatable run-only option:
`--secret-env REFERENCE_ID CAPABILITY_SCOPE ENVIRONMENT_VARIABLE_NAME`.
It names an operator-provided native-process environment entry. Credential
contents are never an argv argument. No environment manager is invoked. Missing,
empty or non-UTF-8 contents refuse as `SECRET_UNAVAILABLE`; total resolved UTF-8
bytes must fit the selected profile's existing `redaction_state_bytes` limit.
Duplicate reference/scope grants and malformed environment names refuse.

CLI grants are parsed into nonserializable `EnvironmentGrants`. Metadata is
reference, requested scope and environment **name**, sorted for command identity.
The SOURCE intent retains that metadata; a changed grant with the same intent
collides. `execute_with_grants` checks actual capability metadata against the
command before execution. Default runtime APIs authorize no credentials.
Unrequested grants are never read; a grant matches both reference and scope.

An operator-supplied scope is an authorization label, **not an observed account**.
This environment-backed resolver does not establish destination/account/version
equivalence. Tasks remain OPAQUE_NONCACHEABLE. No automatic effects, retries,
reconciliation, credential rotation identity or reuse eligibility is added.

## Native authority and transport

Compilation and passive review retain typed secret reference/scope declarations.
They never resolve credentials into canonical `input_bindings`. Native admission
retains `secret_bindings` metadata separately. Before granting, the existing
nonserializable task permit reconstructs reference metadata and all other inputs
from the immutable Definition and real fenced binding. Missing grants refuse
before workflow admission; unavailable contents refuse before worker import/body.

Only after `TaskExecutionPermit::authorize` consumes actual owner/process-bound
authority does runtime read selected environment entries. The worker receives
the matching typed `EXECUTE_PERMISSION` first, followed by exactly one private
`SECRET_INPUTS` data frame. That frame binds the complete native channel/run/
attempt/segment/task/owner tuple, committed permit ID and exact reference map.
Its UTF-8 contents use bounded JSON serialization without identity normalization,
content hashes, Value tags or durable audit. It shares the existing frame,
partial-buffer, aggregate and deadline budgets; there is no oversized-frame path.
`schemas/secret-input-frame.schema.json` describes this private candidate lane,
not a new durable record or authoritative worker message.

Worker executor is still environment/native-digest-bound and loaded only after
permission. It verifies all frame bindings before project import and creates
per-argument handles. Builder and worker environments are explicitly cleared;
the named credential is not inherited. Source-free terminal replay and passive
inspection require no live credential and never reread it.

## Output, logs and lifetime

### Opt-in ordinary CLI reporting

Add `--task-logs` to an ordinary `rflow run SOURCE ...` invocation to receive
bounded transient task-log NDJSON on stderr **after native execution and Store
teardown**. It is run-only, may appear once, and does not change command identity,
stdout JSON, native outcomes or stored records. Omit it for the original behavior.
`compile` rejects the flag. `inspect --task-logs` is the separately selected passive
retained-diagnostic view described below; it never executes a task.

Each `TASK_LOG` has the native task `command_id` (join to the workflow task in
stdout), `coverage: THIS_INVOCATION`, `log_hex`, a closed `log_policy` and available
native raw/redacted/discarded counters. Decode `log_hex` as binary; NUL-masked
literal bytes and arbitrary UTF-8/terminal controls are not rendered as terminal
text. For example, parse stderr lines as JSON, select `kind == "TASK_LOG"`, then
use `bytes.fromhex(entry["log_hex"])` to inspect harmless context safely. Logs are
merged stdout/stderr, not a timestamped or channel-preserving stream.

`SECRET_TASK_LOGS_LITERAL_REDACTED` covers only the actual task's known credential
literals, not transformed/undeclared secrets. `SECRET_TASK_LOGS_DROPPED` retains
the native suppression/fallback policy. `RAW_BOUNDED_NO_CREDENTIAL_PATTERNS` means
no credential literal patterns were applied; it is not a promise of secret-free
ordinary output. Builder/startup/provider suppression is unchanged. Only completed
native process results are reported, including semantic failed tasks; incomplete
protocol/timeout/resource-error raw tails are never guessed or exposed. Earlier
completed task logs remain available if a later task causes execution to error.

The invocation retains at most `min(log_memory_bytes, query_bytes)` encoded report
bytes including entry metadata and newlines, with one allocation admitted before
growth. Entries that do not fit are dropped whole, not retained in an unbounded
queue. Optional allocation failure disables retention without refusing execution.
A fixed terminal summary (under 512 bytes, outside the retained-entry budget)
reports observed tasks, dropped entries/decoded log bytes and `truncated`. Native
raw per-task limits still apply independently. All reports cover only newly
observed completions in this invocation, never the full resumed history.
`TRANSIENT_TASK_LOGS_UNAVAILABLE` with `REPLAY_OR_NO_NEW_WORK` means there were no
new native completions, including source-free/credential-free terminal replay.
Silent newly completed tasks still have empty payload entries.

No stderr IO runs in the capture loop or holds the native writer/workers. Final
delivery has ordinary CLI external-output/backpressure behavior after execution;
delivery failure is best effort and cannot reclassify committed outcomes. This
is a transient consumer contribution, not LF-T035/Q28 durable spool, full-disk,
live delivery, backpressure or release qualification.

### Explicit optional retention and passive retrieval

Instead of `--task-logs`, select `rflow run SOURCE ... --retain-task-logs --json`.
The native fenced Store publishes immutable safe completed-task segments after
native commit/quiescence, **before the next workflow scheduling step**. Earlier
successfully published segments survive a controller crash during later work.
The flags are mutually exclusive, single-use,
run-only for retention, and grant no credentials/result policy. Neither is part of
canonical SOURCE arguments or identity. Native stdout/outcomes and error priority
remain unchanged. Optional retention status is best-effort stderr after Store
teardown: `TASK_LOGS_RETAINED`, `TASK_LOGS_SPOOL_FULL`,
`TASK_LOGS_EXISTING_REPORT_PRESERVED`, `TASK_LOGS_CAPTURE_FULL`, or
`TASK_LOGS_RETENTION_UNAVAILABLE`, with fixed observer/loss/failure counters and
partial coverage. No per-task status history grows. No new completions means
`TASK_LOGS_NO_NEW_COMPLETIONS`, not an empty replacement. Terminal replay
says `TASK_LOGS_REPLAY_UNCHANGED` and never touches an earlier report.

After exit, without author source, Python/PATH, credential grants or environment:

```text
rflow inspect --workspace DIR --intent command:r128:HEX --profile PROFILE \
  --candidate-profile --task-logs --json
```

This uses the ordinary passive Snapshot, never Store/writer acquisition. JSON
contains optional association metadata and bounded `TASK_LOG` entry/summary pairs
in native completion order. Coverage is `RETAINED_COMPLETED_TASK_SEGMENTS_ONLY`,
never live, exhaustive or whole-invocation-complete. Payloads remain hex, never terminal-decoded. A missing report
says `TASK_LOGS_NOT_RETAINED`; malformed/torn/digest-mismatched content refuses as
`CORRUPT_TASK_LOGS`. Unsafe paths, unsupported directory contents, changed snapshot
files and capacity failures are explicit errors, never reconstructed logs.

The optional artifact grammar and limits are in
[optional-task-logs-v2.md](optional-task-logs-v2.md), with unchanged readable legacy
[v1 reports](optional-task-logs-v1.md). Both versions share one workspace byte/file
allowance. Native commit and optional publication are not atomic: a crash between
them can lose that task's diagnostics, but not its native completion. Existing lf/1 record and lf/2
workspace/semantic manifests are unchanged. This is a partial LF-T035 contribution,
not essential-fact, per-attempt spool, Q28/browser/profiling or release qualification.
Passive inspection preserves durable application state: DB/WAL contents, native
tables/generation/sequence/intent data, retained reports and other durable files.
SQLite read-only bookkeeping may change `metadata.sqlite-shm` coordination bytes
or timestamps inside the approved workspace (TDD D07.1); this is not application
mutation. The held-open withheld-writer fixture checks DB/WAL bytes, native tables
and report/other durable file bytes and mtimes exactly, recording SHM changes
separately. No writer acquisition, execution, WAL bypass or SQLite mode change is
needed for this passive view.

This finite candidate supports only decorated json/v1 tasks with a **null**
managed result. Managed file outputs refuse before task admission. SDK rejects
non-null returns before Value encoding; independently, native runtime checks the
exact null-success or empty-failure payload **before any completion digest**.
The negative control modifies SDK output construction and confirms native refusal
without a task completion. This is a restricted supported output shape, not
general detection of arbitrary secret transformations.

Managed stdout/stderr starts suppressed before negotiation. After actual native
permission and ordinary-task credential resolution, bounded literal masking can
retain harmless diagnostic context in the existing native execution API's
`process_result.log_hex` (for example `LocalTaskCompletion::commit_outputs`). Decode
that hex as binary: each byte belonging to any known literal is replaced by NUL,
including overlapping matches, split reads and the EOF tail. Environment-backed
credentials cannot contain NUL, so replacement cannot create another literal.
This guarantee concerns decoded managed-log bytes, not arbitrary protocol field
names or deliberately encoded/transformed credentials. Trusted Python can
deliberately transform or exfiltrate private values; this is not an information-
flow guarantee. Restrictive and TrustedPythonV1 result checks remain separate.

The wrapper reports `SECRET_TASK_LOGS_LITERAL_REDACTED`, raw, retained, redacted
and discarded byte counts, and `log_truncated:false`. Masking preserves length;
the existing raw-input log cap still returns `RESOURCE_LIMIT` on a flood, with
owned finite shutdown rather than success/truncation. Pending raw tails are
cleared on abort/drop, never included in failure reports. Redaction shares the
private resolved owner without copying credential patterns. Its optional state
is admitted against `redaction_state_bytes`; if owner/ring/workspace capacities
do not fit, execution retains the old `SECRET_TASK_LOGS_DROPPED` policy and adds
`log_fallback_reason:REDACTION_STATE_CAPACITY`, without narrowing accepted secret
capacity. Startup, unresolved credentials and optional provider-driver logs stay
suppressed. These are transient native API diagnostics: the workflow CLI's final
receipt and passive replay do not retain the wrapper/logs. Durable spooling,
inspection, loss accounting and full LF-T035/Q28 remain unfinished.

Owned native secret and wire buffers have best-effort clearing on drop; worker
handle bytearrays are cleared in `finally` and processes must reach observed
quiescence. Python strings, allocator/compiler copies, original native environment,
swap, crash dumps and OS socket buffers are not proven erased. Fresh workers and
private transport do not sandbox hostile same-user code or prevent deliberate
task writes/exfiltration. These limits must accompany this candidate's claims.

## Verification and invalidation

`tools/tests/test_secret_worker.py` exercises an actual local socket witness,
scope/missing/oversize refusal, ambient-environment separation, native proposal
validation, native-consumer literal diagnostics/fallback/flood/abort, null-only results, exact decomposed UTF-8, passive
metadata, withheld permission and source/credential-free replay. Each scans
workspace files and command output for the random sentinel, SHA256, hex and
base64url forms without putting the sentinel in evidence or source. The socket
witness is closed and its thread joined even on failure.

The store schema digest, SDK/executor/environment/source and relevant command
bindings change intentionally. Older candidate workspaces reject with
`UNSUPPORTED_STORE_SCHEMA`; no migration or historical evidence reseal is added.
Use fresh source/lock/toolchain/profile/binary-bound progress evidence. Full
LF-T009, scheduled/partitioned context, schema defaults/constraints, layered
configuration consumption, provider effects, support and release remain open.
