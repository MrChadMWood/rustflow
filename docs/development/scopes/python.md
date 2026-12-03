# Python and authoring boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `python/flow_sdk; crates/flow-frontends; crates/flow-cli`.

For the opt-in local OpenLineage CLI and producer helper, see
[standard observation ingest and inspection](../openlineage-observation.md).

Provide readable ordinary Python/CLI/declarative authoring over the native model.
False/None returns succeed by default; declared checks interpret verdicts. Routine
IDs and acceptance are automatic. Multi-assets remain one task; per-input/output
selections can differ. Resources, I/O, typed config, sensors, schedules, definitions
and factories lower to the common lifecycle. Ordinary packages supply integrations;
there is no required provider registry or custom interpreter tree. Preserve clear
APIs, transactional declaration errors, useful diagnostics and secret hygiene.

### Ordinary object handoff: first implementation cut

Keep existing undecorated scalar returns inline. Use `@task(output_codec="json")`
for strict JSON-shaped Python values (string keys, lists, finite floats and
signed 64-bit integers, with no automatic coercion). Use `"pickle"` for
explicitly trusted protocol-5 Python data, or
`output_codec={"id": "custom", "version": 1, "module": "my_codec"}` for an
ordinary installed module exposing `encode(value, file, version)` and
`decode(file, version)`. Opt in to each general-Python decoder in trusted
source; no automatic fallback. An optional `max_bytes` in a codec declaration
overrides the 16 MiB default within 1 byte–64 MiB. Each attempt may stage up to
128 MiB of distinct predecessor objects, in addition to its output. Object
classes and codecs must be importable from ordinary installed packages, not from a dynamic
DAG namespace. This cut uses explicit codec selection and imports of these
packages inside task bodies; broader project loading remains open.

The wire normalizes each opted-in output to `id`, `version`, `max_bytes` and
optional `module`. The complete task-to-descriptor map is retained canonically
and its digest is the ordinary graph's output contract. The exact plan pins
the same map; inputs resolve the producing task from its accepted receipt,
never a current default. `ReturnValue::Artifact` records the accepted bytes,
not decoder meaning or logical asset coverage. Native gives the worker only
attempt-local file handles and bounded metadata. Inputs are verified and sealed
before decoding; output scratch is not the CAS. The runner writes and verifies
durable bytes before native acceptance. Inspection reads only retained metadata.
The ordinary runner resolves predecessor receipts, exchanges with the worker,
and finalizes each attempt once through the common lifecycle. Inline values,
legacy bounded bytes and managed files are adapted at the transport and storage
boundaries. The legacy bytes adapter remains until its installed uses can be
covered by this mechanism; it does not define a second object lifecycle.

First cut: unconfigured ordinary Python SQLite `run`/exact `resume` with an
explicit private `--artifact-root`. `--workers 1 --max-attempts 1` lets the
runner stop cleanly after one claimed attempt, then exact `resume` continues
pending work without recreating a producer. Verify structured and packaged object
handoff above the control-frame ceiling, accepted-input reuse after restart,
size and stage failures and passive inspection. Known decode, input read,
encode, size-limit and output write failures are fixed failure codes, not safe
retries. An exact `RetryTask` from an opted-in body uses the existing native
ordinary retry authority with the same retained codec plan; acceptance and
unknown outcomes retain the same fences and holds. Linked JSON rerun does not
support retry declarations. Shared or configured access, checkpoints, deadlines,
named outputs, YAML choices, required scientific fixture qualification, and
resource/asset composition remain release obligations, not implied support.

### Named ordinary returns: SDK authoring boundary (R32-M4-02)

The graph SDK can already construct a Definition with two required JSON
slots and bind one exact slot to a consumer keyword. This example is for
Definition construction:

```python
from flow_sdk import DAG, Output, task

@task(outputs={"right": Output(codec="json"), "left": Output(codec="json")})
def producer():
    return {"left": False, "right": 20}

@task
def consumer(payload):
    return payload + 22

with DAG("named_example") as workflow:
    consumer(payload=producer()["right"])
```

`definition_from_module` records `left` and `right` as separate required
`json` v1 declarations and emits both the `payload` binding and the DATA
edge `producer.right -> consumer.payload`. Selecting `left` changes the
binding and edge without changing the slot declarations; `result` is
undeclared on `producer`. The Definition records the actual module and
`.__wrapped__` selectors with the construction context's source and
environment identities. These fields describe the selected implementation;
the trusted builder must authenticate the context and implementation before
binding native invocations.

`flow_core::ordinary_named::lower_definition` checks the existing Definition
envelope and content ID after SDK construction. It uses the shared Definition
graph validator to join the binding, DATA edge and declared port. It accepts
one flat no-input producer with two required named JSON slots and one in-plan
consumer with one unmapped keyword binding and the SDK's default `result`
declaration. Both task paths match their declared top-level `.__wrapped__`
selectors, with the same module, source and environment and required-success
control. The lowering refuses other output shapes, mapped inputs and richer
declarations such as assets and checks.

The in-memory `NamedPlan` keeps the Definition ID and declared implementation
selectors, a sorted producer slot map and the exact `(producer, selected_slot,
consumer, parameter)`. Each entry is the existing `ObjectCodec`
(`id: json`, `version: 1`, `max_bytes: 16777216`, no module). The ordinary
default applies per slot: graph `Output` has no per-slot JSON byte-limit
field. The consumer's required managed `result` selects the same ordinary
JSON codec as a single return. That selection is separate from the native
output-contract digest for its executable invocation. During execution,
encode the complete producer mapping slot by slot and the consumer return
as one JSON value. The workspace SDK's tagged JSON Result records are not
ordinary object bytes.

At the builder seam, take both declarations and the exact edge from one
checked Definition. Pin the executable source, selectors, environment,
sorted slot descriptors and selected edge in the executable revision
preimage before deriving native invocation IDs. Follow the ordering used by
the [private named graph](../named-executable-origin.md#private-execution-boundary):
construct the `NamedReturnContract` under the native
`TaskOwner("definition:<executable revision>", "producer")`, use its digest
as the producer's `Invocation.output_contract`, and build `LocalNamedInput`
from the producer invocation, that contract, `right` and `payload`. Its
digest pins the consumer's `Invocation.inputs`; the required-success
predecessor alone carries no slot identity. At claim the exact original
producer receipt and complete named bundle supply the selected codec and
artifact reference. Both required slots must accept together; the consumer
receives JSON `20`, with expected result `42`. Neither planned bindings nor
ordinary named acceptance provide asset coverage.

`Snapshot::read_constructed_named_plan` reads a committed construction at
its exact commit cut. The caller supplies its construction ID and request
digest and the Definition-owned named output and input ports. The read
matches both ports against the lowered Definition and verifies the original
compile-approval record, retained source capture and environment through the
existing construction readers. It returns both `rustflow_captured.*.__wrapped__`
selections, the `NamedPlan` (including the managed consumer codec), the
captured bytes, and the `builtin:flow_sdk/bundle-v1` digest and size pinned
by the environment. Its scope is a single Python capture, with the plain
`PYTHON_AST_V1` construction fingerprint, on an active workspace. The
original cut is a workspace construction sequence; it says nothing about
native receipt visibility.

The `trusted_builder` fixture compiles and commits each SDK variant. A
separate `named-plan` process reads its proof after deletion of the original
file and again after a writer generation rollover. Wrong cuts, a sibling
slot, stale provenance and modified retained bytes refuse. The exact edge
still returns `PORT_EXECUTABLE_ENVIRONMENT_MISMATCH` from the existing
import-free `read_constructed_named_consumer` reader. The new read proves
retained construction identity, without loading the SDK bundle, checking a
worker or granting task admission.

The same fixture also exercises a check before invocation. The fixture
compares the retained SDK digest and size to the native shipped package, and
checks the reviewed interpreter selection against the retained environment.
An isolated CPython process receives the sealed SDK via the existing
receiver, compares its actual executable and `SOABI`, and reuses the task
worker's captured-source, fingerprint and callable-origin checks. With the
verified SDK installed in worker mode, both decorated wrappers resolve to
the retained source; their declarations have the exact producer slot set
and consumer keyword. The trusted fixture module's declarations are
evaluated, and a test hook fails on any task body call. Changed source,
SDK digest/size, interpreter image and ABI refuse before the module is
evaluated. This proves compatibility of the reviewed local fixture only;
the probe does not receive or simulate `EXECUTE_PERMISSION`.

The `trusted_builder` example also has a `named-native-plan` probe. It
derives the two invocation IDs from one authenticated construction, with
the source snapshot, SDK digest/size, interpreter identity and ABI, both
decorated roles, output codecs and the exact slot edge in the preimage.
It prepares the producer's `NamedReturnContract`, the consumer's
`LocalNamedInput` digest, and a one-entry `ObjectPlan` for the requested
managed consumer result. The preimage labels a fixture projection; it is
not a retained native format or an execution frame.

The probe submits that exact pair using `submit_local_named_dependency`
in a fresh private SQLite database. The writer refuses the consumer
contract before installing either invocation; an identical resubmission
and ordinary claims still create no attempt. The existing origin-backed
named route is unavailable for a separate reason: `NamedOriginSubmission`
requires `RegisteredPortOrigin`, an asset-backed workspace admission,
and `named_identity` rederives its import-free declaration and inline
consumer contract. Neither is evidence for the SDK construction.

Executable integration needs the following shared decisions:

1. **SDK executable compatibility.** The private environment predicate is
   for an import-free body. The real construction pins the SDK bundle plus
   trusted builder files and a reviewed CPython environment; a major/minor
   tuple alone does not bind the SDK that interprets these declarations.
   A bounded decorated route needs a native selection for the exact SDK
   bundle and a declared portable CPython/ABI compatibility rule, with
   construction-only dependencies distinguished from execution requirements.
   Keep the existing execution gate: a native attempt must authorize the
   exact retained pair and its loader inputs before importing project code.
   `TaskSession` emits the worker's typed `EXECUTE_PERMISSION` from a
   consumed workspace `TaskExecutionPermit`. In particular its permit ID,
   Definition, plan, environment and bound input values are checked against
   the prepared worker message. A native SQLite `Admission` supplies a
   fence and native predecessor evidence, but no `TaskExecutionPermit`.
   The shared handoff must admit a native-backed variant of that typed
   permission from the exact live attempt and the retained graph, and bind
   it to the prepared worker and single exchange before the loader imports
   the project. Neither construction trust nor a renamed fence supplies
   that handoff. Keep the existing lease-loss policy: an interrupted or
   unknown exchange supplies no second permission to import. The private
   import-free worker remains a separate supported fixture.
2. **Executable plan and completion.** Today's `wire::Plan` carries one codec
   per task and producer task names as inputs. `Graph::build` needs the full
   edge and both producer slot descriptors in its revision preimage. The
   consumer also needs its managed result codec pinned there: its existing
   named-input fence (`LocalNamedInput`) requires the inline scalar output
   contract. Conversely, the ordinary single-object path uses an `ObjectPlan`
   digest shared by all its invocations, which cannot replace the producer's
   `NamedReturnContract` digest. Compose the exact named-input check with
   ordinary single-result verification and acceptance at the same native
   attempt fence, retaining the consumer codec for exact replay. The example
   body returning `42` does not imply an inline contract.

Ordinary YAML admits `{task: producer, output: result}` and projects it to
a task-only binding. It rejects a producer `outputs` field and a named
`output: right`. Its Python lowering accepts only unadorned functions.
YAML parity needs the existing parser and projection to preserve both
per-slot codec declarations and the slot-qualified binding into the same
checked ordinary plan.

The focused tests exercise real SDK construction and the checked planner
lowering without dispatch:

```sh
python3 -B tools/project.py test-tools --module test_named_output_authoring.py
cargo test --offline --locked -p flow-core --test ordinary_named -- --ignored
RF_NAMED_PLAN_PYTHON=/absolute/path/to/reviewed/python TMPDIR=/tmp/opencode \
  CARGO_BUILD_JOBS=2 python3 -B tools/project.py test-tools --module test_named_plan_construction.py
```

The construction probe needs the interpreter from
[`python-builder-interpreter.json`](../../../contracts/python-builder-interpreter.json)
and a private workspace on the retained builder profile's filesystem. It
checks both sibling selections from separately compiled Definitions. This
is evidence for the authoring/planning part of the named R32-A adjustment;
installed execution and R32-S06 atomic acceptance and metadata replay are
separate checks.

### Local preview deployment recovery

Use `flow recovery-status --db PATH` to read the current deployment, then
`flow recovery-deactivate --db PATH --expect-incarnation ID` to fence its
metadata. Deactivation does not physically stop a running task body or fence
an independently writable copy.

For SQLite, `flow recovery-copy --db PATH --target-db FRESH --expect-incarnation
ID` takes an inactive source and leaves the target inactive. Use
`flow recovery-validate --db FRESH --expect-incarnation ID` to verify the
inactive target and `flow recovery-activate --db FRESH --expect-incarnation ID`
to activate it deliberately under a fresh incarnation. Copy, validation and
activation accept `--artifact-root ABS` to verify retained local artifact
references; copying the database does not copy artifact bytes. For PostgreSQL,
use `--postgres` instead of `--db PATH`, with the trusted local
`RUSTFLOW_POSTGRES_DSN` configuration. `recovery-copy` is SQLite-only.

The matching SDK functions are `recovery_status`, `recovery_deactivate`,
`recovery_copy`, `recovery_validate` and `recovery_activate` in `flow_sdk.local`.
They return the same version-1 report as the CLI: `version`, `namespace`,
`incarnation` and `active`. Status can show either active state; successful
deactivation, copy and validation report inactive, while activation reports the
fresh active incarnation. An unusable mutation acknowledgement does not prove
non-commit. Inspect status on the affected database (the target for copy) before
taking further action. Neither the CLI nor the SDK automatically retries.

### Inbox reconciliation

On Linux, the Python SDK calls the installed `flow` executable to reach the
[one-request inbox service](runtime.md#sqlite-materialization-inbox-destination).
It sends only the exact hold selector, never a receipt, actor, or database path.
The service derives authority from the authenticated session and verifies the
original delivery before resolving the hold.

```python
from flow_sdk import (
    InboxHoldSelector, ReconciliationUnknown,
    inbox_reconciliation_history, reconcile_inbox,
)

selector = InboxHoldSelector(namespace, incarnation, run, revision, task,
                             attempt, int(hold_generation))
try:
    reconcile_inbox(socket_path, server_uid, selector)
except ReconciliationUnknown:
    # Use an authorized read-only view of the native database.
    record = inbox_reconciliation_history(native_db, run, revision, task)
    # Check the retained authority and original attempt/generation. None is
    # not proof that no decision committed, and is not authorization to retry.
```

Both functions accept an optional `native_executable` path. Use only a trusted
installation. A definitive service refusal raises `NativeCommandError`.
Transport failures after possible submission, timeouts, and unusable mutation
responses raise `ReconciliationUnknown`; the SDK does not resubmit. History is
a separate read-only call and does not provide mutation or repeat authority.

### Assessed inbox stop

Call `stop_and_release_inbox(stop_socket, server_uid, selector)` with the same
`InboxHoldSelector` type but the [separately authorized stop endpoint](runtime.md#assessed-inbox-stop-and-exclusion-release).
Success means exclusion was released, not that the executor never started or
that another attempt is permitted. `InboxDeliveryWon` leaves the hold in place
for separate reconciliation. For `InboxReleaseUnknown`, use
`inbox_release_history(native_db, run, revision, task)` and compare the recorded
authority, attempt and generation. Missing history does not establish that the
inbox stop failed. The SDK never automatically resubmits or switches actions.

### Sealing a dispatch gate

On Linux, call `seal_non_start(seal_socket, server_uid, selector)` with an
`InboxHoldSelector` and the [dedicated seal endpoint](runtime.md#non-start-seal-authorization).
On `DispatchSealUnknown`, use `dispatch_seal_history(native_db, run, revision, task)`
through an authorized SQLite read path and compare the retained authority and
original hold. Neither an absent audit nor an ambiguous response justifies an
automatic retry. A committed seal leaves exclusion and repeat eligibility unchanged.

### Recording non-start replacement eligibility

On Linux with SQLite, use the separately provisioned
[eligibility endpoint](runtime.md#non-start-replacement-decision-authorization).
The SDK sends only the selector. The service supplies and checks the full grant.

```python
from flow_sdk import (
    EligibilityUnknown, NonStartEligibilitySelector,
    non_start_eligibility_history, record_non_start_eligibility,
)

# original_hold is an InboxHoldSelector for the exact sealed attempt.
selector = NonStartEligibilitySelector(
    original_hold, replacement_run, replacement_revision, replacement_task,
)
try:
    record_non_start_eligibility(socket_path, server_uid, selector)
except EligibilityUnknown:
    record = non_start_eligibility_history(
        native_db, original_hold.run, original_hold.revision, original_hold.task,
    )
    # Compare authority, attempt, hold generation, and the named replacement.
    # A missing record is not authorization to retry.
```

Success acknowledges either a newly recorded decision or an exact retained
decision. It does not transfer exclusion or grant dispatch authority. History
requires a separate authorized read path and does not report claimability.
The SDK never retries recording or reads history automatically.

### Recording and inspecting deliberate repeat

On Linux with SQLite, use the [separate repeat audit endpoint](runtime.md#deliberate-repeat-operator-grant).
The SDK sends only the exact selector; the server-owned grant supplies the
explicit acceptance of possible overlap and duplicate effects.

```python
from flow_sdk import (
    DeliberateRepeatSelector, DeliberateRepeatUnknown,
    deliberate_repeat_history, record_deliberate_repeat,
)

# original_hold is the InboxHoldSelector for the exact held attempt.
selector = DeliberateRepeatSelector(
    original_hold, replacement_run, replacement_revision, replacement_task,
)
try:
    record_deliberate_repeat(socket_path, server_uid, selector)
except DeliberateRepeatUnknown:
    record = deliberate_repeat_history(
        native_db, original_hold.run, original_hold.revision, original_hold.task,
    )
    # Compare the retained authority, hold, and replacement. Do not retry automatically.
```

Success acknowledges a new or retained audit, not a permit. The SDK does not
retry or read history automatically; a missing audit does not authorize retry.

```python
from flow_sdk import deliberate_repeat_history

record = deliberate_repeat_history(native_db, original_run, original_revision, original_task)
```

Supply an authorized SQLite database path and the **original** invocation, not
the replacement. The SDK calls the trusted `flow recovery deliberate-repeat`
read path (`native_executable` can select a specific installation). It returns
the retained record, including the original hold, the operator and reason, the
named replacement, and the explicit acknowledgment of possible overlap and
duplicate effects. `None` means no retained decision was found for that selector;
read failures are not reported as `None`.

The record is historical, not a claimability check or proof that the original
operation stopped. The read does not record a decision, release exclusion, or
authorize or dispatch a replacement.

### Recording and reading write-once recovery audits

On Linux with SQLite, `reconcile_combined_consumption` sends the exact original
hold selector to a deployment-owned private Unix socket. The server, not the
SDK, supplies the grant, original-output provenance, and inbox evidence. A
confirmation (`None` on return) does not grant dispatch or repeat authority.
If the call raises `CombinedReconciliationUnknown`, inspect
`combined_reconciliation_history` by original invocation and compare the
retained deployment, attempt, and hold generation. A history miss does not
prove non-commit. Do not retry automatically.

On Linux with SQLite, `record_once_recovery` sends only the exact hold and
replacement selector to the [one-shot audit endpoint](runtime.md#recording-a-write-once-recovery-audit).
The private grant supplies the action, actor, reason, full scopes, and the
retained non-start seal or explicit repeat-risk acceptance.

```python
from flow_sdk import OnceRecoverySelector, OnceRecoveryUnknown, once_recovery_history, record_once_recovery

# original_hold is an InboxHoldSelector identifying the original attempt.
selector = OnceRecoverySelector(original_hold, replacement_run, replacement_revision, replacement_task)
try:
    retained = record_once_recovery(socket_path, server_uid, selector)
except OnceRecoveryUnknown:
    audit = once_recovery_history(native_db, original_hold.run, original_hold.revision, original_hold.task)
    # Compare the authority, original attempt and hold generation, and named replacement.
```

The return value is `False` for a fresh audit and `True` for exact retention.
Both are acknowledgments, not permission to reserve or dispatch a replacement.
A lost or malformed reply does not establish non-commit. The SDK never
retries or reads history automatically; even a confirmed history miss is not
permission to retry.

`once_recovery_history(native_db, run, revision, task)` reads the retained
SQLite audit by the **original** invocation. It returns the exact original
hold, named replacement, operator decision, and either the linked non-start
seal or the explicit acknowledgment of possible overlap and duplicate effects.
Only a confirmed miss returns `None`; read failures and malformed replies
raise. The audit can remain visible after use. This lookup is passive: it
neither checks a live hold nor authorizes a retry.

### Reading combined reconciliation history

`combined_reconciliation_history(native_db, run, revision, task)` reads one
retained Linux SQLite audit by its original invocation through the read-only
CLI. It returns the original hold and write scopes, decision authority, both
evidence halves, and the recorded digests and generations. A confirmed miss
returns `None`; read errors and malformed responses raise. The SDK checks the
response shape and exact selector but does not verify destination finality or
read artifact bytes. This lookup does not replay a decision or grant retry
authority.

### Discovering live recovery holds

Use `list_recovery_holds` to scan live SQLite reservations in generation order.
`limit` bounds reservations scanned per call (1–256), not the number of holds.
An active reservation counts toward `scanned` but does not appear in `holds`.
Continue with the decimal-string `next`, even after an empty page, and stop
only when `next` is `None`. Start without `after` for a fresh sweep: the cursor
is neither a snapshot across calls nor a change watermark.

```python
from flow_sdk import inspect_recovery_hold, list_recovery_holds

after = None
while True:
    page = list_recovery_holds(native_db, limit=64, after=after)
    for summary in page["holds"]:
        details = inspect_recovery_hold(native_db, **summary["invocation"])
        if details is not None:
            # Use the freshly inspected summary, namespace, and complete scopes.
            print(details)
    after = page["next"]
    if after is None:
        break
```

Inspection matches the exact run, revision, and task. It reads the current
hold, which may have changed or disappeared since listing. `None` is a
confirmed miss; read failures and invalid native responses raise instead.
Both calls are read-only. Neither gives dispatch authority, proves a prior
operation stopped, nor substitutes for historical audit reads.

### Recording and inspecting keep-held and abandon decisions

On Linux with SQLite, use the separately provisioned
[held-resolution endpoint](runtime.md#held-resolution-operator-grant).
The SDK sends one exact `InboxHoldSelector`; the endpoint's grant, not the
selector, chooses the action and supplies the actor, reason, and full scopes.

```python
from flow_sdk import HeldResolutionUnknown, held_resolution_history, record_held_resolution

try:
    record_held_resolution(socket_path, server_uid, selector)
except HeldResolutionUnknown:
    audits = held_resolution_history(native_db, selector.run, selector.revision, selector.task)
    # Compare the retained decision to the grant; do not automatically retry.
```

Success acknowledges a new or exact retained audit. Neither action releases
exclusion or grants dispatch authority. The SDK does not automatically retry
or read history, and a missing audit is not permission to retry.

```python
from flow_sdk import held_resolution_history

audits = held_resolution_history(native_db, original_run, original_revision, original_task)
```

Supply an authorized SQLite database path and the **original** invocation.
The SDK calls the trusted `flow recovery held-resolutions` read path; use
`native_executable` to select a specific installation. It returns at most two
records, in audit generation order: `keep_held`, `abandon`, or both. Neither
action releases exclusion; `abandon` also blocks replacement for that hold.
Each record includes the recorded authority, actor, reason, and hold details
(original attempt and exact write scopes). `audit_generation` orders the decisions;
`hold.summary.generation` identifies the original reservation. Both are strings.

An empty list means no audits were found for that invocation. Read failures
raise `NativeCommandError`; an unusable response raises `ValueError`. The SDK
history call does not record either action or change exclusion. History is not permission
to execute or repeat, a check of current claimability, or proof that the prior
operation physically stopped.
