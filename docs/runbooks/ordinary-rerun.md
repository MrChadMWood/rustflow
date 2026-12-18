# Rerun selected tasks in a fresh SQLite revision

Use the composed Linux CPython preview wheel with ordinary selected-rerun
support. Keep the original SQLite database and the **exact original source
bytes**. This operation creates a linked revision of the same logical run in
a separate, fresh SQLite file; it does not repair or resume the original run.

## Plan the selection

Suppose `flow run dag.py --db original.sqlite` left `A` succeeded, `B` failed,
`C` blocked, and independent `D` succeeded, with the dependency chain
`A → B → C`. Inspect the original, then name exactly the tasks you want to run:

```sh
flow inspect --db original.sqlite
flow rerun dag.py --from-db original.sqlite --task B --task C --dry-run
```

Dry-run reads the retained state and checks the source bytes without importing
the DAG, dispatching work, or creating a target. The JSON envelope has
`version: 1` and a `rerun` object with:

| Field | Meaning |
| --- | --- |
| `parent.namespace`, `parent.incarnation` | Identity of the original deployment |
| `parent_revision`, `revision` | Original and selected-rerun revisions |
| `selected` | Task names to execute |
| `reused` | Receipts by consumer and omitted producer; each has the exact accepted `commit` ID and `outcome` digest |

In this example `reused.B.A` names the original success of `A`. `C` has no
reused receipt for `B`: it needs the newly accepted `B` result from the target.
Selecting `C` alone without expansion is refused because omitted `B` has no
accepted success. By default, only the named tasks are selected. An omitted
prerequisite must have an exact compatible retained success; `False`, `None`,
and signed 64-bit integer results retain their types and values.

## Expand the selection explicitly

Use `--include-downstream` to add all transitive descendants of the named
tasks. Use `--include-upstream` to add required predecessors that lack accepted
success, recursively, stopping at accepted results that can be reused. Both
value and control-only edges participate. For the example above, either command
selects `B` and `C` and reuses `A`:

```sh
flow rerun dag.py --from-db original.sqlite --task B --include-downstream --dry-run
flow rerun dag.py --from-db original.sqlite --task C --include-upstream --dry-run
```

When both flags are set, downstream expansion starts only from the explicit
task seeds and producers of explicitly selected assets. Upstream completion follows afterward; it does not pull in
other descendants of a newly added ancestor. Check `rerun.selected` for the
effective task set and `rerun.reused` for the exact omitted prerequisites.
Execute with the same flags and a fresh `--db` in place of `--dry-run`; execution
checks the original again rather than treating the dry-run output as authority.

Select tasks that have an accepted success or failure, or are still queued
and proven permanently blocked by an accepted failure (possibly through
other queued tasks). A displayed `blocked` status alone is not enough: a hold
or cancellation can also block a task. Held or uncertain selected work is
refused. Do not use rerun to resolve uncertainty or assume a failed ordinary
task had no external effects. Only repeat work whose effects you can safely
repeat.

The original run may still be executing. Planning reads one consistent native
snapshot and never writes the original. Accepted work can be selected while
other tasks are live, but a live task is not selectable, including through
`--include-downstream`. A consumer already running in the original keeps the
exact accepted input it was given. A recomputed producer's earlier success
appears in `rerun.recomputed` as history only and is never an input to the new
revision; selected consumers there see only the new revision's accepted results.

### Recover one failed named-slot consumer

On SQLite, a stock JSON v1 fanout with two consumers can select the one whose
original attempt definitively failed with `input_read`, after the other consumer
has accepted success. Restore the original producer slot from exact bytes and
start a fresh target using the unchanged Python source (and `--yaml` manifest
when applicable):

```sh
flow artifact-restore producer left.backup --slot left --db original.sqlite --artifact-root "$CAS"
flow rerun dag.py --from-db original.sqlite --db selected.sqlite \
  --task a_left --artifact-root "$CAS"
flow resume-linked dag.py --db selected.sqlite --artifact-root "$CAS"
```

This keeps the original failure and both other accepted receipts. Only the
selected slot's bytes are required. The `rerun.named_input` report names the
argument and producer slot and identifies the original failed receipt; `reused`
identifies the producer's complete accepted outcome. Inspect or trace linked
ancestry without the parent database or CAS. Exact linked resume also works with
the parent offline; it verifies input bytes for unfinished work. This selection
does not accept source or codec changes, selection expansion, mixed codecs,
or unsettled work. For a separate dedicated PostgreSQL database, use the
[Unix-socket named-slot recovery commands](postgres-preview.md#recover-one-failed-named-slot-consumer).

## Execute and inspect both histories

Resolve the external condition that caused `B` to fail without editing
`dag.py`. For example, the acceptance fixture uses a local marker file to let
`B` succeed; the marker is not part of the source. Execute with a new path:

```sh
flow rerun dag.py --from-db original.sqlite --task B --task C --db rerun.sqlite --workers 2
flow inspect --db original.sqlite
flow inspect --db rerun.sqlite
```

Use `--dry-run` **or** `--db`, not both. `--workers` is `1` (the default) or
`2`. Execution and target inspection return the ordinary task report with
the `rerun` lineage attached. Here only `B` and `C` execute in the new
incarnation. The original remains readable, including the original `B` failure
and the accepted `A` and `D` results. Neither inspection command needs the source
file or a running coordinator.

The equivalent SDK calls are:

```python
from flow_sdk import local

plan = local.rerun("dag.py", "original.sqlite", ["B", "C"], dry_run=True)
report = local.rerun("dag.py", "original.sqlite", ["B", "C"],
                     db="rerun.sqlite", workers=2)
expanded = local.rerun("dag.py", "original.sqlite", ["C"],
                       include_upstream=True, dry_run=True)
```

Use either CLI or SDK execution for a given fresh target. Source drift, an
existing target, and mixed backend selectors are refused. As with ordinary `run`, an
incomplete execution can still have accepted results. The SDK raises
`LocalRunIncomplete` with `.report` when it receives an incomplete report.
If execution exits without a usable report, inspect the target; do not assume
that no work ran or automatically submit again.

For an [ordinary YAML DAG](ordinary-yaml.md#select-tasks-in-a-separate-run), add `--yaml dag.yaml`
(`yaml="dag.yaml"` in the SDK) to dry-run, execution and linked continuation.
Pass the exact original manifest and Python implementation; editing either
file is refused before the target is created or tasks are dispatched. Task
selection and expansion work as above. YAML does not support repair, asset
seeds, configured placement or deferral on this route. For YAML JSON, use
an unconfigured SQLite or dedicated PostgreSQL parent and its original
`--artifact-root`.

## Trace a linked target's supplied inputs

For an unconfigured SQLite linked rerun with sealed input evidence, including
a Python body repair, select the exact accepted target task and attempt:

```sh
flow catalog ordinary-upstream "$TARGET_DB" "$TASK" "$ATTEMPT"
```

For an unconfigured built-in JSON linked target on dedicated PostgreSQL,
including a Python body repair, point the usual Unix-socket
`RUSTFLOW_POSTGRES_DSN` at the target:

```sh
flow catalog ordinary-upstream --postgres "$TASK" "$ATTEMPT"
```

PostgreSQL requires the active target incarnation and its sealed input map
and parent receipts. This route does not cover PostgreSQL scalar or local-byte
links or restored targets.

The query opens only the target database, read-only. The parent database,
the plan, the original and repaired source files, and CAS can all be offline.
A `target` edge follows the exact accepted recomputed task in the linked
revision, including a repaired producer. A `retained-parent` edge stops at the direct
parent receipt sealed when the target was admitted. The `parent` section
gives its revision and deployment; each receipt gives the original attempt,
commit and outcome digest. After a supported restore, the attached target
deployment can differ from the deployment on a historical receipt.

`control_only` and `retained_control_only` list dependencies that supplied no
named input. They are excluded from DATA edges. Matching values do not
establish an edge, and a supplied argument does not prove a read. The query
covers target first attempts and refuses a crossed attempt or a link with
missing or contradictory pins. A link admitted without this evidence can
still be resumed or restored through its existing supported route.

## Reuse managed JSON on SQLite or dedicated PostgreSQL

For an unconfigured parent using only built-in JSON codecs and inline scalars,
pass the original source and the **same private `--artifact-root`**
to `rerun` (including `--dry-run`) and `resume-linked`. Omitted producers are
not submitted to the target. Their exact receipts are listed in `reused`, and
`retained_objects` identifies their managed references by producer. The
`objects.outputs` map pins the original codecs, versions, and byte limits.
Prior managed outputs of selected tasks appear in `recomputed` as history;
downstream tasks use the new target receipts instead.

For PostgreSQL, point `RUSTFLOW_POSTGRES_DSN` at the dedicated parent Unix
socket database for planning and rerun. Use `--postgres --target-database
RERUN_DB` to execute in a precreated empty database at the same endpoint.
For `resume-linked --postgres`, point the DSN at that target. The retained
link supplies the original codec plan and parent receipts without opening
the parent. A settled target also supports
[passive validation of an inactive dump/load](ordinary-recovery.md#passive-validation-of-linked-postgresql-json);
it cannot acquire new deployment authority.

This route also accepts `--yaml dag.yaml` (SDK `yaml="dag.yaml"`). Keep the
exact original manifest and Python implementation for dry-run, execution,
and linked resume. YAML does not support body repair.

For a Python-authored DAG on either backend, if `B` needs a code fix, keep
`dag.py` unchanged and put the body-only edit in `fixed.py`. Select `B`
explicitly, including when selecting its descendants:

```sh
flow rerun dag.py --from-db original.sqlite --task B --include-downstream \
  --repair-task B --repair-source fixed.py --artifact-root /abs/private/cas --dry-run
```

On SQLite, replace `--dry-run` with `--db rerun.sqlite` to execute.
On PostgreSQL, replace `--from-db original.sqlite` with `--postgres` and
`--dry-run` with `--target-database RERUN_DB`. PostgreSQL linked JSON permits
one named repair task. For linked continuation, supply the same `fixed.py`
with `--repair-source` as well as the
exact original `dag.py`. The repair changes the linked revision, not the
accepted `A` receipt, its encoding, or the original run. Neither `A` nor
independent `D` executes in this selection. Even a change to the JSON byte limit
is a declaration change, not a body-only repair.

Required bytes are verified before target creation or continuation, then
verified again when staged for decoding. A control-only edge carries receipt
evidence, not data. Missing or corrupt required bytes do not authorize
recomputation. Accepted target results are not dispatched again, and linked
continuation does not require the parent database. `inspect` needs neither the
source nor the artifact store and does not decode values.

`--max-attempts 1` (SDK `max_attempts=1`) stops a one-worker linked managed object
execution after its first attempt, on the `rerun` launch and on
`resume-linked`; continue pending work with `resume-linked`. The bound is per
command. It is not checkpointing or recovery of an interrupted body and does
not make an uncertain attempt retryable. The managed slice excludes custom
codecs, shared storage and shared PostgreSQL, asset selection, configured
placement, deadlines, and `all_done`.

### Retry tasks inside a linked object rerun

A linked object rerun keeps each selected task's exact
[classified retry](ordinary-retry.md) policy from the original source, including
the bounded budget (`max_retries` and `backoff`) of an unconfigured object
plan, on SQLite and dedicated PostgreSQL. The policy is part of the linked
revision; resuming with a different policy is refused.

- **Retained sources.** An omitted producer is pinned by the exact receipt of
  its accepted epoch. If it succeeded on a retry, the link names that
  epoch's commit and object; earlier failed epochs are never retained inputs.
  A producer still waiting for its retry has no accepted outcome and cannot be
  retained or selected.
- **Target attempts.** Each attempt of a selected task reads the same pinned
  retained inputs. A classified `RetryTask` schedules the next epoch of the
  same target invocation; only the attempt holding the current fence can
  commit, and its object is staged and accepted in one transaction. A stale
  or earlier attempt's late result is refused and never becomes the receipt.
- **Replay.** An exact `resume-linked` of a settled target reports the same
  receipts without registering new attempts or running a body; required
  bytes are verified, not rewritten.
- **Inspection.** `inspect` reads the link and receipts without the source,
  the parent database, the artifact root, or any decoder.

Linked object targets still have no `all_done` join or `deadline_at_ms` cutoff,
because the linked manifest pins neither. Exact DATA ancestry
(`catalog ordinary-upstream`) and passive recovery validation of a linked
target cover first-attempt histories only and refuse a retried attempt.

### Reuse trusted pickle on local SQLite

An unconfigured Python or YAML SQLite parent can declare `output_codec="pickle"`
(`output_codec: pickle` in YAML) and use the same `rerun` and `resume-linked`
commands with the original private artifact root. For example, select only
the consumer with `flow rerun dag.py --from-db original.sqlite --db rerun.sqlite
--task B --artifact-root /abs/private/cas`. RustFlow retains the original DATA
bindings, acceptance fences, codec descriptors, and exact bytes for omitted
producers. It refuses a plan or codec change and never recomputes an omitted
producer if its bytes are unavailable.

Trust the original source, producers, packages, and artifact store. Use
compatible Python and installed classes for both execution and continuation.
The digest verifies the bytes; it does not make a pickle safe to decode or
certify the package environment. A missing class or failing decoder records
a `decode` failure before the consumer body runs. `inspect` reads metadata
without the authoring files, packages, parent database, or CAS. Linked pickle
does not support body repair, database restore, or PostgreSQL.

## Select declared asset producers

Declare the exact asset keys associated with an ordinary task:

```python
@task(assets=["sales:daily/totals", "sales:daily/audit"])
def aggregate():
    return 12
```

On a run made from those exact declarations, select a producer by key:

```sh
flow rerun dag.py --from-db original.sqlite --asset sales:daily/totals --dry-run
```

Use `--postgres` instead of `--from-db` for a local PostgreSQL source. Repeat
`--asset` or combine it with explicit `--task` seeds; dependency expansion
uses the same task graph. The SDK takes `assets=["sales:daily/totals"]` on
`local.rerun`. Each key is `namespace:path[/part...]`, with ASCII identifier
segments and at most 128 bytes total. A DAG can declare up to 64 keys, at most
16 on one task. Each key must have a single producer.

The dry-run and linked report distinguish `asset_selection.requested` from
`asset_selection.affected`, which maps every declared key on a selected task to
its producer. Selecting only `sales:daily/totals` still runs `aggregate` once
and includes `sales:daily/audit` in the affected scope. That scope describes
what the selected tasks may affect, **not** proof that any asset materialized.
Ordinary returns and exact retained task inputs keep their existing meaning.
Unknown keys and source drift refuse the rerun. Partition selection, mappings,
multiple candidate producers and executing only part of one producer are not
supported here.

## Repair explicitly selected task bodies

Keep the exact original file and make a separate copy. In the copy, edit only
the bodies of the tasks you explicitly select and name with `--repair-task`.
Every named body must change. Declarations, signatures, imports, helpers,
input bindings and all other functions must remain unchanged. Each body starts on its
own indented line. Keep a consistent LF or CRLF convention. Keep comments
before the first statement and after the last statement unchanged, and avoid
shared-line statements in the edited suite. Each file is limited to 64 KiB;
the combined JSON request, including declarations and escaping, must fit in
512 KiB. Use both repair options together:

```sh
flow rerun dag.py --from-db original.sqlite --task B --include-downstream \
  --repair-task B --repair-source fixed.py --dry-run
```

To repair both `B` and `C`, pass `--task B --task C --repair-task B --repair-task C`
and one `--repair-source fixed.py`. Selection expansion does not count as
naming a repair task explicitly. The engine checks both files without importing
or executing them. `rerun.repair` records the edited file's SHA-256 digest and
either `task` for one body or sorted `tasks` for multiple bodies. Execute with
the same options and a fresh `--db` instead of `--dry-run`. Only the named
tasks run from `fixed.py`; other selected tasks use the exact original source.
Consumers receive newly accepted results from selected producers; omitted
prerequisites still use their original accepted receipts. The SDK accepts
`repair_task="B"` or `repair_tasks=["B", "C"]`, with `repair_source="fixed.py"`.

This is a structural check, not a proof of behavioral equivalence or safe
external effects. Changed helper code, omitted producers, signatures and
input contracts are not accepted through this operation. The same eligibility, hold and exact receipt rules apply
before target creation. Diagnostic reports do not include either source file.
Do not put secrets in either file.

A fix that changes any task declaration, such as an input binding, codec,
retry policy or asset key, changes the contract under which the retained
results were accepted. Both dry-run and execution refuse it before creating a
target, importing either file or dispatching work, with `repair changes a task
declaration or input/output contract`. Other refused edits (helpers, imports,
signatures, comments or unselected bodies) keep the message `repair requires
distinct explicitly selected tasks and changes confined to exactly those
bodies`. Neither refusal reuses or recomputes anything. To apply a changed
contract, run the changed source as a new run with a fresh store; it executes
every task under the new declarations and leaves the original history intact.

### Walk the whole failure and re-execution story

`tests/installed/ordinary_failure_reexecution.py WHEEL [--postgres]` runs one
artifact-enabled branching DAG through this page in a clean venv: an interior
failure, `resume`, a missing and restored output artifact, a compatible body
repair, a refused contract change recomputed as a new run, from-failure
downstream selection, a selected task alone, `--include-upstream` from the
final join, an arbitrary succeeded node with both expansions, and explicit
producer recomputation without a backup. Each linked revision is read back
without the source, repair files or artifact store.

## Continue a linked target after runner exit

Use the existing target database and the exact original source. If the target
has a `rerun.repair` pin, also supply the exact edited file; otherwise omit
`--repair-source`. The parent database is not needed.

```sh
flow resume-linked dag.py --db rerun.sqlite --repair-source fixed.py
```

The SDK equivalent is `local.resume_linked("dag.py", "rerun.sqlite",
repair_source="fixed.py")`. The report retains the original linked revision
and receipts; incomplete work raises `LocalRunIncomplete` in the SDK. No new
selection or repair is made. Exact sources and retained target pins are checked
before workers register. Accepted, cancelled and held work is not reset; only
the pending frontier and eligible declared retries can run. Loss of a runner
does not prove that an earlier task body physically stopped.

For an [artifact-enabled source](local-preview.md#bounded-local-bytes-on-sqlite),
pass the same trusted `--artifact-root` to dry-run, rerun and resume commands.
The engine checks exact retained byte inputs before linked target creation or worker
registration. An unavailable or corrupt retained object is a refusal, not a
reason to rerun its producer or use a different object. Artifact references and
receipt pins remain inspectable even when the bytes are unavailable: producer
reports expose the reference, while linked `reused` entries expose the commit
and outcome digest. Linked resume rechecks all inherited data inputs in the
selection, including those of already finished consumers. Within the target,
preflight checks accepted artifacts needed by queued, retry-waiting, or
in-flight tasks in the observed snapshot, not unrelated terminal outputs.
Each new claim rechecks its exact data inputs before starting Python; if an
input becomes unavailable after preflight, execution is refused and a claim
already granted can be held. The local CAS has no automatic collection or
cross-host availability guarantee.

### Restore missing bytes from an exact backup

If an accepted artifact is missing and you have an independent copy of its
bytes, restore it explicitly before retrying the rerun:

```sh
flow artifact-restore A /private/backup/a.bin --db original.sqlite \
  --artifact-root /absolute/private/cas
```

The SDK equivalent is `local.restore_artifact("A", "/private/backup/a.bin",
"original.sqlite", artifact_root="/absolute/private/cas")`. Name a task with
its own accepted artifact result in the specified database. The command
does not run code, change SQL history, or need the DAG source. It compares the
regular backup file against the retained length and SHA-256 before publishing
the bytes in the existing local artifact namespace. It acknowledges the exact
reference; it does not report the backup path or contents.

A corrupt or unsafe object already at the destination is refused, not replaced.
Keep it for diagnosis and arrange an offline storage repair before restoring
into that slot. No backup means no restoration: this command never reruns a
producer or substitutes different bytes. A missing acknowledgement is not proof
of non-installation; repeating the same exact restore is safe and does not run
tasks. The [local PostgreSQL variant](postgres-preview.md#use-bounded-local-byte-artifacts)
uses the same local bytes. There is no remote artifact path.

The command also restores an accepted managed object in a configured Python
or YAML run: built-in JSON v1 on SQLite or dedicated Unix-socket PostgreSQL,
or trusted pickle v1 on SQLite. Use the original database and same-host CAS
root. For PostgreSQL use `--postgres` instead of
`--db original.sqlite` (SDK: replace the database argument with
`postgres=True`). The retained codec limits the backup read, and the
acknowledgement uses `object` containing the exact `artifact` and `codec`
fields from `inspect`. Restore needs no source, placement file, or Python class
definitions and does not decode the backup or change placement. To
[resume the placed DAG](local-preview.md#place-a-python-json-object-graph),
supply the exact original authoring files, a placement policy with the current
expected revision, and a compatible worker environment. Only that worker
decodes the trusted pickle for the consumer.

#### Restore one named output slot

For an [ordinary Python or YAML named pair](local-preview.md#pass-one-slot-from-two-named-outputs-on-sqlite),
name the accepted producer and pass its exact slot:

```sh
flow artifact-restore producer /private/backup/values.bytes --slot values \
  --db original.sqlite --artifact-root /absolute/private/cas
```

The SDK equivalent is `local.restore_artifact("producer",
"/private/backup/values.bytes", "original.sqlite",
artifact_root="/absolute/private/cas", slot="values")`. A named producer
requires the selector. The acknowledgement includes `slot` and `object`
with that slot's retained artifact and JSON or pickle v1 codec on SQLite.
For [stock named JSON outputs on dedicated PostgreSQL](postgres-preview.md#pass-named-json-outputs-to-an-ordinary-task),
use `--postgres` instead of `--db`, or `postgres=True` instead of the database
argument in the SDK. Point `RUSTFLOW_POSTGRES_DSN` at the original database over
its trusted local Unix socket. Private named graphs and shared storage are
outside this route.

The command verifies the backup against the accepted length, digest, and
slot-specific byte limit. It needs neither authoring file nor a placement file,
decodes no bytes, and does not read or restore a separate sibling object or
change receipts.
Identical content shares the same CAS entry. An exact backup of the selected
slot can unblock resume with the original authoring files. On SQLite,
restoring a missing unselected slot can also make a
[passive copy](ordinary-recovery.md#passive-copy-of-a-settled-sqlite-named-pair)
of a settled pair verifiable.

The same command works for a configured stock JSON pair or fanout. Run it as
the owner of the existing local CAS. On dedicated Unix-socket PostgreSQL, use
a read-only role with `CONNECT` on the database, `USAGE` on `flow_native_v1`,
and `SELECT` on its tables, including the empty `preview_all_done` control-pin
table. The role must have no administrative privileges,
role memberships, database `CREATE` or `TEMP`, schema `CREATE`, or native
write grants. A database owner or writable role is refused for configured
named slot repair even if its session defaults to read-only.

Repair before admitting a pending consumer. The command leaves the accepted
placement revision unchanged and creates no attempt. To run the pending
consumer, separately [resume with a compatible replacement](ordinary-placement.md#retain-work-for-offline-profiles)
using the original authoring and current expected revision. A consumer that
already recorded a definitive `input_read` failure stays failed after repair.

### Recompute instead of restoring

If no exact backup exists and repeating the producer is safe, explicitly
select both the producer and the consumer for a fresh linked revision:

```sh
flow rerun dag.py --from-db original.sqlite --task A --task B \
  --artifact-root /absolute/private/cas --dry-run
```

The `recomputed` section records the original commit, outcome digest, and
artifact reference for selected tasks that previously returned an artifact.
It records the plan to run those tasks, not proof that they have run. The
engine does not open those old objects as inputs; they remain historical
evidence. A selected consumer waits for the selected producer's newly accepted
result in the new revision. Those bytes may differ from the original. Execute
using the same selection and a fresh `--db` instead of `--dry-run`.

Selecting only the consumer still requires the original bytes. Missing
artifact bytes never cause an automatic repeat, and `--include-upstream` does
not turn an accepted producer into a recomputation. An original hold or
uncertainty still cannot be cleared by selecting a task. Recompute only work
whose external effects you can safely repeat.

Keep one authoritative SQLite target at a stable path, including its WAL
sidecars. Do not replace it or run a raw copy of an active target. Exact source
checks do not authenticate files against someone who can rewrite the database,
or pin the interpreter, working directory, or external state.

For the local PostgreSQL variant, use the
[Unix-socket workflow](postgres-preview.md#rerun-named-tasks-in-a-separate-database)
instead of mixing PostgreSQL and SQLite selectors.

This path does not support general code changes, forcing all upstream tasks to
rerun, chaining from a linked rerun, asset materializations, protected tasks,
or cross-host execution. For continuing an original ordinary run, see
[ordinary resume](ordinary-resume.md).

## Verify the exact wheel

From the matching checkout, pass the composed wheel from outside it:

```sh
python3 -B tests/installed/ordinary_rerun.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_repair.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_linked_resume.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl
python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl --yaml
python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl --postgres --image postgres:16.4
```

The journey installs offline in a fresh private venv and runs outside the
checkout. It checks CLI and SDK dry-run and execution, exact retained scalar
inputs and receipt identities, explicit and expanded selection, source-free
inspection, and unchanged parent database bytes. Once-only task markers and a
passive import probe check that unselected tasks do not run, and that planning
and refusals do not import the DAG. The SQLite fixture also refuses mixed
backend selectors without connecting to PostgreSQL.

The dedicated PostgreSQL fixture uses the cached image and a private Unix
socket. It verifies Python and YAML linked JSON, including a Python case
where original B fails and a body-only fix creates a new B receipt. It
stops after B accepts, takes the parent offline, and proves C uses the
new B without repeating it. Changed input mappings, codec declarations,
or pinned repair source, unavailable required bytes, and a missing
retained object-plan row all refuse before execution. After removing the
sources and CAS, the fixture checks C's DATA ancestry through the target B
and original A receipts and refuses missing or crossed sealed pins.

For a focused offline source check of the managed JSON journey without a wheel:

```sh
scratch=$(mktemp -d /tmp/opencode/flow-linked-json.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --offline --locked -p flow-cli --bin flow-local
python3 -B tests/installed/ordinary_linked_json.py --source-native "$CARGO_TARGET_DIR/debug/flow-local"
```

The check stages the matching SDK and binary in a private venv. It reopens the
original history and verifies `A` while repaired `B` is running, resumes `C`
without the parent database, and checks that neither `A` nor `D` runs again.
Missing and corrupt retained bytes and changed codec declarations refuse before
task entry. The trusted pickle fixture also checks unavailable decoder classes.
This source check does not qualify wheel packaging or shared execution.

### R32-P14: overlap two live retained-JSON consumers

The linked JSON check also runs two sibling selections from the same completed
ordinary parent. The CLI selects `b` alone. Inside `b`, after decoding and
checking the complete `a` value (including 300,000 padding characters), the
fixture writes an entry marker and waits for a release marker. Only after that
signal does the driver use `local.rerun` to select `b` and its descendant `c`
into another fresh target. The second target finishes before the driver
releases the first. Read-only native probes check that the first `b` is still
in dispatch with no success receipt at that point; a passive inspection or a
sleep alone does not establish overlap.

Both native links bind the exact original `a` receipt and JSON reference.
Changing the producer's external fixture input makes unintended recomputation
observable. Both `b` attempts accept the expected result from the original
JSON, and `c` receives the second target's deliberately distinguishable fresh
`b` result. The checks compare the original native receipt and bundle digest,
original CAS bytes and durable database bytes, and distinct target revisions,
deployment incarnations, attempts and `b` commits in the same logical run.
The markers live only in the private fixture working directory; this is not a
user task coordination API.

**Installed evidence (2026-12-04):** the full `ordinary_linked_json.py` journey,
including this overlap, passed with Linux x86-64 CPython 3.14.7 in a fresh
offline venv, using the prebuilt
`rustflow_local_preview-0.1.0.dev0+g2e7c1480984ca4fd1da5db9a60d8159b8f5d1891-cp314-none-linux_x86_64.whl`.
The wheel SHA-256 is
`aeb65f71ec41a68f6931a8f9861c3b89bab6b05c3a52b0350fb2f21a0fc9e706`.
Both the wheel and source archive matched the supplied `SHA256SUMS` before
and after execution. Use the verified wheel outside the checkout with:

```sh
TMPDIR=/tmp/opencode python3.14 -B tests/installed/ordinary_linked_json.py /absolute/path/to/verified-cp314.whl
```

The installed SDK and native binary are from `2e7c1480984ca4fd1da5db9a60d8159b8f5d1891`.
The test-only overlay is based on `f878c2d41b6453c4381f5bdac7403668f1d037bb`;
it does not qualify that newer production tree. This case covers a completed
original parent, two distinct linked SQLite targets, and one private local CAS
with built-in JSON. It does not exercise shared storage, cross-host access,
other codecs, or other wheel/interpreter variants. The next check covers a rerun
sourced from a still-running original that recomputes the producer, on SQLite
and PostgreSQL.

### R32-P14: recompute a producer while the original still consumes it

`ordinary_linked_json.py` also starts an ordinary JSON run of `a → b → c` plus
`a → e` with `--workers 2`. Consumer `b` receives the decoded original `a`,
writes an entry marker inside its body and waits for a release marker. The
driver waits until `a` and `e` have accepted success receipts and reads the
native attempt row to establish that `b` is still live (`dispatch` on SQLite,
`active` on PostgreSQL) and `c` is unclaimed. It then changes the external input
that `a` reads, so reuse of the old object would be observable.

While `b` stays live, the check:

- refuses `--task a --include-downstream` in both preview and launch, naming
  the live `b`, without creating or changing the refused target;
- previews and launches `--task a --task e` into a fresh target. The preview
  equals the launch lineage, `reused` is empty, and `recomputed.a` is the
  original receipt and JSON reference;
- confirms after the target finishes that the original process is still
  running, `b` has the same live attempt, and the original `a` receipt,
  native bundle and CAS bytes are unchanged.

After release, the original `b` asserts in its body that it consumed the
exact original value. It accepts, then `c` accepts. The new revision has a distinct
incarnation and revision in the same logical run. Its `a` has a new commit and
new bytes, and `e` returns the length of the new key. Its native link binds no
parent receipt and pins the old `a` only under `recomputed`. Its DATA ancestry
for `e` reaches only the target `a`. The original ancestry for `c` reaches the
original `b` and the original `a` attempt. Task effects show `a` and `e` ran
twice and `b` and `c` once.

The SQLite lane uses the private CAS and database files. The PostgreSQL lane
uses separate parent, target and refusal databases on the dedicated Unix-socket
server:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_linked_json.py /absolute/path/to/preview.whl --postgres --image postgres:16.4
```

The markers are private fixture files, not a coordination API. This covers one
same-host original run with two local workers, one built-in JSON producer and
private local storage. It does not cover shared storage, cross-host workers,
other codecs, or a rerun sourced from a linked target.
