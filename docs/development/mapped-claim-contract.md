# Stock SQLite mapped admission, hold and fixed result

Fresh stock Linux SQLite includes the bounded S11/S15 native mapped
lifecycle and [ordinary cooperative deferral](ordinary-sqlite-deferral.md).
Both writable and read-only attachment check the exact format and catalog.
Formats 73–75 and 78 are historical and refused without migration. Private
freshness 76 and sensor 77 retain their own unchanged DDL.

## Owner ingress

`flow_store::native_task::mapped_admission::OwnerMappedInput` is an in-process
Rust API for the trusted deployment owner. The owner supplies the active
deployment identity, stable operation key, independently configured write set
and a digest independently obtained from a checked loader handoff. The owner
must verify the accepted origin, selected port and partition, source and
loader/interpreter pins before approving that digest. The digest of an offered
document or a value copied from the native admission row is not independent
approval. The store's checks pin exact bytes; they do not check a workspace
or observe an interpreter.

The owner may admit the checked input, inspect that exact operation, or run
one fixed projection of its selected canonical text. The projection uses a
fresh native worker incarnation owned by the in-process adapter and returns
the first 48 bits of the selected value's SHA-256 as a managed integer. It
does not dispatch an authored callable or perform destination I/O.

### Installed Linux operator

```sh
rflow mapped project approved-projection
rflow mapped inspect approved-projection
```

The logical name is the only command operand. It follows the same name rules
as `rflow inspect --retained`. The command takes no database, source, interpreter,
input, digest, or JSON request from the caller. Run it as the trusted local
deployment owner (real and effective UIDs must match). Ordinary `rflow run`,
`rflow resume`, and the named retained operator use their existing interfaces.

Before the first command, the owner independently reviews the
[bounded S11/S15 construction and retained planner cut](scopes/core.md#private-mapped-loader-and-sqlite-storage-check-s11s15-handoff)
and provisions a separate existing private stock SQLite deployment using
`SqliteTaskStore::initialize` with the local preview namespace. This slice
uses the `builder-linux-dx008` workspace profile. Keep the cut and native
deployment separate; this route requires the exact cut to remain
available for projection. The supported shape is the reviewed `down` port
binding: one accepted canonical text for `x` at member zero, no dependencies
for `y`, and no authored outputs. The bounded loader checks the declaration
and binds its signature without invoking the body.

Create an owner-only `.mapped` directory beside the installed
`rflow/_bin/flow-local`, and an owner-private `reference.json` inside it:

| Field | Owner-provisioned value |
| --- | --- |
| `version`, `name`, `owner_uid` | `1`, the logical selector, and the numeric local owner UID |
| `native_db`, `incarnation`, `operation` | Absolute path to the original native database, its exact incarnation, and the stable original operation key |
| `resource` | Independently configured single resource in the native namespace, matching the reviewed destination mapping |
| `workspace`, `reviewed`, `source` | Absolute paths to the private retained workspace, its reviewed S11/S15 planner export, and the exact retained source |
| `reviewed_digest` | SHA-256 (`sha256:` plus lowercase hex) of the independently reviewed export's exact bytes |
| `python`, `loader_digest` | Absolute regular-file path to the reviewed CPython (canonicalize a venv symlink), and SHA-256 of the approved embedded [`mapped_loader.py`](../../crates/flow-cli/src/bin/local_preview/port_origin/mapped_loader.py) from the deployed source |

Keep the reference and source/export files owner-private, with trusted
ancestors, and the native database under an owner-only parent. A reference is
owner configuration; do not overwrite its approval from offered inputs.
Projection compares the source, embedded loader and trusted CPython image,
and then reopens the workspace to verify the exact accepted task receipt,
materialization, producer port, partition, binding and canonical value. Only
after those checks does it call native admission and projection. The CPython
image pin is specific to this mapped reference.

`inspect` opens the original deployment read-only and looks up only its
original operation, without opening the workspace, source, or interpreter.
Its JSON `evidence.state` is `not_admitted`, `ready`, `dispatched`, `held`, or
`accepted`. Accepted evidence includes the exact receipt and projected integer.
After a missing response, use `inspect`: the original accepted receipt is
readable without another attempt. A subsequent authorized `project` also
returns retained state rather than starting over; an expired dispatch can
only transition to its original hold.

The route is SQLite-only. It does not expose generic mapped Python execution,
a PostgreSQL mapped path, or caller-specified bindings.

### Explain a retained monthly input window

The stock Linux console can read a named monthly `RequiredInputWindow` from
an admitted ordinary mapped DATA workflow in a local prepared Python workspace.
Use the existing [prepared mapped DATA setup](../runbooks/mapped-data-invocation-candidate.md)
with monthly-calendar windows enabled (`rflow init --monthly-calendar-windows`
on the development console).
Declare the window over named inputs and use the exact registered sparse space,
TIME bindings and directed `partition_mapping` revisions in those inputs and
their task assignments. SQLite admission checks that the mapped input tasks
cover the window's declared membership exactly.

With the scheduler and workers stopped, run:

```sh
rflow mapped explain /absolute/private/monthly-explanation.json
```

Use an owner-private JSON file (mode `0600`) naming the original workspace and
workflow command, the downstream Definition task path, and its window label:

```json
{
  "version": 1,
  "workspace": "/absolute/private/workspace",
  "workspace_id": "<workspace ID>",
  "workflow_id": "<workflow command ID>",
  "task": "day_total",
  "window": "month"
}
```

Use the `workspace` and `command_id` values from the run's
`data.workflow.command` for `workspace_id` and `workflow_id`.

The response includes the retained month pin and UTC intervals, the exact
target partition, and each required input's source partition, mapping revision,
producer command and observed output. A declared input without a present
successful output reports `missing`. Sparse dates outside the registered
membership have no input row. A different membership revision cannot add rows
to the admitted window. A `present` output names an exact execution result;
it does not establish asset materialization or check coverage.

The reader uses the original local `prepared-python-linux-dx008` workspace,
including its retained source capture for integrity verification. The
workspace reader requires the existing
[prepared workspace SQLite build and filesystem contract](../../contracts/sqlite-build.json).
It works with the original authoring files and ambient timezone data absent.
It does not load project code or admit work. Restored workspaces and
PostgreSQL are outside this route.

### Inspect a mapped condition at an exact workspace cut

The same `rflow mapped explain PROFILE` command accepts the following
owner-private (mode `0600`) version-2 profile for one named mapped DATA input
in a prepared local SQLite workspace:

```json
{
  "version": 2,
  "workspace": "/absolute/private/workspace",
  "workspace_id": "<workspace ID>",
  "incarnation": "<workspace incarnation>",
  "workflow_id": "<workflow command ID>",
  "task": "down",
  "input": "payload",
  "asset_binding": "<registered asset binding ID for the assigned source slice>",
  "at": "42",
  "since": "40"
}
```

Use the workspace inspection's identity and sequence domain and the original
workflow's command ID. Set `at` to the exact committed workspace cut to
inspect and `since` to an earlier or equal committed cut from the same
workspace history at or after workflow intention. The delta interval is
`(since, at]`; the lower cut is a comparison point, independent of any
sensor evaluation history. The workflow supplies its original target
assignment, named producer output, TIME pins and registered relation; the
reader enumerates the relation's source slices for that assignment. It
validates that the selected binding names the exact producer Definition,
environment, output and source coordinate. Use the binding ID from the
[native asset registry](../formats/native-assets-candidate.md). The optional
`materialization` field checks the ID against the evidence resolved at `at`.
An older, crossed or future ID is refused.

The report evaluates `(missing OR newly_accepted) AND NOT in_flight` over
those slices. Coverage and activity apply only to the original workflow's
assigned producer child. A retained permitted launch is `in_flight`; a
proven quiescent completion is `idle`. After a successful completion with the
named output present, the reader searches registration history backward from
`at` for the latest original materialization of that child and binding. It
verifies the exact producer and result and uses the original registration
sequence for the delta. Re-registering an immutable record does not make it
newly accepted. Its `accepted.commit` is the workspace producer command ID.
The reader examines at most the workspace profile's query-row limit of
materialization registration facts, under the native read budget. Coverage
stays `unknown` when no exact evidence is proven, including when the row limit
prevents resolution. Other mapped members remain `unknown`. Aggregate
`any_updated` and `any_in_flight` use `null` for unknown. Invalid or crossed
selectors refuse rather than falling back to a newer cut.

The reader supports a single explicitly assigned input in an un-restored
workspace. Monthly windows use the existing version-1 profile above.
Cross-workflow coverage, activity in other runs, and queued reservations are
outside this read. The passive response grants no sensor, queue or execution
authority.

### Native SQLite mapped sensor acceptance

A trusted owner can use `SensorEvaluationOrigin::mapped_catalog_invocation`
with a `Snapshot`, the exact mapped query above, and one approved ordinary
scalar `CatalogTaskCut`. The native deployment namespace must match the
workspace ID; the workspace and native deployment incarnations are pinned
separately. Use a trigger in `ordinary-sensor-v1:mapped-condition-v1:<name>`.
The generic ordinary sensor completion and detached trigger writer cannot
accept this trigger's evaluations.

The evaluator can propose the returned request using the existing sensor
result format, or propose none. Only a newly accepted, idle update for the
assigned child yields a permitted request. False and unknown explain why
there is no such request. The native completion rereads the authenticated
workspace cuts and compares every proposal to the exact permitted key and
catalog cut. Repeated identical proposals collapse to one before native
acceptance; any extra or crossed proposal rejects the entire completion.
Separate occurrences rediscovering that update in the same trigger link
the original immutable intent, even after dispatch. Reusing its key with a
different target conflicts. Cursor CAS, intent links, catalog publication and
the evaluator receipt use the existing atomic completion transaction.

`SqliteTaskStore::complete_mapped_catalog_sensor` returns the receipt and
condition report. It consumes the Snapshot and closes it once the
cut-pinned evidence is read, before CAS verification and the durable native
commit, so the reader lifetime and content guard cover only that read; the
write transaction fences on the invocation commitment, retained invocation,
attempt fence, cursor revision and target pins. For replay, obtain the original native cursor with
`catalog_sensor_cursor` and reopen the original workspace `at` and `since`
on a Snapshot. Both workspace cuts must authenticate and the reconstructed
report must match the original invocation commitment; the current native
cursor revision is independent of the workspace baseline. Exact replay
needs no evaluator CAS read. If the original workspace evidence cannot be
reopened, replay refuses. The owner still provides the original target and
native completion metadata. Request listing and explicit dispatch use the
existing native catalog sensor paths.

The [installed local sensor route](../runbooks/local-sensor-evaluation.md#evaluate-one-mapped-update)
uses this same acceptance path. It has no autonomous loop, PostgreSQL
acceptance or general sensor targets, and no authority over activity beyond
the original child.

## Native lifecycle

- **Admission:** In the native immediate transaction, check active deployment,
  the exact immutable `mapped_admission` operation binding (16 KiB canonical
  handoff cap), and the derived invocation and scope. Exact replay returns the
  existing ID without resetting it. Changed input under the original operation
  conflicts. New admission also checks queued declarations and unreleased
  overlapping reservations. Its epoch-zero invocation is origin-guarded and
  excluded from ordinary submission, discovery and claim.
- **Claim and hold:** At the shared attempt-insert seam, rejoin the exact
  binding, write declaration and selected worker. Ordinary worker and
  unreleased-reservation checks apply. Claim commits a single epoch-one attempt
  and reservation. Lease expiry holds that same attempt and keeps the
  reservation. There is no replacement, generic cancellation, assessed release,
  restore or activation for mapped work. The original operation read is passive.
- **Acceptance:** The private authority at `complete_with` rechecks the exact
  command and bundle, binding, worker, first attempt, live fence and reservation
  generation. The transaction writes the ordinary receipt, bundle and outbox
  event, releases that reservation and transitions the invocation to accepted.
  Reopen validates all of that evidence, including the result derived from the
  selected value pin and the commit key bound to the original fence and input.
  After a lost commit acknowledgement only the original receipt can be read
  back. Generic completion, substituted results and completion after hold fail.

Both paths use the same stock SQLite binary and schema. The authored
`rflow run` preview database still owns one ordinary DAG; a mapped operation
uses a separate database rather than mixing into that graph.

## Focused validation

Set `RF_MAPPED_ORIGIN_PYTHON` and `RF_MAPPED_ORIGIN_WRONG_PYTHON` to reviewed
absolute CPython paths with distinct ABIs. Recheck after closing the stock
admission database so the claim controls use an independent loader readback.

```sh
set -eu
scratch=$(mktemp -d /tmp/opencode/r32-mapped-claim.XXXXXX)
export RF_MAPPED_ORIGIN_FIXTURE="$scratch/workspace"
export RF_MAPPED_ORIGIN_CHECKED_INPUT="$scratch/admission.json"
export RF_MAPPED_ORIGIN_REVALIDATED_INPUT="$scratch/revalidated.json"
export RF_MAPPED_ORIGIN_CLAIM_DATABASE="$scratch/claim79.sqlite"
export RF_MAPPED_RESULT_DATABASE="$scratch/result79.sqlite"
cargo test --offline --locked -p flow-store --lib \
  sparse_port_planner_exports_native_origin_fixture -- --ignored
cargo test --offline --locked -p flow-cli --bin flow-local \
  mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored
cargo test --offline --locked -p flow-store --lib mapped_claim_persist_stock -- --ignored
RF_MAPPED_ORIGIN_CHECKED_INPUT="$RF_MAPPED_ORIGIN_REVALIDATED_INPUT" \
  cargo test --offline --locked -p flow-cli --bin flow-local \
    mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored
cargo test --offline --locked -p flow-store --lib mapped_admission -- \
  --include-ignored --skip mapped_claim_persist_stock --test-threads=1
cargo test --offline --locked -p flow-store \
  --test ordinary_deferral --test ordinary_deferral_boundary
```

The fixture transport exercises one-shot child delivery with the original
fence. Missing or truncated replies cannot produce completion proof or a
second send. The original lease ends in a hold with overlap still excluded.
The historical format tests can consume retained 73, 74 and 75 databases via
`RF_MAPPED_FORMAT_73_DATABASE`, `RF_MAPPED_FORMAT_74_DATABASE` and
`RF_MAPPED_FORMAT_75_DATABASE` respectively.

For the stock console regression, set `RF_MAPPED_OPERATOR_DATABASE` to a
fresh path in the private scratch directory before running the sparse export
test above. It also provisions the disposable empty stock SQLite database.
Use a fresh virtual environment installed from the exact wheel and run
`"$INSTALLED_PYTHON" -IB tools/tests/installed_mapped_projection.py`. For a
source check, stage `flow-local` and the SDK together using the
[source-run procedure](ordinary-sqlite-deferral.md#focused-source-verification)
and run the same fixture. The database parent must be owner-only. The test
checks the stock console's owner reference, lost response, same-receipt
readback, and absence of a second native attempt.

To exercise the monthly read on an exact wheel, set `RF_MONTHLY_MAPPING_FLOW`
to its installed `bin/rflow`, `RUSTFLOW_MONTHLY_FLOW` to the matching source
build's development `rflow` for ordinary prepared workspace provisioning and
execution, and `FLOW_MONTHLY_EVIDENCE_ROOT` to a fresh private scratch directory.
From the checkout, with the fixture's Python test dependencies:

```sh
PYTHONPATH=tools/tests python -B -m unittest \
  test_monthly_calendars.MonthlyCalendars.test_installed_stopped_mapping_keeps_exact_requirements
```

The fixture joins leap February and the March DST transition. It distinguishes
a missing required output from dates absent in sparse membership, refuses an
incomplete assignment before execution, and reads the original pins after a
new membership and relation are registered.

The same two executables can exercise a prepared **AssetWorkflow** Definition
with `test_monthly_calendars.MonthlyCalendars.test_installed_stopped_explain_of_prepared_yaml_definition`.
The stock wheel validates the YAML; the development `rflow` prepares and runs
it in the existing owner workspace. An excluded registered mapping pair,
an incomplete required-input group and a crossed TIME pin each refuse before
any task admission. The installed stopped `mapped explain` then reads the
original Definition, required window and exact producer result records after
the authoring files and ambient calendar are gone.

### Bind the exact accepted inputs for a retained month

#### Register the exact calendar inputs

In an existing owner-private prepared workspace with monthly calendar windows
enabled, use the stock console to register a sealed `partition_space`,
`partition_time_axis`, or `partition_mapping` record:

```sh
rflow mapped register-monthly-partition /absolute/private/monthly-registration.json \
  --record-id "$reviewed_record_id"
```

The owner-private JSON file (mode `0600`) has `version: 1`, the absolute
`workspace` path, its original `workspace_id` and `incarnation`, a
`command:r128:…` `intent`, and the sealed asset `record` (including its schema
version, type, content ID and payload). Use the content ID from the reviewed
partition declaration as `--record-id`. Register spaces before time axes
or mappings that refer to them. A time-axis record carries the exact TZif
bytes and UTC horizon in its payload.

The native writer authenticates the immutable record and its references. A
crossed record pin or workspace identity refuses before writer acquisition.
The response contains `record_id` and the native `receipt`. After an uncertain
reply, resubmit the exact record with its original intent to recover that
receipt; a changed declaration under a used intent refuses. Registration
does not admit a task. Prepared workspace initialization, YAML preparation,
and producer execution still use the source-built fixture in this journey.

#### Verify the original predecessor receipts

Add `definition_id` to the version-1 monthly explanation profile above,
using the exact `data.definition_ref.definition_id` independently selected
from the original run. Use the same owner-private workspace and profile file:

```sh
rflow mapped bind-monthly /absolute/private/monthly-binding.json
rflow mapped bind-monthly /absolute/private/monthly-binding.json --binding-pin "$binding_pin"
```

The first command computes a binding pin; the second compares it with the
original pin. Both authenticate the retained Definition and its committed
construction's captured sources, including a separately retained YAML source
when prepared with `--source-locations`. They resolve the registered
membership and mapping at the original owner cut, and
require every named input to have a successful committed output. The binding
includes the consumer command, registry cut, mapping, producer attempt and
completion sequence, and selected output sequence and Result ID. For a managed
file it also includes the exact local artifact reference and verifies the
bytes. A changed Definition or binding pin, missing output, or unavailable or
damaged artifact refuses. Inline JSON v1 and local file v1 are supported.

#### Materialize the unselected monthly consumer

Prepare the authored YAML with source locations and run only its two
predecessors in the original workspace (`--select-task hour_a --select-task
hour_b` in the fixture). Use that workflow and Definition in the binding
profile. The binding report must have a null `consumer_command_id`: selecting
the consumer in the original workflow gives its driver execution authority
and the stock monthly route refuses it.

```sh
rflow mapped run-monthly /absolute/private/monthly-binding.json --binding-pin "$binding_pin"
```

`Snapshot::stage_monthly_materialization` authenticates the captured YAML
construction with the expected binding pin. The stock SQLite route stages one
inline JSON v1 predecessor and one local file v1 predecessor (up to 1 MiB), and
requires a single declared, partitioned, managed JSON v1 asset output. File
bytes are copied and verified in the same read, then passed to the prepared
callable through a sealed descriptor. The callable receives the pinned
partition key and a read-only managed input file. The binder JSON grants
no execution authority.

The route keeps one native submission in `monthly-native.sqlite` inside the
original workspace. The existing scoped-output submission and claim retain
and check the exact callable, captured source, original receipts, declared
codec and coordinate before reserving the slice. The runner uses the reviewed
fixed Python runtime and sealed prepared closure. It publishes up to 2 KiB of
JSON v1 in the local CAS and accepts the partitioned output through the
ordinary fenced transaction. An unconfirmed effect leaves the attempt and
reservation held; repeating the command cannot dispatch it again.

The response contains the accepted receipt and exact bundle. Invoking the
same command again with the same pin returns the original response even when
the captured source and CAS bytes are offline. Crossed selectors and pins
refuse. `rflow materialize --yaml` still refuses this mapped shape through
the unpartitioned bytes route.

`test_stock_binds_original_yaml_month_receipts_and_artifact` exercises stock
calendar input registration and exact registration receipt replay, then stock
consumer execution after removing the authoring files, crossed pins, missing
or corrupted original bytes, and exact offline replay. The stopped fixture
exercises refusal for a consumer already owned by the development workflow.
`test_stock_monthly_unconfirmed_effect_keeps_the_original_hold` checks that a
callable that effects a change before failing is neither accepted nor repeated.

Use the same exact-wheel and source-built inputs described above, then run:

```sh
PYTHONPATH=tools/tests python -B -m unittest \
  test_monthly_calendars.MonthlyCalendars.test_stock_binds_original_yaml_month_receipts_and_artifact \
  test_monthly_calendars.MonthlyCalendars.test_stock_monthly_unconfirmed_effect_keeps_the_original_hold
```

To exercise the native boundary separately, set `RF_MONTHLY_NATIVE_FIXTURE`
to the retained fixture directory for
`test_stock_binds_original_yaml_month_receipts_and_artifact` and run:

```sh
cargo test --offline --locked -p flow-store --lib \
  authored_month_plan_is_consumed_by_one_native_claim -- --ignored
```

The native test checks that crossed receipt pins cannot claim and that ordinary
discovery, claim, and completion refuse the reserved monthly route.
