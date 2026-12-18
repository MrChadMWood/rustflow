# Evaluate one ordinary local sensor

This explicit Linux SQLite route runs one ordinary Python evaluator. There is no
timer, background discovery, or delivery in the evaluator command. With no
explicit evaluator or dispatcher running, trigger progress is inert. Use a
deployment-owned directory, the stock wheel's `flow-local`, and the same
installation's Python. Initialize a fresh native store; stock SQLite format 102
retains both the immutable evaluator acceptance binding and scoped target requests.

The wheel registers `flow` on `PATH`. Sensor commands use the separate bundled
native executable. To run the examples below, put its directory on `PATH` for
this shell using the Python from the wheel's environment:

```sh
flow_local=$(/private/venv/bin/python -I -B -c \
  'from importlib.metadata import distribution; print(distribution("rustflow-local-preview").locate_file("flow_sdk/_bin/flow-local"))')
export PATH="$(dirname "$flow_local"):$PATH"
```

```sh
flow-local sensor initialize /private/sensor/tasks.db \
  workspace:r128:f408e4db11eeed42cbbef7db64882fba
flow-local sensor evaluate /private/sensor/evaluation.json \
  --python /private/venv/bin/python
```

Use a fresh workspace ID in place of the example and retain the returned
namespace and incarnation. The database directory, artifact root, and input
files are owner-private. The artifact root must be on a supported durable
local filesystem. The version 1 evaluation profile contains:

- `database`, `artifact_root`, `namespace`, and `incarnation`;
- `trigger` (an `ordinary-sensor-v1:`-prefixed key) and `occurrence` (a stable
  key for this poll; use a different occurrence for a new evaluation);
- `evaluator_plan`, `evaluator_task`, and `source`; and
- `target_plan`, `target_task`, and `target_inputs`.

File paths are absolute. Both plan files use the ordinary version 1 lowered
Python plan (`version`, `source`, `tasks`). The evaluator plan selects one
`@task(inputs={"poll": "poll_input"})` whose single input binding names a
declared `poll_input` task. The input task is not run: the engine supplies
one JSON byte packet to `poll`, with integer `revision`, a byte array
`cursor`, the exact UTF-8 `source` file contents, and the permitted
`catalog_cut` digest. The prepared target uses the existing ordinary scalar
root contract with a canonical JSON map of retained inputs (`{}` for a root
without inputs). The installed evaluator's input packet and output are each
limited to 2 KiB by the ordinary local worker wire.

The evaluator returns JSON **bytes**, such as:

```python
return json.dumps({
    "format": "sensor-evaluation-v1",
    "next_cursor": [1],
    "requests": [{"key": "load-batch-1", "catalog_cut": poll_data["catalog_cut"]}],
}).encode()
```

The process can propose request keys and cursor bytes, not target code or
catalog facts. A successful fenced commit checks the full original cursor
and retains the evaluator receipt, exact catalog target (if requested), new
cursor, and all request links in one SQLite transaction. A competing
evaluation with the old cursor cannot advance it. A later evaluation can link
the same request key and exact payload without adding another intent;
changing the payload rejects the whole evaluation. An exact successful
occurrence replay recovers its receipt without re-executing the task or
opening CAS, even if the cursor advanced. It still requires the original
profile inputs. Keep source, cursor, and key values free of credentials.

To restart discovery from an empty evaluator cursor without repeating earlier
requests, use `flow-local sensor reset-cursor /private/sensor/reset.json`.
The owner-private version 1 reset profile uses `database`, `namespace`,
`incarnation`, and `trigger` from the evaluation profile, plus a unique
`reset_id`, the exact `expected_revision`, and the `expected_cursor` byte
array. Supply the retained head before the reset. A mismatch refuses the
whole reset. Keep the same profile if the reply is lost: exact replay
returns the original reset revision even after another poll advances it.
Evaluator `occurrence` IDs may not start with `sensor-reset-v1:`.

Reset appends an empty cursor at the next revision. It retains all request
keys, delivery acknowledgments, logical runs, and original evaluator
receipts. A new evaluation with an acknowledged key and identical payload
does not enqueue it again; a changed payload still conflicts. Source capture
checkpoints and destination progress are unaffected.

## Evaluate across several prepared targets

Use profile `version: 2` and replace `target_plan`, `target_task`, and
`target_inputs` with `targets`, an ordered array of two to eight entries.
Each entry has `plan`, `task`, and `inputs` with the same meaning as the
version 1 fields. Cuts must be distinct. The evaluator receives
`catalog_cuts`, an ordered list of digests, instead of `catalog_cut`. It
may select any of those digests for each request; the output format is
unchanged.

The original evaluator receipt binds the entire ordered target list, so a
different list or order cannot replay that occurrence. Only requested
targets are published. An unapproved cut or a conflicting request key
rejects the whole evaluation, including any other requests and the cursor
update.

## Evaluate one mapped update

Use `sensor evaluate` with a version 3 profile, the single-target fields
from version 1, and `mapped_condition`: the absolute path of an owner-private
version 2 profile also accepted by `flow mapped explain`. It contains
`workspace` (absolute path), `workspace_id`, the workspace `incarnation`,
`workflow_id` (the original workflow command ID), consumer `task` and `input`,
the registered `asset_binding` for the assigned producer slice, and optional
`materialization` to require an exact materialization ID.

Use `ordinary-sensor-v1:mapped-condition-v1:<name>` for `trigger`. The native
store's namespace must match the selected workspace ID; each store has its own
incarnation. Set the required decimal strings `at` and `since` to exact
committed workspace cuts for the original workflow and binding. The workspace
reader authenticates both cuts, including the baseline; a missing cut or a
sequence inside a commit is refused. The evaluator's cursor does not set the
baseline, and the profile accepts neither a report nor a proposed catalog cut.

The evaluator receives `mapped_request`: either `null` or the one allowed
`{"key": ..., "catalog_cut": ...}` object for a newly accepted, idle update
on that input. To accept it when offered, use the ordinary evaluator response
format with:

```python
request = poll_data["mapped_request"]
requests = [] if request is None else [request]
```

The evaluator can omit the request. Native acceptance collapses identical
copies of the permitted proposal and rejects any other key or cut. A successful
response adds `condition`, the exact report also available through `mapped
explain`. Inspect each candidate's `decision` for reasons such as
`false_in_flight`, `false_current`, and `unknown_coverage`. False or unknown
decisions permit no request for that candidate.

When two distinct occurrences evaluate the same update at the same native
cursor, only one can advance that cursor and accept the intent. The other
gets `SENSOR_CURSOR_OR_FENCE_STALE` without an accepted evaluation or another
intent. A fresh occurrence at the new cursor can rediscover the exact update.
The same key and target cut link the original intent while pending or after
delivery; a different target cut for that key conflicts. Browse and dispatch
through the same `sensor requests` and `sensor dispatch` commands, with the
original ordinary scalar target.

Keep the original profile selectors, plan files, source input and target inputs
to replay an accepted occurrence. Exact replay returns the original condition,
requests and receipt after both heads advance without executing Python or
opening evaluator CAS. Replay requires the original authenticated workspace
evidence to remain readable. This route covers one authored mapped input and
its exact original producer child in local SQLite. The producer's activity
is evidence at the pinned workspace cut. Cursor comparison and exact request
deduplication happen in the native store's own transaction. This does not
reserve a target slice across stores, suppress activity under another trigger,
or treat pending target delivery as a producer observation.

## Reserve one explicit target slice

Use evaluation profile `version: 4`, the single-target and `mapped_condition`
fields from version 3, trigger `ordinary-sensor-v1:mapped-slice-v1:<name>`,
and `target_slice: {"asset":"load-output","partition":"day-1"}`. Supply one
canonical, deployment-owned native asset key and an explicit partition key.
Use the same keys for every participating trigger targeting that slice in this
database. The evaluator cannot supply or change that scope. The target remains
the same ordinary scalar task; the declaration does not publish a materialization
or verify that an external effect occurred.

The mapped source decision still uses the original workspace cut. False and
unknown decisions advance the evaluator cursor if accepted and create no request
or reservation. If the evaluator takes an eligible proposal, the SQLite writer
checks the original cursor and binds the accepted intent to the slice in one
transaction. A different request for the same slice receives
`SENSOR_TARGET_IN_FLIGHT` if there is a pending scoped intent, a queued native
write, or an unreleased native write reservation for the slice. Whole-asset
native writes also overlap it. This refusal leaves the cursor and accepted
requests unchanged. Use a fresh occurrence to retry after the slice settles.
Requests for other slices can still progress.

Dispatch with the same version 1 dispatch profile, using the retained request
key and exact plan and inputs. Dispatch creates the original logical run and
projects its scope to the normal native write declaration atomically, then uses
the ordinary claim and acknowledgment. Success releases the native reservation;
an expired uncertain claim remains held. Exact rediscovery can still link the
original intent, and occurrence replay still returns the original report and
receipt. A changed scope for the original request or a crossed target at
dispatch is refused.

This policy covers this opt-in route in one active Linux SQLite store. It
checks the current native exclusion at request acceptance in addition to the
pinned producer report. It does not schedule other kinds of triggers, infer
scope from inputs or code, arbitrate aliases across databases, or provide
campaign coverage. Inactive restore and activation refuse a store with
retained scoped requests.

Acceptance is not delivery or task execution. After evaluator exit or restart,
the existing native dispatcher scans pending intents, creates or finds the
original logical run, plans its exact catalog root, and acknowledges it.
Source capture checkpoints and destination-confirmed consumer progress have
their own commands and are not advanced by evaluation or delivery.

This is an explicit owner-prepared local route. General triggers,
automatic polling, protected targets, PostgreSQL evaluator acceptance, and
activation/replay across a changed deployment incarnation are outside this
slice.

## Focused verification

Run `cargo test --locked --offline -j 1 -p flow-store --lib atomic_sensor`
for the native transaction checks. With an independently verified wheel
from the same source cut, run
`python3.13 -B tests/installed/ordinary_sensor_atomic.py "$wheel"` and
with `--multiple-targets` for atomic publication, replay and refusal across
several target cuts.
Add `--rounds` to repeat the competing evaluation on new and established
cursor heads. Add `--exact-cut` to check that dispatch waits for acceptance and
plans only the accepted request's exact catalog cut, even after a later
evaluation publishes another cut for the same task.
The installed oracle uses a deterministic barrier in two ordinary evaluator
bodies and verifies the stopped SQLite evidence. A separate native dispatcher
process exits after committing creation of the run, before planning its root
or acknowledging the intent. On reopen the pending intent and original run
are both visible; only exact replay admits the root and acknowledges delivery.
This exercises the stock SQLite store and the installed evaluator. It does not
exercise an external destination effect.

For the mapped sensor journey, use a fresh virtual environment with the exact
wheel installed. Set `RF_MAPPED_SENSOR_INSTALLED_PYTHON` to its absolute Python
path and `RF_MAPPED_SENSOR_INSTALLED_FLOW_LOCAL` to the installed
`flow_sdk/_bin/flow-local`. Run:

```sh
cargo test --locked --offline -j 2 -p flow-store --lib \
  sparse_port_planner_reads_exact_date_region_pins_at_the_original_cut
```

The Rust fixture provisions genuine workspace evidence and invokes the
installed sensor, request inspection and dispatch commands. It holds one
evaluator after it has read the eligible proposal, accepts another at the
same cut and cursor, and checks that the contender is stale. It also checks
pending rediscovery, original delivery and post-delivery replay.
The same fixture also exercises scoped requests: competing triggers share one
slice despite different target cuts, while an independent slice progresses.
It checks the intent-to-claim handoff, uncertainty and release after success.

## Dispatch one accepted request

```sh
flow-local sensor dispatch /private/sensor/dispatch.json \
  --python /private/venv/bin/python
```

The accepted evaluation response lists `requests` with each accepted `key`
and `catalog_cut`. An exact evaluation replay returns the same list even
after those requests have been delivered. Use the reported `key` to select
one request for dispatch.

If the response is unavailable, browse accepted requests with
`flow-local sensor requests /private/sensor/requests.json`. The owner-private
version 1 profile contains `database`, `namespace`, `incarnation`, `trigger`,
`limit`, and optional `after`. Results are ordered by request key.
Pass the returned `next_after` as `after` for the next page. Start again
without `after` to discover new requests that sort before an earlier page.
This read-only command returns each key and exact cut, whether delivery is
pending, and the retained logical run ID when one exists. Delivery does not
prove task execution or settlement.

The owner-private version 1 dispatch profile contains `database`, `namespace`,
`incarnation`, `trigger`, `request` (the accepted request key), `target_plan`,
`target_task`, and `target_inputs`. The target must reproduce the exact cut
accepted for that request. An unknown key or crossed target is refused before
creating a run. The dispatcher creates or finds the original run, admits its
root, and acknowledges delivery using the native trigger ledger.

An ordinary scalar return settles under the existing claim and is reported
with its receipt. Exact replay returns that receipt and value without running
the task again. Concurrent dispatchers use the same native claim; a live
unsettled attempt reports `waiting`, and an expired uncertain attempt is held.
Run explicitly; a completed evaluation still does not start a dispatcher.

The installed `ordinary_sensor_atomic.py "$wheel" --dispatch` journey covers
the normal command, crossed-target refusal, recovery after a lost run-creation
reply, and replay of an accepted `False` without repeating the task body.
