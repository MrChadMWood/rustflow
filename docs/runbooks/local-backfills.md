# Run backfill campaigns

Run, repair and restore fixed UTC daily backfill campaigns. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Backfill a flow on a deployment

`rflow backfills` runs a registered flow once per member of a range or a key
list on a shared deployment (a project target, `--backend` or `--profile`).
The flow must be applied (`rflow project apply`); the campaign pins the
flow's revision at creation, so a later apply does not change what its
members run. Workers whose roles hold `automation` (the default) admit the
members; nothing else has to run.

```text
rflow backfills create orders --every 1h --from 2026-12-01 --to 2026-12-08 --target prod
rflow backfills create orders --schedule nightly --from 2026-11-01 --to 2026-12-01 \
    --reprocess failed --max-active 8 --target prod
rflow backfills create orders --keys days.txt --order sequential --target prod
rflow backfills list --target prod
rflow backfills show orders.bf-3f9a1c0e2b7d --target prod
```

- A range is `[--from, --to)`, each a `YYYY-MM-DD` date or an RFC 3339 UTC
  instant; `--schedule S` takes the ticks of the flow's schedule S, `--every`
  aligned instants. `--keys FILE` lists one key per line (`#` starts a
  comment). Each member is the run `NAME:KEY`; a body reads its key with
  `rflow.local.run_context().key`.
- `--reprocess missing` (the default) skips keys that already succeeded
  under the schedule or an earlier backfill of the flow and passes over the
  ones that failed or are still running; `failed` re-runs the failed keys;
  `all` runs every member.
- At most `--max-active` members (default 4) run at once, `--batch` are
  admitted per step. `--order sequential` runs one at a time; after a
  failure `--on-failure wait` (default) stops, `skip` goes on, `fail` ends
  the campaign recording the rest `predecessor_failed`.
- The same command again replays; the default name is derived from the
  options, so use `--name` to start a second campaign with the same ones.
  `list` shows each campaign's state, `started_by` and progress; `show` adds
  coverage counts (pending, running, succeeded, failed, cancelled, skipped by
  reason) and a page of members.
- `pause NAME` stops admission (running members finish), `resume NAME`
  restarts it, `cancel NAME --reason TEXT [--runs]` ends the campaign,
  records pending members `cancelled` and, with `--runs`, cancels the
  running ones. Admitted members and their runs are kept.
- `repair NAME KEY` re-runs a failed member as a linked rerun of its run;
  the members waiting behind it then go on.
- A member whose worker was lost is held like any task (see
  [held tasks](held-task.md)); the campaign never passes it, and
  `rflow recovery` resolves it.

## Fill schedule gaps automatically

To have a deployment fill its schedules' gaps by itself, opt the flow in
with a `backfill:` block in the project file and apply it:

```yaml
flows:
  settings:
    orders:
      backfill:
        lookback: 30d          # required: a duration, or a date such as '2026-11-01'
        max-active: 2
      tasks:
        publish: {backfill: false}
```

```text
rflow project plan --target prod --out plan.json   # create condition nightly.fill
rflow project apply plan.json --target prod
rflow schedules show nightly --target prod         # the policy under "backfill"
rflow backfills list --target prod                 # started_by: policy nightly.fill
```

- Each schedule of the flow gets a policy `SCHEDULE.fill`. It fills a tick
  inside the lookback that never ran: coalesced under `catchup: latest`,
  missed, past `start-deadline`, skipped for the run limit or by an
  operator. A tick that failed is never re-run automatically; use
  `rflow backfills create --schedule S --reprocess failed` for that.
- It starts one backfill campaign `SCHEDULE.fill-KEY` at a time, and the
  next only after that one completed or was cancelled. Steer it with
  `rflow backfills show|pause|resume|cancel|repair` like any campaign.
- `tasks.TASK.backfill: false` leaves a task, and the tasks after it, out
  of automatic backfills (`skipped: not_selected`); scheduled runs still
  run it.
- Pausing the schedule pauses its policy; removing the block retires it.
  The fields are in [the project-file reference](../formats/project-file.md#automatic-backfill).

The sections below describe the earlier SQLite capture campaign
(`rflow backfill`, singular), which is separate.

## Run a fixed UTC daily backfill campaign

`rflow backfill` operates one durable SQLite campaign with a compact UTC
epoch-day range, one stage per day and ordered one-day applies. The local
adapter reads immutable JSON key/value updates from owner-private files and
applies them to a separate SQLite destination. `rflow capture init WORKSPACE`
creates the native workspace; `rflow backfill init-target TARGET` creates a
private destination and returns its identity. Keep both databases and the CAS
in place across restarts.

Create a mode-0600 profile with the absolute `workspace`, `source`, and
`target_path` paths, `destination_identity` from `init-target`, and an exact
`target_scope` (`namespace` from the workspace, `consumer`, `target`,
`target_incarnation`, `generation`). The `campaign` object specifies:

```json
{
  "version": 1,
  "name": "orders-history",
  "first_day": 20000,
  "last_day": 20999,
  "source_snapshot": "sha256:<immutable source root>",
  "reprocessing": "all_selected",
  "ordering": "previous_day_from_scope_origin",
  "admission": {
    "request_page_days": 17,
    "max_active_fetches": 2,
    "max_unsettled_stage_days": 3,
    "max_stage_bytes_per_day": 1048576,
    "max_unsettled_stage_bytes": 3145728
  }
}
```

This scope starts at the selected first day of a provisioned destination.
`all_selected` requests every member of that immutable campaign; it does not
reauthorize an earlier destination operation. Fetch claims are independently
bounded and can overlap. The staging window reserves one full per-day byte
allowance for each position even when later fetches finish first. The byte
budget bounds unsettled work, not accepted history retained in the CAS.
The native envelope permits 1–64 requests per evaluation; the selected total
is independent of that page size.

Number the source slices from zero in UTC day order. The file `N.json` is an
array of distinct `{"key":"order-1","value":3}` rows (`[]` means completed
empty). Verify each slice against the campaign's immutable SHA-256 tree.
The leaf hashes the UTF-8 bytes `rustflow/utc-snapshot-leaf/v1<NUL>DAY<NUL>DIGEST`
where `DIGEST` is the `sha256:` digest of the exact day file. Each internal
node hashes `rustflow/utc-snapshot-node/v1<NUL>LEFT<NUL>RIGHT` with child
digests in left/right order. Pad the leaf list to a power of two; the padding
is outside selected membership. Each mode-0600 `N.proof.json` stores
`{"siblings":[...]}` in leaf-to-root order. The cursor and pins do not need
to scan or regenerate the source tree.

```sh
rflow backfill provision "$profile"
rflow backfill inspect "$profile" 0
rflow backfill queue "$profile"
rflow backfill stage "$profile" 0
rflow backfill apply "$profile" 0
```

Advance the request frontier with `queue` when it reaches the staging
window. Read selected membership in bounded pages using `inspect` and its
`next` index. Distinct `stage` invocations may run concurrently within the
reported policy. Reopen an interrupted fetch with the same `stage PROFILE
INDEX` command. A missing or substituted slice, unavailable proof, or
storage error returns the attempt's fence when the read has stopped and
acceptance has not started. If the process was lost, its successor waits
for the original 60-second stage lease to expire. It claims the same
reserved day under a new epoch; the old epoch cannot accept. After
acceptance, `stage` reopens the original receipt with the source and CAS
offline. Authenticated bytes that fail row validation instead record an
immutable failed stage, release the active fetch slot, and block apply at
that day.

### Repair one failed day

A failed day blocks apply for itself and every later selected day; a new
campaign over the same destination scope, including one that selects only
later days, is refused. To repair the day, the owner writes a mode-0600
authorization naming the exact failed stage and the corrected bytes:

```json
{
  "failed_stage_commit": "<receipt.completion.commit from the failed stage>",
  "replacement": "sha256:<digest of the corrected day file>",
  "actor": "local-owner",
  "reason": "corrected-vendor-export"
}
```

```sh
rflow backfill repair "$profile" 1 "$authorization" "$corrected_day_json"
```

The corrected file is a private row array in the same format. An empty
repair is exactly `[]`. A crossed commit, another day, a digest mismatch,
invalid rows or an unknown field is refused before any native write. The
repair runs one fenced, retry-safe fetch under the campaign's active-fetch
limit and accepts only the authorized bytes. The original failed stage,
its attempt and receipt are kept. `inspect` still shows the failed
`stage_commit` with `stage_succeeded: false`, plus a `repair` object with
the authorization, state and repair commit. `stage` then returns the
repair receipt. An exact replay of `repair` returns the original result
using only the authorization. A different authorization for the same day
is refused.

Resume with the usual `apply` commands. The repaired day is still the first
unsettled day, so later days wait until it settles. Accepted unaffected
days keep their original stage receipts and are not fetched again.
Each day has at most one repair, and only a stage that failed definitively
can be repaired. The pinned `source_snapshot` stays unchanged. The repair
is recorded beside it. A repaired campaign is outside the supported
inactive restore copy, so `recovery-status` and `recovery-deactivate`
refuse it.

The active limit counts reserved fetch days, including a day waiting to
recover, and allows one live fence per reserved day. The staged budget
continues to reserve one allowance per unsettled window position.
Lease expiry does not kill an old process. In particular, the budgets are
not a hard bound on stale-process memory, temporary CAS writes, or
retained CAS history. A stale process has only the same immutable input
and content-addressed CAS write; it cannot accept the stage or apply.

Apply can only advance the first unsettled day. A
nonempty accepted no-change update still requires a durable destination
receipt; completed empty has separate stage evidence and no apply.
After an uncertain dispatch use `hold` and `recover` with the original
index. `recover` uses the original durable destination confirmation and
does not reapply the input. `cancel PROFILE REASON` closes fresh admissions;
it does not stop an already authorized process or erase its evidence.
Stock scheduled catch-up and retained-occurrence selection remain available
for their original schedule-owned decisions; they are not campaign paging.

### Declare what a failed or empty prior day means

By default a failed day blocks every later day until it is repaired, and a
completed-empty day lets the next day apply. To choose another response,
add a `predecessor` object to `campaign` before `provision`:

```json
"predecessor": {"satisfied_by": "materialization", "on_unsatisfied": "skip"}
```

`satisfied_by` names what the previous selected day must have produced:

- `task_success`: its stage succeeded and the day settled. A completed-empty
  day counts.
- `materialization`: its stage produced rows and their apply was confirmed.
  A completed-empty day does not count.

`on_unsatisfied` names what happens to the next day when the previous day
failed, was skipped or failed before execution, or (for `materialization`)
completed empty:

- `wait_for_repair`: the day waits. `apply` returns `"status":"waiting"`
  with a `predecessor` object naming the previous day and its evidence.
- `skip`: `apply` records `"status":"skipped"` and settles the day.
- `fail_before_execution`: `apply` records
  `"status":"failed_before_execution"` and settles the day.

A skipped or failed day is not a successful predecessor, so the following
days receive the same decision. Neither outcome runs the day's apply or
changes the destination. Under `skip` or `fail_before_execution`, a day
whose own stage failed settles with `"status":"stage_failed"` when it
reaches `apply`; that settled failure can no longer be repaired. A day
whose predecessor is still unsettled, running or held always waits. The
first selected day starts the scope and has no predecessor.

`apply` from any process or installation sharing the workspace returns the
one retained decision. `inspect` shows it as each member's `disposition`.
The policy is part of the pinned declaration: a profile with another
policy is refused. A campaign with a recorded disposition is outside the
inactive restore copy.

### Admit a campaign from registered sparse UTC days

Register a dynamic integer axis named `utc_day` using the same
[partition registry commands](local-windows.md#bind-a-month-to-registered-dynamic-membership).
Use UTC epoch **days**, rather than the epoch seconds used by a monthly
window. Register a sparse space with only the explicitly selected tuples.
In the backfill profile, set `campaign.version` to `2`, set `first_day` and
`last_day` to the first and last selected day, and add:

```json
{
  "ordering": "previous_selected_day_from_scope_origin",
  "registered_source": {
    "registry": "/absolute/private/partitions",
    "workspace_id": "<workspace_id>",
    "space_revision": "<space record_id>"
  }
}
```

Number source files and Merkle leaves by selected ordinal, starting at zero.
For example, selected days `20000` and `20002` use `0.json` and `1.json`;
the second leaf still hashes UTC day `20002`. Day `20002` cannot apply
until day `20000` settles. Day `20001` has no request, empty coverage, or
destination progress.

Provision verifies the registered space and retains its membership revision
and coalesced day spans in a declaration bounded by the registry's 1 MiB
document budget. An empty selection is refused before creating work or
binding a destination. Resume and inspection use that
retained selection and the original profile pins; they do not reopen the
registry. To consume a later retirement or reintroduction, provision a new
campaign with an independent destination scope and the new registered space
and source snapshot.

### Restore and inspect a fully settled campaign

Read the original incarnation with `recovery-status`. After all selected days
have settled and the execution processes are stopped, deactivate the original
workspace and copy it to a fresh private workspace directory:

```sh
rflow recovery-deactivate --db "$workspace/native.sqlite" --expect-incarnation "$old"
rflow recovery-copy --db "$workspace/native.sqlite" --expect-incarnation "$old" \
  --target-db "$restored/native.sqlite" --artifact-root "$workspace/cas"
rflow recovery-validate --db "$restored/native.sqlite" --expect-incarnation "$new" \
  --artifact-root "$workspace/cas"
rflow backfill inspect "$restored_profile" 0
```

Use the new incarnation returned by `recovery-copy` for `$new`. In the private
restored profile, change only `workspace` to the new directory. Follow
`next` to read subsequent pages. Each settled member shows its original stage
receipt and explicit coverage. Nonempty members also show the original apply
receipt and destination confirmation, including `changed_rows: 0` for
confirmed no-change. Inspection works with the source, destination and CAS
offline. Copy and validation require the referenced CAS bytes; copy does not
duplicate them or the destination. The supported copy contains only fully
settled installed campaign execution. It cannot claim work or dispatch an
apply, and campaign activation is refused. Deactivation fences RustFlow
authority; it does not establish that an external process stopped or perform
the destination handoff.

For a public-command workload driver, `inspect`, `queue`, `stage`, and `apply`
are sufficient to drive the complete local campaign. This adapter has no
public remote source or controlled source-latency option, bulk stage/apply
command, or import of pre-staged receipts from a separate run. A driver can
time those commands, but cannot isolate network prefetch or reuse a full
pre-staged range for the merge-only benchmark without a separately supported
adapter and workload setup.
