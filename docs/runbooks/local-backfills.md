# Run backfill campaigns

Run, repair and restore fixed UTC daily backfill campaigns. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Backfill a flow on a deployment

Project backfills (`rflow backfills`) are described in
[Run flows on a schedule](schedules.md#backfill-a-flow-on-a-deployment).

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

A failed day blocks apply for itself and every later selected day; a new
campaign over the same destination scope, including one that selects only
later days, is refused. This campaign route has no repair command. To repair a
failed day that later days wait for, declare the task ordered in a project
flow ([ordered tasks and gates](../formats/project-file.md#ordered-tasks-and-gates))
and use `rflow backfills repair`.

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
