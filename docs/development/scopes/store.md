# Store boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-store`.

Replace whole-workspace execution ownership with short SQLite/PostgreSQL atomic
commands and independent task claims. Common native rules validate capabilities,
routing/group revisions, predecessor evidence, protected admission and resource
generations. User code never executes in a transaction. Accept result bundles,
materializations/checks, checkpoint/consumption changes and durable events at their
specified boundaries. Retain uncertainty and admission history across retries,
regrouping, restore and worker changes. Keep efficient current indexes and exact
export-batch membership. Do not treat SQL, S3 and an external warehouse as one
transaction. Existing candidate format/owner restrictions are implementation debt,
not invariants to preserve.

See [managed artifact references](../artifact-references.md) for the exact-byte
verification and staging/acceptance boundary.

### Partial multi-output physical writes (R32-P08)

A required multi-output materialization batch is one native bundle. Local
artifact installs happen outside the writer transaction, one output at a time,
so a producer can leave some output bytes durable when a later install fails.
On SQLite and PostgreSQL, `complete_local_materializations` verifies every
referenced output before it accepts any of them. With no, some, or damaged
required bytes it records no receipt, materialization, outbox event or
reservation release, and every key stays `in_flight`. A bundle naming only the
durable outputs conflicts with the pinned required set. The SQLite CAS-staging
observation is passive and does not settle the attempt.

The original live fence can still accept the same complete bundle once all
bytes are durable. Replay returns the same receipt. Afterwards, other bytes
under that commit conflict, while another commit or a failed completion is
stale, and no new claim is admitted. Unreferenced bytes stay orphans. Without
a pinned retry, the installed `materialize` runner does not retry staging.
After a staging error it leaves the original attempt unsettled, as described
in the local preview runbook. Exact backup repair applies only to an accepted
batch.

### Classified staging retry of a standalone batch (R32-M4-02)

A standalone all-required batch of two to four outputs (placed or not) may pin
one fixed-delay retry at create-only submission. On SQLite the policy is the
ordinary retry columns, widened by a schema check to exactly this shape
(`retry_max = 1`, fixed, no predecessors); on PostgreSQL
`invocation_ordinary_retry` admits it only in the dedicated materialization
database, with `epoch <= 2`. `record_preview_materialization_staging_retry`
on the exact live fence of an `in_flight` producer ends that attempt with the
ordinary retry audit (`preview_retry_failure`/`retry_failed` on SQLite,
`retry_scheduled` on PostgreSQL) and leaves the invocation waiting; it changes
nothing and returns `false` without a policy or with the budget spent, and an
exact replay is history only. The runner calls it only after an actual CAS
install error. Only a claim after the eligible time takes epoch 2 with a new
attempt and lease. That claim does not reserve again: the epoch-1 reservation
and anchors stay unreleased across both attempts, and acceptance of epoch 2
releases that sole reservation. Inspection reports `retry_waiting`, then the
epoch-2 attempt, and validates the retained audit and placement revision of
the first. A stale epoch-1 completion is rejected, a lost lease is held, and a
definitive failure or invalid bundle never retries.

Focused checks are `native_task::preview_materialization::tests::staging_retry`
(SQLite) and
`staging_retry_takes_one_new_fence_after_the_delay_under_the_same_reservation`
in `flow-store-postgres --test preview_materialization_postgres` (ignored, needs
`RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_STAGING_RETRY`).
`tests/installed/ordinary_materialization_staging_retry.py` covers the
installed journey on both backends.

User writes outside managed artifacts are separate external effects. A native
failure or hold after such a write records native state only. It neither undoes
the write nor reports it as published.

Focused checks are
`native_task::preview_materialization::tests::partial_physical` (SQLite) and
`partial_physical_batch_publishes_nothing_then_converges_on_one_set` in
`flow-store-postgres --test preview_materialization_postgres` (ignored, needs
`RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_PARTIAL` on a fresh database).
`tests/installed/ordinary_multi_materialization.py` covers the installed
journey on both backends.

### Ordinary run asset outputs (R32-A adjustment 4)

An ordinary local preview graph (`local-preview-v1`) may contain tasks that
record declared assets. Each such task pins its own `AssetOutputContract`
(`flow_model::result_bundle`, format `asset-output-contract-v1`) in
`invocation.required_outputs`, with `output_contract` set to the pin's digest
and declared writes covering every declared slot. The slots reuse the
standalone route's binding/coordinate derivation (`PreviewMaterialization::
ordinary_contract`), bound to the ordinary run. Other tasks keep the graph's
shared object-descriptor or local-bytes contract, so no DDL or format change is
needed; the pin is recognized by its JSON prefix and re-verified (digest, route
shape, write scope) on every read. Submission (`submit_local_asset_plan`,
`verify_local_asset_plan`) is fresh, Hold-only and retry-free for recording
tasks; placement, links, joins, cutoffs, deferral, named returns and once
scopes refuse such a graph.

Acceptance (`complete_local_materializations` on SQLite,
`Acceptance::complete_preview_asset_outputs` on PostgreSQL) verifies every
referenced blob durable in the local CAS before one transaction accepts the
outcome, materializations and check results. `AssetOutputContract::matches`
requires every slot unless the pin is subset-capable (then any nonempty
subset), no returned value, and exactly one check result per declared check on
each produced output whose subject is that output's materialization under the
completing commit. Any verdict, including `NotRun` for an unreported check, is
evidence only. Object and scalar tasks in the same graph still must not
propose outputs. The snapshot reports accepted tasks as
`TaskState::AssetSucceeded`, and nothing takes a data input from them.

Focused checks are `native_task::ordinary_assets::tests` (SQLite),
`result_bundle::asset_outputs::tests` (flow-model) and the ignored
`flow-store-postgres --test ordinary_assets_postgres` cases registered in
`tools/native_postgres_cases.py`. `tests/installed/ordinary_asset_run.py`
covers the installed journey on both backends.

### Stock SQLite keyed child admission (R32-S18)

`submit_local_keyed_child_plan` installs one unconfigured stock producer and
its authored child template in a fresh workspace. The declaration binds the
producer, its graph revision and JSON v1 output contract, the child executable
key, and the exact keyword names. Resume can verify the authored pins with
`verify_local_keyed_child_plan`.

`expand_local_keyed_children` selects that declaration and the original
successful native `Receipt`. It reads only the local CAS artifact referenced by
that receipt's accepted bundle, outside the writer transaction. The model
validates and sorts the complete projection by NFC key. The writer rechecks
authority and either reads an existing seal or inserts the canonical bindings,
ordinary child invocations and seal in one transaction. Each child depends on
the original producer and pins its canonical argument row. The bounded batch is
at most 63 children, with a 1 MiB cap on the input and aggregate canonical
key/row bytes and a 256-byte key cap; JSON depth and node limits also apply.
Successful `[]` records a seal with no children. Invalid, unaccepted, failed or
held results cannot publish a prefix.

`lookup_local_keyed_children` reopens the same seal and verifies the exact
producer, artifact, child invocations and bindings without reading CAS bytes.
Before issuing a child fence, native claim replays the bounded seal in its
writer transaction and checks the resolved dependency against the original
producer's successful receipt. Replay trusts retained metadata from the SQLite
writer; it does not establish integrity against arbitrary database rewrites.

The stock SQLite worker selects the retained successful producer receipt through
`expand_ready_local_keyed_children`. `inspect_local_keyed_children` reads the task
snapshot, original receipt and key-to-ID projection in one read transaction.
Submitting the keyed graph atomically marks its SQLite format in `user_version`
and installs the keyed attachment. Open requires the marked format and its
matching schema, including before sealing and for a sealed empty result. Preview
reads, retained link and retry proofs, and native claims also check that the
marker and attachment agree in their own transactions, so an already-open store
cannot fall back to the ordinary route when either witness is lost. The
ordinary preview format is unchanged. The
[installed keyed route](../../runbooks/local-python-tasks.md#run-keyed-children-from-one-json-result)
does not include selected rerun, inactive restore, configured placement, or
PostgreSQL.

```sh
CARGO_TARGET_DIR="$(mktemp -d /tmp/opencode/keyed-child-store.XXXXXX)" \
  CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test --offline --locked -j2 -p flow-store --lib keyed_children
```

### Fixed UTC daily campaign (R32-E)

The SQLite campaign route stores one immutable compact registration plus a
native trigger cursor. It accepts only the next bounded page, or an exact
replay of an accepted page. Fresh pages stop once accepted request progress
reaches the unsettled staging window; at most one page extends beyond that
window. Registration creates no per-day rows.

Issuing a fetch reservation atomically checks the registered pin, retained
request, ordered frontier and configured concurrency. It links and acknowledges
the original native trigger run and submits one ordinary task. Generic trigger
acceptance and delivery refuse the campaign domain; generic claim cannot claim
campaign tasks. The successful ordinary acceptance records one local verified
artifact or exactly one typed completed-empty output. Consuming either always
names the original immutable stage commit. Only the pinned local snapshot
reader and content-addressed output route uses `RetrySafe`. A reader that
has stopped without sending acceptance can return its fence immediately;
otherwise normal lease expiry retires it. Neither path allocates another
logical day reservation. A stale fence cannot accept and does not get
destination authority. Definitively invalid authenticated rows retain a
failed receipt that blocks ordered apply; a missing or mismatched export
does not record definitive failure.

The next unsettled nonempty day gets a separately gated protected operation.
Its identity is derived from destination scope and civil day; its input
selection binds the complete campaign, stage receipt and artifact. Only its
original destination confirmation or audited reconciliation settles it. An
empty day advances the same prefix with its typed stage receipt and no
destination operation. Cancellation stops fresh admission while preserving
granted attempts, exact confirmation, reconciliation and receipts. Campaign
restart reopens the original active database. Installed SQLite recovery can
also copy a fully settled, campaign-only workspace under a fresh **inactive**
incarnation. It replays the pinned request pages from the initial cursor,
checks their native run and stage bindings, rebuilds the original stage
bundles and protected apply envelopes, checks ordered reservations and original
destination receipts (including reconciled and nonempty no-change results),
and verifies each referenced local CAS object before publishing. A
completed-empty stage has its original receipt and no apply binding. Stopped
inspection exposes this evidence in bounded pages without requiring the
source, destination, CAS or running workers.

An explicit owner repair can replace one definitively failed stage
(`issue_daily_campaign_stage_repair`, format 97 `daily_campaign_stage_repair`).
The authorization names the exact accepted failed commit, the replacement
digest, actor and reason; its digest is the repair invocation's run, revision
and inputs. The repair is a separate retry-safe fetch, claimed only on the
campaign stage route, counted against the active-fetch limit, and accepted
only with the authorized bytes (exactly `[]` for empty). The failed stage
row, attempt and receipt are unchanged. The day's effective stage is the
repair receipt only through this record. Ordered apply, its protected
selection and settlement then use that receipt from the unchanged settled
prefix. Later days wait until the repaired day settles, and unaffected
accepted days keep their receipts. A day can have at most one repair.
Replay of the same authorization is exact. Another authorization, a
crossed commit or day, a successful stage, or cancellation refuses before
any write. A repaired campaign is outside the inactive copy boundary below.

A campaign can declare a prior-day `predecessor` policy (format 100
`daily_campaign_disposition`): `satisfied_by` is `task_success` (the previous
member's stage succeeded and its day settled, including completed empty) or
`materialization` (its stage accepted a materialization of the day slot that
settled through a confirmed apply). `on_unsatisfied` is `wait_for_repair`,
`skip` or `fail_before_execution`; the decision is the shared single-day
`partition::predecessor::condition::decide` over the settled predecessor.
The first selected member is the scope origin. Because a day reaches the
frontier only after its predecessor settles, a running, held or unaccepted
predecessor always waits. `gate_daily_campaign_day` decides the frontier day
in one write: wait-for-repair reports the exact unsatisfied evidence and
leaves the prefix; skip or failure before execution inserts the disposition
and advances the prefix without preparing, reserving or dispatching an apply.
Without wait-for-repair, a day whose own stage failed definitively (and has no
issued repair) settles as `stage_failed`, so later days see a failed
predecessor; a settled failure can no longer be repaired. A skip or failure
before execution is not success, so it leaves the next day unsatisfied too.
Apply preparation, claim and dispatch gating, and settlement recompute the
same decision; a completed-empty day cannot settle past an unsatisfied
materialization condition. Each retained disposition is recomputed from the
immutable predecessor evidence on read; a crossed outcome or reason is a
format error. Concurrent writers in separate processes return the one retained
decision. An absent policy keeps the original declaration bytes and behavior.

Partial, failed, repaired, disposed, unresolved or mixed execution histories are outside this
passive boundary. Both the original's deactivation and the new identity fence
native writes; neither establishes physical stop. Activation remains refused
until there is supported old-side fencing and an exact destination handoff.

```sh
cargo test --offline --locked -j 1 -p flow-store --test daily_backfill_campaign
python3.13 -B tests/installed/daily_backfill_campaign.py "$INSTALLED_WHEEL" --large
python3.13 -B tests/installed/daily_backfill_campaign.py "$INSTALLED_WHEEL" --stage-restart
python3.13 -B tests/installed/daily_backfill_campaign.py "$INSTALLED_WHEEL" --restore
python3.13 -B tests/installed/daily_backfill_campaign.py "$INSTALLED_WHEEL" --stage-repair
python3.13 -B tests/installed/daily_backfill_campaign.py "$INSTALLED_WHEEL" --prior-day-policy
```

#### Large campaign resume (R32-E)

`tests/installed/daily_backfill_large_resume.py` (selector
`daily_backfill_large_resume`) settles a 4,096-day campaign (every 97th day
nonempty) with 64-day request pages and an eight-day staging window through
the public `flow backfill` commands. Every command is a fresh process; the
journey resumes from the inspected durable position at each page boundary
and fault. It loses the operator with SIGKILL at each crash point:

| Point | Injection | Required result |
| --- | --- | --- |
| Before accepting a page, stage or apply | The journey holds `BEGIN IMMEDIATE` on `native.sqlite`; the command waits for the writer (5 s busy timeout) and is killed | No intent, evaluation, stage, apply or settled-prefix change |
| After committing a page, stage or apply | An `LD_PRELOAD` shim sends SIGKILL to `flow-local` at its first write to standard output, which follows the commit | The work is retained (exactly one page for `queue`); the resumed command replays it |
| Operator restart mid-campaign | Re-provision the same profile | The original registration reply, with no change |

Before and after each crash, the immutable request intents (position, key and
payload), page evaluations, accepted stage rows and apply bindings must be an
exact prefix of the later ones: the expansion is never regenerated and no
historical member is deleted. Provision creates no intent or evaluation.
Accepted intents never exceed the settled prefix plus the staging window and
one page, and equal 64 times the accepted pages. At the end there are 4,096
intents in 64 pages and an accepted stage for every day. Paged inspection
lists every member; sampled stage and apply receipts replay unchanged with the
member's original stage commit, and the destination has one operation per
nonempty day.

While the campaign's staging window is full (the next stage returns
`waiting`), and every 512 days, an unrelated `flow capture record` source in
the same workspace commits an ordinary native invocation, attempt and
acceptance without waiting and without changing the campaign.

```sh
TMPDIR=/tmp/opencode python3.14 -B tests/installed/daily_backfill_large_resume.py "$wheel" --out result.json
```

The run takes about 25 minutes, almost all in two process starts per day. This
is one local SQLite workspace on one host. Fairness is shown as
non-starvation of independent work while the backfill is at its admission
bound, not as a measured share. The `--stage-restart` mode of
`daily_backfill_campaign.py` (selector `daily_backfill_stage_restart`) covers
time-based recovery of a lost fetch: the reservation becomes reclaimable when
its real lease expires, with no notification.

### Automation crash matrix on independent hosts (R32-E)

`tests/installed/automation_independent_hosts.py` (selector
`postgres-automation-independent-hosts`) runs the public PostgreSQL one-day
schedule (`flow capture scheduled-register/-wake/-poll`) and the ordered merge
sensor (`flow capture ordered-sensor-wake`, `ordered-deliver
--sensor-evaluation`) on two [emulated hosts](../independent-host-emulation.md)
that share one PostgreSQL 16.4 deployment and nothing else. Each host has its
own wheel installation and its own copy of the capture workspace (its
same-host private CAS). node-b owns the merge destination.

Every crash is a whole-host SIGKILL. The node restarts as a fresh host on its
retained disk. Database-side gates hold the crash point open without a product
hook:

* Before acceptance: a separate session holds the deployment row that every
  native write shares (`FOR UPDATE`); the node's first write waits behind it
  and the host is lost. The orphaned transaction aborts once released.
* After acceptance: a deferred constraint trigger on the accepted row waits
  for an advisory lock at commit. The journey requires that the node waits in
  `COMMIT`, loses the host and then releases the lock, so the transaction
  commits after its client is gone and no reply is received. The trigger is
  dropped afterwards.

| Step | Fault | Required result |
| --- | --- | --- |
| S1 | node-a and node-b wake one occurrence behind the held row | One `evaluated` and one exact `evaluation-replay`; one evaluation and intent; one run, attempt and capture after handoffs from both nodes |
| S2 | node-a lost while its wake waits | No evaluation, intent, run or capture |
| S3 | node-a lost after sending the wake commit | Evaluation and pending intent retained; both nodes replay the same evaluation |
| S4 | node-a lost while its handoff waits (before run dispatch) | No run, admission or attempt |
| S5 | node-a lost after the admission commit (run created, unclaimed) | One run and admission, no attempt; node-b executes once; handoffs from both nodes replay the original receipt |
| S1b | Both nodes hand off one accepted occurrence at once | Both admit the same run; one claims and captures; the other claims and reads nothing and reports a definite outcome: the winner's receipt if already accepted, otherwise CONFLICT 7 `HANDOFF_ALREADY_CLAIMED` with the winner's retained status (never `not confirmed`); one run and attempt; later handoffs replay the winner's receipt |
| S6 | node-a lost while its sensor wake (revision 0) waits | Head stays at revision 0 with no evaluation or intent |
| S7 | Both nodes wake the same revision and cut behind the held row | One fresh decision and one exact replay; one evaluation and request |
| S8 | node-b lost while its delivery of that request waits (before dispatch) | No attempt, consumption or destination change; restarted, it delivers once and replays the receipt |
| S9 | node-a lost after sending the revision-1 wake commit | Evaluation and request retained; both nodes replay it; node-b delivers it once |

Finally every host is lost: a `pg_dump` of the deployment is unchanged over
five seconds (all-off means no progress), and the restarted nodes replay every
sensor decision, delivery and schedule receipt without changing the database.
The journey retains each node's commands, the blocked sessions observed at
each gate, the isolation report and the server log.

```sh
TMPDIR=/tmp/opencode python3.14 -E -s -B tests/installed/automation_independent_hosts.py \
  "$wheel" --image postgres:16.4 --out "$evidence_dir"
```

This uses emulated hosts on one machine and one PostgreSQL server without
failover. The schedule route is the stock one-day orders capture
registration; the sensor is the ordered merge sensor. Recovery after a lost
reply is by exact replay of the same deterministic occurrence or revision.

#### Held work against retry, rerun and new backfills (R32-W15)

`tests/installed/manual_policy_bypass.py "$INSTALLED_WHEEL"` installs one exact
wheel and checks two installed holds. First, an ordinary SQLite task with a
classified `retry` policy exits after its effect. Past the retry delay, CLI and
SDK resume return the original `held` report without running the body. Selected
reruns that name the held task or its blocked descendant, or expand through them
with `--include-downstream`/`--include-upstream`, are refused before creating a
target store. A held outcome is neither accepted nor a permanent failure barrier.
A rerun of the unaffected predecessor still runs.

Second, the campaign journey runs in `--held-bypass` mode. The apply for day 0
is held after its destination commit. Repeated and concurrent `apply 0` calls
from fresh processes return the original hold. A new campaign name, an edited
admission policy or day range, and a different target generation for the same
destination are all refused. These refusals cover provisioning and every
operation. Native invocations, attempts, write reservations, acceptances,
consumption, campaign rows and the destination stay unchanged. Only the original
destination receipt then settles the day, and later days apply in order.

On this route a backfill is refused by campaign ownership of the target scope
(one campaign per scope and one bound destination scope), not by the hold.
The ordinary part of this journey uses a declared once-only scope with an
authored RetryPolicy (see [declared once-only scopes](#declared-once-only-scopes-on-the-ordinary-sqlite-route)):
the policy never repeats the held task. Fresh ordinary `flow run` stores are
separate deployments. Native once-only new-run and backfill exclusion over a
held scope is R32-P30. This journey covers neither independent hosts nor
physical stop of a lost process.

### Stock named-slot selection (R32-M3-02)

`prepare_stock_named_rerun_source` verifies the exact authored stock JSON v1
fanout and a single consumer's accepted `input_read` outcome in one read-only
snapshot of the original active deployment, with the sibling already accepted
successfully. The stock JSON route classifies input read failure before loading
the consumer body. The pin carries the failed consumer's receipt, exact parameter
and slot, and original producer receipt, complete named bundle and codec
contract. Byte verification reads just the selected artifact after exact repair.

The named-input branch of `PreviewRerun` retains the full canonical named bundle
and its contract. Reopened linked reads and native claim validate the bundle
against the original producer outcome, the selected slot and decoder, the
original failed completion, and the target invocation pins. The ordinary linked
worker stages the verified object as one argument to a scalar task; the target
has no same-revision producer. Linked ancestry identifies the retained parent's
slot. The link binds the source backend; PostgreSQL uses its existing
dedicated Unix-socket local-JSON target contract and preserves the original
deployment incarnation and receipt identities. A PostgreSQL passive copy
still requires all branches to have accepted success. This path does not
authorize an in-place retry or change the stock named claim contract. Mixed
codecs, source edits, configured placement and shared storage are outside it.

Stock Linux SQLite and dedicated Unix-socket PostgreSQL support a
fresh configured named JSON graph.
Its policy, real worker incarnations, exact invocation placement bindings,
named contract and sealed slot selections publish in one transaction. The
named root accepts a placement binding only inside a fresh configured preview
install. Replacement compares the exact invocations, bindings and named graph
against the accepted policy revision. Native named claims retain that revision
and resolve the selected predecessor receipt through the same ordinary fence.
Existing unconfigured named graphs still refuse generic activation and
retrofitting; passive named recovery continues to accept only unconfigured
history. Private named origins and versioned S3 are outside the configured route.

Each fresh configured worker incarnation retains the launcher's bounded runtime
measurement (implementation, Python release, system, machine, installed SDK
version) in its registration row (`worker.runtime`; SQLite format 99, PostgreSQL
constraint `worker_runtime_v1`). It is insert-only, outside the policy snapshot,
and never derived from task code. A bound task's optional runtime pins are part
of its immutable placement binding; the claim transaction compares them with the
claiming incarnation's retained measurement and refuses a mismatched or
unmeasured runtime before admission.

### Private SQLite exact upstream lineage (R32-M5-02)

In an explicitly opted-in native `flow` build, `asset exact-upstream` reads
upstream from an **asset coordinate ID and acceptance event ID** in an existing,
trusted local SQLite workspace. Use its matching regular profile file and
explicit candidate-profile admission, as for the other native asset reads. The
command opens a read-only snapshot, not a writer or worker. It is not enabled in
the default build or public wheel and has no PostgreSQL, archive, or web route.
`flow asset dependencies MATERIALIZATION_ID` still returns only the direct
dependency response.

#### Stock SQLite producer boundary

The private reader opens a `flow_store::Snapshot` workspace. Its root is an
accepted publication binding, and every traversed edge is an exact DATA proof
from the consumer's retained admission and the producer's committed output.
The stock Linux wheel's ordinary runs and materializations instead use
`SqliteTaskStore`. An ordinary `flow run` can supply data across several
hops, but an asset declaration on the final task still produces an ordinary
task result. Stock `flow materialize` accepts an exact asset and commit. The
SQLite and dedicated PostgreSQL three-task shape admits two ordinary scalar tasks linked by
named DATA inputs to a producer of one required asset. It pins the maps in
the closed materialization DAG and their digests in the native invocations.
The middle claim requires the first exact scalar acceptance; claim checks both
acceptances before the materializer can reserve its scope. The accepted report
exposes `supplied_inputs` alongside the exact materialization; it reconstructs both pins from immutable unique
same-revision acceptances and verifies their bundles in the same read.
Control-only followers on other materialization shapes do not extend DATA lineage.

The stock SQLite catalog selects the materialization version from that store
by retained acceptance. Its bounded
[supplied-input selector](../../runbooks/local-catalogs.md#publish-the-supplied-inputs-of-one-exact-sqlite-materialization)
checks the exact asset, materialization and commit while verifying the
closed graph inside the accepted-run snapshot. It seals both named inputs on
the existing asset page, independently of passive observation, and includes
them in the native selection digest. Scheduled capture/check/consumption
receipts have their own exact selectors; ordering and verdicts do not establish
arbitrary DATA hops. OpenLineage claims and matching artifact references do
not join those records into a native graph.

The ordinary scalar slot here is the sole return value. Multiple output slots,
later materializations in a shared workspace, and authoritative historical
catalog selection require broader acceptance and pinning contracts.

The installed boundary probe checks a three-hop ordinary DAG and a separate
accepted asset with the same artifact reference. With source and CAS paths
offline, it checks the exact asset version in the stock catalog and that the
ordinary result and a missing asset both fail selection without changing the
catalog head. This probe does not qualify transitive lineage.

```sh
python3 -B tests/installed/native_lineage_boundary.py "$INSTALLED_FLOW"
python3 -B tests/installed/dependent_materialization.py "$INSTALLED_FLOW"
python3 -B tests/installed/dependent_materialization.py "$PREVIEW_WHEEL" --postgres --image postgres:16.4
```

For ordinary tasks, the stock
[ancestry command](../../runbooks/local-ancestry.md#trace-supplied-inputs-of-an-accepted-task)
uses the existing read-only ordinary snapshot and reconstructs the native
admission predecessor from the unique acceptance for the original
`(run, revision, task)` key. Stock SQLite seals one canonical map for the
complete eligible ordinary graph during the same transaction as its native
invocations and optional object plan. Inspection checks the complete retained
map against invocation digests and predecessor sets; resume also compares
it to the exact submitted maps. Missing sealed data refuses. No source,
saved plan or CAS is needed by the ancestry command.

Installed configured JSON on both local stores seals the same map in the
fresh graph transaction. A replacement leaves it unchanged. The ancestry
adapter verifies each DATA node's accepted attempt against its retained
worker registration, bound invocation and admission policy revision; the
current worker cohort is irrelevant to that proof. For a successful retry,
the ordinary preview projection checks the existing classified failure and
backoff evidence; ancestry additionally checks the contiguous attempt prefix
against each original worker and policy. Only the successful receipt supplies
DATA edges. A configured graph without a sealed map remains unavailable.

For selected SQLite linked reruns and dedicated PostgreSQL linked JSON, the
planner takes the verified source input maps and omitted DATA producers'
original fences from the same parent snapshot as the retained commits. The
canonical target link binds them to
the linked revision at admission. Validation checks the source input digest,
the selected/retained predecessor split, and the direct parent receipt against
the corresponding retained commit and outcome. The reader reuses the target
graph check, follows recomputed receipts in that revision, and stops at the
sealed direct parent pins. Python body repairs on SQLite and dedicated
PostgreSQL preserve the named input maps and use the same read path; the
repaired task's receipt belongs to the target revision. PostgreSQL linked
JSON permits one repair task, checks the retained local JSON object plan,
and requires target receipts from the active incarnation. The parent
database, source and CAS are not needed. Links lacking sealed input evidence
cannot supply ancestry.

Control-only names are computed from the retained required predecessors
minus verified DATA producers. This cannot distinguish a redundant `after`
declaration on a task that also supplied DATA. Non-JSON placement, loss recovery
and unconfigured or linked retries, explicit deadlines, deferral, named returns and
`all_done` fall outside this bounded reader. The owner-private database must retain its
native history; the query is not an integrity proof against a database owner
rewriting that history outside the native store.

```sh
python3 -B tests/installed/ordinary_upstream.py "$INSTALLED_FLOW"
python3 -B tests/installed/ordinary_placed_upstream.py "$PREVIEW_WHEEL"
python3 -B tests/installed/ordinary_placed_upstream.py "$PREVIEW_WHEEL" --postgres --image postgres:16.4
python3 -B tests/installed/linked_ancestry.py "$INSTALLED_FLOW"
python3 -B tests/installed/ordinary_linked_json.py "$PREVIEW_WHEEL" --postgres --image postgres:16.4
```

#### Opt-in reader and fixtures

```sh
cargo build --offline --locked -j1 -p flow-cli --bin flow \
  --features operator-sqlite-exact-upstream
target/debug/flow asset exact-upstream "$COORDINATE_ID" --at "$ACCEPTANCE_ID" \
  --workspace "$WORKSPACE" --profile "$PROFILE" --candidate-profile
```

Use exact IDs (`asset_coordinate:sha256:` plus 64 lowercase hex digits and
`acceptance:r128:` plus 32 lowercase hex digits); there is no current-head
default, `--head` selector, or discovery by asset name. The historical publication
lookup authenticates the selected root and binding at the event's original
`publication_cut`. A later publication of the same coordinate cannot redirect
that read, though the snapshot's `read_cut` may advance. The lookup still verifies
the existing publication chain and map; it is not a constant-time catalog lookup.

Each hop reuses the DATA proof validator behind direct materialization
dependencies, at the consumer's original admission cut. The indexed native
completion and output slot must match the original command, attempt, output
name and Result ID. The Result ID is an equality check, never a reverse lookup.
Intermediate outputs do not have to be published. The graph retains each
consumer's input name and proof, including any pinned partition mapping, while
visiting a shared physical output only once.
The command emits one JSON graph on stdout (with `--json`, under the terminal
envelope's `data`). Node indices follow breadth-first order from `root_node`;
each consumer's named proof edges have stable order.

`COMPLETE_NATIVE_DATA` means the graph exhausted the supported **supplied
native DATA** links, at whole-producing-task precision. It is not evidence of
an actual read or per-output/column derivation. Declared dependencies and passive
[OpenLineage observations](../openlineage-observation.md) are not traversal
edges or native execution authority. A named collection proof is
retained as `COLLECTION_NOT_TRAVERSED` with no upstream node and an
`INCOMPLETE` graph; a family template is not a physical output identity.
`NO_ACCEPTED_BINDING` means the coordinate was not bound at the requested
event, not that it had no dependencies. Missing or contradictory required
native evidence, malformed IDs, or an unknown acceptance fail the read.
On query failure the command exits nonzero and emits no graph: stderr carries
the error code in raw mode, and `--json` returns an error envelope with null
`data`. Limits and deadline errors do not yield truncated success. Resolution and
all hops share one inherited read operation and its hard profile bounds.
`--work-limit N` optionally tightens the metered query work ceiling (including
publication resolution), in the same units as the profile's `parser_work`.
It cannot raise that ceiling or relax any other limit.

The fixture makes genuine SQLite commits for a three-hop diamond with equal
Result IDs on distinct command/attempt/output tuples. It republishes the same
coordinate from an equal-Result sibling output, closes the writer, and invokes
the operator in a separate process to read both the original and newer accepted
graphs by ID. At the newer read cut, the historical query succeeds with the
measured exact work budget and fails with one unit less, without partial graph
output. The published collector fixture checks the incomplete frontier for two
named proofs of an empty family. Nonempty families retain their committed-slot
frontier controls without publication.

Both binaries are built from the same source below. The tests compare subprocess
JSON, verify the default build refuses the new action, and verify the direct
dependency response is unchanged in both builds. They compare workspace file
digests, including the database and WAL but excluding SQLite's transient WAL
shared-memory bookkeeping. Fixture process and worker messages are synthetic;
the reader runs no workflow or user code.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$(mktemp -d /tmp/opencode/r32-exact-upstream.XXXXXX)"
cargo build --offline --locked -j1 -p flow-cli --bin flow
cp "$CARGO_TARGET_DIR/debug/flow" "$CARGO_TARGET_DIR/flow-default"
cargo build --offline --locked -j1 -p flow-cli --bin flow \
  --features operator-sqlite-exact-upstream
RF_EXACT_UPSTREAM_FLOW="$CARGO_TARGET_DIR/debug/flow" \
RF_EXACT_UPSTREAM_DEFAULT_FLOW="$CARGO_TARGET_DIR/flow-default" \
  cargo test --offline --locked -j1 -p flow-store --lib -- \
    --test-threads=1 --nocapture exact_accepted_upstream_lineage \
    native_empty_collector_asset_preserves_named_empty_family_dependencies \
    native_two_member_collector_asset_queries_exact_physical_sources \
    native_equal_result_collector_asset_does_not_conflate_member_commands
```

[SQLite ordinary cooperative deferral](../ordinary-sqlite-deferral.md) uses the
stock SQLite with a fenced producer and continuation on the existing claim
path. Explicit classified retry and RetrySafe replacement checkpoints retain
their separate contracts.

### Stock SQLite mapped lifecycle

The [bounded native mapped lifecycle](../mapped-claim-contract.md) binds an
owner-approved checked handoff to one operation, one native attempt and its
fixed managed scalar result. Exact replay is passive; an unresolved hold
retains the original exclusion. The native API exposes no ordinary discovery
or claim path for mapped work. Historical formats 73–75 are refused.

### SQLite shared resource admission (R32-S24)

For a native ordinary task requiring both placement and exclusion, a trusted
submitter uses `SqliteTaskStore::submit_scoped_placed` to pin its `TaskPlacement`
and its complete `WriteSet` in one transaction. Worker capability determines
eligibility; the resource key is a separate, namespace-local exclusion among
participating invocations, even across runs. No special maintenance invocation
or dispatch permission is needed. The ordinary `claim` checks both and creates
the reservation with the attempt. A compatible claimant finding an overlapping
reservation gets no claim. A scoped invocation must hold on loss; a normal
successful `complete_bundle` releases its reservation atomically with the
receipt and outcome event. Failure or lease expiry alone does not release it.

`ordinary_compaction_and_ingestion_share_resource_admission` uses two native
store connections and separate workers. The trusted in-process bodies compact
and load the same disposable SQLite warehouse outside the native transaction.
The load cannot claim before the compaction's successful acceptance. The
compaction retains an ordinary `None` result with no asset materialization.
Changing the queued resource declaration conflicts; exact completion replay
returns the original receipt, while a changed valid outcome under the same
commit conflicts without changing persisted state.

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  CARGO_TARGET_DIR=target/s24-private \
  cargo test --offline --locked -j1 -p flow-store --lib ordinary_compaction_and_ingestion_share_resource_admission
```

This is native SQLite evidence, not installed SDK/CLI or PostgreSQL evidence.
The exclusion does not control unregistered writers or fence external writes,
and acceptance is not atomic with the warehouse. The fixture does not
compact RustFlow history or claim source checkpoint or asset coverage.

### PostgreSQL shared resource admission (R32-S24)

`PostgresTasks::submit_scoped_placed` pins native `TaskPlacement` and the
declared `WriteSet` together through existing PostgreSQL submission. It uses
the same hold-on-loss rule as `submit_scoped`. Placement decides who can claim;
the declared resource decides which participating claims can overlap across
runs. Successful ordinary `complete_bundle` accepts the inline result and
releases its reservation in the same control transaction.

The live fixture uses independent native worker registrations and PostgreSQL
sessions. The two task bodies run `VACUUM (FULL)` and insert into the same
disposable warehouse database, outside the control transactions. A placement
denial creates no attempt; eligible ingestion remains blocked even after the
compaction body finishes, until the ordinary null result is accepted.
Unrelated scoped work can finish in the meantime. Fresh-session receipt and
bundle lookup preserve the exact null result with no asset materialization.
Exact replay preserves the original receipt, while changing the outcome or
using a new commit with the old claim is refused.

On a disposable PostgreSQL 16.4 server listening only on a private Unix
socket, set `RUSTFLOW_TEST_POSTGRES` to the connection string for a fresh
control database. The fixture uses a role that can initialize native control
and create the separate `s24_warehouse` database, which must not already exist.

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  CARGO_TARGET_DIR=target/s24-pg-private \
  cargo test --offline --locked -j1 -p flow-store-postgres --test write_scope_postgres \
    ordinary_compaction_and_ingestion_share_resource_admission -- --ignored --exact
```

This is native PostgreSQL evidence only, not installed SDK/CLI or production
deployment support. The reservation does not fence warehouse writers that do
not participate in native admission. Warehouse effects and control acceptance
are not one transaction; no retry or external finality guarantee follows.

### Combined PostgreSQL deployment format (internal)

Provision a fresh, independently allocated database, deployment incarnation,
and roles for the combined ordered/named/schedule and shared-cutoff code. The
mandatory invocation trigger is `close_object_graph_shared_ordered_v1`: the
existing statement-level `BEFORE INSERT` graph closure, with the same function
and no `close_object_graph` trigger alias. The common format gate requires the
enabled successor trigger with its exact firing definition and function body,
as well as the named acceptance and shared cutoff schema checks. Configured
stock named JSON uses the `invocation_named_returns_v4` marker and the verified
`protect_named_placement` trigger. It can bind a named producer only under a
fresh local preview policy from a Unix-socket connection and guards named
placement pins against later edits. The existing named slot manifest and
placement policy keep their respective encodings. Predecessor
cuts require the old trigger name and reject the new schema; the combined cut
rejects old, missing, disabled, or changed markers. This is not a migration or
an in-place upgrade; do not provision predecessor binaries or credentials in
the new database. Attach checks do not fence already attached processes.

Generic native attach, ordinary preview open/inspection, materialization and
catalog reads, and Unix/TLS native control, claim, acceptance and issuer
allocation use the common format gate through their existing identity checks.
Scoped side-table publication/discovery is not native attach and does not
gain native credentials or commands. Native restore and local-preview restore
also check the format and retain their inactive-copy prerequisites: ordered
state and any shared-object plan or cutoff evidence are refused, not upgraded.

On an authorized allocation, run each check against its own fresh fixture
(`pg_format`, `pg_cutoff`, and `pg_ordered` are distinct disposable DSNs;
`pg_named_socket` is the socket directory of a disposable cluster):

```sh
RUSTFLOW_TEST_POSTGRES_COMBINED_FORMAT="$pg_format" \
  cargo test --offline --locked -p flow-store-postgres --test ordinary_object_postgres \
  combined_format_requires_enabled_exact_graph_marker -- --ignored --exact
RUSTFLOW_TEST_POSTGRES_OBJECT_CUTOFF="$pg_cutoff" \
  cargo test --offline --locked -p flow-store-postgres --test ordinary_object_postgres \
  shared_object_cutoff_caps_renewal_and_is_rechecked_after_acceptance_wait -- --ignored --exact
M402_ISOLATED_PG_SOCKET="$pg_named_socket" \
  cargo test --offline --locked -p flow-store-postgres --test native_named_acceptance_postgres \
  -- --ignored --test-threads=1
RUSTFLOW_TEST_POSTGRES="$pg_ordered" RUSTFLOW_TEST_MINIO="$ordered_minio_loopback_url" \
  RUSTFLOW_TEST_ORDERED_SCRATCH="$ordered_scratch" \
  cargo test --offline --locked -p flow-store-postgres --test s3_bundle_postgres \
  ordered_capture::strict_order_checks_scoped_confirmation_and_native_write_anchors -- --ignored --exact
```

### Native executable origin (bounded local SQLite)

`ExecutableOriginPin::validate_local_scalar` consumes the workspace reader's
`RegisteredPortOrigin`, exact captured source text and actual builder
`Invocation`. It reconstructs the builder's v1 singleton/no-input scalar
preimage and compares the full invocation, including the executable revision
derived from the admitted workspace and admission. The versioned canonical pin
binds that invocation in the local native namespace to the registered plan,
definition, port/asset binding, source, callable and portable Python
requirement. It retains no source bytes and does not prove worker compatibility.

Development SQLite retains the pin and invocation in one native transaction.
`submit_local_executable_origin` permits exact replay only, and
`verify_local_executable_origin` compares the trusted pin and declaration in a
single read snapshot: absent invocation is distinct from missing/wrong retained
pin. An ordinary invocation cannot be retrofitted, and ordinary submission
cannot replay an origin-bound row. Origin-bound rows are not discoverable or
claimable through ordinary dispatch. The private Linux
`claim_local_executable_origin` checks the exact stored pin, empty inputs and
the singleton revision at the normal attempt insert seam, within the same
writer transaction as the first claim. Native lease, cancellation and hold
rules still apply. `verify_local_executable_attempt` joins the same pin to the
live deployment, worker, attempt, epoch and lease in a read snapshot. It
returns the exact origin's source digest, callable and CPython major/minor for
the trusted parent-to-worker frame, not permission to execute unchecked bytes.
The private Linux fixture transports that frame through the existing local
worker, which checks the exact UTF-8 bytes, callable and running CPython
version before parsing or evaluating the source. A rejected or missing
worker response leaves the attempt unresolved; it does not record a failure
receipt or authorize another execution.
`complete_local_executable_attempt`
can retain an inline scalar or definitive failure through the existing
acceptance transaction. Exact replay checks only retained metadata. Ordinary
completion cannot use this fence.

Restore and activation refuse origin-bound state. Use a fresh stock native SQLite
database. The [private named executable graph](../named-executable-origin.md)
now retains both executable selections; format 69 and earlier are refused at
open. The scalar origin encoding and lifecycle are unchanged.
PostgreSQL has no producer, reader or dispatch route for this pin. The
scalar worker check is exercised by the private fixture, not public dispatch
or asset acceptance.

### Ordered capture history reads

`SqliteTaskStore::read_capture_order` feeds the
[sparse-order planner](core.md#sparse-accepted-capture-ordering-r32-m4-04)
from a single passive native snapshot. The trusted caller supplies the
authorized workspace, source, exact source cut, and consumption scope
independently of the exact proposal. From revision zero, the reader checks
contiguous accepted coverage (including completed-empty rows), then uses the
native nonempty history reader to validate and return exact whole batches.
It refuses a cut above 4,096 revisions, a continuation after 32 nonempty
batches, and incomplete coverage. A terminal ordinary page alone is not a
coverage proof.

`read_capture_order_suffix` takes an explicit
`CaptureOrderSuffix`: the exact revision and commit of the left-context batch
and of the first nonempty batch in the suffix. The same snapshot validates
them as the first two accepted nonempty records in the scanned range. It
checks every revision from the anchor through the authorized cut, verifies
completed-empty gaps against their retained outcome digests, and refuses an
intervening nonempty record or missing coverage. The bounds are 4,096 source
revisions and 32 nonempty batches, both including the anchor. The read does
not attest to history before that anchor; the anchor is not selectable and
its consumption still needs independent positive evidence. Later selected
units keep their actual predecessors even when the proposal omits them.

Within the same snapshot the read joins exact in-cut materialization IDs to
the scoped consumed-input index, retained native acceptance, confirmation
payload and invocation pins. It neither contacts the destination nor loads
artifacts. A confirmed no-op is positive evidence; a missing index entry is
unknown. Conflicting retained data fails the read, not the predecessor. The
fixed source cut is not a global watermark: a new passive read at the same
source cut can see a later accepted confirmation. SQLite uses one WAL read
transaction.

The snapshot can explain a prerequisite. It cannot certify current
eligibility, acquire a reservation, establish non-start or authorize work.
No negative outcome, scheduling path, or write/schema change is introduced.

#### Atomic grouped consumption (SQLite and PostgreSQL)

The ordered route on both stores remains strict by default. Plan a proposed
strict group into separate invocations, each with its own exact predecessor
and confirmation. Submitting the group as one strict invocation is refused.
An owner can instead provision a **fresh scope** with
`bind_grouped_ordered_capture_scope` and submit through
`submit_grouped_ordered_gated_consumption`. The scope retains its acceptance
mode and cannot switch between strict and grouped, even with the same policy
digest. The group must be a contiguous segment of whole nonempty capture
batches in source acceptance order. A singleton tail is also valid under
this contract. Exact origin or suffix pins identify the external predecessor.
Internal adjacency declares application order, not successful executions.

`bind_grouped_ordered_scope_after_completed_empty` supports the explicit
completed-empty anchor. It needs the retained source receipt for the exact
prior window and the group's first batch in the declared next window. Only
the task-success predicate accepts that empty receipt; the materialization
predicate continues to wait. Sparse nonempty order does not infer a civil
day or a materialization from a gap.

The existing ordered claim checks external predecessor evidence and reserves
the operation, every exact input application, and the declared write scopes
in one transaction. Reservation does not credit any member or allow
destination I/O. The trusted destination must wait for fresh fenced dispatch
authorization, apply the exact ordered intent atomically, and return one
verified receipt for the full list. The stable operation binds the scope and
ordered input IDs, not a run or cut; regrouping cannot move past an existing
per-input reservation or receipt. A confirmed group can satisfy the external
edge for a later group in that same scope. This is not a receipt for separate
strict invocations. An unresolved or held group still leaves its successor
waiting; independently eligible scopes with disjoint writes can proceed.
Use the existing original-receipt reconciliation path after lost
acknowledgment, not another dispatch.

PostgreSQL implements the same contract with the same method names on
`PostgresTasks` (`bind_grouped_ordered_capture_scope`,
`bind_grouped_ordered_scope_after_completed_empty`,
`submit_grouped_ordered_gated_consumption`) and the same group operation
digest (`capture_order::atomic_group_operation`). The scope row stores its
contract in `ordered_capture_scope.acceptance` (`strict-per-batch` or
`atomic-group-in-source-order`, schema marker
`ordered_capture_scope_acceptance_v1`); a database without the marker is
refused on attach. Submission and the claim transaction recheck that the
retained recipe's `atomic_group` flag matches the scope contract, so a strict
scope refuses a group as one invocation and a grouped scope refuses a strict
declaration. Status and reconciliation resolve a group only when every member
is consumed by the same original confirmation. A passive order read with the
wrong acceptance mode for a bound grouped scope is refused on both stores.
The stock merge destination applies one batch per operation and refuses a
grouped contract; the plain stock inbox accepts one.
Native cases on both stores run with `tools/test-grouped-order-cases.sh`
(private `CARGO_TARGET_DIR`, cached `postgres:16.4`); the installed journeys
are `tests/installed/grouped_inbox_delivery.py` and
`tests/installed/grouped_postgres_inbox.py`.

The public installed routes expose the contract explicitly; see
[grouped delivery](../../runbooks/local-captures.md#deliver-an-explicitly-declared-source-order-group)
for SQLite and
[grouped ordered delivery](../../runbooks/postgres-preview.md#deliver-an-explicitly-declared-ordered-group)
for PostgreSQL.

This is a native local entry point tested with the atomic SQLite destination
inbox. It does not enable grouped sensors, checked-sensor scopes, the stock
singleton orders merge, passive copies of grouped history, or PostgreSQL
grouped execution.

#### Stock PostgreSQL ordered destination

`flow capture ordered-* --destination-postgres` replaces the local inbox file
with an external PostgreSQL destination for strict plain delivery. The native
side is unchanged: the same consumption kind, scope binding, ordered gate,
dispatch authorization, hold and audited reconciliation. The adapter
(`flow-cli` `ordinary_capture/remote_postgres.rs`) implements
`LandingDestination` for `flow_runtime::capture_inbox::dispatch_ordered_local_landing`,
which verifies the exact local landing bytes before reservation. Its
`apply_once` writes those bytes and a receipt keyed by the stable operation in
one destination transaction; `DestinationLookup` and
`DestinationReconciliation` read them back through a separate, verified
read-only lookup role. An ambiguous reply permits one lookup and never a
second apply. Repeat delivery of a settled or held attempt returns before any
destination connection. The destination schema and receipt are specified in
[the destination format](../../formats/postgres-ordered-destination.md).

Native cases: `cargo test -p flow-cli --bin flow-local remote_postgres --
--include-ignored` with `RUSTFLOW_TEST_DESTINATION_POSTGRES` set to a
disposable PostgreSQL 16 superuser keyword DSN over a private Unix socket
(trust authentication). The ignored case drops the COMMIT reply through an
in-test TCP proxy, reattaches by operation, refuses a second submission and
an unavailable, denied or writable lookup role, and detects changed effect
bytes. The installed journey is
`tests/installed/ordinary_postgres_remote_destination.py WHEEL`.

#### Retained capture freshness evidence

Stock SQLite manual and scheduled captures atomically retain source progress and
the accepted receipt. A nonempty capture also retains the exact landing bundle.
The native `source_capture` row contains the source, revision, commit, cursor,
window, schema and optional batch digest. The orders snapshot's seal is a source
sequence boundary, so it cannot establish event-time completeness. The accepted
row's `cutoff_accepted_at_ms` only accompanies a deadline-bearing invocation;
neither stock capture route declares that deadline.

The [source-built `asset freshness` candidate](../../formats/local-event-time-freshness-v1-candidate.md#passive-assessment)
authenticates a genesis grant, an exact publication acceptance and member,
and the retained prepared-Python producer. The stock wheel runs `flow-local`
against the native task store. Stock SQLite admits the bounded
[`timestamped-sample-orders-v1` first-window route](../../runbooks/local-capture-freshness.md#assess-one-owner-attested-event-time-prefix)
with both independent owner pins. The source snapshot and attestation go to a
source hold; the pinned policy goes to a separate hold. Both use the normal
local immutable CAS in owner-private roots excluded from reclamation. A held
observation must rederive the exact landing and target the stock invocation
before the existing fenced transaction attaches the canonical reference to the
accepted row. The original deployment, fence, commit, window, schema,
materialization/Result, operand digests and lengths are covered by the closure
commitment. The database also verifies the pinned admission; the ordinary
bundle, receipt, checkpoint, outbox and archive encodings stay the same.

The stopped reader verifies the selected capture and attachment in one
SQLite snapshot, then reopens both immutable holds. Missing or crossed
operands fail the read. Metadata-only replay compares the original pins and
cannot assess a missing hold, restore it or authorize a different policy.
Custody stays with the deployment owner; there is no cleanup on an uncertain
publication or reply. The settled manual capture preview can fence the
source and publish a passive copy through the existing SQLite backup
transaction. The copy validates the same accepted closure and syncs all four
exact objects in independently provisioned target roots before publishing the
target database. Validation checks those target roots again. A completed-empty
suffix of the same source is retained without supplying testimony. Pending
attested history and unrelated workflows are outside this route. Generic
copy and both activation paths still refuse attested history. The format-76
fixtures exercise the separate candidate context.

Stock Linux SQLite records one native Unix-millisecond clock sample in
`capture_landing_clock` in the same transaction as `checkpoint::record_advance`
for a nonempty accepted capture. An exact replay returns before sampling again.
The table is insert-only and keyed by the original accepted commit. An inactive
copy retains the sample; restore validation checks that only nonempty captures
have one. The capture envelope, receipt, and checkpoint retain their original
identity and encoding. Private test formats 76 and 77 keep their prior schemas;
formats 84 through 86 are refused by the stock opener.

[`flow capture freshness`](../../runbooks/local-capture-freshness.md#assess-one-exact-capture-landings-recency)
selects the landing and clock in a single read-only native snapshot and shares
the catalog's exact capture receipt verification. It never substitutes an
attempt deadline, scheduled occurrence, later empty receipt, archive time, or
catalog read time. Event-time freshness needs separate retained source evidence.

#### SQLite ordered inbox native reservation

`bind_ordered_capture_scope` requires the trusted active deployment and an
independently specified exact consumption scope, source, policy digest and
first singleton capture. The indexed immutable binding does not depend on
run, attempt, cut or grouping. Provision all ordered scopes **before any
consumption declarations**. This deliberately refuses retrofit: old
confirmation-only rows lack an exact scope pin and an existing grant cannot
be fenced retroactively by activating an ordering rule. The first capture
must be verified at a bounded complete source-origin cut. Source selection
cannot be changed within an activated consumption scope.

`submit_ordered_gated_consumption` retains the exact request and either the
registered initial unit or the required exact previous and current batches in
the immutable native gate recipe. Only one whole singleton batch is a unit.
The SQLite `BEGIN IMMEDIATE` claim transaction rechecks the bounded source
coverage, the stable operation and scope, and exact retained confirmation in
that scope; only then can the existing claim reserve its declared write
scopes and repeat keys. Unknown predecessors return `None` without consuming
an attempt, key or scope. A newer confirmation can satisfy the same retained
plan across runs. Reservation still requires a separate fresh dispatch grant.

The focused P27 SQLite journey covers strict wait-for-repair for two
consecutive day-labelled nonempty captures. Wednesday's destination write
commits, but native acceptance rejects a mismatched receipt. Cancellation
preserves the original attempt as a recovery hold. With a different run,
worker, and nonoverlapping write scope, Thursday still cannot reserve and has
no attempt or confirmed input. Neither a destination receipt by itself nor a
rejected operator reconciliation advances native progress. Only audited
reconciliation against the exact original terminal inbox record enables
Thursday's first admission. A read-only reopen finds both native receipts
and their exact consumed-input links. This is a native capture-order check,
not the [dense-calendar gate](#native-dense-calendar-gate-r32-w23), repair of a terminal `AcceptedFailure`, or
installed operator qualification. Run:

```sh
cargo test --offline --locked --jobs 1 -p flow-store --lib native_task::capture_order::tests
```

For P28, a trusted SQLite caller (or PostgreSQL, see below) can use `bind_ordered_scope_after_completed_empty`
to start a fresh scope at an exact accepted empty source revision and commit,
before any nonempty batch in that source. `CompletedEmptyOrder` pins the
expected prior and next source windows and the predecessor predicate in the
scope's policy digest. These windows come from trusted schedule preparation;
adjacent source revisions alone do not imply adjacent calendar days.
`AfterCompletedEmpty` binds the first nonempty successor's exact revision and
commit. Reservation rechecks the accepted empty outcome and verifies that
the selected singleton is at the next revision and has the expected window.
An empty poll from another window, a missing poll, and a generic success
receipt without source acceptance cannot provision the boundary. An ordinary
initial declaration cannot bypass it, and an ordinary `After` edge cannot
name the empty acceptance as its prior nonempty batch.

Explicit completed-empty evidence satisfies `TaskSuccess`. It does not
satisfy `Materialization`: the same successor stays at epoch zero under
wait-for-repair. `read_completed_empty_capture` verifies the retained outcome
against the exact source, revision, commit and window and returns the original
native receipt without granting readiness. Later nonempty units use the same
strict `After` edge as nonempty-origin scopes. The scope starts without any
consumption declarations, so a later edge cannot bootstrap from the empty
boundary: it needs the immediate nonempty predecessor's accepted confirmation
in that same scope. A committed destination write, or a confirmation in
another scope, is not enough. The ordinary `Initial` and `After` recipes keep
their exact v1 encoding; only `AfterCompletedEmpty` retains the extra policy
and next pin.

The P28 test in the command above runs Thursday's first delivery and Friday's
strict successor after a completed-empty Wednesday. Friday waits even after
Thursday's destination commit and only reserves after native confirmation.
The test verifies exact predecessor evidence, receipt replay after reopen,
and continued refusal under the materialization and wrong-window bindings.
This is an explicit source-origin boundary, not dense calendar activation,
a change to sparse ordering after a nonempty batch, or an installed caller.

Unqualified protected consumption and combined claims cannot reserve in an
ordered scope. Legacy confirmation-only claims are refused in an ordered
file because those declarations are unscoped. Ordinary tasks and independently
scoped protected consumption still follow native placement and exclusion.
Ordered rows are omitted from the unqualified gated worker's candidate route;
the trusted caller explicitly selects the ordered reservation. No ordered
hold transfers, restore copy or restored activation, general grouping,
or installed caller is enabled. The builder must provision
the existing inbox from the same deployment-owned scope and writes; the
native store does not choose or write a destination.

#### Sparse versus dense order over one history (R32-W23, W02)

`sparse_order_omits_empty_day_while_dense_day_needs_explicit_coverage` accepts
a nonempty Monday capture, a completed-empty Tuesday poll at source revision 2
and a nonempty Wednesday capture, then reads them back natively. Under strict
sparse order, Wednesday's unit names Monday's batch as its predecessor, waits
until Monday's exact no-op confirmation in the same scope, and then reports
`PredecessorSatisfied`. Tuesday has no materialization and cannot be named as
a suffix predecessor; no placeholder file is required.

Over the same history, a dense civil-day order uses the
read-only daily predicate ([core](core.md), "Read-only daily predecessor policy").
Registered membership with a Tuesday gap refuses derivation. With Tuesday
registered, Wednesday requires Tuesday. Explicit coverage is only the exact
empty receipt returned by `read_completed_empty_capture` for Tuesday's
pinned window. Another window, Monday's nonempty commit, or an unaccepted
revision returns none. Monday's receipt cannot substitute for Tuesday. That
one Tuesday poll satisfies `TaskSuccess`, both as the current poll and as
Wednesday's predecessor, but not a required materialization of its slot.
With each configured wait-for-repair, skip or fail-before-execution policy,
the result is a definitive unsatisfied decision. If the dense view lacks
Tuesday evidence, it waits, even though the sparse edge is satisfied. A
closed missing point follows the configured policy. The answers repeat
after reopen.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::capture_order::tests::sparse_order_omits_empty_day_while_dense_day_needs_explicit_coverage -- --exact
```

That dense half is a read-side decision: the trusted caller supplies the cut
and attests membership and closed absence, as for the daily predicate. The
native dense-calendar gate below enforces the same explicit coverage at
reservation.

#### Native dense-calendar gate (R32-W23)

`bind_dense_ordered_capture_scope` provisions a fresh strict scope with a
trusted `DenseCalendarOrder`: the exact source window of each consecutive
civil slot (2 to 256 distinct digests), from schedule preparation. The
scope's origin batch must be in the first slot. The selection policy is the
calendar's `rustflow/dense-calendar-order/v1` digest and is stored with a
`dense1:` tag of the same width, so a plain `Initial` or `After` declaration,
a calendar that omits a slot, a grouped load, or a dense recipe in a sparse
scope is refused with no invocation. Declare every unit with
`OrderedCaptureBoundary::Dense { calendar, edge }`; the edge is the ordinary
strict sparse edge to the previous nonempty batch.

Every submission, recovery match and claim rechecks that edge and
the predecessor's scoped confirmation, then checks that the prior batch and the
selected batch are in calendar order. It requires
explicit coverage of each slot strictly between them: an accepted
completed-empty capture of exactly that slot's window, after the prior batch
and within 4,096 source revisions, with no nonempty capture of that window in
the same range. Missing, other-window, or contradicted coverage leaves the
unit waiting with no attempt, application key or write scope consumed. The
accepted source prefix is immutable, so a later completed-empty repair poll
for the missing slot satisfies the same retained declaration. Sparse scopes
over the same history are unchanged: they never require a placeholder file
for an absent or empty poll.

`dense_calendar_gate_needs_explicit_coverage_after_nonempty_batch` uses
Monday and Wednesday batches with no Tuesday poll. The sparse scope delivers
Wednesday after Monday's confirmation. The dense scope waits, still waits after
a completed-empty Saturday poll, and reserves Wednesday at epoch one after a
reopen once Tuesday's late empty poll is accepted. A Friday batch follows two
empty polls. Sparse Friday proceeds, while dense Friday waits for Thursday.
A landed Thursday batch, even when followed by an empty Thursday poll, is not
coverage. The test also checks exact recovery matching and the bypass
refusals above.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::capture_order::tests::dense_calendar_gate_needs_explicit_coverage_after_nonempty_batch -- --exact
```

The installed `flow-local operator-inbox-delivery` route accepts the same
calendar in its `order` descriptor ([runtime](runtime.md#sqlite-materialization-inbox-destination)).
The gate is SQLite-only: PostgreSQL refuses a dense boundary rather than
retaining it as a sparse recipe. The sensor, grouped, checked-PASS and
completed-empty-origin routes do not accept a dense calendar.

#### PostgreSQL ordered capture native reservation

PostgreSQL provides the same three trusted library commands, complete origin
and suffix reads, and strict singleton contract. The scope and recipe are
separate immutable keyed records. Ordered submission creates both the
invocation and its recipe in one transaction; exact replay checks both. Before
any consumption declarations, provisioning takes the existing deployment row
`FOR UPDATE`. All native consumption submissions, claims, and transfers first
hold that row `FOR SHARE`, so the fresh existence check after obtaining the
exclusive lock cannot miss a concurrent consuming declaration. Ordinary work
does not take the provisioning lock in exclusive mode.

At claim, after the invocation lock and declared write anchors, the native
consumption progress lock serializes the predecessor read against confirmation
publication. Under those locks, the normal claim transaction rederives the
exact edge from the fixed accepted source cut, checks the scoped receipt, and
only then reserves repeat keys, attempt and write scopes. The accepted source
prefix is immutable. Missing evidence consumes no attempt or scope. The
passive explanation API instead uses one read-only repeatable-read snapshot.
`PostgresTasks::matches_ordered_gated_consumption` also uses one such snapshot,
on the exact active deployment. It compares the retained invocation and
definition, canonical selector and edge in `ordered_capture_recipe`, bound
scope and accepted singleton capture, protected intent and contract/binding
pins, and complete `declared_write` set. `false` means no invocation; missing
or conflicting evidence on a retained row refuses. A waiting, accepted, or
held declaration can match: the read neither grants authority nor verifies
destination finality.

Both backends classify a definite order refusal as
`OrderRefused(OrderRefusal)` (`flow_core::capture_order`) instead of a generic
conflict. The edge is checked first from the request alone
(`BatchOutOfOrder`), then the scope contract (`ContractMismatch`), then the
verified order window and plan (`ScopeAlreadyInitial` for an initial request on
a later batch, `PredecessorMissing` for a prior that is not the adjacent
nonempty batch, `SelectionMismatch` for a group that skips a batch). Each
check runs in the read-only matcher or inside the declaring transaction before
any write, so that transaction rolls back. A claim-time recheck of a retained
recipe keeps the generic conflict. The stock routes report the stable
`ORDERED_*` codes (flow-model category CONFLICT, exit 7). The PostgreSQL route
reports any other conflicting or invalid rejection from its read-only
preflight, matcher, declaration or reservation, before a dispatch grant, as
`ORDERED_DECLARATION_REFUSED` (also exit 7). A claim refused for a stale
worker registration or inactive deployment reports the existing definite
`worker registration or deployment is stale or absent`; the read-only matcher
keeps the store failure for an inactive copy. A preflight selection error is
`ORDERED_SELECTION_MISMATCH`. Every later failure, and every storage or
transport failure, stays unconfirmed.
`ordered_declaration_refusals_are_classified_before_any_write` covers SQLite
(`flow-store` lib) and PostgreSQL 16.4 (`grouped_order_postgres`, run by
`tools/test-grouped-order-cases.sh`).

`PostgresTasks::resolve_ordered_s3_status` uses that same matcher and passive
confirmation/hold readers in one snapshot, rather than combining results of
separate `PostgresTasks` calls. A consumed input is not a replay unless the
receipt belongs to the exact original deployment and invocation. A hold
must still protect the original intent and complete write set.

The [fixed local inbox](../../runbooks/postgres-preview.md#deliver-a-stock-landing-to-the-fixed-local-inbox)
uses that reservation and confirmation protocol with a reserved destination
and invocation identity. Its capture reader admits only original stock orders
receipts and their exact locally verified landing references, or explicit
empty evidence. The ordinary capture page and shared S3 resolver keep their
versioned-object contract. The inbox uses a separate local transaction;
its terminal record cannot satisfy the predecessor until PostgreSQL accepts
the matching confirmation.

Unqualified ungated/gated consumption refuses the bound scope, including across
runs; a legacy confirmation-only declaration without a scope cannot claim in an
ordered database. Ordinary and once-only routes cannot claim ordered rows;
once-only transfer requires both rows to be once-only, which the ordered recipe
route is not. Both exact non-start and deliberate-repeat decision/use paths
refuse bound scopes. There is no PostgreSQL combined-consumption reservation
route. Generic and local-preview restore refuse bound state; no restore or
grouping authority is implied by plan, reservation, or a fresh grant.

Focused real fixture (when capacity is available): point the following at a
**fresh disposable** PostgreSQL 16+ database, empty versioned MinIO fixture
on loopback (fixture credentials `fixture-user` / `fixture-password`), and a
private scratch directory for the actual SQLite inboxes. Do not use a shared
database or existing bucket. The test creates `native-fixture` and enables its
versioning. It joins exact-version MinIO reads, ordered native reservation and
gate authorization, the runtime SQLite inbox adapter, and native consumption
acceptance. Before reservation it asserts a match for a waiting successor, an
absent invocation, and refusal for a different definition, bound scope,
selector, edge, first capture, write set, or a gated row without an ordered
recipe. It also covers the declared initial boundary and matches both
successors below using a read-only PostgreSQL session. The fixture checks two
different restart cases:

- A successor across an empty capture poll waits for the predecessor in its own
  scope and for the write anchor, then accepts at epoch 1. A fresh connection
  reads the original scoped receipt; exact completion replay returns that same
  receipt without calling the destination verifier. A new reservation is
  refused; attempt and inbox effect counts do not change.
- The next successor writes to the inbox but loses the worker before native
  acceptance. Fixture-only lease expiry lets native recovery create a hold.
  Repeated read-only `lookup_held` verifies the original destination confirmation
  without accepting it. Neither the original invocation nor a different ID
  with the same pins can reserve. The hold, consumer progress, source checkpoint
  and effect count stay unchanged.

This is a native test, not an installed caller. The runtime's generic
`dispatch_with_reservation` is crate-private and today's `InboxDelivery`
ordered join takes `SqliteTaskStore` and `LocalArtifacts`. The fixture uses
native ordered reserve/authorize/accept directly and the shared inbox and
held-read adapters; the trusted shared caller join and installed qualification
are still open.

Compile only (no service connections):

```sh
cargo test --locked --offline -p flow-store-postgres --test s3_bundle_postgres --no-run
```

Live focused check (requires both disposable services and the private scratch
directory above):

```sh
RUSTFLOW_TEST_POSTGRES="$disposable_pg_url" \
RUSTFLOW_TEST_MINIO="$disposable_minio_loopback_url" \
RUSTFLOW_TEST_ORDERED_SCRATCH="$private_scratch" \
  cargo test --locked --offline -p flow-store-postgres --test s3_bundle_postgres \
  ordered_capture::strict_order_checks_scoped_confirmation_and_native_write_anchors -- --ignored --exact
```

#### PostgreSQL completed-empty ordered boundary (R32-P28 / W22)

`PostgresTasks::bind_ordered_scope_after_completed_empty` provides the strict
SQLite convention above on PostgreSQL. Under the exclusive provisioning lock
it requires exact completed-empty evidence for the declared prior window at
the pinned source revision and commit, and no nonempty batch through that
revision. The scope policy is the `CompletedEmptyOrder` digest, so a later
declaration cannot swap the predicate. `AfterCompletedEmpty` retains the order
and the first nonempty successor's pin in the ordered recipe; `Initial` and
`After` recipes keep their previous bytes. Every submission, match and claim
rechecks the empty receipt in its own transaction, requires the successor at
the next revision and in the declared next window, and then applies the
predicate. `TaskSuccess` is satisfied by the explicit empty receipt;
`Materialization` leaves the successor at epoch zero under wait-for-repair.
Later units use ordinary strict `After` edges and need the previous nonempty
unit's native confirmation in the same scope; a committed destination effect
is not enough. `read_completed_empty_capture` returns the original receipt
from a passive snapshot only for exact empty evidence. PostgreSQL ordered
declarations stay single-batch: a proposed multi-batch load is refused as one
strict invocation and must be planned into separate strict units (R32-P34 /
W26 strict half). Grouped scopes remain SQLite-only.

The focused fixture uses the same services as the check above, in its own
fresh database:

```sh
RUSTFLOW_TEST_POSTGRES="$fresh_disposable_pg_url" \
RUSTFLOW_TEST_MINIO="$disposable_minio_loopback_url" \
RUSTFLOW_TEST_ORDERED_SCRATCH="$private_scratch" \
  cargo test --locked --offline -p flow-store-postgres --test s3_bundle_postgres \
  ordered_capture::ordered_completed_empty::completed_empty_day_gates_strict_delivery_by_configured_predicate \
  -- --ignored --exact
```

It accepts an empty Tuesday, an empty Wednesday, and nonempty Thursday and
Friday captures. Tuesday's empty receipt, a generic success with Wednesday's
outcome digest, and Thursday's nonempty acceptance cannot provision the
boundary, and a nonempty-origin scope cannot start at Wednesday. Ordinary
`Initial` and `After` declarations, a swapped predicate, a wrong next window
and a Thursday-plus-Friday strict load are refused with no invocation.
Through a separate connection and worker, the materialization and
wrong-window scopes and Friday wait with no attempt. Friday still waits after
Thursday's inbox commit, then reserves only after native confirmation. A
fresh attachment reads every original receipt, the exact consumed inputs and
Friday's confirmed predecessor evidence. Dense-calendar activation, skip or
fail-before-execution, and grouped empty-origin scopes are not covered here.

The installed stock route binds this boundary for a strict plain inbox with
`ordered-init --after-empty EMPTY --predicate task-success|materialization`
([runbook](../../runbooks/postgres-preview.md#root-a-target-at-an-explicitly-empty-poll)).
The empty and successor plans supply the exact windows, so the predicate is
part of the scope policy. The SQLite `operator-inbox-delivery` route accepts the
same boundary as an `after_completed_empty` order
([runtime](runtime.md#sqlite-materialization-inbox-destination)). R32-W02
installed checks over one empty poll: `tests/installed/ordered_pending_postgres.py
--case empty-predicate` and `local_capture_inbox
empty_predicate::wheel_installed_completed_empty_poll_satisfies_task_success_but_not_materialization`.
Under `task-success` the successor is accepted at epoch 1; under
`materialization` it reports `not_admitted` with no attempt, application key,
consumption or inbox row, and a declaration with the other predicate is
refused.

`PostgresTasks::pending_capture_page` (and `plan_pending_capture_inputs`)
read locally verified stock orders landings for the stock local ordered
consumers, as their protected selection does, so the installed `capture
pending --postgres` reports their pending page. The installed load-failure
and correction journeys (R32-W09, R32-W12) are in the same script.

`artifact_verification::read_configured_s3_version_into` is a trusted store
primitive for future sealed file staging. It uses the deployment-configured
reader to stream one pinned GET into a private, disposable sink, with a fixed
buffer and at most one extra byte for the EOF probe. It returns the sink only
after the exact version, length, EOF and digest checks pass and the sink flushes.
Keep stages inaccessible to tasks and consumers during the read; discard the
entire stage on any error. The transport and sink must bound their blocking I/O.
This does not choose storage or credentials from task data, seal or publish
files, accept inputs, add an upload adapter, or enable installed shared storage.

For an ordinary PostgreSQL graph backed by shared storage,
`PostgresTasks::submit_shared_object_plan` commits the graph and canonical
`ObjectPlan` together. `verify_shared_object_plan` compares the retained graph
and codec pins in an active snapshot without opening payloads. Mapped task
returns require a versioned S3 reference, the retained byte limit, and trusted
verification through `complete_s3_bundle`; other ordinary returns in the same
graph stay inline. Fresh acceptance rechecks the pinned shape under the native
fence. Exact replay and passive inspection use retained metadata, not S3 reads
or decoders. Private CAS, placement, retry, restore, and linked rerun are not
enabled for this route. The installed runner still needs a trusted versioned
upload transport and configured access before it can use this native path.

### Provisioned PostgreSQL TLS startup (not installed)

The opt-in Unix `flow-store-postgres/remote-pg-startup` feature exposes
`owned_control::ProvisionedTls` to trusted deployment code. No CLI, task or
installed route selects it. Supply one resolved numeric address and explicit
port, an independent ASCII certificate DNS name, one provisioned DER CA
(at most 16 KiB), exact database and role (1–63 UTF-8 bytes, no NUL), and an
explicit SCRAM secret (1–1024 bytes, no NUL). The adapter does not parse a DSN,
resolve DNS, read environment/files, or try alternate targets. Use an appropriate
private issuing CA and a server certificate with the configured DNS SAN. There
is no ambient trust, client certificate, TLS downgrade, or plaintext fallback.
The existing `flow-local` Unix-socket route is unchanged.

**Locked source review.** `tokio-postgres-rustls` 0.14.0 uses `tokio-rustls`
0.26.6 and Rustls 0.23.47. The adapter constructs Rustls with explicit ring
0.17.14, only the supplied trust anchor, the ordinary WebPKI chain and DNS
verifier (`rustls-webpki` 0.103.17), TLS 1.2/1.3 and no session resumption.
The locked feature graph does not enable native/Mozilla roots, Rustls logging,
or a second crypto provider. The bridge hashes the DER leaf using its certificate
signature's mapped digest for `tls-server-end-point` (`x509-cert` 0.2.5 and
`sha2` 0.11.1); SHA-256/384/512 RSA PKCS#1 or ECDSA signatures are supported
by that mapping, and an unmapped algorithm cannot supply binding. The fixture
uses RSA/SHA-256. Locked `tokio-postgres` 0.7.18 `connect_tls` sends only the
PostgreSQL SSLRequest before TLS; `SslMode::Require` refuses a negative response
before startup. Its `connect_raw` requires SCRAM-SHA-256-PLUS with actual
binding, verifies the server proof, and reads through ReadyForQuery. Trust,
cleartext/MD5 password challenges, and unbound SCRAM cannot satisfy this policy.
Startup/attach errors use fixed categories; the owned driver uses `poll_message`
and discards notices instead of invoking the stock notice-logging driver future.
Keep passwords out of task arguments, environments, SQL and diagnostic output.

**Ownership and bounds.** One caller deadline, capped at five seconds, covers
validation, TCP, negotiation, TLS, authentication and native attachment through
the attach commit response. The connector owns the socket and future and uses no
detached work. While attaching, it also caps incoming wire bytes at 256 KiB;
Rustls limits handshake framing, WebPKI limits path building, and the locked
`postgres-protocol` 0.6.12 caps SCRAM iterations at 100,000. Tokio cannot
preempt an in-progress synchronous poll; late results cannot grant authority.
The attach check is the existing native identity/format snapshot, with active
incarnation checked again by mutating commands. Each renewal or acceptance
owner is a separate physical connection; a one-shot ordinary claim opens and
retires its own connection. Later exchanges retain their existing deadlines
and unacknowledged-session retirement semantics. No transport return implies
backend exit, SQL rollback, remote capacity recovery, or permission to repeat.

The deployment caller must reserve resources before dialing and separately
account for ordinary, acceptance and renewal owners. A local permit is not a
PostgreSQL slot. A provisioned non-superuser control role can use PostgreSQL
16's `pg_use_reserved_connections`, without usable membership for ordinary
roles. Use `hostssl` with SCRAM and reject plaintext on the server as well.
Production provisioning, supported capacity recovery, retention/restore,
and installed cross-host dispatch are outside this transport increment.

**Focused evidence** (cached image, isolated disposable container/network,
kernel-assigned loopback port, fixture-specific temp and build paths):

```sh
TMPDIR=/tmp/opencode CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$PWD/target/m201-pg-transport" \
  bash tests/postgres_rust_transport_fixture.sh
```

This exercises real PostgreSQL 16.4 with explicitly pinned Rust TLS under
hostile ambient configuration, a native ordinary claim, separate acceptance
attach, and renewal through a reserved slot under ordinary saturation. It
checks wrong name/root/password, non-SCRAM HBA, wrong native incarnation, and
a TLS-disabled server. Loopback wire probes check SSLRequest-only refusal,
negotiation timeout and TCP EOF. A record relay to the real TLS 1.2 fixture
withholds authentication and final authentication/startup records, checks
local EOF, and the fixture separately observes backend departure. A real native
table lock stalls attach after authentication. This is not a cross-host worker
journey or a claim that closing a socket reaps a backend.

**Prepared completion inventory.** For the dedicated-cluster profile,
privileged allocation and exact retirement are operator-owned and use bounded
Unix peer sessions on the database host. The restricted publisher also uses
Unix peer there, without a new SCRAM secret or native grants. Claim, acceptance,
read-only inventory discovery and separate native receipt replay use explicit
TLS identities. Discovery needs no native attachment; the separate receipt
oracle uses the established native read and `UPDATE (singleton)` row-lock
grants. These are distinct routes, not alternatives on connection failure.

**Finite fixture/preview startup accounting.** The one-use allowances and
operator lifetime server-run debit/fenced stop-start policy are for the finite
fixture/preview, not prerequisites for general initial-release or microbatch
work. After reserving a physical start, the trusted
launcher/caller imports exactly one non-renewable `StartupAllowance` with
`provisioned_once()`. Pass it by mutable reference to TLS claim or attachment
(renewal, acceptance, or receipt owner), inside `FixtureEndpoint::Tls` for
inventory reads, or inside `PeerStartup::guarded` for local allocation,
publication and retirement. The TCP and Unix owners consume it immediately
before connect, including starts that fail before authentication. Exhaustion
returns `StartupExhausted` without dialing. An established owner can execute
bounded commands without another start, but does not reconnect. A fresh
owner needs a separately provisioned allowance. Invalid or expired input can
stop before the dial; even an unspent local allowance is not authority to
refund a durable charge. This type enforces single use in one owner, not
launcher authenticity, durable debit, or server-side capacity recovery.

The two Rust fixture cases supply allowances for their SQL owners and also
explicitly consume one before each harness setup/observation client and TLS
relay upstream connection. Shell `psql` used to provision/version-check the
disposable cluster, older standalone Unix fixtures, and the public Unix CLI
connection path are outside this seam. The publisher subprocess's fixed
fixture allowance count is not a production launch credential.

`flow-cli/remote-pg-inventory-test` exercises this join against the same
PostgreSQL 16.4 fixture via TCP/TLS and the real Unix socket, with different
kernel UIDs for the operator and publisher. It allocates under the original
live fence, publishes the exact envelope, accepts using a test byte reader,
retires the exact binding, and reopens the pin and receipt via TLS. A separate
fault cut withholds the caller ACK after publication commits: independent
discovery sees the pin but cannot authorize acceptance, and retirement keeps
the role tombstone and original attempt. This is not an accounting refund,
an S3 journey or a cross-host assignment test.

**Sizing the retained fixtures.** These are source counts, not measured peak
concurrency or production settings:

- The TLS fixture sets `max_connections=4`, `reserved_connections=1`, and
  `superuser_reserved_connections=1`: two ordinary slots, one extra slot
  accessible to the reserved role, and a final superuser slot. It holds two
  ordinary sessions, refuses a third ordinary startup, and then renews using
  `fixture_control` while an admin observes. It has no separately protected
  discovery/oracle slot, so this is not evidence that recovery stays available
  at ordinary saturation. The joined inventory test avoids that saturation.
- In the retained deployment cut `c63432b4`, `run_replacement` in
  `tools/tests/native_provider_read_subprocess.py` debits one producer slot of
  13 starts, 256 MiB of staging and 256 FDs. The mapped replacement server is
  PostgreSQL 16.4, capped at one CPU and 320 MiB; its harness does not set or
  verify the three TLS fixture connection limits. In the mapped caller's
  `attempt_fenced_fixture.rs`, ten producer-side starts are: plan/registration,
  observer, renewal owner, claim, acceptance, and five fixture probes (one
  SQL ACL/version/cutoff session, two denied logins, post-PUT clock, and final
  state). The operator side reserves exactly three more for allocation,
  publication and retirement (`publication_owner/runner.rs` also requires
  three). A fault relay's upstream is the physical PostgreSQL connection it
  represents, not another serving operation; its frontend socket/FD still
  counts locally. Lost publication does not start acceptance.
- Core producer operations therefore use six starts as implemented: claim,
  renewal owner, allocation, publication, retirement, acceptance. Add two
  if retaining the separate plan/registration and observer owners, for eight
  before diagnostic probes. Preflight, the exact-version verification step,
  and final acceptance do not require separate SQL sessions. Independent
  recovery uses two more starts for discovery and exact native replay, plus
  one if it opens the mapped fixture's extra identity/ACL observer. Exact
  retirement after issuer loss needs its own separately reserved operation;
  it must not borrow the original ticket. The mapped successful continuation
  also budgets five starts for the consumer (including a saturation probe)
  and spends three for the missing-version refusal (no acceptance); the
  mapped provisioning subprocess uses two. Do not treat these as a cluster
  session limit or count unrelated fixture setup/health as free.
- The mapped producer's launcher cutoff is at most 22 seconds from launch;
  its first lease is 12 seconds, and its durable task cutoff is server time
  plus 42 seconds sampled before submission. `lease.rs` schedules the first
  renewal at claim-start plus 10 seconds and schedules each later wake at
  least 10 seconds after the preceding wake. With one send per wake, at most
  two fit strictly before the fixture's local cutoff (at most one if no more
  than 20 seconds remain from claim start). The 12.2-second task crosses the
  first lease on the positive path. Each renewal requests 35 seconds, clipped
  by the native task cutoff. The owned exchange uses at most the exchange
  budget (lease/7, 5 s for the 35 s lease) or the prior confirmed window if
  shorter. A late or failed ACK stops authority; there
  is no renewal redial. Those sends share one startup. In the same supervision
  loop, a 720-second ceiling at this cadence could permit at most 71 sends
  strictly before cutoff, not 71 additional startups. Neither ceiling
  prescribes general task duration or cadence.

**Candidate for repeated finite work (not implemented or qualified).** Bound
*outstanding* connecting, live and unresolved owners across hosts, including
authentication, local FDs, pending handshakes and backend work. Separately
budget durable attempts, pins, role bindings, possible object versions and
bytes, SQL history/WAL and retention. PostgreSQL's `max_connections` and
reserved-role admission bands are useful backstops, not host FD budgets,
per-operation reservations, or proof of recovery: reserved-role users can
compete for the same reserve and superusers can use ordinary capacity. Set
disjoint deployment allotments: for `M` total slots, `R` reserved and `S`
superuser-reserved, leave room for all ordinary-lane occupants within
`M - R - S`, fit the control and any reserved recovery allotments together
within `R`, and retain an operator/admin allowance within `S`. Count any
privileged sessions admitted early against the actual occupancy; there is no
hard partition by role once connected. Test that ordinary starts, including
stalled authentication, cannot starve control, recovery or operator/admin
operations. Take replica/maintenance/background resource needs into account
separately. Do not widen a serving role's grants to use the admin lane.

A bounded persistent owner can reuse an already charged connection only for
its same trusted role/binding, after a fully acknowledged command boundary
and explicit idle protocol state (no in-flight requests, unconsumed responses,
open/failed transaction or residual session state that crosses owners).
Existing bounded renewal already reuses its single owned session; that is not
a general reusable pool. Audit any wider reuse against the locked driver's
protocol API; merely receiving rows or a command completion is insufficient.
On ambiguity, retire the local owner and hold the outstanding debit until
positive evidence for that specific owner and backend/start, or a fenced
maintenance barrier. No synthetic rollback or replay: activity absence,
socket closure, receipt miss, and revoked login are not cleanup, rollback,
or permission to retry. Positive cleanup releases only the resource it
proves finished, never durable outcome or retention debt.

**Next bounded measurement.** Compose the pre-debited guarded TLS native
caller and scoped discovery/replay with the existing assigned DB-host mediator
without changing the finite profile. Then, as a separate evaluation, exercise
repeated ordinary operations on a fixed number of owned sessions and record
physical starts, peak concurrent local/pending/backend owners, completed idle
boundaries and held debits alongside renewal ACK latency and recovery/admin
progress. Inject a pre-auth stall and a lost transaction ACK while ordinary
capacity is full; require no reconnect/reuse of either ambiguous owner and
test progress in the separately reserved lanes. Demonstrate any proposed
replacement debit release with positive owner/backend evidence (or the
existing fenced stop/start), not a sample of `pg_stat_activity`. This is a
measurement target, not a new mechanism or an activation decision.

The remaining host-to-host join needs a launcher-provisioned private,
authenticated one-shot request/reply channel between the original trusted
native caller and its preassigned database-host publication owner. Bind both
ends to the same original cluster/database, deployment, acknowledged attempt
and preassigned commit, with the role selected only by the operator. The owner
needs that scope durably before allocation and must validate the exact bounded
prepared envelope and acknowledged fence window. Bound I/O at both ends with
local deadlines; a sender's monotonic timestamp is not a receiver's clock.
Only a fresh, timely authenticated publication response permits one acceptance
send; repeat, loss or expiry does not. No task inherits the channel or obtains
SQL role/credential authority. The existing connected Unix port assumes one
host; the TLS fixture's local subprocess is not a replacement for remote port
delivery. The retained deployment cut has a separate assigned OpenSSH
forced-command fixture; production provisioning and its guarded TLS caller
composition remain distinct from this transport fixture. No new service or
remote listener is selected here.

### Linked local preview asset selection

The shared SQLite/PostgreSQL rerun manifest can pin explicitly requested asset
keys and affected keys mapped to selected producer tasks in the linked revision.
It accepts unpartitioned `namespace:path[/part...]` keys and at most 64 affected
keys, 16 per producer. These declarations describe producer intent, not
materialization, historical asset satisfaction, or a retained input binding.

### Installed SQLite preview recovery (Linux)

The preview-specific native commands require an existing unconfigured preview
graph. Mutating commands compare the expected old incarnation in their SQLite
transaction; configured placement and generic native work are not supported by
this route. Deactivation fences the file without claiming that user code or
external effects have stopped. Copy takes an inactive SQLite snapshot, validates
it privately, and publishes without overwriting a target. Activation revalidates
under the writer lock, retains accepted receipts and explicit retry eligibility,
holds unresolved dispatches, and installs a fresh incarnation. The operator
must ensure that only one target becomes authoritative.

Copy, validation, and activation verify exact required local bytes against a
trusted, immutable CAS that is excluded from collection. This includes accepted
returns and inherited linked predecessor evidence, including control-only
edges; selected tasks' historical recomputation receipts do not require old
bytes. Recovery does not copy or modify the CAS. Status and deactivation check
metadata without requiring artifact availability. The generic native restore
APIs retain their existing metadata-only contract.

#### Passive recovery of configured SQLite objects

The stock local preview recovery commands can fence, copy, and validate a
configured built-in JSON v1 or trusted pickle v1 graph when every invocation has a terminal
receipt or a native pre-dispatch cancellation at epoch zero with no attempt
or receipt. They preserve the installed graph, canonical codec map, original
incarnation, receipts, cancellation, and settled retry records. Validation uses each
attempt's historical placement revision and original worker registration;
the current placement head does not stand in for past admission.

Queued work, waiting retries, live dispatches, and unresolved holds are
outside this cut. Copy and validation stream-verify every retained object
against the original CAS reference before accepting the inactive metadata.
There is no decoder or package loading in this path. Both generic native restore and fresh
activation refuse these configured workspaces. See
[passive copy of configured SQLite objects](../../runbooks/ordinary-recovery.md#passive-copy-of-configured-sqlite-objects).

#### Settled scheduled captures (native Linux SQLite)

A trusted owner can `deactivate` a scheduled source database, use
`SqliteTaskStore::restore_inactive` with a fresh path in a trusted directory,
then call `activate_restored` and reopen the destination. Each stock typed
schedule must have one successfully accepted capture or an exact terminal
pre-admission cancellation. Accepted history joins the
retained occurrence and declaration to the receipt's original incarnation,
the source checkpoint at that occurrence, and the exact batch bundle or
empty outcome. Ordinary trigger history is copied with the same logical
identities. A cancelled typed registration must have exactly one original
evaluation and one request linked to its disposition, the matching catalog
cut and schedule pin, and no logical run, admission or invocation. It has
no capture receipt and does not count toward source progress. The cut
refuses other unadmitted or unresolved typed work, pending
trigger intents, unfinished trigger runs, active claims and recovery holds.
Private batch fixtures and workspaces with ordered consumption remain
outside this restore path.

The restored database retains the namespace, original receipts, source
history and artifact references. Reopening under the new incarnation
permits passive backlog reads at the original cuts. Artifact bytes still
require the separately retained workspace CAS; the backup neither copies
nor verifies those bytes. Old handles and worker authority cannot start or
accept new work. Keep the original database inactive; native authority is
local to each file, and deactivation does not stop a process or fence an
independent copy. The installed [scheduled capture recovery
route](../../runbooks/local-schedules.md#restore-a-settled-scheduled-capture-workspace)
shares the inactive snapshot and activation logic. The source-only route
retains accepted stock scheduled captures and validated terminal cancellations.
Copy, validation, and activation verify every retained landing reference
against the workspace CAS.

The source-only workspace can also retain one [owner-approved scheduled
landing check](../local-exact-text-check.md#scheduled-capture-evaluation-boundary).
Its preview copy and validation include the accepted diagnostic artifact,
or retain the unresolved check attempt and reservation without a verdict.
This shape allows passive recovery only. A strict ordered scope can be bound
on that source after the check is accepted; see the combined boundary below.

#### Passive copy of settled ordered sensor history

The Linux SQLite preview recovery commands also support **inactive copy and
validation** of a workspace containing accepted stock scheduled captures and
confirmed loads from one or two strict ordered capture sensors, each bound to
its own exact scope and original trigger. This includes exact
original-receipt reconciliation and retained keep-held history once the hold is
settled. Each producer and consumer can be from a distinct run. The preview
commands verify the original scheduled approvals, ordered scope and receipt
chain, exact sensor evaluations and acknowledged runs, released reservations,
and every retained landing reference. Recovery checks the ordinals and adjacent
nonempty predecessor chain separately for each scope and accounts for every
sensor evaluation, request, run and confirmation. A later accepted source
batch can remain pending for one settled scope even when the other has
confirmed it. Status and deactivation check metadata;
copy and validation require the trusted local CAS. No destination lookup is
performed.

Pending requests, unapproved captures, unrelated work,
mixed incarnations, and unsupported formats refuse. The supported sensor
history uses an initial source origin followed by strict adjacent nonempty
batches, without daily predecessor decisions or retention gaps. The generic
native restore APIs and `recovery-activate` still refuse ordered workspaces.
Fresh activation needs a deployment-owner handoff that fences the original
sidecar authority, establishes the same destination for the new incarnation,
and issues new dispatch bindings without replaying the original operations.
Retained confirmations do not establish that handoff or external finality.

The two-scope form without an evaluator also accepts one exact, already-held
terminal dispatch. The passive proof checks the original invocation, fence,
authorized dispatch gate, unreleased reservation, recipe and sensor admission
and requires the other scope to retain its own confirmations. It exempts only
that proved hold from the settled schedule checks. No active attempt or second
hold is exempted. The inactive copy preserves the hold and its scope unchanged;
it cannot reconcile, release or resume it. Source landing repair uses the
same proof on the already inactive workspace, then restores only the exact
selected CAS object. The mapped-role `orders_merge_split_roles` fixture's
`--two-ordered-held-passive FLOW` mode verifies that missing landing bytes
block copy, repairs them from an exact backup, and validates the copy with
both destinations and source exports offline. The `--two-ordered-held-passive-static`
variant also detaches the exact hold and independent confirmation from the
validated copy for GET-only browsing.

One accepted scheduled landing check may coexist with a strict sensor scope,
or with two scopes that both require the same exact PASS. The ordered bindings
commit to the full original check proof in the same SQLite transaction that
creates the scope. The two-scope route can also retain one separately approved
evaluation of its adjacent nonempty correction. Validation accounts for
these exact evaluators separately from the trigger cardinalities and verifies
their diagnostic artifacts alongside every retained landing. Missing or
mismatched check evidence invalidates the copy. A pending or unresolved
evaluation cannot authorize a new load or enter a checked ordered copy.
Fresh wake, reservation and dispatch authorization verify the
retained scope commitment. On the regular route the verdict has no effect on
readiness. An inconsistent commitment does not erase or settle existing
dispatch history. Private fixture formats and the non-Linux SQLite schema
retain their original scope.

Run the source-built proof using the same artifacts as
[the ordered keep-held proof](#source-built-keep-held-proof-for-an-ordered-sensor),
adding `--restore` before `"$fixture"`. It verifies an inactive cut across
six distinct runs, both landing objects, and the original receipt and audit
history. It refuses unresolved state, missing and changed bytes, a crossed
schedule cut, a substituted sensor cursor, a different format, activation,
and old worker and sensor profiles.

For the combined fixture, use `orders_merge_split_roles` in the same
isolated Linux namespaces with `"$fixture" "$merge_sidecar"
--checked-ordered-sensor "$installed_flow_local"`. It accepts an explicit
`FAIL` on the original landing before separately provisioning the ordered
pair. It reconciles a lost acknowledgement, confirms the successor, and
checks the settled inactive copy with and without the exact report bytes.

### Owner-required PASS on the exact ordered input

On stock Linux SQLite, the deployment owner may set `required_pass` on
`orders_merge_operator provision-pair`. This optional object contains
`evaluation_commit` and `slot` (the exact `contract`, `subject_commit`, and
`subject` with `materialization_id` and `result_id`). It is part of the
owner-published target manifest and is never set by `sensor-wake`. `bind-order`
compares it to the workspace's original retained owner-approved evaluation and
pins a PASS-required scope. Changing or dropping that policy on an existing
scope is refused. A missing or unaccepted evaluation cannot bind the policy.

For a fresh wake, native SQLite checks the exact pending batch and the accepted
check bundle in the same transaction as request and invocation admission.
An accepted `FAIL` or a PASS on another version leaves the trigger cursor,
requests and destination unchanged. Identical CAS bytes do not identify the
same materialization. The admitted recipe and request commit to the scope's
check proof; reservation, dispatch authorization and original held-receipt
reconciliation revalidate it. Resolve and exact replay retain the original
request and attempt. Existing ungated scopes remain evidence-only.

Before either scope has an admission, the owner can bind a second destination to the same exact
PASS policy. Each scope has its own original trigger, cursor, reservation,
receipt and recovery audit. An unresolved delivery in one scope does not stop
the other from using the shared PASS for the original batch. To authorize the
adjacent nonempty correction, provision `required_correction_pass` in each
owner target manifest alongside `required_pass`. Use the same `slot` and
`evaluation_commit` shape, pinned to the successor operation's exact
materialization and a distinct evaluation commit. Both manifests and scope
bindings are retained as provisioned. Once both original deliveries have
settled, use `flow check evaluate NAME` with the owner-private reference for
the correction. Native admission appends one evaluator approval and refuses a
replacement or a third evaluation. Each scope then wakes the original
successor route independently, using the correction's own accepted PASS.
An absent or failed evaluation leaves that successor unadmitted; a verdict
for another version does not apply even if the landing bytes are identical.
Original request and receipt readback keeps using the original check.
Daily predecessor policies and the joined two-delivery catalog publication
are outside this route. The passive recovery commands also accept settled
PASS-gated history. They rebuild the original request and evaluation from
the retained scope commitment and the exact accepted evaluator for each recipe.
Copy and validation require the original landings and both check reports when
two evaluations are present. Every bound scope must have settled
history; a checked workspace with an unresolved hold is ineligible. The copy
remains inactive with the original incarnation and fences. Ordered activation still
requires owner fencing and a separate destination handoff.

Use `orders_merge_split_roles` with `"$fixture" "$merge_sidecar"
--exact-pass-sensor "$installed_flow_local"` in the same mapped namespaces.
The fixture uses the installed evaluator and proves passive copy after direct
acceptance and after lost-reply reconciliation, with the destination and owner
manifest offline. It verifies missing, failed, crossed and downgraded evidence
and refuses deactivation while the original hold is outstanding.
The ungated `--checked-ordered-sensor` fixture still confirms delivery after
an accepted `FAIL` and proves passive restore.

Use `--two-ordered-pass-sensors "$installed_flow"` with the same fixture and
sidecar for the public backfill composition. It checks both original routes
against missing, crossed and wrong check pins before dispatch. One destination
confirms the original batch while the other's acknowledgement is lost. After
owner reconciliation, an inactive copy retains the original confirmations,
source checkpoint and independent cursors with the source exports and both
destinations offline. The correction stays pending for both scopes.

`--two-ordered-pass-correction "$installed_flow"` extends the same fixture
through independent successor confirmations and settled inactive copy.
`--two-ordered-fail-correction "$installed_flow"` retains the exact failed
evaluation and proves that neither destination admits the correction.

### Write-once enforcement boundary

SQLite and PostgreSQL provide trusted `submit_once` and `claim_once` to apply the
[write-once identity model](model.md#write-once-admission-identities) to
prebound scoped invocations. Native admission inserts structured guards
owned by the original attempt in the same transaction as the reservation.
Every native scoped claim checks overlap with retained guards, including
ordinary and operation-scoped work; the exception for transferring a hold
does not waive this check. Whole-asset and slice identities can conflict
even when their digests differ. PostgreSQL checks overlap after acquiring the
ordered per-asset write anchors, so the check sees guards committed by a claim
that held an anchor first.

Successful completion and assessed release can remove exclusion without
removing guards. Inactive restore validates guards and their original
declarations; fresh activation does not rekey them. The route requires a
trusted submitter to bind the complete stable write set. It does not infer
once-only history from earlier ordinary work, and adds no public planner,
worker discovery, or override route.

#### Declared once-only scopes on the ordinary SQLite route

The public `once` task declaration (Python `@task(once=...)`, YAML `once:`)
binds that same model to the unconfigured ordinary scalar SQLite route.
`submit_local_preview_once_plan` inserts the fresh plan with each declared
task's complete write set, `once_only = 1` and no retained RetryPolicy, in one
transaction. `verify_local_preview_once_plan` and
`prepare_local_preview_once_selection` compare every declaration exactly; a
removed or edited declaration is a resume or rerun mismatch, never an
ordinary task. One plan may not declare overlapping scopes. The ordinary
`claim` admits a declared task only at epoch zero, through the common
reservation and guard transaction (`once::retain`), so lease expiry leaves the
normal `PriorDispatchUnresolved` hold with an unreleased reservation and a
retained guard. Success releases exclusion and keeps the guard. A classified
`RetryTask` is not retried (`record_preview_retry` returns false), so the
failure is terminal and keeps the reservation (`AcceptedFailure` hold).
Ordinary readiness adds first-admission once candidates from a separate scan
(`preview_once::ready`) because the stored ordinary index excludes once rows.
A rerun whose executed selection, including any expansion, names a declared
task is refused before a target exists (`PreviewRerunError::OnceOnly`).

The admission namespace is the database. A fresh `flow run` database is a
separate deployment and shares no guards; within a database the single
ordinary run is never resubmitted. Configured placement, managed objects,
artifacts, named outputs, all_done/hook rules, deadlines, checkpoint
deferral, `loss_policy`, assets and extended retry budgets are refused with
`once`. PostgreSQL, inactive recovery copy (`preview_recovery.sql` refuses
once rows) and backfill campaigns are not part of this route. Sensor and
stock capture plan reads refuse `once` declarations; scheduled ordinary roots
use the binding below.

##### Once scopes on a schedule-admitted ordinary root

A schedule admits its ordinary root as a `trigger-run-v1:` invocation before
any owner resolves the plan, so the once declaration is bound afterwards
(`scheduled_once.rs`). `bind_scheduled_once` checks that the invocation is
a daily-schedule admission (`trigger_logical_run` joined to
`daily_schedule_admission`) that is still ready at epoch 0, ungated, unscoped
and without predecessors. In one transaction it sets `once_only` and
`scope_count` and declares the occurrence's complete asset write set. An exact
replay is accepted; any other set, or any binding after a claim, conflicts.
The trusted CLI owner derives the set from the plan's `once` scopes and the
occurrence period (`occurrence.period` in a partition key). The catalog cut
pins the plan digest, so the set is deterministic. The regular claim treats a
bound root like a preview once task: the claim transaction checks
`once_guard` and reservations, and `once::retain` records the guards. Guards
are keyed by asset and slice, not by run, so another schedule, edited cut or
backfill resolving an overlapping scope cannot claim.
`scheduled_once_scope` reports the first overlapping guard and its
invocation's state (running, held, released without repeat, accepted) for the
CLI's precise refusal codes. Schedule order (`settled`) also treats a hold
whose exclusion was released without repeat (`hold_release`) as settled, so
the next occurrence can be admitted; the guard remains. Restore validation
accepts a bound root's asset-only scopes on an ordinary schedule.

The CLI checks `scheduled_once_scope` before `wake-once` and `backfill-launch`
admit a request (`refuse_retained_once`). Admission itself does not reserve
once scopes; the guard appears at the first claim. So another schedule can
still claim an overlapping scope between a wake's admission and this root's
claim. `cancel_scheduled_once_conflict` settles that root. In one write
transaction it requires an existing schedule-admitted root bound to exactly
the given set (`once_only`, ungated, `write_scope::matches_declaration`), at
epoch 0 with no attempt row, whose overlapping guard belongs to another
invocation. It then sets the state to `cancelled`, which `settled` already
accepts as cancelled before dispatch. A cancelled root with the same blocker
is an exact replay. `scheduled_root_cancelled` is the passive read used by
`resolve-task`. No format change.

Resolution reuses the ordinary once records. `reconcile_preview_once`
accepts a scheduled original or its replacement in a non-preview namespace. A
deliberate repeat must name `scheduled_replacement_id` (`trigger-repeat-v1:`
followed by the original run digest, same revision and task).
`prepare_replacement` submits it, and `adopt` and
`validate_history` derive the original run from the replacement. Ordinary
placement refuses both reserved replacement runs. The catalog read counts an
adopted original's resolution once (`once_recovery_use`).

##### Attempt lifecycle records (format 102)

Format 102 adds `invocation_lifecycle`, `attempt_lifecycle` and four
recording triggers. It also adds the `worker` columns `host`, `slot`, `slots`
and `registered_at_ms`. PostgreSQL adds the same data in
`attempt_lifecycle.sql`, and `check_format` requires it. Coordinator instants
use the database clock in the transaction of the claim, renewal or end that
they record. A worker report (body times, CPU, peak RSS and a redacted
failure message) is staged on the store handle and recorded by the command
transaction that ends the attempt (`native_task/lifecycle.rs`,
`flow-store-postgres/src/lifecycle.rs`). Restore validation and the
`lifecycle_snapshot` reads cover it. The contract is in
`docs/formats/attempt-lifecycle.md`.

##### Manual resolution of a held ordinary once task

Format 101 adds `once_reconciliation` (`preview_once.sql`,
`preview_once/resolution.rs`). `reconcile_preview_once` records an
operator-confirmed scalar result (`null`, boolean or integer) for the exact
held attempt and hold generation of an unresolved or cancelled ordinary once
invocation: one transaction inserts an `accepted` row whose commit is derived
from the namespace, attempt and new resolution generation, marks the
invocation succeeded, and writes the audited record (actor, reason, hold
reason, digest). The once guard and reservation stay, so the body is never
dispatched again; downstream readiness reads the accepted value. Accepted
failures, holds with a recorded deliberate repeat, and changed replays are
rejected.

A deliberate repeat on this route must name the derived replacement
`(local-preview-repeat-v1, REVISION, TASK)`; `record_once_recovery` submits it
(`prepare_replacement`) with the original's definition, inputs, output
contract and write set and no predecessors. Ordinary placement refuses that
run. `flow resume` calls `pending_preview_once_repeats`, reserves each
unused decision (`reserve_once_recovery`), requires a fresh
`authorize_gated_dispatch` grant, runs the original's body with
`preview_once_replacement_inputs` and completes on the replacement fence. A
successful replacement completion also inserts the original's adopted
`accepted` row (same digest and bundle) and an `once_reconciliation` record
naming the replacement commit (`adopt`), atomically. A held replacement can be
reconciled; that also resolves the original. Restore and open validation
check every record, adoption and derived replacement (`validate_history`), and
the write-scope highwater counts resolution generations.

PostgreSQL mirrors this route in `flow_native_v1.once_reconciliation`
(`flow-store-postgres/src/preview_once.sql` and `preview_once.rs`; the format
check now also requires that table). `PostgresTasks::reconcile_preview_once`,
`lookup_once_reconciliation`, `pending_preview_once_repeats` and
`preview_once_replacement_inputs` use the same requests, commit and audit
digests and denials. `record_once_recovery` submits the derived replacement
(`prepare_replacement`, through `placement::submit_bound_any`; ordinary
submission refuses the replacement run) and refuses it under a run-wide
cancellation; a replacement whose run is cancelled is never reserved. Run-wide
cancellation refuses while a replacement exists, as on SQLite. The successful
replacement's acceptance (`checkpoint::decide`) adopts it in the same
transaction. The expired sweep may hold a lost replacement, and a reconciled
replacement hold also adopts into the original. Hold inspection reports an
adopted original as complete; release history counts an adopted acceptance
once. The local preview snapshot and ordinary input reads ignore the
replacement run. Restore validation (`preview_once::validate_history`) checks
every record, adoption, derived replacement and resolution generation.
`flow resume --postgres` runs pending replacements through a writable
`PostgresTasks` session after the exact plan comparison, and `flow rerun
--postgres` uses `prepare_local_preview_once_selection` to refuse selections
that would execute a once task (`PreviewRerunError::OnceOnly`). Native
coverage: `tests/preview_once_resolution_postgres.rs`.

SQLite and PostgreSQL also provide trusted `submit_gated_once` and `reserve_gated_once`.
The reservation persists guards and the reserved gate together; only a fresh,
acknowledged authorization allows dispatch. Completion before authorization
is refused, including failure. An exact operator seal can establish non-start
for a held reserved gate without releasing any guard or write scope. The
trusted seal command supports this route; the existing consumption seal
endpoint does not. Ungated once attempts cannot supply native seal evidence.

SQLite and PostgreSQL `submit_planned_gated_once` bind a trusted planner's already resolved
input digest, definition and output contract, canonical same-run/revision
required-success predecessors, and complete stable write set atomically.
`recover_planned_gated_once` checks the exact expected pins by invocation ID
against one active-incarnation snapshot after restart. It returns false for a
miss or another route and rejects changed pins on the gated once route. It
does not reconstruct input bytes or report readiness. Required predecessor
acceptance is checked under the existing native reservation transaction;
neither ordinary readiness nor capture-recipe discovery exposes the task.
On both stores, trusted `ready_gated_once` uses a separate partial index to scan
bounded invocation pages in an active deployment snapshot. PostgreSQL reads
the page in a read-only transaction without taking a deployment row lock.
Unmet predecessors and named once-recovery replacements are
filtered after the page cut; continue on `next` even when `ready` is empty.
This is a live hint, not a cross-page snapshot or reservation check. Revisit
earlier keys in a fresh sweep and match the exact trusted planner pins before
attempting reservation. Only a fresh acknowledged gate grant permits execution.
There is no public planner, general worker polling, or dispatch wiring here.

Both stores' trusted `record_once_recovery` records an exact non-start or
risk-accepted deliberate-repeat decision for one named gated once invocation.
The transaction checks the live hold, original guard ownership, unchanged
replacement pins, and any abandon veto. Exact replay acknowledges history;
`lookup_once_recovery` reads it without changing admission, including after
assessed release or on an inactive copy. Neither call transfers exclusion,
spends the decision, or grants dispatch. PostgreSQL locks the original and
replacement invocations in stable order for recording; history uses a
nonlocking read-only snapshot.

Inspect one retained decision by the **original** invocation:

```text
flow recovery once-recovery NATIVE_DB RUN REVISION TASK --json
flow recovery once-recovery --postgres-socket DIR PORT DB ROLE NAMESPACE INCARNATION RUN REVISION TASK --json
```

The PostgreSQL form requires a trusted local Unix socket and read-only role.
The record includes the authority, original hold with its full write scopes,
named replacement, actor, reason, and either the retained non-start seal or
the explicit repeat-risk acknowledgment. A successful `found: false` with
`record: null` means no audit matches; read errors are not misses. History
survives use and is not a claimability check, permission to retry, or evidence
that an external effect has stopped.

The deployment owner records a deliberate repeat (never a non-start) through
the public `flow recovery repeat-once` command or SDK `repeat_once`, with the
same operator boundary as `release-without-repeat`: an owner-private SQLite
path, or `--postgres-socket DIR PORT DB ROLE` with an owner-private (0700)
socket directory owned by the caller's effective UID. The operands name the
deployment, the original invocation, its held attempt and hold generation, the
already submitted replacement, actor, reason and the required literal
`possible_overlap_and_duplicate_effects`. The command reads the live hold in
the writable session, refuses a changed attempt or generation, and passes the
full hold to `record_once_recovery`; it adds no authority model or record. An
exact replay returns the retained record, also after use; any other prior
decision on the original, a missing or non-gated-once replacement, an inactive
or different deployment and a native refusal are `DELIBERATE_REPEAT_DENIED`
with no record. A failure after the store accepted the request is
`DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY`; read `once-recovery` before acting.
Recording neither releases exclusion nor reserves or dispatches the
replacement; only one explicit `run_once_replacement` spends it. The ordinary
declared once route (`@task(once=...)`) submits no replacement invocation, so
the command refuses there.

In both stores, the separate trusted `reserve_once_recovery` spends an exact audit at
most once. In one transaction it checks live authority and hold, abandonment,
worker readiness, full original guard ownership and other exclusions. It
transfers only the original write exclusion and creates a reserved gate for
the named replacement. The original still owns every once guard. Neither
replay nor a lost acknowledgment provides a new fence, and a returned fence
still needs freshly acknowledged authorization. Restore validates the use link
and retains the decision and original seal as history. Chaining a replacement
and public replacement reservation are not supported. PostgreSQL rechecks guard
ownership and exclusion after acquiring ordered write anchors.

#### Once-only failure-matrix checks

`flow-runtime/tests/once_only_cases_sqlite.rs` and
`flow-store-postgres/tests/once_only_cases_postgres.rs` cover the ungated and
authorized gated routes through the trusted `run_gated_once` and
`run_once_replacement` worker seams. Bodies of refused dispatches must not run.

- Lease loss (R32-P29): `recover_expired` returns `Held` and retains the
  original attempt, epoch 1, reason and full write set. The lost fence cannot
  renew or obtain another grant. No route claims the original again after
  reopen, a peer connection, or a hard PostgreSQL restart. Cancellation keeps
  the hold.
- New run or backfill on a held scope (R32-P30): fresh once-only, gated, whole-asset,
  ordinary scoped, and new operation-key runs over the scope stay blocked,
  including runs with edited definitions. A sibling partition and a task
  without writes complete.
- Completed scope requested again (R32-P31/W19): non-empty and empty successful
  outcomes release exclusion but keep guards. The same repeat routes stay
  refused. On a recurring target with operation-scoped admission, the same
  operation key is refused and a new operation key is admitted.
- Exclusion release without repeat (R32-P32/W20): queued gated replacements and
  queued reruns do not start after release, and release records no repeat
  decision. A risk-labelled deliberate repeat is separate history. It runs
  only through an explicit `run_once_replacement`, which runs once.

Both stores use `release_without_repeat` on both routes. It records no
assessment and no repeat decision, and it replays the exact decision. A
different decision for the same hold is `Conflict`. The assessed
`release_stopped_and_assessed` still refuses a gated original with `Conflict`
and leaves the hold unchanged. On PostgreSQL,
`exclusion_release_race_and_inactive_restore_keep_one_decision` also checks
the following. Two operators race on one hold and the later one is refused.
Queued repeats stay blocked while the winner is uncommitted. A plain scoped
write is refused the exclusion-only kind. A staged inactive copy reads and
validates the history and rejects an altered kind, reason or guard set. After
activation the new incarnation keeps the original authority's record and
cannot re-record it. `ready_gated_once` is a hint and can list a
guard-blocked candidate. Reservation refuses it.

The public `flow recovery release-without-repeat` command and the SDK
`release_without_repeat` use the same store call on both backends: an
owner-private SQLite path, or `--postgres-socket DIR PORT DB ROLE` for a local
PostgreSQL socket in an owner-private (mode 0700) directory owned by the
caller. `flow-cli/tests/exclusion_release.rs` runs one journey on both
backends through the native CLI, and with
`tests/installed/protected_exclusion_release.sh WHEEL` through the exact
installed console script and SDK. It queues a gated replacement or a rerun of
the same operation before release and checks after release that neither is
offered or admitted while independent work on the released resource completes.
On the gated route a risk-labelled once-recovery decision recorded before the
release survives as separate history, cannot be reserved, and the release
does not dispatch it. Stale selectors, an unauthorized reservation, a sealed
non-start, a changed actor or reason and, on PostgreSQL, a socket directory
that is not owner-private are denied without a record; exact replay and two
concurrent CLI calls return one record. On the gated route that earlier
decision is recorded through the public `repeat-once` route.

The same test file's `deliberate_repeat_runs_one_explicit_replacement`
journey (W20; native CLI on SQLite, PostgreSQL with `RECOVERY_PG_SOCKET`, and
the installed console script and SDK through the same script) records a
deliberate repeat for a held, authorized gated once original through the
public route. A stale attempt, generation or incarnation, an unsubmitted
replacement, an unheld original, a missing risk literal and a non-private
PostgreSQL socket directory are refused without changing the hold or history.
Two concurrent console calls and an exact replay return one record; a changed
actor, reason or replacement is denied. Recording leaves the hold, offers
nothing and reserves neither the named replacement nor a queued repeat. One
explicit `run_once_replacement` then runs the replacement body once; a second
call, the queued repeat and the original stay refused, a later decision is
denied, exact replay still returns the record, and exclusion-only release of
the spent hold is denied.

#### Regrouping checks (R32-P33/W25)

`flow-runtime/tests/regroup_cases_sqlite.rs` and
`flow-store-postgres/tests/regroup_cases_postgres.rs` (run both with
`tools/test-regroup-cases.sh`) use the ungated protected operation-binding
route, `submit_protected` and `claim_protected`. The original loads B1 into
the production target under one operation. Each candidate is a fresh run with
its own definition, revision, task, group and operation. The candidates are B1
regrouped with B2 on the same target, B2 and B1 on a nonoverlapping resource,
B1 alone under a new operation, and the original operation over B2 alone.

- B1 held: after possible dispatch, the lease lapses and the hold has reason
  `PriorDispatchUnresolved`. Every candidate is refused through
  `claim_protected`, ordinary `claim`, and the trusted `run_ordinary` seam,
  whose body must not run. Ordinary discovery does not offer them. The model's
  `repeat_conflict` names the retained application key, or the operation key
  for the original operation. Refusal continues after SQLite reopen, from a
  PostgreSQL peer connection, and after a hard PostgreSQL restart. Cancellation keeps the
  hold. Independent B3 completes on another target.
- After release without repeat: SQLite uses `release_without_repeat` and
  PostgreSQL uses `release_stopped_and_assessed`. Neither records a repeat
  decision, and recovery reports `ExclusionReleased`. Write exclusion on the
  target is gone, but B1's application key still refuses every candidate.
- After success: both non-empty and empty outcomes release exclusion and
  keep the keys. The same candidates stay refused, and the original receipt is
  unchanged.
- Distinct applications on the production target are admitted: B2 alone, a
  corrected B1 version, and B1 under processing generation 2. The model
  carries the generation as an already authorized reprocessing choice. The
  store does not check who authorized it.

These native checks do not cover gated consumption intents, destination
receipts, or reconciliation of a held original. The split-role
`local_merge_binding` fixture under "Held regrouping" covers those for
installed local merges. Non-start eligibility refuses a regrouped
replacement, as described in the model scope.

#### Resource expiry and no-repeat recovery checks (R32-P16/WP11)

`tools/test-resource-expiry-cases.sh` runs the SQLite P39 policy-edit check
and, on a disposable PostgreSQL 16.4 container, the live-worker resource
expiry regression in `protected_postgres` (see
[native-task-postgres.md](../native-task-postgres.md#declared-write-reservations))
and `no_repeat_recovery_postgres` (see
[worker-policy.md](../worker-policy.md)). The installed counterpart for a
paused original that outlives its claim is the `postgres-ordered-hold-paused`
journey in the PostgreSQL preview runbook.

#### Installed once-only checks (R32-P29/P30/P31/W19)

The stock wheel has no public once-only task policy, run ID or operation
override. Its public protected routes derive the invocation and operation
from the destination scope and the exact accepted landing. The application
key omits target incarnation, so a freshly bound target cannot reuse an input.
Two installed journeys exercise these routes with the exact wheel:

```sh
python3 -B tests/installed/protected_once_inbox.py "$wheel"
python3 -EBs tests/installed/ordinary_postgres_orders_merge.py "$wheel" --once-cases
```

- SQLite, `flow capture append-inbox-record`: completed B1 requested again in
  a fresh process, or with the inbox and CAS offline, returns the original
  receipt. No attempt, reservation or append is added. A fresh target
  incarnation refuses B1. A distinct landing B2 is admitted once on the same
  scope (W19). The B3 delivery is admitted while its destination write is
  blocked, and then its process group is killed. Before and after the
  60-second lease expires, these are refused: B3 again, never-consumed B4 on
  the same write scope, and B3 through another target incarnation. The
  original attempt keeps epoch 1 and its unreleased reservation. Before
  expiry, `flow capture append-inbox-recover` reports `unconfirmed` and
  changes nothing. After expiry it holds the original attempt as
  `PriorDispatchUnresolved` with epoch 1 and the reservation retained.
  Repeating it returns the same hold. `flow recovery hold` and
  `flow recovery list` report that hold, and the same three requests stay
  refused. Independent B5 is admitted on a nonoverlapping target. An empty
  store lists no holds.
- PostgreSQL 16.4, `flow capture ordered-deliver --merge-orders`: the
  existing `--restart-held` journey also checks that completed B1 requested
  again replays its receipt, and that a fresh target incarnation returns
  `not_admitted` without an attempt or effect. After lease loss and
  `ordered-recover`, repeat delivery returns the original hold, including
  after a SIGKILL server restart. The ordered successor is not admitted, and
  no attempt is added. After reconciliation, B1, B3 and the admitted
  successor B4 all replay their original receipts.

`append-inbox-recover` mirrors PostgreSQL `ordered-recover`. It derives the
invocation from the same pins as the record command, checks the retained
planned gated consumption, and calls `recover_expired`. It does not read the
inbox or CAS. A confirmed landing reports its original receipt.
`lost_append_inbox_delivery_recovers_to_a_resolvable_hold` in
`crates/flow-cli/tests/local_capture_inbox` drives the same command against
admitted deliveries whose 1.5-second leases expire. The existing operator
paths then work on these holds. `reconcile-inbox` accepts an original that
the inbox applied, and the public record then replays that receipt with
epoch 1. `seal-non-start` seals an attempt that was reserved but never
authorized; the hold and scope remain. `release-without-repeat` refuses this
route, which is a dedicated destination-confirmation recipe
(`can_release_without_repeat`). `release_stopped_and_assessed` refuses
gated originals, so `stop-and-release-inbox` cannot release them. The stop
adapter asks `assessed_release_route_refused` before it writes the inbox stop
record and reports the definite `INBOX_RELEASE_ROUTE_REFUSED`, leaving no stop
record, release audit or changed hold
(`assessed_inbox_stop_refuses_a_gated_original_before_any_write` in
`flow-runtime/tests/protected_consumption_sqlite.rs` and the same CLI test).
An authorized, undelivered, lost append delivery therefore stays held; only
the separate held-resolution and deliberate-repeat decisions address it.

The installed wheel's `flow recovery` console exposes the reconciliation and
seal services and reads unchanged, and `flow_sdk` ships the matching calls
(see [settling a held inbox delivery](../../runbooks/local-captures.md#settle-a-held-inbox-delivery)).
`append-inbox-init` and a `held` `append-inbox-recover` report include the
`destination_scope` that a grant pins. `tests/installed/protected_once_inbox.py`
kills a second delivery after its inbox append commits but before native
completion (it holds the native write lock while the delivery waits on the
inbox). After lease expiry and recovery, a stale selector is refused and the
SDK reconciles the hold. `flow recovery reconciliation` reads the same audit;
the record command replays the original attempt's receipt (epoch 1, one
append). A distinct landing is then admitted once on that inbox, and the
reconciled landing through a fresh target incarnation is refused. On the
authorized, undelivered B3 hold, the installed `seal-non-start` (console and
SDK) reports the definite `DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED` (the
native seal command refuses an authorized gate before any write) and
`flow recovery seal` shows no seal; `reconcile-inbox` reports
`UNRESOLVED_DESTINATION`. Neither writes a
record. The reserved but never
authorized variant cannot be produced through public commands, so the seal
success path is checked by the source-built CLI test only (through the
installed `flow-local` console). A seal keeps the hold and its write scope;
it does not admit other work on that scope.

The public routes cannot express edited-definition reruns, whole-asset or
scoped backfills, or caller-chosen operation keys. These remain native checks.
PostgreSQL successor refusal also follows from ordered delivery, not only from
the held write scope.

#### Installed lost acknowledgement, no-op merge and competing writers (R32-W10/W11/W13/P05)

Each check below runs the exact wheel and injects faults at the process
level. None of them adds a product hook.

- Lost acknowledgement after destination commit (W10). On SQLite,
  `protected_once_inbox.py` holds the native write lock and SIGKILLs an
  append delivery after its inbox commit. `daily_backfill_campaign.py`
  does the same to a `flow backfill apply` merge. After lease expiry, each
  original is held. Repeating the append delivery is refused, and the
  campaign's next day waits. `reconcile-inbox` or `flow backfill recover` then reads the
  original destination receipt and settles the same attempt. An
  undelivered authorized original stays held (`UNRESOLVED_DESTINATION`).
  On PostgreSQL 16.4, `ordinary_postgres_ordered_inbox.py --reconcile`
  and `ordinary_postgres_orders_merge.py [--restart-held]` block native
  acceptance and SIGKILL `ordered-deliver` after its destination commit.
  `ordered-recover` holds the original fence. In these cases, repeat
  delivery returns the hold without an attempt, and an unavailable or
  damaged destination does not settle the hold. Only `ordered-reconcile`
  with the original receipt settles the same attempt and releases the
  successor. A hold does not prove that the old process stopped.
- No-op merge (W11). `noop_merge_consumption.py` runs the stock
  `flow backfill` campaign. Its day 3 is a nonempty input that equals the
  target rows. It then reads the native store and checks the following.
  The confirmation reports `changed_rows: 0`. Its acceptance consumed
  exactly that input in the campaign scope, with no capture, bundle or
  materialization. Each destination receipt is one confirmed consumption.
  On PostgreSQL, `ordinary_postgres_orders_merge.py` commits a zero-row
  merge, loses its reply, and reconciles it. This advances consumption
  without a new target materialization.
- Competing writers of one target (W13). `competing_target_writers.py`
  admits an append delivery of window B1, then stops its process (SIGSTOP)
  after dispatch authorization and before its inbox write. While it is
  stopped, deliveries of other windows (B2, B3) to the same target
  incarnation are refused at epoch zero. They get no attempt, reservation
  or append, in a fresh process too. B4 on another target incarnation is
  admitted. After the original continues and completes, B2 and B3 are
  admitted once each with later reservation generations. The installed
  PostgreSQL stock targets do not reach this case. They reserve one fixed
  resource per destination kind. Strict source order and the
  per-consumer application key already serialize every writer of a kind,
  so the PostgreSQL write-scope race is covered natively.
- Remote submission with a lost reply (P05, native with an installed status
  read). `run-ordered-s3-handoff.sh` runs with the installed venv and the
  wheel commit (see
  [the fixture note](../../../crates/flow-store-postgres/tests/support/ordered-s3-handoff-fixture.md)).
  The destination is a separate PostgreSQL database reached over TCP. The
  private adapter hides the reply after the destination commits.
  Dispatch returns `Uncertain`, recovery holds the attempt, and a
  read-only observer looks up the original operation. A repeat or an
  alternate run spends no attempt and makes no destination call. The
  installed private status reader reports `held` with
  `launch_permitted: false`. The installed product has no public remote
  submission route. Its protected destinations are owner-local SQLite
  files.

```sh
python3 -B tests/installed/protected_once_inbox.py "$wheel"
python3 -B tests/installed/noop_merge_consumption.py "$wheel"
python3 -B tests/installed/competing_target_writers.py "$wheel"
python3 -B tests/installed/ordinary_postgres_ordered_inbox.py "$wheel" --reconcile
python3 -B tests/installed/ordinary_postgres_orders_merge.py "$wheel"
python3 -B tests/installed/ordinary_postgres_orders_merge.py "$wheel" --restart-held
```

### Protected required materializations

SQLite trusted planners can pin a non-subsettable materialization contract and
protected operation/application keys together with
`submit_protected_materialized_outputs`. The admission write set must match the
whole-asset scopes derived from every required slot. Ordinary claims cannot
take this route. Successful acceptance requires all exact artifact outputs;
uncertainty holds the complete write set. A valid whole-hold stop assessment
can release exclusion, not the original protected repeat keys. This is not the
gated destination-consumption contract or a public multi-output planner.

### Gated protected consumption reservation

SQLite `plan_combined_consumption` reads exact accepted capture metadata and
binds the protected destination intent, including its incarnation, to every
required materialized output slot. This planning subset requires the complete
output-derived whole-asset write set and does not accept additional scopes.
The combined outcome digest requires both exact confirmation and the complete
output bundle. This is a read-only binding: it does not verify the destination
or artifact bytes, submit an invocation, reserve, dispatch, or accept an
outcome. The existing consumption-only route is unchanged.

Trusted `submit_planned_combined_consumption` can stage these pins atomically
with the exact capture recipe, required-success predecessors, and full scope
declaration. Exact replay preserves the same staged invocation. No ordinary or
legacy protected readiness scan or claim can take it. Trusted
`reserve_combined_consumption` matches the exact capture recipe, combined
contract, and full scopes; it rechecks retained pins, predecessor success,
pending inputs and protected keys under the native transaction. A committed
reservation retains all scopes and keys but requires a separate fresh
authorization acknowledgment before effects are permitted.
`complete_local_combined_consumption` requires the authorized fence, exact
destination confirmation and every pinned local output. It verifies the
receipt and durable artifact bytes outside SQL, then atomically accepts both
halves under one composite digest, with consumption progress, outbox event
and release of the complete write set. Exact replay checks both halves and
does not repeat external verification. Inactive restore validates staged and
accepted pins and both evidence halves from retained metadata without calling
the destination or reading artifacts. There is no general worker wiring for
this route; legacy reconciliation and replacement are not enabled.

Trusted `inspect_combined_consumption_hold` reads the exact unresolved attempt,
full scopes, original destination intent, required output contract and retained
gate from one SQLite snapshot, including matching inactive restores. It checks
the original attempt's protected keys without reading destination receipts or
artifact bytes. `Reserved` and `Authorized` are native gate states, not proof
that an effect did or did not occur, and neither grants fresh dispatch. A miss
means no matching combined hold, not permission to release or retry.

SQLite planned submissions also retain a bounded, canonical exact capture
recipe in the invocation transaction. Restore validates that the recipe
reconstructs the retained selection and protected intent from accepted
metadata, without reading destination state or artifact bytes. Recovery of
the worker plan requires an active incarnation and matching deployment-owned
destination binding. A recipe is neither admission nor a dispatch grant.

`ready_planned_gated` uses a separate SQLite partial index to page ready
invocations that have a recipe. Predecessor and replacement checks filter each
bounded page; filtered candidates still count toward its continuation. The
query never reserves work and does not change ordinary readiness.

`submit_gated_consumption` pins the route at native submission in SQLite and
PostgreSQL. An otherwise identical ungated submission conflicts. Only
`reserve_gated_consumption` can claim this route; it checks the exact persisted
intent and full write set and commits `Reserved` with the attempt, repeat keys
and write reservation. Its returned fence is not permission to dispatch.

Both stores authorize gated dispatch against the exact live fence. Only a
fresh committed response grants dispatch, never a replay or an ambiguous
response. An authenticated, authorized operator can seal the exact held
reservation if authorization was never committed. The seal atomically retains
the actor, reason, deployment, attempt and hold generation. It does not
release exclusion or alter protected keys. Restore checks the seal against
its retained attempt and reservation.

The trusted runtime's `dispatch_gated` explicitly selects this route. Only an
authorized gated attempt can enter native completion or held-result
reconciliation. Generic assessed release remains disabled for the route; a
seal does not authorize another attempt. Public submission does not select
this route automatically.

`record_non_start_eligibility` is a trusted native audit command for one exact,
unclaimed gated replacement. It requires active authority, a matching seal and
unreleased hold, unchanged consumption pins, complete write scopes, and intact
protected keys. It changes neither invocation nor reservation state. Exact
replay reports no new decision; conflicting requests are rejected. The audit is
readable through `lookup_non_start_eligibility`, including on inactive restore;
it is not admission authority. The separate `reserve_non_start_replacement`
command rechecks the exact decision under native locks, then atomically consumes
it and transfers exclusion to the named replacement's `Reserved` attempt. The
original keys still block unrelated and regrouped claims. A replay cannot
reserve again, and a transferred reservation does not appear as an assessed
release. The trusted `dispatch_non_start_replacement` route prepares the exact
inputs and passes the resulting intent and full write set to the native claim.
A mismatch does not consume the decision. A lost claim or authorization response
never triggers a destination call. The replacement still needs a fresh,
acknowledged dispatch grant. Ordinary dispatch does not select this claim path,
and no CLI/SDK mutation exposes it.

### Reconciled consumption history

The read-only SQLite operator CLI accepts an explicit native database file:

```sh
flow recovery list native.sqlite --limit 32 --json
flow recovery list native.sqlite --limit 32 --after 128 --json
flow recovery hold native.sqlite RUN REVISION TASK --json
flow recovery release native.sqlite RUN REVISION TASK --json
flow recovery reconciliation native.sqlite RUN REVISION TASK --json
flow recovery seal native.sqlite RUN REVISION TASK --json
flow recovery eligibility native.sqlite RUN REVISION TASK --json
```

`seal` reports a durable non-start seal with its original hold and operator
decision, even after cancellation or restore. It neither releases exclusion
nor grants permission to dispatch. The separate Linux SQLite
[`seal-non-start` command](runtime.md#non-start-seal-authorization) requires a
deployment-owned operator grant.

`eligibility` reads the decision by original invocation. It names the exact
replacement but does not report that it can currently claim or dispatch.

Continue with `next` even when a full page reports no holds: active reservations
can fill the scan. A missing point record has `found: false`. Each command reads
one snapshot; a generation cursor is not an event watermark. Reads can use an
inactive restored database. No legacy workspace discovery, destination calls or
operator mutations are performed. The commands expose stable identifiers and
digests, not raw evidence.

On Unix, replace the SQLite path with an explicit PostgreSQL socket endpoint
and the expected deployment identity:

```sh
flow recovery list --postgres-socket /run/postgresql 5432 rustflow operator NAMESPACE INCARNATION --limit 32 --json
```

Use a trusted local socket directory and a dedicated role with schema usage
and read access to native metadata. Configure passwordless local authentication
such as PostgreSQL peer authentication with an explicit OS-user mapping.
The CLI does not read a DSN, password, or libpq environment configuration, and
does not connect over TCP. It asks for read-only transactions and bounds query
execution; role privileges remain the server-side access boundary. It rejects
an unexpected deployment identity without returning records. The same endpoint
syntax applies to `hold`, `release`, and `reconciliation`.

`lookup_consumption_reconciliation(id)` reads the audited decision for an exact
invocation, including its original attempt, hold, intent, actor and reason,
accepting authority, confirmation and resolution generation. Ordinary completion
and assessed exclusion release are separate records. A matching reader can query
an inactive restore and a newly attached reader can query after activation;
the historical authority does not change. This read neither verifies destination
state again nor grants permission to dispatch, reconcile or release a hold.

### Assessed exclusion release

The stopped-and-assessed command is a trusted native-library boundary, not a
public assertion of physical stop. Its operator adapter must authenticate the
actor and validate a retained assessment for the exact attempt, destination
operation and complete declared write set. The assessment must establish that
neither the old execution nor delayed requests can still write, and account for
partial effects. Lease expiry, a cancellation acknowledgement, or loss of a
launcher is not enough. The SQL store retains a digest and a secret-free reason
code, not external credentials, raw adapter responses, or free-form evidence.

Evidence verification runs outside SQL. The write transaction compares the
current deployment and exact hold, then records the release and removes the
exclusion together. The release generation orders native decisions; it does not
fence destination writes. The attempt, accepted outcome and protected keys stay
unchanged. The command never enqueues work or grants repeat authorization.

### SQLite protected consumption reconciliation

`ProtectedConsumptionReconciliation` accepts the original destination result
for an unreleased held or cancel-held protected attempt. The trusted operator
adapter authenticates the actor and verifies durable confirmation of the exact
pinned intent, without dispatching or requiring the original artifact bytes.
SQLite closes the read snapshot before calling the verifier, then rechecks
active authority, the complete hold and pinned intent under an immediate write
transaction. A prior accepted failure cannot be replaced.

The success receipt, consumed inputs, outbox event, exclusion release and
operator audit commit together. The receipt names the original attempt's
deployment and worker, not the operator's current authority. The audit retains
that authority, actor, reason code, prior hold state, exact referenced hold and
confirmation, and a fresh generation in the shared write allocator. This
generation orders native decisions; it is not a destination fence. The
original attempt identity and protected repeat keys are retained.

Only an exact operator command under the same active authority replays the
decision without verification. Worker completion cannot replay this audit;
ordinary receipt lookup can still read the historical result. Inactive restore
validates the audit, references, generation allocation and authority window;
an assessed release and reconciliation cannot both resolve the same hold.

#### Private SQLite destination no-change merge

The **R32-W10/W11** fixture uses an accepted capture materialization and its
verified local bytes as input to a separate disposable SQLite orders database.
The row already has that payload before the first operation, with no receipt.
The conditional upsert changes zero business rows; its transaction still
inserts one original receipt binding the operation, target scope, selection,
exact applied materialization ID and change count. A receipt-insert fault on
the changing control rolls back the business update. After a successful
changing merge, lookup returns the original count of one even though the
target now matches: reading an exact replay is not a first no-op merge.

After the no-op commits, the fixture drops the reply and makes immediate
lookup unavailable. Native consumption stays pending and the attempt remains
held after cancellation and reopen. Matching business data with no receipt,
a receipt for a different target incarnation, and a changed count substituted
in the original confirmation do not resolve that hold. A read-only adapter
reopens the original database and looks up the exact operation. The existing
audited reconciliation accepts that result for the original attempt, without
the input bytes or another destination application. It consumes the exact
input without emitting a target materialization. Exact native audit replay
returns the existing result.

The checked recovery input for that fixture is a strict, at-most-1024-byte
JSON object. It names the adapter using the merge's existing receipt domain,
and reuses the retained consumption scope digest and singleton write
resource:

```json
{
  "adapter": "rustflow/private-orders-merge/v1",
  "destination_scope": "sha256:14a6c2aa171516105f1f84bb3958301b3c91c246fdb29d7ebae55a0cc39402b4",
  "resource": "warehouse"
}
```

This input selects only a read-only receipt reader. The fixture provisions the
database path separately and checks the input against the original intent and
complete write set before opening it. The adapter name is a selector, not
authentication or evidence; an installed operator route must obtain this
input and the endpoint binding from trusted deployment configuration, not a
task, a recovery request or the receipt itself. There is no default to the
inbox and no configurable path, operation or apply mode. Malformed, unknown,
duplicate and mismatched fields are refused before opening the destination.
An append-only inbox at the provisioned path is incompatible even with a
valid merge selector. Selecting a reader does not resolve a hold: lookup
still needs the original receipt and reconciliation still needs separate
authority and finality verification.

```sh
cargo test --offline --locked -j 1 -p flow-runtime --test protected_consumption_sqlite destination_no_change:: -- --nocapture
```

This is a checked input/reader contract in the private fixture, not inbox
delivery or public dispatch. The private deployment binding below consumes
the same selector and receipt contract.

#### Private installed merge deployment binding

The Linux `orders_merge_operator` sidecar is built explicitly as a
`flow-runtime` example binary and installed separately into a disposable
private service environment. It is not built into the stock wheel and has
no public CLI or SDK route. It supports one exact,
already accepted capture batch with one local artifact (at most 1 MiB), one
pre-provisioned SQLite orders database, and an independently started
read-only original-receipt endpoint. It does not scan for inputs or schedule
work. The target order is the fixed singleton `id=1`; this is not a
general-purpose merge adapter.

The deployment owner provisions two distinct non-root Linux UIDs: an
operator UID for `submit`, `run` and `reconcile`, and a receipt UID for
`serve-receipt`. Each role supplies an absolute path to its own owner-only
regular JSON config through the existing private operator file boundary.
**Do not delegate those configs or execute the binary under either service
UID on an untrusted caller's behalf.** There is no same-UID fallback.
The protected intent names the exact stable application key, scope (including
the target incarnation), fixed input selection and materialization. Its merge
selector is the strict JSON string shown above; the adapter, scope and complete
singleton resource declaration must match the deployment binding. A distinct
binding digest is SHA-256 over the JSON tuple
`("rustflow/private-orders-merge-binding/v2", adapter, deployment, invocation,
canonical intent string, resource, roles)` and is pinned in the destination
and in the immutable native invocation definition. `run` and `reconcile`
check that original definition before dispatch or receipt lookup. The
version-2 `binding.roles` object has `operator_uid`, `receipt_uid`, and the
absolute `receipt_socket`, in that canonical serialization order. Changing
the address or either role does not rebind a held operation. A similar-looking
table or matching business row is not evidence.

The three owner-controlled config shapes are concrete in
`crates/flow-runtime/tests/local_merge_binding.rs`:

- `submit` and `run` take the same `binding`, `native_db`, `merge_db`,
  `artifact_root`, and `exact_selection` pins. Submission
  checks the accepted capture history. The runner rematches the native
  planned recipe and uses the existing gated reservation and authorization.
  The writer verifies the original input bytes before dispatch; its FULL
  synchronous rollback-journal transaction stores the result with its
  conditional update. Once the original receipt exists, the same operation
  cannot execute the upsert again.
- `serve-receipt` takes only `binding` and `merge_db`. It opens the
  pre-provisioned destination with SQLite `READ_ONLY`. The socket is `0660`
  in a receipt-UID-owned `2710` directory. Provision group traversal/connect
  for the operator without directory write access. Before sending a request
  or reading a receipt, the client authenticates the configured receipt UID;
  before reading a request or sending a receipt, the server authenticates
  the configured operator UID. Both use Linux `SO_PEERCRED`. Group membership
  is access, not authority. The one-shot request
  identifies only the configured binding; the service verifies and returns
  only its original receipt. The request supplies no path, actor, proof,
  arbitrary query or apply mode, and cannot use the inbox.
- `reconcile` takes `binding`, `native_db`, an exact held
  attempt and generation, and deployment-owned `actor` and `reason`. It
  requires the full native intent and write set before looking up the
  receipt. There is no writer DB or artifact path in this config. Native
  audited reconciliation atomically records consumption on the original
  attempt, releases the hold, and emits no target materialization.

Provision the merge DB as operator-owned `0640` in an operator-owned `2750`
directory with the same group. That group grants the receipt UID traversal
and read access, not writes or replacement. Keep the native DB, configs and
artifacts private, with trusted, traversable ancestors for the socket and
merge DB. Use the original DELETE-journal database, with no ACL or other
grant that gives the receipt role write access. The read role never recovers a
hot journal. The synchronous, approved writer is the only actor allowed to
change the destination; this contract cannot protect a SQLite file against an
untrusted process with its owner's write privileges. Do not replace or roll
back the DB, copy its identity to another authority, edit committed receipts,
or transfer the socket under the same destination incarnation. The writer's
apply result or a caller-supplied confirmation never counts as finality.
Missing or mismatched evidence leaves the native hold in place and cannot
authorize another application. Inspect native passive history after ambiguity.

Build the sidecar with `cargo build --offline --locked -j1 -p flow-runtime
--example orders_merge_operator`. Install the sidecar outside the checkout
and independently verify the executable against that exact build. With a
private absolute `TMPDIR`, the checked authorization contract runs offline as
an unprivileged user, without a stock CLI or wheel:

```sh
cargo test --offline --locked -j1 -p flow-runtime --example orders_merge_operator -- --ignored
RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE=/absolute/private/orders_merge_operator \
cargo test --offline --locked -j1 -p flow-runtime --test local_merge_binding -- \
  --ignored --exact writer_receipt_assertion_cannot_settle_the_original_hold --nocapture
```

The example test checks the exact request and committed zero-row reply through
the read-only reader and separately exercises each end's real peer-UID check.
It rejects a foreign UID, foreign binding and substituted receipt. It tests
components under one UID, not an independently provisioned two-UID service.
The subprocess test seeds
native capture and a subsequent empty poll, then commits one real zero-row
merge and reopens the hold. It rejects the writer posing as the receipt
listener or asserting the exact saved confirmation and rejects role/address
substitution. It checks that the attempt stays held, no consumption or target
materialization is accepted, and the destination is not applied again.

For the positive split-UID check, run the following from the checkout with a
fresh absolute `CARGO_TARGET_DIR`, a private absolute `TMPDIR`, and
`installed_merge` set to the absolute path of the byte-verified sidecar built
above. `TMPDIR` must be on a supported local CAS filesystem (not tmpfs). The
launcher needs existing Linux unprivileged user/mount/PID/network
namespaces and subordinate UID/GID mappings (`unshare --map-auto`), plus
`mount`, `umount`, `ldd` and Python 3. It fails rather than substituting a
same-UID process if those prerequisites are unavailable.

```sh
cargo test --offline --locked -j1 -p flow-runtime --test local_merge_binding --no-run
fixture=$(find "$CARGO_TARGET_DIR/debug/deps" -maxdepth 1 -type f \
  -executable -name 'local_merge_binding-*')
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge"
```

The launcher prints the real parent UID/GID mappings and executable hashes.
It stages the two trusted local executables and their loader/libraries in a
private chroot, so all trusted ancestors are mapped without loosening the
path checks. Only the fixture supervisor has namespace root. The sidecar
processes use mapped non-root operator UID 2 and receipt UID 1 with shared
GID 1; no host accounts, privileges, or service configuration are changed.

The test commits the zero-row destination receipt with no receipt listener.
After the writer exits, it stops the unresolved attempt through native
cancellation and observes the retained hold on reopen. Before removing the
CAS, the same test exercises the held-regroup boundary described below.
It refuses a listener with the expected socket owner and wrong peer UID,
and the real receipt service refuses a connecting non-operator UID even
with the exact binding. The receipt UID can read the original SQLite file
but cannot write it, create a journal beside it, or open native state.
After those refusals leave the hold untouched, a fresh receipt service and
operator process reconcile. Passive native reopen proves the original
attempt, exact confirmation, audited consumption and hold release with no
target materialization. The destination bytes, singleton receipt count,
and one apply call are unchanged. This is local split-role recovery only:
it is not a crash-during-commit, stock/public activation, ordered dispatch,
or multi-host provisioning result.

##### Held regrouping (R32-J / W25 / P33)

Use the same split-role command above. The fixture selects B1 at cut 2
after an empty poll and verifies the artifacts of B1 and a later native
capture B2 with a different landing schema. While B1's original installed
attempt is held, it reopens native SQLite and submits two fresh planned
candidates at the existing gated API: B1 under a different operation and
B1+B2 under a new group and operation. Both keep B1's exact logical
consumer/application identity and declare a nonoverlapping resource so the
test isolates the application-key exclusion from write-scope overlap.
Native preflight reconstructs the exact accepted inputs; both candidates
remain queued and return `not_admitted` without any destination apply or
receipt lookup. Look for `native changed-operation not_admitted` and
`native regrouped not_admitted`. `installed independent accepted` records
the real installed singleton B2 load to a separately bound target and
resource in the same native deployment, with one changed row, one apply,
one authenticated receipt and independent consumption while B1 is held.

The installed sidecar itself refuses the altered `submit` and `reconcile`
descriptors. Its binding requires exactly one materialization and the
operation derived from that input's application key. Even a fresh invocation
with the original singleton and operation cannot reuse the existing
destination manifest. `serve-receipt` looks up only that deployment-bound
original operation; it cannot return a grouped receipt, compose singleton
receipts into one, or reconcile a different selection. Thus the grouped
arbitration is native, not an installed grouped transport test. The original
singleton recovers through the authenticated operator/receipt roles after
CAS removal, preserving the exact attempt and original zero-row receipt.
B2 remains unconsumed in B1's scope. No second B1 apply, receipt, or target
materialization is produced. This does not qualify stock CLI/wheel dispatch
or the full installed R32-J journey.

##### Sparse captures and the same-target successor (R32-J / W05 / P25)

Append `--sparse` after `"$installed_merge"` in the split-role launcher
command above. The fixture accepts genuine local artifacts at distinct
landing partition coordinates P1 and P3, with separate schema/reader pins and
an exact completed-empty receipt at source revision 2. At cut 2, P1 is still
pending; cut 3 discovers exactly P1 and P3 in source order. The target is one
unpartitioned SQLite orders database with unchanged consumer, resource,
target incarnation, and authenticated peer pins.

The native strict-order read plans two exact singleton operations, not a
group. P3 waits for the previous nonempty capture, P1, even when the
installed writer has saved P1's zero-row receipt but its native attempt is
held. The fixture does not submit P3 until the separate receipt UID helps
reconcile the original P1 attempt. At the same capture cut the native
order read now finds P1's exact confirmation digest and reports
`PredecessorSatisfied` for P3. The read is not dispatch authority.

The next installed `submit` refuses P3 with `MERGE_BINDING_REFUSED` before
creating an invocation. The destination's checked singleton manifest pins
P1's invocation and intent; P3's distinct exact invocation and intent need
a different binding digest even though the target and roles have not
changed. The receipt-role command with the P3 binding also refuses before
opening a listener, without consulting native order. The fixture never
rewrites that manifest or redirects the successor to another database.
Reopen shows P3 still pending with its original pins, P1's original
reconciliation unchanged, and exactly one destination apply and receipt.
There is no empty input or second application.

This is the unchanged singleton control. A successful empty poll or a
satisfied passive order read does not grant destination authority.

##### Detached owner pair (private sparse successor)

The separate `--sparse-associated` launcher case uses fresh disposable
state and an explicit `target_manifest` path in the private `submit`/`run`
and `serve-receipt` configs. Without it the singleton contract above is
unchanged; `reconcile` still takes only its original native and endpoint
pins. The separately built Linux sidecar provides the owner-only
`provision-pair` entry. It does not create dispatch authority or adopt an
existing destination.

The deployment owner (UID 0 in the disposable role namespace) uses one fixed
absolute, root-owned authority directory per deployment under trusted root-owned
parents. The directory must be accessible to both service accounts for
traversal and must not be group- or world-writable. The two distinct non-root
accounts must have access through a shared group. The owner preconfigures the
receipt socket's parent at `2710`, owned by the receipt account and that group.
Use an active local capture workspace owned by the operator and quiesce its
writers and the receipt service during approval and provisioning. The owner
trusts this local deployment's operator and storage.

As the capture operator, use `flow capture pending WORKSPACE SOURCE --cut N`
with `--consumer`, `--target`, `--target-incarnation`, `--policy`, `--limit` and
one `--reader SCHEMA=READER` per selected schema. Take the revision, commit and
sole materialization ID of each approved batch from that fixed cut. For this
bounded route the first batch must be the source origin, the next must be its
immediate nonempty successor, and the cut must end at the successor. The two
must be fresh for the selected scope. Use the namespace and incarnation from
`flow capture init`, and choose distinct native invocation IDs for the two
loads. Put these approved pins in an owner-private JSON file (`0600`) under
trusted root-owned parents, for example:

```json
{
  "version": 1,
  "authority_dir": "/srv/orders/authority",
  "native_db": "/srv/orders/workspace/native.sqlite",
  "artifact_root": "/srv/orders/workspace/cas",
  "namespace": "WORKSPACE-NAMESPACE",
  "incarnation": "WORKSPACE-INCARNATION",
  "group": 2000,
  "roles": {
    "operator_uid": 2001,
    "receipt_uid": 2002,
    "receipt_socket": "/srv/orders/receipt/original.sock"
  },
  "resource": "warehouse",
  "selection": {
    "source": "sample-orders-v1",
    "cut": 3,
    "limit": 2,
    "consumer": "orders-merge",
    "target": "warehouse",
    "target_incarnation": "warehouse-v1",
    "generation": 1,
    "policy": "POLICY-DIGEST",
    "readers": {"V1-SCHEMA-DIGEST": "V1-READER-DIGEST", "V2-SCHEMA-DIGEST": "V2-READER-DIGEST"}
  },
  "operations": [
    {
      "invocation": {"run": "orders-load-1", "revision": "v1", "task": "merge"},
      "revision": 1, "commit": "P1-COMMIT", "materialization": "P1-MATERIALIZATION"
    },
    {
      "invocation": {"run": "orders-load-3", "revision": "v1", "task": "merge"},
      "revision": 3, "commit": "P3-COMMIT", "materialization": "P3-MATERIALIZATION"
    }
  ]
}
```

Run `orders_merge_operator provision-pair OWNER_CONFIG` as the deployment
owner. The sidecar independently reads the exact native selections and ordered
history and derives the existing canonical bindings. It publishes a fresh,
empty SQLite target at `AUTHORITY_DIR/pair-<scope-digest-hex>/target/orders.sqlite`
and its sibling `owner-pair.json` (in the pair directory) together by a
no-replace rename. The same publication retains the exact owner report in
`owner-report.json` (`0400`). Keep that authority directory and target scope fixed.
A repeated command refuses; an existing target is never opened for
provisioning, adopted or rewritten. If publication acknowledgement is lost,
run `orders_merge_operator resolve-pair OWNER_CONFIG` as the owner with the
original profile. Resolution checks the profile and report pins in the
root-owned manifest and verifies the published target inode and binding.
It returns the original report without reopening capture inputs or creating
anything. A missing or mismatched publication refuses; provisioning is not
a restore or consumption reconciliation command.

The published regular `0440` manifest is owned by the deployment owner in the
destination DB group. Its bounded record contains
`format: "rustflow/private-orders-merge-pair/v1"`,
the absolute `merge_db` pathname and exact `device`/`inode` of that file,
and `bindings: [original, successor]`. The two full version-2 bindings
must independently validate and have distinct invocation, operation and
input identities, with the same deployment, consumer/target scope (including
incarnation and generation), resource, and both endpoint roles. Each
command matches one exact binding; nothing sends both operations over
the receipt socket. SQLite must still expose the *original* singleton
identity. Do not modify the owner manifest, move/replace the target or
reuse its incarnation for a different authority. The two service configs
and the synchronous writer keep the existing private deployment trust
requirements; this does not protect a SQLite file against its own owner.

The provision response's `dispatch` array contains the two complete configs in
approved order. Give the operator those two objects as separate operator-owned
private JSON files. For the receipt account, copy only `binding`, `merge_db`
and `target_manifest` from the corresponding dispatch object into each
receipt-owned private JSON file. Run `bind-order ORIGINAL_CONFIG` as the
operator before any consumption declaration in the native file. The first
config pins the original revision/commit as `order.first`; the successor
also pins that pair as `order.prior`. A newly provisioned target requires its
association and ordered dispatch.
Each config retains its own exact singleton selection at the fixed cut.
The sidecar verifies that the retained source edge names the same original
input as the owner pair. Ordered `submit` can queue the successor while it
waits. Ordered `run` checks the exact retained declaration and uses native
ordered reservation, which checks scoped predecessor consumption in the same
transaction as the application and write reservations. A separate fresh grant
still precedes the apply.

For an owner-provisioned pair, the successor can follow either a normally
confirmed original or the exact audited reconciliation of its hold. The
normal path reads the accepted receipt and confirmation through the original
scoped consumed-input link and checks the original deployment, invocation,
binding, intent and changed-row proof. A destination receipt, unresolved hold,
or passive predecessor plan alone cannot satisfy the gate. The writer compares
the original receipt bytes with the native confirmation when opening the
target and again in the destination write transaction, and leaves the
original receipt untouched. Manually provisioned legacy pairs still require
the reconciliation audit. This remains a fixed two-operation contract.

The fixture discards the provision response and recovers its report with the
original owner profile. It runs an acknowledged P1 and a lost-ACK P1 on
separate fresh pairs. Both queue P3 first and verify that native ordered reservation
refuses it before P1 starts, when there is no conflicting P1 write hold.
In the recovery case P3 stays pending through the empty poll and P1's
committed but unconfirmed zero-row application. A genuine reader configured for P3
cannot settle P1; the correctly bound independent read-only UID reconciles
the original attempt. It rejects substituted manifests, binding/role
pins and database copies, then confirms the first P3 attempt's exact
one-row operation with a new one-shot receipt service on the same
target. Reopen checks both consumed input identities and native receipts,
the unchanged original reconciliation and singleton anchor, two physical
applies, two destination receipts and no repeat of either operation.
This qualifies only the disposable local split-role pair, not the full
W05 or R32-J installed lifecycle.

##### Wheel-installed capture feeding the ordered owner pair

Run the same split-role launcher with an explicit second artifact:

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --sparse-associated --installed-capture "$installed_flow_local"
```

`installed_flow_local` is the absolute path to `flow_sdk/_bin/flow-local` from a
verified wheel installation. Record the wheel's source and digest separately
from the fixture and sidecar source; the launcher hashes all three staged
executables. The mapped non-root operator initializes a fresh workspace through
the installed capture engine, provisions three exact schedule ticks and wakes
each against its sealed orders snapshot. The same native DB and CAS feed the
merge sidecar. The supervisor resolves the three schedule receipts after
removing the exports and checks the receipts and their materializations
against read-only native metadata.
The sidecar uses those exact IDs, verifies their CAS bytes, and applies the same
ordered owner-pair and independent receipt checks.

At cut 2 only revision 1 is pending; cut 3 adds the second accepted input with
its own schema and reader pin. The fixture checks the physical CAS inventory
after each poll and after source-free receipt replay. Revision 2 has the
original, replayable completed-empty receipt and adds no CAS file, bundle,
materialization or destination application. The held zero-row
application leaves both inputs pending; after reconciliation and the first
successor attempt, both are consumed in the ordered scope. The fixture checks
the original confirmations in destination insertion order and reopens both
exact native receipts after replay attempts leave the destination unchanged.
The source checkpoint and an independent consumer's backlog remain unchanged
by those applications.

By default, P1 and P3 remain distinct materializations on one landing
coordinate. For W05, append `--registered-landing` to the launcher command
above. It registers the sparse space containing days 1 and 3 through the
installed partition registry and uses those exact two coordinates on one
landing asset. Both batches still advance the same source checkpoint and feed
one unpartitioned target. P2 still uses the explicit empty capture route.

The installed `flow schedule provision-batch` profile can include
`"registered_landing": {"registry": "/absolute/path/to/registry",
"workspace_id": "<registry workspace>", "space_revision": "<partition space id>"}`
alongside `batch_orders`. This route supports one daily occurrence at UTC
midnight and one static, explicitly enumerated `utc_day` axis (integer epoch
days). The scheduled day selects its registered member. There is no
caller-supplied coordinate, asset key or output binding. The owner-issued
registry workspace and immutable space are bound into the derived native cut
and output contract; an optional `output_contract` field remains an equality
pin. Provisioning and wake validate registered membership before native
admission. Exact `resolve` uses the retained cut and does not require the
source snapshot or live registry. Other capture and backfill routes keep
their existing contracts.

The W05 fixture checks rejection of unknown spaces, missing members, crossed
registered spaces, and stale source predecessors. The producer uses the native
entries behind public `flow capture` and `flow schedule`; the split-role harness
invokes the engine directly inside its isolated root.
The genuine sidecar owner entry provisions the target and association. The
fixture installs an apply-count probe and seeds the exact P1 body only for
the zero-row lost-ACK case; the acknowledged case starts with an empty target.
This composition
does not exercise public merge dispatch or general source querying.

##### Explicit capture sensor wake for an owner-provisioned pair

For a fresh pair managed by the bounded sensor, add `"sensor_trigger":
"ordered-capture-sensor:orders"` to the owner provisioning profile and use
`"run": ""` in each operation's invocation. Keep the native invocation
revision and task explicit. The owner command derives the two logical run IDs
from the approved trigger and the exact scoped materializations and includes
them in the original dispatch report. Use a distinct trigger name for each
pair scope. Run `bind-order` on the original dispatch as usual.

The operator passes `orders_merge_operator sensor-wake PROFILE` an
owner-approved `dispatch` object from the report, the
`expected_revision` of the trigger cursor (initially `0`), and the observed
`source_cut` of the accepted capture history:

```json
{"dispatch": {"...": "exact object from the owner report"},
 "expected_revision": 0, "source_cut": 4}
```

The sidecar checks the pair, its approved workspace paths, retained exact plan
and target. The native command
can admit only the first pending singleton in that bounded page, under the
original scope, policy, readers and predecessor decision. The observed source
cut can be newer than the exact dispatch cut; it does not replace the dispatch
recipe. This route bounds the observed source cut to revision 4096. Admission
commits the existing trigger evaluation, stable request,
logical run, ordered declaration and request acknowledgment together. A
waiting candidate leaves the cursor unchanged. Generic trigger delivery and
plain sidecar `submit` cannot admit this route.

After admission, `sensor-wake` invokes the existing ordered reservation,
fresh grant and independently verified receipt path. An acknowledgment of
ordered admission is not proof that an effect started or finished. Use
`sensor-resolve` with the exact original wake profile to read the acknowledged
request and any original native receipt or hold without destination I/O.
Repeating the same wake retains its original request and invocation. An
unresolved effect remains held; recovery still uses `reconcile` and the
independent receipt account. This path has no background timer, arbitrary
sensor body, general dispatch service, or automatic sweep.

For the initial member of a newly provisioned sensor pair, the same FULL
SQLite transaction retains the observed one-row `orders` bytes and table DDL
alongside the effect and receipt. The receipt digest commits to that content
version, schema, owner-associated target identity, exact operation and
selection, and consumer Definition. The read-only receipt service verifies
the retained bytes and returns the receipt with its bounded observation
commitment fields; neither the successor nor the private non-sensor route
produces this observation. The joined static publisher can verify it against
the native confirmation without reading the current `orders` table. See the
[static catalog profile](../../../web/catalog/README.md) for the optional
historical locator and the limits of the observation.

The root owner may also set `initial_declaration_digest` in the
`provision-pair` profile for a sensor pair. This is a SHA-256 digest of the
owner-reviewed canonical JobEvent bytes, held independently of the later
inspection locator. It is retained in the no-replace owner manifest before
admission. Neither sensor dispatch config nor receipt request can supply it.
The initial transaction and independent reader bind the pin with the
existing Definition, operation, selection and target observation using
`rustflow/orders-target-receipt/v2`. The Definition and operation keys are
unchanged. Pairs without a pin use the v1 receipt proof. The publisher
verifies the offered JobEvent against the retained pin only after
authenticating that exact native confirmation; the pin gives no execution
or reconciliation authority.

Exercise the installed scheduled producer and mapped sensor sidecar with:

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --ordered-sensor "$installed_flow_local"
```

The fixture uses a final scheduled empty poll, then verifies both normal and
lost-ACK P1 on fresh pairs, a single P3 successor, original request resolution,
and unchanged independent backlog. A held predecessor and crossed or altered
profiles cannot advance the trigger.

The detached control, `--cross-run-sensor-static FLOW_LOCAL FRESH_OUTPUT_DIR`,
instead confirms P1 and withholds the acknowledgment of P3 after its actual
apply. `sensor-resolve` returns the original scoped hold and exact admission
before and after the next scheduled empty poll (P4), with the same trigger
cursor and destination bytes. The stock exporter publishes the cut-4 window
with the cut-3 confirmation and held input under their original run identities.
The format-80 `--checked-ordered-static` variant includes the exact already-bound
accepted check in the same snapshot. It verifies the scope pin and accepted
evaluator receipt, reconstructs both original strict sensor admissions, and
requires the checked subject to be in the selected original batch or on the
selected pending page. It exports check metadata and digests only. A pending
subject can differ from the confirmed input; the check verdict does not attest
to that delivery and an unresolved destination hold stays visible.
See [the detached browser command](../../../web/catalog/README.md#export-a-capture-window-with-a-confirmed-delivery-and-a-recovery-hold).

##### Backfilled captures feeding two ordered consumers (R32-J, local SQLite)

Provision two owner pairs against the same installed scheduled capture
workspace, with distinct consumers, target resources, and trigger keys. Bind
both scopes before admitting either load: the native scope binder refuses a
new scope once consumption declarations exist. Each pair has its own
owner-published manifest, target database and original-receipt endpoint. The
consumers select the same materialization IDs; their operation identities,
receipts, holds and progress are scoped independently.

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --two-ordered-consumers "$INSTALLED_FLOW"
```

Use the `flow` console from the exact installed wheel; the launcher stages its
Python and packaged engine and invokes `flow schedule` under the mapped
operator. The `local_merge_binding` fixture uses three original daily
evaluations and three one-day backfill selections to capture an initial V1
landing, a V2 completed-empty window, and a later V2 landing. Evaluation and
selection run with the raw export offline and leave the request unadmitted
and the source checkpoint unchanged. Each selected launch uses the ordinary
schedule queue and stores one accepted attempt. `backfill-inspect` returns
each original receipt after the raw exports are removed. The sidecar consumes
the exact retained landing references from the CAS.

The fixture loses the acknowledgement for A's initial apply and uses native
cancellation to retain the original attempt as a recovery hold. B confirms
the same input, then confirms the successor after a direct daily empty poll
on day 4. B's receipts leave A's hold intact, and a repeated wake does not
repeat A's apply. Crossed manifests, targets, selections and bindings refuse,
and direct submit and run cannot bypass admission. Reopened native reads
verify A's original hold and both pending batches, B's two original receipts,
and both empty polls with source snapshots, CAS and target files unavailable.

Passing `"$installed_flow_local"` instead of `"$INSTALLED_FLOW"` runs the
direct-daily control against the same fixture and assertions. This covers the
ungated local SQLite sidecar and one-day stock capture selections. It does
not qualify a multi-day selection, consumer backfill, checked multi-consumer
dispatch, or the full R32-J journey.

##### Concurrent ordered wakes and an independent scheduled root

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --ordered-sensor-race "$installed_flow_local" "$installed_python"
```

Two mapped sidecar processes wake the exact same ordered profile. The losing
process reads the original admission and cannot dispatch. The fixture pauses
the authorized receipt reader after it binds, reads the committed destination
receipt and apply count, and kills the writer before it receives confirmation.
Read-only `sensor-resolve` recovers the same single evaluation, request, and
run, with the original attempt held after cancellation. A replay cannot apply
again or release the ordered successor. The existing reconciliation path
settles that attempt and the successor can then run.

While the predecessor is held, two stock `schedule launch-task` processes
claim the same admitted independent daily root. One executes the body and
returns `False`; the other cannot claim. The caller discards the winner's
reply after the ordinary acceptance, and `schedule resolve-task` recovers
the original receipt. This is a real post-destination-commit process kill
for the sensor and a deliberately discarded reply for the daily root.
It exercises mapped processes on one Linux SQLite workspace; it does not
qualify a crash before the evaluation commit or a two-host race.

The [sensor handoff below](#private-sensor-to-protected-load-handoff) checks a
typed prerequisite and exercises refusal at the same native planned-route
preflight, not this executable or its receipt authority.

##### Owner-approved daily task success on the ordered wake

The owner may set `daily_predecessor` in `orders_merge_operator provision-pair`
when `sensor_trigger` is configured. The owner manifest binds this policy to
the second exact operation. Its `consumer_day` is the approved civil-day
assignment for that operation, expressed as days since 1970-01-01
independently of the source revision. The other policy fields are:

- `tzif` (an array of bytes), `horizon_start_utc`, and `horizon_end_utc`
  identify the pinned calendar.
- `second_of_day`, `max_lateness_seconds`, and `target_digest` match the
  registered one-day schedule and its ordinary task cut.
- `original` is `{trigger, evaluation}` for the previous civil day. The
  optional `repair` uses the same fields to name a distinct registered
  trigger and exact evaluation for that same day, calendar, and task cut.

Provision and launch the original and repair with the
[ordinary Python schedule commands](../trigger-launch-binding.md#operating-one-root).
Use their published cut digest and exact evaluation IDs in the owner policy.
`resolve-task` returns the native accepted receipt or original hold selected
by that handoff.

The wake first checks the sparse destination predecessor as usual. It then
checks the exact daily evaluation and ordinary task evidence in the native
wake transaction. An unknown evaluation, pending or running task, or recovery
hold still waits, with no trigger advance. Only a verified missed deadline
or civil gap, or an accepted failed task without a recovery hold, is definitive.
The configured `on_unsatisfied` action is `wait_for_repair`, `skip`, or
`fail_before_execution`. A before-execution result retains the exact reason
under the trigger evaluation, with no run, invocation, attempt, reservation,
or destination effect. `sensor-resolve` with the original profile reads
that decision back. These records are not completed task receipts.

For `wait_for_repair`, a subsequent wake uses the next trigger revision
and the same observation and operation. Only success from the preapproved
repair admits it, using the original sparse ordering and reservation path.
The earlier wait and its original evidence remain readable. A daily ordinary
success is not a sparse destination confirmation and cannot substitute for
one. Skip and fail do not mark any capture input consumed.

```sh
unshare --user --map-root-user --map-auto --mount --propagation private --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" "$installed_merge" \
  --ordered-daily-policy "$installed_flow_local" "$installed_python"
```

This mapped control uses the installed package and its Python interpreter with
the separately built sidecar. It covers a missed-day skip, a running then held
Python producer, a settled Python failure, and a failed prior day repaired by
its exact preapproved scheduled Python replacement. A fifth run makes the
prior-day root a once-only loader (`once=` keyed by `occurrence.period`). Its
lost acknowledgement holds the scope; its relaunch and another schedule's
`wake-once` of the same day are refused with `DAILY_TASK_ONCE_SCOPE_HELD`, and
the merge waits. After `flow recovery reconcile-once`, the reconciled success
satisfies the policy and the merge applies, while the other schedule's wake is
refused with `DAILY_TASK_ONCE_SCOPE_RETAINED`. It uses one local SQLite
workspace and does not exercise two-node scheduling or general backfills.

### Native trigger acceptance

`SqliteTaskStore` reads a trigger cursor before evaluation and compares its
revision in an immediate write transaction. Revision zero has an empty cursor;
each accepted evaluation installs its next cursor, including an empty one or an
evaluation with no requests. The immutable evaluation at the highest revision
is the current cursor. The same transaction retains the ordered request list
and every unique intent. Exact evaluation replay returns its original accepted
cursor even after later progress. A reused evaluation ID with changed content
conflicts; a fresh evaluation at an old revision is stale.

Within a deployment database, `(trigger, request key)` identifies the logical
intent. The caller supplies exact, stable, secret-free payload bytes; identical
bytes reuse that intent even at a later revision, while changed bytes reject
the entire evaluation. Emptying a cursor doesn't clear request identities.
Batches allow at most 64 distinct request keys and 4 KiB each per cursor and
nonempty request payload. `discover_trigger_requests` pages up to 256 retained
intents by insertion position, without requiring a wakeup, claiming delivery,
or treating the pagination token as a logical identity. This history read also
includes delivered intents; dispatch uses the pending scan instead.
The common `flow_model::native_trigger` envelope validates these limits before
entering the store and omits opaque bytes from routine debug output. Callers
must still keep secrets out of persisted cursors and request payloads.

PostgreSQL uses the same trigger envelope and revision predicates, with
per-trigger locking and stable keyset discovery. See the
[PostgreSQL verification notes](../native-task-postgres.md); the page token
is not a committed delivery watermark. Cursor acceptance itself does not
publish catalog changes, create runs, or acknowledge delivery. Catalog-dependent
dispatch needs its own protocol boundary; no legacy route is activated.

The SQLite `resumed_evaluator_keeps_pending_request_and_source_progress_independent`
journey exercises the native restart/rescan slice of **R32-E**. An ordinary
task evaluates one finite input and records a successful receipt; a separate
trigger command accepts its request. After reopening without a dispatch hint,
another ordinary evaluation resumes from the stored cursor. It accepts a
request-free poll at the next revision without changing the cursor bytes or
clearing the pending request. A source capture under the same key still becomes
ready and advances its own checkpoint. After another reopen, exact evaluation
replays return their original revisions; changed content conflicts and a new ID
at an old revision is stale. A fresh pending scan delivers the original intent
to one ordinary catalog-pinned root, still discoverable and claimable after
delivery is acknowledged and the database is reopened.

```sh
cargo test --offline --locked -j 1 -p flow-store --lib resumed_evaluator_keeps_pending_request_and_source_progress_independent
```

The evaluator is trusted in-process fixture code. The ordinary receipt does
not authorize or atomically publish the evaluation; the fixture calls the
existing native acceptance API separately. This tests closing and reopening
SQLite, not abrupt process loss, scheduled wakes, or an installed sensor
runtime. It does not verify catalog mutation at acceptance, nonempty capture
or consumer confirmation, PostgreSQL, backfills, or admission fairness.

### Native request delivery

`pending_trigger_requests(limit)` returns a bounded page of
unacknowledged ordinary intents, even when their logical run already exists.
Before applying the limit, it excludes schedule-marked keys or payloads and
all intents under a registered schedule trigger, as generic delivery does.
Those intents remain visible through retained evaluation lookup and history
discovery. This is not a claim. Poll again after processing a page;
acknowledgements apply to individual
requests, not to a scan position or cumulative delivery watermark.
SQLite orders by insertion position; PostgreSQL orders by binary intent key.

`create_or_get_trigger_run(trigger, request)` checks the exact accepted payload
and durably records or returns the same logical run. It rejects an unknown
request as stale and changed bytes as a conflict. The run references the immutable
intent. Its ID is `trigger-run-v1:sha256:<lowercase hex>`: hash the ASCII domain
`rustflow/native/trigger-run/v1` followed by one zero byte, then the deployment
namespace, trigger key, and request key in that order, each encoded as one byte
of length followed by the exact ASCII key. Incarnation, evaluation revision,
payload, and insertion order are not inputs. Creation does not accept a plan or
adopt existing tasks under the derived ID. Direct invocation submission cannot
use the reserved trigger-run prefix. Catalog planning ties tasks to the exact
accepted request and pins the required catalog evidence before making work ready.

`lookup_trigger_run(trigger, request_key)` recovers the exact binding whether or
not it was acknowledged. `acknowledge_trigger_request(run)` is a separate,
idempotent write that checks the stored run ID and payload before clearing its
pending flag. After a dispatcher stops between the two writes, the next pending
scan still finds the request and creation replay returns the existing run. Later
evaluations reusing the same intent do not requeue acknowledged delivery.

The native SQLite journey
`catalog_trigger_recovers_after_accept_and_run_commit_without_reply` exercises
the bounded native **R32-E/P10/P11 and S14 replay/conflict** paths. One
ordinary evaluator claims a task over a fixed two-item input and returns
structured JSON through the local CAS `ResultBundle` artifact path. The native
sensor fixture accepts the evaluator receipt, next cursor and requests in one
transaction. After reply loss, a read-only connection checks the original
invocation, fenced receipt, retained bundle and exact object before reconstructing
the `TriggerEvaluation`. The object itself supplies the next cursor and two
ordered, catalog-pinned requests; no scalar offset is expanded by the reader.
Valid but substituted same-length result bytes, a changed occurrence, changed
cursor bytes or revision, a different deployment incarnation, definition or
attempt all refuse without changing the accepted cursor or requests. The exact
original receipt reopens without rerunning the evaluator.

In separate children, a connection-local test hook exits after SQLite commits
evaluation acceptance and after it commits the second logical run's creation,
respectively, before either native command returns. The first reopened
consumer uses a one-entry pending scan to admit, acknowledge and complete the
first root. After its connection closes, the second consumer receives no
request key, wake hint or scan token; it discovers only the remaining pending
request. After the second exit, recovery finds the original run before
replaying creation, then uses the same catalog planning, acknowledgement,
ordinary claim and inline completion path as for the first root.

Reopen preserves the evaluator result, cursor revision and bytes, both
request payloads and both task receipts. Exact evaluation and task completion
replay return the original replies. A different valid catalog payload with
the same request key conflicts on evaluation replay, on a new evaluation at
the live revision, and on run creation. Neither request is queued again and
neither root can claim again. The database retains one trigger evaluation,
two logical runs and exactly three ordinary attempts and acceptances (the
evaluator and two roots).

```sh
cargo test --offline --locked -j 1 -p flow-store --lib catalog_trigger_recovers_after_accept_and_run_commit_without_reply
```

This is native process-loss evidence with trusted in-process fixture bodies,
not an installed sensor, a runtime supervisor, host or power-loss evidence,
or PostgreSQL qualification. The fixture demonstrates atomic evaluator
acceptance and independent recovery of the later run-creation commit.

#### Native SQLite evaluator contract and atomic acceptance fixture

The bounded Linux shape is a success `ResultBundle` with one local CAS
return and no outputs or checks. The invocation reserves
`sensor_output_contract()`; the trusted planner supplies
`SensorEvaluationOrigin`, not the result producer. Its `input_digest` pins
the namespace and incarnation, exact invocation `(run, revision, task)`,
trigger, stable occurrence, source-input digest, and original cursor revision
and bytes. `read_sensor_evaluation` verifies the supplied full invocation
against the stored invocation, verifies the supplied receipt by its original
commit (including fence, status and result digest), and compares the cursor
with immutable trigger history at that revision. It does not substitute the
live cursor for the original. A receipt from a different incarnation does not
authorize this handoff.

The CAS object is strict JSON with exactly `format: "sensor-evaluation-v1"`,
`next_cursor` (an array of 0–255 integers, up to 4,096 bytes), and `requests`
(up to 64 ordered `{key, catalog_cut}` records). The object limit is 32 KiB.
Request keys must be distinct native keys; cuts are exact lowercase SHA-256
pins and there are no opaque requests, schedule markers, catalog mutations,
or extra fields. The result cannot select its trigger, occurrence, invocation,
or prior cursor. The bounded verified read occurs outside SQL. It produces a
proposal, not authorization to dispatch or to select arbitrary catalog cuts.
The stock fixture separately calls existing trigger acceptance.

Linux unit tests also exercise the same checked input and consumer in **fresh
SQLite format 77**. The stock SQLite format and the other native formats cannot
attach format 77; restore/activation of the fixture is refused.
The test writer verifies durable CAS content and decodes an
independently verified read outside SQL. The prepared result is tied to the
exact canonical bundle and fenced command. Under the existing
`bundle::complete_with` transaction it verifies the active deployment, live
fence, retained invocation and origin pin, and compares both revision and
bytes of the original cursor. Registered schedules are refused, and a bound
sensor trigger cannot be switched to schedule delivery, even before its first
logical run is created. Each request must name a cut already published by the
trusted fixture.

The ordinary receipt, outbox event and lifecycle, and the trigger evaluation,
cursor and ordered request intents commit together. Trigger acceptance uses the
same cursor and request-key checks as the detached command. An immutable row
keys the acceptance by `(trigger_key, evaluation_id)` and uniquely joins the
evaluator commit to the original input commitment and the exact ordered
evaluation. The artifact reference remains in the native canonical bundle.
An identical but previously unbound evaluation cannot be adopted. Ordinary
success on the evaluator output pin cannot omit the attachment in format 77.

Metadata-only replay compares the full original fenced command, canonical
bundle, invocation/origin and retained binding, including the historical
cursor and ordered request payloads. It cannot create acceptance and does not
need the artifact, a live lease, or a second evaluator run. It appends no
event, evaluation or intent. Changed, omitted or added attachment evidence
does not replay, even when different artifact bytes decode to the same
requests. The fixture forces an abort after all acceptance records are
staged, verifies their absence on reopen, and then loses the reply at the
original WAL commit. The existing consumer restarts and completes both
requests with no new evaluator attempt. Two independent writers using the
same original cursor can commit only one occurrence. The checked consumer
handoff is
`pending_trigger_requests` → `create_or_get_trigger_run` →
`plan_catalog_trigger_task` → `acknowledge_trigger_request` → ordinary work.

```sh
cargo test --offline --locked -j1 -p flow-store --lib native_task::trigger:: -- --test-threads=1
```

The Linux format-77 suite also has a private checked selection handoff. The
fixture plays the deployed ordinary plan resolver: it supplies the exact native
invocation ID and installed-definition pin, deployment, trigger, occurrence,
and full prior cursor. The same owner supplies a named ordered observation
feed with one to eight nonoverlapping half-open offset windows and an exact
evidence digest per window. A gap is deliberate; this selection does not claim
continuous coverage. The owner supplies a maximum request count and a set of
permitted `(key, exact catalog cut)` pairs within the existing wire bounds.
The selection commits the definition, feed, windows, count and normalized
request set to the existing origin input digest. Result ordering is independent
of the request-set encoding. No evaluator callback selects or changes policy.

The selected completion path compares the full offered invocation and checks
the verified structured result against its request count and exact allowed
pairs **before** passing the prepared result to the existing native writer.
Catalog presence alone is insufficient. Native acceptance still checks the
retained invocation and does the fenced full-cursor comparison and occurrence
deduplication in the transaction. The fixture refuses an over-budget page,
a published but unapproved cut/key, a substituted evaluator definition, a late
result, and a self-consistent selection with the wrong bytes at the live cursor
revision. Even a replacement plan with the live cursor cannot reaccept the
original occurrence. Reopen resolves the original receipt without CAS or a
second evaluation, and a consumer that loses the first logical-run ACK resumes
from the same ordered durable intents.

The private lifecycle fixture models a single native admission owner for one
`(namespace, deployment incarnation, trigger)`. The candidate issuer is the
trusted local deployment owner, the role that already selects the producer and
owns the trigger slot in the [private outcome hook](../native-task-commands.md#private-sqlite-outcome-hook).
That hook does not grant sensor authority. A deployment must explicitly
authorize the owner and give its native process exclusive control of managed
sensor admission. Neither a worker registration, a live attempt fence, a
published catalog cut, nor possession of historical evidence grants that role.

The fixture's enabling contract is one current grant or an explicitly vacant
head, with a monotonic issuance generation included in the invocation's input
commitment. Issue a checked selection only into a vacant head; revoke by
comparing the exact current invocation. Changing the definition or policy
requires revoking the exact prior grant before issuing its replacement. A
delayed revoke cannot revoke the replacement. The worker supplies a fenced
invocation and result, not the authority head or policy. Keep the head stable
from selection comparison until the native completion transaction commits;
checking it and then releasing the owner before the write would permit a
revocation race. Revocation refuses fresh acceptance, not just new claims. It
does not cancel code, invalidate an already committed receipt, or establish
that external effects did not occur.

For deployment, the owner must durably retain each immutable issue record
(generation and the full original checked selection inputs) before
publishing that grant, and persist the exact current head or vacancy and its
generation high-water mark before acknowledging the transition. Serialize
issue, revoke, and completion across the entire native write and exclude any
previous owner before admitting a successor. On startup, missing, ambiguous,
or unauthenticated head evidence is not an initial vacancy. Keep the historical
records and any necessary artifact custody through uncertain completion; do
not infer safe retry from a revocation. Resolve an original receipt with the
historical issuance, exact original command and canonical bundle, never with
current policy. The managed entry must not expose raw store access, the
lower-level format-77 completion fixture, or detached trigger acceptance as
alternate write paths.

`revoked_sensor_binding_cannot_accept_but_original_receipt_replays` exercises
this interface in one process. Generation 1 is accepted at revision 0.
Generation 2's live fence and still-current revision-1 cursor do not authorize
a write after revocation, including after SQLite reopen. Generation 3 uses a
replacement evaluator definition at that same cursor and occurrence. Its
published-but-unapproved request and an ordinary completion without the
attachment are refused; the checked request advances to revision 2 and adds
exactly one intent and outbox event. The old receipt resolves with the original
generation after removal of its result object. A substituted generation
conflicts; replay adds no attempts, cursor updates, intents or events.

Only the native acceptance evidence survives the SQLite reopen in this test;
the trusted fixture retains the authority state and historical inputs in
process. It does not authenticate an installed evaluator or implement durable
authority publication, startup fencing or a production feed. No installed,
public, multi-owner, restore, or PostgreSQL sensor acceptance is enabled.

These delivery primitives do not run a sensor or dispatcher, establish execution
or external-effect success, or implement reset or retention. They do not activate the legacy
workspace route. PostgreSQL locks only the individual intent for creation and
acknowledgement; a separate statement reads the run after that lock is acquired.

### Catalog-backed trigger planning

An opt-in `TriggerRequest::for_catalog_task` pins one immutable `CatalogTaskCut`.
Trusted catalog publishers use `publish_catalog_task_cut` to retain the exact
task, definition, static input and output-contract pins. `plan_catalog_trigger_task`
on both backends verifies the accepted payload and run binding and inserts one ordinary
root invocation from those pins, with conservative hold-on-loss. There is no
selection of a newer cut if the required cut is missing, and acknowledgement
does not clear the pending request before the matching invocation exists. Exact
planning replay neither changes the invocation nor requeues it.

#### Private sensor-to-capture input pin

The Linux SQLite format-77 consumer fixture binds one pending materialization
to a load root without changing the trigger request envelope. After an accepted
empty poll, it reads the native pending page at source cut 2 and freezes the
original materialization as an `ExactCaptureRequest`. The catalog cut's
`inputs` is the **exact** selection digest (not the pending page digest). The
verified evaluator may return only the allowed `(key, catalog cut digest)`.
After the logical-run WAL commit reply is lost, a fresh process opens the
database read-only. It checks the retained evaluation's request against the
original logical run and follows the request's digest to the retained catalog
plan. The fixture supplies one trusted operator-retained value pairing the
deployment (including incarnation), trigger, occurrence, request key and
logical root ID with a managed local `ArtifactRef` for the original recipe.
Preflight compares that binding to the independently selected native intent
and root, and checks the reference against an independently configured owner
CAS namespace. The fixture uses a separate private CAS root from the capture
artifacts. `LocalArtifacts::install` retains the original canonical bytes;
`LocalArtifacts::read_verified` reopens those exact bytes without returning
a path or searching for alternatives. Only then does preflight parse one
`ExactCaptureRequest`, run the native exact planner over accepted history and
compare the selection digest to the plan's `inputs`. It returns the original
typed request, one exact materialization and projected root metadata without
inserting an invocation.

A later correction uses the same coordinate and artifact bytes but has a
different materialization and schema. Neither that correction, a newer cut
with the original ID, nor a changed reader can satisfy the original plan, even
if the issuer supplies a matching byte pin for the wrong record. The native
selection digest binds the source cut, consumer/target scope and generation,
policy, materialization, artifact reference, schema and selected reader. It
does **not** bind all recipe fields: a different page limit can produce the same
selection, as can changing unused reader entries.

An equal-byte object in a different owner namespace, wrong-root or
wrong-occurrence binding, absent object, malformed recipe, and same-length
equal-selection substitution at the original object location all refuse.
Neither the equal-selection alternate stored in the selected namespace nor
the other owner's equal bytes serve as fallback for an absent original.
Successful and refused reopen leave the root absent, no work ready, and the
pending trigger intent and capture backlog unchanged. The existing explicit
planning step subsequently plans and acknowledges the root; that ACK is for
**trigger delivery**, not load success.

`trigger_request_intent.payload` pins a `catalog_task_cut.digest`, whose
`inputs` is the selection digest. `trigger_evaluation_request` and
`trigger_logical_run` link to the intent. None retain the typed request, its
byte digest, its artifact reference, or its custodian. The existing CAS makes
the bytes durable and checks exact identity, but neither a native digest nor
an `ArtifactRef` authenticates an issuer. The fixture trusts the whole
operator-retained binding (including the exact reference); if an authorized
issuer replaced that reference with an equal-selection recipe, native history
alone could not detect it. Both test namespaces run under the same Linux UID.
The subprocess transport is fixture-only, not authenticated provisioning or a
new retained format. Deployment still needs an authenticated catalog/load-plan
owner and durable retrieval of its original binding, with retention of the
referenced object. No generic trigger planner enforces this preflight. The
proof covers one request, one exact materialization, one bounded capture page,
and both reading and parsing bounded by `ExactCaptureRequest::MAX_BYTES`.
It adds no production storage, reader execution, destination write,
installed/public route, PostgreSQL, or power-loss qualification.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_reopens_exact_capture_and_refuses_substitution \
  -- --exact --test-threads=1
```

#### Private sensor-to-protected load handoff

The Linux format-77 fixture checks a typed prerequisite on **one** native
sensor root. Before evaluation, trusted fixture provisioning retains the
original deployment/occurrence/request/root and exact owner `ArtifactRef`
together with a `ProtectedConsumptionIntent` and `ProtectedAdmission`
(operation, exact application binding and declared writes). The evaluator
gets only the allowed request envelope. After loss of the logical-run reply,
neither a projected catalog cut nor a logical run is enough: the checker
requires the exact invocation inserted by the native catalog root lane.
The test deliberately inserts the ordinary root to prove that it is not a
protected declaration. It does not claim or acknowledge that root.

On a fresh read-only connection, the checker verifies fenced sensor
acceptance, the exact request/run binding, and the stored native root in one
SQLite snapshot. It verifies the original CAS reference before parsing the
recipe, then replans source `orders` at cut 2 (not head 3) and compares the
typed operation, scope, application binding and writes. A same-byte correction,
a destination incarnation mismatch, an absent request, and a replacement
recipe yielding an equal selection refuse. A later detached evaluation
really links the same deduplicated request and root but cannot stand in for
the fenced evaluation.

The result is an admission **prerequisite**, not protected execution identity.
The admitted ordinary row matches both catalog pins, but native
`recover_planned_gated_consumption` finds no gated declaration on that ID.
Both plain submission and planned gated submission still refuse the reserved
run ID; the latter refuses before and after the ordinary row exists. No
second run is staged. There is no attempt, reservation, hold, reconciliation
or consumption receipt, and the trigger delivery and capture backlog stay
pending.

An ordinary row cannot be promoted by matching digests or by attaching a
declaration after the root becomes ready. This lookalike remains a refusal
case alongside the separate private admission below.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_checks_typed_same_root_protected_admission_prerequisite \
  -- --exact --test-threads=1
```

#### Private atomic gated sensor admission

The Linux format-77 successor uses the same fenced evaluator authority and
catalog-cut envelope, with a reserved request key that commits to the
original deployment, occurrence, cut, exact recipe, protected intent,
application binding and declared write set. The trusted owner provisions
these operands before evaluation; the evaluator can only return the allowed
key and cut. The key authenticates nobody. Detached or unissued acceptance and ordinary
run creation, planning and ACK refuse the private request. Ordinary pending
discovery excludes it; historical discovery still lists it.

After verifying the owner's exact recipe outside SQL, one active SQLite
writer checks the original fenced evaluation, replans its exact capture at
the fixed cut, and compares the full declaration. In the same transaction it
inserts the deterministic logical run and its one native gated invocation,
stores the standard protected consumption pins, recipe and writes, and
acknowledges native admission. Replay checks the original row and all pins;
it cannot fill in a missing declaration. The generic submitters still
refuse trigger-prefixed IDs.

The focused test aborts the admission ACK after the gated row and write
declaration are staged. Reopen finds neither row and the request is still
pending. After a successful retry whose reply is discarded, a reopened
reader without owner-CAS access finds exactly one gated candidate on the
original root and recovers the original recipe (source `orders`, cut 2,
one exact materialization; head is 3). A same-byte correction, an
equal-selection alternate recipe, another destination incarnation, and
another write set refuse before admission; gated recovery also refuses a
different operation, scope or writes. No ordinary claim, protected
reservation, dispatch, destination application or consumption follows.

No schema or stock format changes. Durable authenticated provisioning,
installed/public activation (the stock opener rejects format 77),
PostgreSQL, restore, destination authorization/application and full R32-E/J
qualification remain unverified here.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_atomically_admits_original_gated_root \
  -- --exact --test-threads=1
```

##### Native worker prerequisite on the original sensor root

A separate format-77 fixture reopens the admitted root, recovers its exact
recipe against the trusted operation, target scope and writes, and verifies
the original capture artifact. The same native command port used by
`dispatch_gated` refuses a same-byte correction, another target
incarnation, another operation and different writes before creating any
reservation. Ordinary and ungated consumption claims cannot take the root.

A registered worker then gets one epoch-one reservation and one fresh
dispatch authorization on that exact root. Another worker cannot authorize
that fence. Reopen does not grant authorization again or allow another
attempt. The fixture stops before destination I/O; cancelling the authorized
attempt retains its original intent and write exclusion across another
reopen. No acceptance or consumption is recorded.

This does not run the split-role merge or recover a destination receipt.
Both `run` and `reconcile` in `orders_merge_operator` use the stock opener,
which refuses private format 77. They also require
`invocation.definition` to be the operator binding identity, which commits
to the scoped adapter and independently authenticated receipt role/address.
The sensor root instead has the catalog task definition. The missing handoff
is a trusted entry to the exact private store and an authenticated binding
from the original catalog-defined root to that operator/receipt configuration.
Skipping either check, changing the root definition, or treating the native
grant as a destination receipt would not establish that handoff.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_authorizes_only_original_gated_attempt \
  -- --exact --test-threads=1
```

##### Split-role entry diagnostic on the held sensor root

The opt-in probe invokes the unchanged `orders_merge_operator run` and
`reconcile` subprocesses on the original held format-77 DB using owner-only
configs with the original invocation, gated recipe or hold generation, and
exact intent and `Resource(warehouse)` declaration. Both commands refuse
with `MERGE_BINDING_REFUSED`. Linux inotify verifies that each subprocess
actually reads the DB, ruling out a config or UID parsing refusal. The
process error is intentionally generic: the stock opener independently
returns `Format` on the same file, whereas the format-checked unit-test opener
recovers the original root, exact recipe and hold. Through that latter opener
the probe also compares the retained
catalog Definition against the v2 operator binding digest for the actual
config operands; they differ. The sidecar does not reach its separate
Definition check on this file. The `SENSOR_SPLIT_ROLE_ENTRY` line records
the exact cut recipe digest, identities, destination scope and hold operands.
After both refusals there is still only one root and attempt, with the same
hold, no reconciliation or accepted consumption, and no new reservation.

The fixture confirms a boundary, not a peer association: it starts no
receipt server, provisions no destination, and does not simulate revocation.
Neither the format-77 unit-test opener nor the separately built passive
verifier below is in the stock sidecar. A consumer needs a reviewed
format-77 entry in trusted code and a separate,
deployment-owner-issued association of the original catalog Definition,
invocation and exact gated recipe/intent/writes with the approved adapter,
operator role and receipt peer/address. That association must be checked
against current authority before peer I/O, including for the original held
lookup; a matching digest or a native gate grant cannot authenticate a peer.
Preserve the Definition and let the existing native held/lookup path read
the original attempt. A revoked association must refuse new peer access;
it does not prove that prior dispatch never started or permit releasing the
hold. Neither changing the store format nor using the stock Definition
comparison as the new association establishes that custody.

Use a non-root UID, an absolute private Cargo target, and a short absolute
private `TMPDIR` on a supported local CAS filesystem (the socket address
must fit Linux `sockaddr_un`). Build the exact example in that same lane:

```sh
cargo build --offline --locked -j1 -p flow-runtime --example orders_merge_operator
RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE="$CARGO_TARGET_DIR/debug/examples/orders_merge_operator" \
  cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_refuses_split_role_stock_entry \
  -- --ignored --exact --test-threads=1 --nocapture
```

##### Owner-issued association on the same held root

The `--sensor-association` mode of the existing mapped split-role launcher
checks one private owner-issued association without routing through the
stock sidecar. The namespace supervisor is now also the separate deployment
owner (UID 0 maps to the invoking **non-root** host account); the operator
and independent receipt peer still run as distinct mapped non-root UIDs.
The operator authenticates the owner socket before reading its answer. The
owner authenticates the operator on that session, compares the exact
operator config with a fixed owner-private slot, and independently reopens
the original invocation, planned recipe and hold through the existing
read-only unit-test opener. The slot retains the deployment, original
invocation (including the unmodified catalog Definition), exact recipe and
intent, singleton resource, attempt/epoch/hold generation, adapter, actor,
and both peer UIDs and the exact receipt socket. These fields are compared
as data, not presented as an authorization digest.

The slot is a single `0600` config in a supervisor-controlled `0700`
directory, not a registry. A new owner process reopens it for every
session. It requires an exact active record before the operator probes the
receipt address. The operator and receipt peer check each other's kernel
UIDs; the peer probe carries no application payload and produces no receipt.
Missing association, foreign owner/operator/receipt UID, altered
Definition/recipe/intent/write or role config, and a stale revoke all
refuse. The serialized fixture owner atomically replaces the exact active
record with a retained revoked record and syncs the directory. A clean
reopen rejects even the original offer; issuing into that occupied slot
does not revive it. The same original hold, recipe and Definition remain
readable, with one root/attempt and no consumption or reconciliation.

This is only a local held-lookup association fixture: its single-owner
serialization and private config path are preconditions. It does not
implement rollback protection against the trusted owner or a restored
authority directory, live session fencing, credential issuance, a trusted
runtime format-77 opener, dispatch, destination finality, or hold release.
The existing stock sidecar refusal above is unchanged.

```sh
cargo test --offline --locked -j1 -p flow-store --lib --no-run
fixture=$(find "$CARGO_TARGET_DIR/debug/deps" -maxdepth 1 -type f \
  -executable -name 'flow_store-*')
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" --sensor-association
```

##### Exact-version PASS on the original sensor root

This Linux unit-test-only format-77 policy is selected when the owner
provisions the original request. The request key commits to the required
check contract, capture commit, materialization ID and Result ID as well as
the existing recipe and protected declaration. Omitting the requirement
does not admit that same request. This is not a retrofit of an already
admitted unchecked root.

Before inserting the root, the existing admission writer resolves its one
exact captured materialization and compares it to the required slot. The
shared exact-version predicate reads the named evaluation's canonical
native accepted bundle and checked output pin; an accepted evaluator task,
equal artifact bytes or a verdict for another version is not a PASS for
this slot. The evaluation can come from retained capture history; the
ordinary exact-check submission port still requires a same-run/revision
predecessor and ordinary work has no default check gate.

For a standalone native evaluator and passive point read, see the
[owner-pinned local text check](../local-exact-text-check.md).

Missing or inapplicable evidence leaves the original intent pending and
no root that a worker could claim. An exact PASS admits that one root and
retains the selected slot and evaluation commit with the admission ACK,
in the same transaction. Rollback keeps the request pending, and replay
does not replace the selected evidence even with a different applicable
PASS. The fixture checks positive reservation after reopen and refuses
missing, failed, wrong-contract and same-byte corrected evidence in both
version directions. It ends at one epoch-one **reservation**; a crossed
worker and unconfirmed completion are refused. No destination dispatch,
receipt, reconciliation or consumption is recorded.

This reservation-only case does not authenticate the owner or receipt peer.
The separate read-only composition below does, without a stock v77 opener or
an installed or PostgreSQL path.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::trigger::journey::selected::pinned_load::sensor_pinned_load_requires_exact_capture_pass_before_reservation \
  -- --exact --test-threads=1
```

##### Private runtime entry for a held lookup

The separately built Linux `sensor_held_lookup` example is a one-shot,
lookup-only proof. Its deployment owner must be UID 0 mapped to a non-root
host UID in the private fixture namespace. The owner reopens the fixed,
owner-private active/revoked association slot; on the same authenticated
Unix session it checks the operator UID and exact association commitment.
The commitment compares data, not credentials. The owner then verifies the
original format-77 SQLite file through the native application ID, format,
WAL and schema checks. In a single read snapshot, the deployment must be
active, and the original gated recipe, catalog invocation, intent, writes,
original attempt's deployment and epoch, and live hold generation must match
the issued record. The native read also matches the accepted sensor request's
catalog cut and recomputes its original gate commitment from the retained
recipe and declared check policy. A checked root cannot fall back to unchecked
lookup. For a checked root the exact slot and evaluation commit must match the
admission attachment and the shared native exact-version predicate must still
find PASS in the canonical accepted bundle for the original selected capture.
No native handle or writer crosses that boundary.

The operator authenticates the owner before sending its offer. Only after
the owner confirms the same offer and native hold does the operator consult
the existing original-receipt port, which pins the receipt Unix address,
filesystem and kernel peer UID, and adapter binding. The receipt peer checks
the operator's kernel UID as before. The test distinguishes no receipt dial
on authority refusal from no payload to a connected wrong-UID peer. The
checked case authorizes one original epoch-one fence, stops before destination
apply, and retains the same hold across reopen. A second applicable PASS, a
wrong-contract or failed CHECK, a PASS for the corrected materialization with
identical artifact bytes, and a missing CHECK attachment or canonical bundle
all refuse before any receipt dial. A dropped attachment plus an unchecked
offer is refused by the original request commitment.

With the real receipt role and an empty receipt table, the lookup is
unconfirmed. A separate, explicitly simulated row in the disposable fixture
then exercises the exact reply path; **no genuine zero-row receipt was
committed or accepted**. Neither lookup changes either database. The original
hold remains unresolved and its input remains unconsumed.

This proof does not attach format 77 to the stock native opener or select a
different default Cargo format. Only the explicit nondefault
`sensor-held-lookup-fixture` feature builds the separate example, forwarding
the passive `sqlite-sensor-held-reader-fixture` feature. The native entry
does not expose the unit-test opener, accept evaluator results, write or
migrate a store, or grant dispatch or reconciliation. One serialized
fixture supervisor owns issue, lookup and revocation; the proof does not
fence a malicious operator that can directly access the independently
provisioned receipt service, implement live revocation or rollback
protection, or qualify an actual destination receipt, effect, finality,
hold release or installed deployment.

The existing private merge writer cannot take over this hold. Its stock
native opener refuses v77; its run entry independently expects a
sidecar-binding digest as the native Definition, not the original catalog
Definition. The reviewed dispatcher permits apply only after a fresh,
acknowledged grant for the exact fence. Neither a PASS, an association, nor
the recovered Authorized hold is such a grant. Real apply requires a
reviewed owner-to-writer handoff of that fresh fence and exact verified
input to the specifically authorized target/operation, preserving the
catalog Definition and separate receipt role. An already held attempt needs
genuine, atomically persisted original destination evidence (or a separately
reviewed resolution of non-start), not a new dispatch or a synthetic reply.
The held reader itself has no writer or reconciliation entry.

###### Disposable fresh first apply for the checked root

The fresh checked-root test uses the same native reserve/authorize command
port as `dispatch_gated`. It verifies the original input bytes, rejects a
crossed worker, receives one committed authorization on the original epoch-one
fence, then stops before any destination I/O. Reopen does not grant authorization
again or reserve a second attempt. After cancellation the original hold and
exact PASS verify with the passive native reader; a changed hold generation or
missing PASS does not. Nothing consumes the input. This is not a destination
test, and the held reader cannot recover a dispatch grant.

The separate `sensor_fresh_writer` fixture exercises a **single-use handoff
from the native owner to the designated writer**. The boundary is:

1. Authenticate the live owner and writer Unix peers and compare the owner's
   exact provision before any destination contact. Pin the active deployment,
   original catalog invocation and Definition, retained recipe/cut and exact
   PASS slot/evaluation, exact capture/artifact, intent and operation, full
   writes, and the adapter's target identity and receipt role. The catalog
   Definition and destination binding are separate pins.
2. Use the existing protected dispatcher to reserve that root and receive a
   fresh, committed authorization for the same invocation, attempt, worker,
   epoch and deployment. Only that live, acknowledged command may enter the
   writer, once, with the verified payload and exact adapter binding. A
   retained `Authorized` row, hold, digest, or receipt cannot supply the ACK.
   Bind it to the authenticated session, not to a replayable file or a
   caller-selected operation. Reject stale, crossed or unbound commands before
   opening the target or querying its receipt service; ambiguous grants stop
   without either call. The bounded fixture owner must serialize authority
   changes against this synchronous handoff and must not start an apply after
   the fence's lease deadline. Check these refusals before the dispatcher can
   reach either its apply or fallback lookup path.
3. Use the existing SQLite writer transaction: check the binding, perform the
   exact operation, and commit the result and original receipt together. A
   test must start with matching target bytes and no receipt for that
   operation, lose the reply after the first commit, and verify one genuine
   zero-row receipt through the independently mapped read-only role. If the
   inline confirmation is unavailable, keep the original hold; a later
   receipt-only observation is not native acceptance, reconciliation or
   authority for another attempt.

The mapped owner keeps the v77 handle inside the existing unit fixture. It
compiles the same `dispatch_gated` source in that test rather than exporting
an opener or adding a reverse dependency on the runtime crate. The fixture
command decorator forwards the actual reserve and authorize operations; only
a fresh affirmative native return can create the one-shot in-memory grant.
It reads the exact live lease for that fence, not a grant from a database
row. The owner compares the static provision digest on the UID-checked Unix
session before dispatch. Both sides also check their expected parent or
child process. The writer returns a per-connection nonce with its provision
commitment. The writer must
receive that nonce, the fresh fence, the native expiration and the verified
payload on the same socket. The static provision carries no ACK or fence.
The writer refuses malformed, crossed or expired handoffs before opening the
target, and rechecks time before DML after acquiring the SQLite transaction.
The owner serializes authority changes until the synchronous writer exits.

The fixture first refuses a substituted PASS provision and an expired frame
with no receipt contact. The accepted provision starts with the original
payload already present and no receipt. The existing merge transaction
executes once, changes zero rows and persists its original receipt; the
writer closes without sending reply bytes. The inline dispatch adapter has
no receipt capability and returns uncertain. After the original attempt is
held, the separate mapped read-only receipt service returns the exact
receipt. The apply probe and receipt count stay at one, and the original
hold and consumption frontier are unchanged. This is a disposable mapped
Linux proof, not an installed writer, an independent host, a finality check,
or native reconciliation in observation-only mode. No stock command selects
the fixture.

```sh
cargo build --offline --locked -j1 -p flow-runtime --example sensor_fresh_writer \
  --features sensor-fresh-writer-fixture
fixture=$(cargo test --offline --locked -j1 -p flow-store --lib --no-run \
  --message-format=json | python3 -B -c \
  'import json,sys; [path]=[x["executable"] for x in map(json.loads,sys.stdin) if x.get("executable") and x["target"]["name"]=="flow_store"]; print(path)')
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" --sensor-fresh-writer \
  "$CARGO_TARGET_DIR/debug/examples/sensor_fresh_writer"
```

###### Scoped reconciliation of the fresh sensor no-op

Repeat the mapped command with `--sensor-reconcile` in place of
`--sensor-fresh-writer`. Use an absolute private `CARGO_TARGET_DIR` and a
short private `TMPDIR`; run in one offline `-j1` lane. Both flags initialize
new format-77 and destination databases inside the disposable namespace;
neither takes a database or receipt supplied by the caller.

The reconciliation mode consumes the same one-shot writer grant. The
supervisor observes EOF, reaps the successful writer, removes its socket and
provision, and bind-mounts the original target directory read-only in the
private namespace before starting the receipt service. It pins the original
target device/inode and the post-commit database bytes. The existing mapped
receipt peer opens only read-only and returns the genuine atomic confirmation.
The lookup client runs the existing receipt-only entry under the destination
transport UID; it does not have native operator authority. New decisions
require the terminal target witness and a fresh, identical confirmation
from that peer. The same genuine receipt without the terminal witness fails.
This is a bounded conclusion about that disposable target, not evidence
that a receipt alone rules out late effects at an external destination.

An owner-selected grant binds the exact decision, Definition and original
PASS. A separate mapped fixture operator (UID 3) endorses only that decision
commitment on a kernel UID/PID-checked Unix channel. The fixture authenticates
before calling `reconcile_held`, including on replay; for a fresh decision it
also rechecks the native original invocation, recipe, PASS, operation,
complete scopes, attempt and hold generation. Neither the writer nor the
receipt UID can authorize it. The channel does not accept paths, arbitrary
receipts or native commands. The existing native transaction performs the
settlement, not the fixture operator process.

The real lease first expires into a hold. On a second native connection,
cancellation changes that same hold's reason after verification but before
the transactional recheck. The stale decision writes nothing. A new exact
endorsement for the now-cancelled hold settles the original attempt, with
no change to its generation, scopes, Definition, PASS or receipt. After
native reopen, exact replay returns the original native result without
contacting the destination. Crossed actor/UID, write scope, operation,
receipt, attempt, hold generation and commit are refused. The resulting
counts are one destination apply and receipt, one native acceptance/audit,
one input consumption and outbox advance, no target materialization, and an
unchanged source checkpoint. Look for `SENSOR_FRESH_ZERO_ROW` followed by
`SENSOR_ORIGINAL_RECONCILED`.

No installed writer or reconciliation entry, stock activation, historical
hold release, cross-host recovery, or general external finality is exercised.
The authorization grant and terminal witness are private to the running
fixture supervisor; reopening the native database is not a supervisor
restart or production credential recovery.

###### Held lookup regressions

Reuse the non-root mapped namespace and private paths above. Build the
stock sidecar without proof features, in the same offline lane:

```sh
cargo build --offline --locked -j1 -p flow-runtime --example orders_merge_operator
cargo build --offline --locked -j1 -p flow-runtime --example sensor_held_lookup \
  --features sensor-held-lookup-fixture
cargo test --offline --locked -j1 -p flow-store --lib --no-run
fixture=$(find "$CARGO_TARGET_DIR/debug/deps" -maxdepth 1 -type f \
  -executable -name 'flow_store-*')
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.orders_merge_split_roles "$fixture" --sensor-pass-runtime \
  "$CARGO_TARGET_DIR/debug/examples/orders_merge_operator" \
  "$CARGO_TARGET_DIR/debug/examples/sensor_held_lookup"
```

Use `--sensor-runtime` instead for the unchecked held lookup control, and
the unchanged split-role modes for the genuine stock-format P26 receipt and
sparse sequence controls. Neither control supplies fresh v77 writer authority.

Cut publication is a metadata-only operation. This bounded slice
does not implement projection rebuilding, semantic output or resource
admission, dynamic graphs, or catalog mutation in the evaluator transaction.

In native SQLite, an ordinary evaluation can be accepted before its requested
cut reaches the projection. A pending scan and `lookup_trigger_run` still
recover the original intent and run after reopen. For that validated run,
`plan_catalog_trigger_task` returning `None` means the requested digest (from
`run.request.catalog_cut()`) has not been published. There is no runnable root
and acknowledgement is stale. Publishing a newer definition of the same task
does not clear the wait.

A trusted SQLite catalog writer catching up from an evaluation uses
`project_accepted_trigger_catalog_cut(trigger, evaluation_id, request_key, cut)`.
It checks the request link in that retained evaluation and the exact digest in
the accepted intent in the same transaction that publishes the cut. An absent
evaluation or request link is stale; a different cut conflicts. The current
trigger cursor does not authorize catch-up. Exact publication replays, and
publication neither plans nor acknowledges delivery. Resume planning and
acknowledge the **original** run only after planning succeeds. This operation
does not accept schedule delivery requests or enable any CLI/SDK route.

The native `accepted_request_waits_for_exact_catalog_projection_across_reopen`
test exercises the bounded SQLite **R32-P12** path: an accepted request waits
across reopen while a newer evaluation and same-task catalog fact are present,
then its exact projection enables one root on the original run. An unrelated
ordinary invocation can still be claimed during the wait. The
`lagging_projection_catch_up_races_planners_of_the_original_run` test races two
dispatchers planning the original run on separate connections against the
trusted catch-up writer while a newer same-task cut is already published. Each
dispatcher observes only waits followed by the exact accepted root, and the run
has one task. The PostgreSQL `catalog_task_postgres` fixture separately covers
the wait, reconnection and exact-cut planning under the per-intent lock; it has
no catch-up command from a retained evaluation.

The installed stock route cannot produce that lag: `flow-local sensor
evaluate` stages the owner-selected cut in its acceptance transaction, and
`sensor dispatch` plans only the cut pinned by the accepted request. The
installed `ordinary_sensor_atomic.py --exact-cut` oracle checks this with the
exact wheel. A dispatcher started while the evaluator is held before
acceptance reports `SENSOR_REQUEST_NOT_FOUND` and changes nothing. Repeated
dispatchers racing the acceptance commit only wait or plan the exact
accepted root. A continuous read-only observer verifies that every accepted
intent's exact cut is in the same snapshot, and that every planned root uses
it. A later evaluation publishes a different same-task cut. That cut cannot
be linked to the earlier key or used to dispatch it, and replay returns the
original receipt. The PostgreSQL public sensor route (`flow capture
ordered-sensor-wake`) declares its fixed merge invocation directly and has no
catalog projection.

Two evaluations that read one cursor revision (**R32-P09**) cannot both
advance it. SQLite serializes acceptance with `BEGIN IMMEDIATE` and compares
the head revision (and, for a stock sensor, the full original cursor) inside
that transaction; PostgreSQL locks the trigger head row. The stock-format
`stock_sensor_evaluations_of_one_cursor_revision_have_one_winner` test races two
fenced ordinary evaluators per round, on separate connections, with a third
connection holding the write lock until both have verified their results.
Each round admits one winner: its cursor, catalog cut, intent, sensor binding,
receipt and outbox event commit together and plan one logical run. The loser is
stale; its own cut, evaluation, receipt and differing payload for the same
request key are absent, and its retry stays stale.

The installed `ordinary_sensor_atomic.py` default mode races two wheel-installed
evaluators held after both read revision 0. `--rounds` repeats the race for
three rounds, on a new and then an established head, with a shared request key
and different target cuts. Each round admits one winner. The loser gets
`SENSOR_CURSOR_OR_FENCE_STALE` and leaves no evaluation. Its retry is refused,
and each key dispatches only the winner's cut. On PostgreSQL,
`ordinary_postgres_orders_merge.py --sensor-race` holds the deployment row
until two public `ordered-sensor-wake` transactions with different cuts for one
revision wait behind it. This is tested on a new and an established head. One
wake advances the head; the other exits 2 and leaves no evaluation or intent.

```sh
cargo test --offline --locked -j 1 -p flow-store --lib native_task::trigger
```

### Deliberate-repeat audit

`record_deliberate_repeat` is a trusted native write command. Both native
stores verify the active incarnation, exact unreleased hold,
retained gate authorization and protected keys, and one unclaimed gated
replacement with identical pins. An exact replay acknowledges history only.
The decision explicitly accepts possible overlap and duplicate effects; it
neither stops the original nor grants admission or releases exclusion.

Passive lookup and inactive restore validate the historical audit independently
of whether the original subsequently reconciled. If reconciliation wins before
the first recording, the missing live hold prevents the new record. If
recording wins first, reconciliation can still proceed without a repeat.
PostgreSQL locks the active deployment and both invocations in native order;
SQLite serializes against the native writer. The [Linux SQLite audit endpoint](runtime.md#deliberate-repeat-operator-grant)
uses a separate operator grant. Recording never reserves a replacement.

The trusted `reserve_deliberate_repeat_exact` command is separate from
recording and from ordinary claims. It rechecks the live hold and prepared
replacement pins, and atomically links one use to a fresh reserved attempt and
write generation. It transfers native exclusion without moving repeat keys or
altering the original outcome. Reconciliation winning first makes the audit
unusable; a committed transfer closes reconciliation against the old hold.
Neither loss nor restore refunds a use. A reservation still requires a fresh
acknowledged dispatch grant. PostgreSQL locks placement and worker authority,
both ordered invocation rows, write anchors, and then the consumption progress
scope. Ordinary claims never spend the audit. Within the runtime, only the
separate trusted deliberate-repeat route uses this reservation port.

Use `flow recovery deliberate-repeat NATIVE_DB RUN REVISION TASK --json` to
read the decision by the original invocation. For PostgreSQL on Unix, use the
same trusted `--postgres-socket` read-only connection as other recovery reads.
The read revalidates both pinned consumption scopes against strict ordered
capture, so the reader role also needs `SELECT` on `ordered_capture_scope`;
without it the command reports `READ_FAILED`, never a miss.
The response includes the original hold and scopes, recording authority, actor,
reason, named replacement, and `possible_overlap_and_duplicate_effects` risk.
`found` reports whether the audit exists, not whether any work can claim.

### Keep-held and abandon audits

`record_held_resolution` compares the full live hold in the SQLite writer
transaction or under the PostgreSQL invocation lock. It records an ordered
audit without changing the reservation generation, protected keys, or accepted
outcome. Exact replay returns the
retained audit generation. `lookup_held_resolutions` reads up to two ordered
records, including on inactive restore.

Abandon blocks new non-start and deliberate-repeat decisions and use of
existing decisions under the same native locks. It does not prove physical
stop or block independently justified reconciliation or release. If exclusion
is transferred first, a new abandon against the original hold is stale.
Linux SQLite recording uses the [separate held-resolution endpoint](runtime.md#held-resolution-operator-grant).

`flow recovery held-resolutions NATIVE_DB RUN REVISION TASK --json` reads up
to two records for the original invocation, in audit order. PostgreSQL on Unix
uses the same explicit `--postgres-socket` read path as other recovery reads.
Each record includes the original hold and complete write scopes, actor,
reason, action, and a separate `audit_generation`. An empty list means no
retained decisions for that invocation. History does not describe current
claimability or prove physical stop.

#### Source-built keep-held proof for an ordered sensor

The ordered orders fixture resolves the owner-provisioned pair with
`resolve-pair` and reads the original held sensor request with `sensor-resolve`.
Those reads do not authorize a decision. A separate, operator-owned
`serve-held-resolution-once` grant pins the same invocation, attempt, reservation
generation and complete writes, with its own authenticated client UID, actor
and reason. The audit is recorded with `record-held-resolution` and reopened
with `held-resolutions` after the listener exits.

The proof checks crossed selectors, the wrong kernel peer, a mismatched scope
grant and an exact audit replay. The conflicting writer and repeated sensor
wake remain blocked while an unrelated scheduled empty capture completes.
The existing stopped catalog still identifies the exact hold. Separately
authenticated original-receipt reconciliation then settles that same attempt
without repeating the effect or changing the sealed catalog. Passive history
retains the keep-held audit, and a new abandon request for the settled
reservation is stale.

Add `--restore` before the fixture path to exercise the passive recovery
variant. It refuses landing repair while the original destination attempt is
held. After the fixture independently settles that attempt and deactivates
the workspace, the CAS owner repairs the missing scheduled landing with the
source exports offline, then verifies inactive copy and validation. This also
checks that a different CAS owner and a corrupt occupied copy refuse. Use
the matching wheel's `flow-local` for the installed repair proof.

Run with source-built `flow`, `flow-local`, `orders_merge_operator` and the
`local_merge_binding` test executable at the same source cut:

```sh
cargo build --offline --locked -p flow-cli -p flow-runtime \
  --bin flow --bin flow-local --example orders_merge_operator
cargo test --offline --locked -p flow-runtime --test local_merge_binding --no-run
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- \
  python3 -B -m tools.tests.ordered_hold_audit \
  "$fixture" "$merge_sidecar" "$flow_local" "$flow"
```
