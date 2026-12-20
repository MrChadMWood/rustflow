# Current implementation and target gaps

The [installed preview guide](../runbooks/local-preview.md) describes the
preview interface. The table includes newer development-wheel capabilities;
those are separate from the previously qualified Alpha Preview artifacts.
The initial beta remains unqualified.

| Entry point | Current boundary |
| --- | --- |
| Wheel `flow` and `flow_sdk.local` | `_local_cli.py` / `local.py` lower to `flow-local`. SQLite supports bounded ordinary Python DAGs, managed codecs, explicit retries, [authored scalar deferral](../runbooks/ordinary-resume.md#resume-an-authored-checkpoint), selection, and asset graphs through route-specific combinations. `runner.rs` owns ordinary execution and receipt-pinned inputs; `materialize.rs` owns typed native output acceptance. |
| Wheel `flow --postgres` | [Dedicated database and Unix socket](../runbooks/postgres-preview.md), including managed JSON with local artifact storage on run/resume and [two required named JSON slots with up to two scalar consumers](../runbooks/postgres-preview.md#pass-named-json-outputs-to-an-ordinary-task). The preview does not establish remote worker replacement; [backend parity](#sqlite-and-postgresql-parity) lists the remaining codec and route differences. |
| Native catalog and operator paths | Source `flow` exposes native static export and recovery operations. Wheel operators include [SQLite protected release without repeat](../runbooks/ordinary-recovery.md#release-protected-exclusion-without-permission-to-repeat), bounded schedule/capture/inbox workflows, [stopped retained placement inspection](../runbooks/ordinary-placement.md#inspect-the-current-policy-after-launch) on both local stores, and [owner-enrolled SQLite history export](../runbooks/local-preview.md#export-retained-sqlite-history). Each route has its own provisioning and evidence limits. |
| Feature-selected shared worker | `flow-shared-worker` reuses native claims, `stage_and_exchange`, provider storage and exact completion. M2-01/M3-03 must qualify normal provisioning, channel fencing and independent-host replacement before shipping a supported shared route. |
| Retained source `flow` execution and legacy SDK | `src/main.rs` saved-plan execution and `flow_sdk.client` use the workspace-owner engine. M2–M5 transfer required semantics and affected tests to native per-task claims, exact result acceptance and indexed reads. Retire the old execution route after required supported workflows run on its replacement. |
| SQLite formats | Stock Linux format 102 records each attempt's ready, claim, lease-renewal and end instants, each worker's node name and slot, and an optional worker report with body times, CPU, peak RSS and a [redacted failure message](../runbooks/local-preview.md#inspect-attempt-instants-and-failure-messages). Dedicated PostgreSQL records the same data. It also records [operator reconciliation and one deliberate repeat](../runbooks/ordinary-recovery.md#require-manual-recovery-for-a-once-only-scope) of a held ordinary once task and a durable [run-wide cancellation intent](../runbooks/ordinary-cancel.md#cancel-the-whole-run) and fences the cancelled run against restarting work. It binds evaluator receipts and requests and supports [one explicit target-slice reservation](../runbooks/local-sensor-evaluation.md#reserve-one-explicit-target-slice) in ordinary local sensor evaluation. It pins [ordinary success/failure hooks](../runbooks/control-dag.md#run-a-follow-up-after-accepted-parent-outcomes) and distinguishes [operator exclusion release](../runbooks/ordinary-recovery.md#release-protected-exclusion-without-permission-to-repeat) from an assessed stop. It retains passive exact-attempt CAS staging evidence for stopped [multi-output inspection](../runbooks/local-preview.md) and the one pinned [staging retry](../runbooks/local-preview.md#retry-one-classified-staging-failure) of a standalone batch, [explicit scheduled sealed JSON capture](../runbooks/local-preview.md#schedule-one-sealed-json-capture), [fixed UTC daily campaigns](../runbooks/local-preview.md#run-a-fixed-utc-daily-backfill-campaign) with [explicit repair of a failed day](../runbooks/local-preview.md#repair-one-failed-day), [declared failed or empty prior-day policies](../runbooks/local-preview.md#declare-what-a-failed-or-empty-prior-day-means) and [registered sparse selections](../runbooks/local-preview.md#admit-a-campaign-from-registered-sparse-utc-days), configured placement for [stock named JSON](../runbooks/ordinary-placement.md#retain-work-for-offline-profiles), and [unconfigured named outputs](../runbooks/local-preview.md#pass-one-slot-from-two-named-outputs-on-sqlite) with independent JSON and trusted pickle codecs. It also retains capture recency, owner-attested event time, ordinary DATA ancestry, configured scalar deferral and JSON retry, daily skips, mapped projection, ordered-scope checks, and exact custom-codec checkpoint inputs. Each configured worker incarnation retains the launcher-measured [runtime identity](../runbooks/ordinary-placement.md#pin-a-task-runtime) used for runtime pins. Earlier stock formats, including 101, are refused; initialize a fresh workspace for new work. |
| Private capture and evidence readers | The scheduled batch provisioner, sensor/held format-77 readers, format-76 freshness fixture, and source-only observation or catalog readers verify isolated contracts. M4-02–05 and M5 move exact source/check/consumer evidence into the normal native store and read path. Retire fixture-specific readers or sidecars after the installed workflow proves the same fencing, exact evidence and stopped inspection; keep infrastructure fixtures isolated. |

Plan admission is one native table. The SDK and `flow` send each execution
request to `flow-local plan check --json` before launch and raise or print its
diagnostics (stable code, task, path, message and hint) at the author's Python
or YAML line; `flow run ... --check` prints the report without running. The
generated ledger `docs/reference/refusals.tsv` lists every feature-combination
refusal with the migration stage that removes it. Ordinary scalar DAGs
without a legacy facet go to the stage 2 execution engine
(`flow-local plan route --json`; dispatch rules in the native runner protocol format),
so the ledger omits the rows stages 0-2 removed; they still guard the frozen
old routes (`--all` lists them). Plain `flow run` and `flow resume` execute on
the engine: one database or schema holds any number of runs, `--workers`/`--slots`
take 1 to 64 concurrent bodies (`--slots 0` submits only), and
`--max-attempts N` stops after N attempts. An engine run is rerun with
`flow rerun --parent RUN` and restored with `flow restore` (stage 5c); the
old-route commands refuse an engine SQLite file, and the old `recovery-*`
verbs an engine-only PostgreSQL database (`ENGINE_ROUTE_UNAVAILABLE`); plans with a legacy facet
keep their old route and its fixed-run, fresh-store rules.
[Shared deployments](../runbooks/shared-deployments.md) (stage 4) put one
engine deployment in one PostgreSQL schema reached over a Unix socket or
verified TLS: `flow deploy init|status|submit|inspect` operate it and
`flow worker` processes on several nodes register their measured capability,
recover lost attempts on the database clock, fence late returns, and drain or
replace each other. Claim guards 5 and 6 route tasks by declared
requirements (`@task(requires=..., groups=...)`), worker capability,
allow/exclude lists, task groups, a published routing policy
(`flow policy publish`) and owned-domain generations (`flow domains assign`);
`flow tasks explain` and `flow workers inspect` report the same verdicts.

Ordinary explicit body retry, selected reexecution, exact acceptance replay,
and continuation after worker loss have different authorizations. The preview
can preserve accepted work and continue eligible dependencies after restart.
An interrupted in-flight task stays held by default. A scalar SQLite Python
task can [declare replay-safe loss recovery](../runbooks/ordinary-recovery.md#resume-after-ordinary-runner-loss)
for a fresh attempt on the same invocation after lease expiry. The bounded
local SQLite R32-J journey combines installed scheduled capture, one exact
accepted landing check, and a separately owner-authorized ordered load.
Stopped catalog inspection shows the checked version and confirmed input
separately. The check verdict does not authorize delivery or control sensor
readiness. The supported inactive copy verifies the retained landings and
diagnostic artifact; fresh ordered activation is not supported. Mapped
destination fixtures exercise no-op confirmation and original-identity
reconciliation. Shared PostgreSQL and artifact access remain unqualified
for that journey.

## SQLite and PostgreSQL parity

The [installed parity journey](../runbooks/postgres-preview.md#compare-sqlite-and-postgresql-outcomes)
covers branching and tolerant joins, retry with a fixed delay and an
exponential three-attempt budget, failure, held and `retry_safe` loss, repaired
rerun, task and run-wide cancellation with a refused late completion, JSON,
trusted pickle and packaged custom codec objects without placement, placed
pickle, named JSON, placement, materialization and declared once-only scopes,
including their manual resolution: `reconcile-once`, a recorded `repeat-once`
replacement run on resume and adopted on success, a lost replacement's
reconciliation, `release-without-repeat`, run-wide cancellation after a
recorded repeat, and `flow rerun` of unaffected tasks with once selections
refused. It also exports each store's workspace catalog after recorded asset
outputs beside object passing, a budgeted plan with DATA inputs and a
control-only follower, and a standalone materialization, and compares the
exported runs, plan budgets, lineage edges, assets, materializations and check
results. These routes record identical outcomes on both stores; no compared
route has an intended difference.

On both stores a lost body or a refused late completion leaves the fence to
lease expiry while queued independent work continues, and the run reports.
A PostgreSQL worker keeps its owners only when every renewal was acknowledged
or the stale refusal's rollback was acknowledged; an unacknowledged exchange
still retires it and the run exits `2` without a report.

These remain outside the compared routes:

| Area | SQLite | Dedicated PostgreSQL |
| --- | --- | --- |
| Scheduled once scopes | [Scheduled ordinary roots](../runbooks/ordinary-recovery.md#once-scopes-on-a-scheduled-ordinary-root) declare once scopes per occurrence. | Refused; ordinary once scopes and their resolution are compared above. |
| Placed retry | `max_retries` 1–3 and exponential backoff | One fixed-delay retry |
| Inbox delivery | `capture append-inbox-*` | `capture ordered-*`. These are separate journeys with no shared comparison. |

Rerun revisions and materialization IDs digest each store's own commit
identities, so they differ even when the outcome digests are equal.
PostgreSQL-only races are covered separately. These include claim races
(R32-P01), placement and owned-domain handoff, exclusion release, emulated
independent hosts, backend loss and `--concurrent-kill`.

## Historical source assessment

**Background source assessment: the supplied 26 November 2026 source archive.** Its 1,777-file
tree matches the source assessed by the adopted r3.2 review. The outer handoff
reports `af0912f4d59b445aa6a0223d4054995847515783`; the archive has no Git metadata,
so that report does not independently establish the live checkout's HEAD.
No product build, runtime test, database fault test or benchmark is claimed by
this documentation correction.

| Subsystem | November source evidence and implication | Work identified at that cut |
| --- | --- | --- |
| Native store | `SqliteTaskStore` and `PostgresTasks` implement per-task claims for prebound invocations; the existing candidate CLI path still uses workspace ownership | M1 backend, result and eligibility integration; M2 public execution wiring |
| Environment/profile | `crates/flow-runtime` and `profiles/candidates` encode exact candidate host/interpreter admission | M2 ordinary environments |
| Execution policy | `crates/flow-model/src/execution_policy.rs` rejects nonzero fresh retry counts | M2 durable retry |
| Public operations | CLI/SDK have useful candidate execution and inspection, but not the complete proposed worker/resume/recovery journey | M1–M3 |
| Data semantics | Native assets, partitions, mappings, checks and composition are substantial; bindings still share task-level coordinate constraints | M4 per-binding semantics |
| Observation/lineage | Existing local replay does not implement the required standard RunEvent/JobEvent/DatasetEvent contract | M5 OpenLineage |
| History/UI | Native archives, a loopback inspector and static archive report exist; a coherent searchable asset/run catalog remains work | M5 history/catalog |
| Contributor control | Old LF release contracts and hard-coded compatibility joins have been replaced by current R32 contracts | Documentation/tooling change only |

The detailed current-source findings are retained in the supplied review's
`SOURCE-EVIDENCE.md` and the alignment audit. Entry points are navigation aids,
not claims of complete behavior or test coverage. Existing schemas, pins,
candidate profiles and tests are source-level inputs until changed; they do not
define initial-release requirements.

## How to interpret retained material

Candidate guides explain the earlier executable paths and can help reproduce a
specific old test. They are excluded from current public navigation. A retained
exact-build pin may still be necessary to run an old fixture; that is not a reason
to retain the same restriction in the product. Preserve the fixture as history or
adapt the test to the new contract with the feature change.

Old worktree holds and worker result summaries are preserved as historical
workspace evidence. Reconcile actual live workers, branches, dirty files and
uncommitted results once before new assignments. Do not import an old feature or
restart an old capacity campaign simply because it was previously selected.

See [scope](../architecture/initial-release.md) for authority and
[acceptance overview](acceptance-overview.md) for what constitutes new completion.
