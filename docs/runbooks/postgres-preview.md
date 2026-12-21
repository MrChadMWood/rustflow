# Run the local Python DAG preview on PostgreSQL

This Linux preview runs the same static Python DAG as the
[SQLite preview](local-preview.md), with two local workers connected to
native PostgreSQL over one Unix socket. Use a composed wheel that matches your
Linux platform and CPython interpreter. See the [roadmap](../roadmap.md)
for what the first beta adds.

## Install, run, and inspect

Provision a **new, empty, dedicated database for each run** on a trusted local
PostgreSQL server. The database must already exist; RustFlow creates its own
run schema, not the database. Do not use a database with unrelated data or an
existing RustFlow run. Use a dedicated role with access to the database and
permission to create and use its run schema. Prefer local peer authentication
where configured.

`RUSTFLOW_POSTGRES_DSN` is trusted operator configuration. Use keyword settings
with one explicit absolute Unix-socket **directory**, a database name, and a
role. Do not pass it as a command-line argument or put it in the DAG, shell
history, or logs. Do not enable shell tracing when setting a credential.
Connection URLs, TCP endpoints (including loopback), and remote hosts are not
supported. The setting is not inherited by Python task workers; nevertheless,
run only trusted Python and imports. The worker is not a sandbox.

Set `wheel` and `repo` to absolute paths to the wheel and its matching source
checkout. The checkout supplies the example, not any runtime imports. Replace
the socket path, role, and database with the ones you provisioned:

```sh
wheel=/absolute/path/to/preview.whl
repo=/absolute/path/to/rustflow
work=$(mktemp -d)
cd "$work"
unset PYTHONPATH PYTHONHOME
python3 -m venv .venv
. .venv/bin/activate
python -m pip --isolated install --no-index "$wheel"
cp "$repo/examples/local_preview/scalars.py" ./scalars.py

export RUSTFLOW_POSTGRES_DSN='host=/run/postgresql dbname=flow_preview user=flow_preview'
flow run scalars.py --postgres --workers 2
mv scalars.py saved-scalars.py
flow inspect --postgres
unset RUSTFLOW_POSTGRES_DSN
```

The example accepts `false`, `null`, and then `42`: the dependent Python task
receives the exact `False` and `None` values. Supported scalars are booleans,
null, and signed 64-bit integers. Report shape and task semantics match the
SQLite preview. `flow run` exits `0` on success, `1` for an incomplete run, and `2`
on refusal. A task exception fails the task without accepting a value; its
required dependents are blocked, but independent tasks can still succeed.
Effects already made by a failing task are not rolled back.

An unconfigured scalar Python task can use
[`@task(after=[...], trigger_rule="all_done")`](local-python-tasks-details.md#run-a-control-join-after-a-known-failure)
to run once every named parent has committed a scalar success or a definitive
failure. The join takes no inputs. An unfinished retry, a hold, a
cancellation, or a blocked parent cannot satisfy it. Use `flow resume
dag.py --postgres`, or `local.resume(..., postgres=True)`, with the exact
original source and database. Success-only consumers stay blocked by failed
parents, and the run still reports incomplete if any task failed. This route
excludes YAML, placement, linked execution, ancestry projection
and passive restore. An unconfigured `flow run --artifact-root DIR` DAG of
`output_codec` tasks (built-in JSON, trusted pickle or a packaged custom
codec) can also declare such a join, beside cutoffs and classified retries:
an accepted object or a definitive body or object stage failure settles each
parent, and `flow run` installs the plan and its rules in the same fresh
installation transaction. Exact `flow resume`, including after bounded
`--max-attempts 1` commands, keeps the rules and accepted receipts.

The native store pins `all_done` during the schema owner's fresh local
installation transaction. The `preview_all_done` relation is empty for other
graphs; a worker with write grants cannot use that empty table to
add a rule. Give inspection, ancestry, repair and recovery readers only the
required `SELECT` grants, including `SELECT` on `preview_all_done` even when
it is empty. Worker roles do not need write grants on this relation. The
database owner remains trusted to administer the schema;
changing native records or disabling its guards outside RustFlow bypasses
these guarantees.

After `flow run` has exited, leave PostgreSQL running. A fresh `flow inspect`
reads retained state without the DAG source, starting any workers, or rerunning
tasks. It returns `0` on a successful read even if a task failed. A second
`flow run` against the same database is refused; inspect it instead. To start
another run, provision another empty dedicated database.

To verify this control-join route against a composed wheel:

```sh
TMPDIR=/tmp/opencode python3 -B tests/installed/control_all_done.py "$wheel" --postgres --image postgres:16.4
TMPDIR=/tmp/opencode python3 -B tests/installed/ordinary_object_schedule.py "$wheel" --postgres --image postgres:16.4
```

[Authored checkpoint deferral](resume-details.md#resume-an-authored-checkpoint)
is available for one scalar Python root on this socket route, with or without
configured placement. For configured resume, supply the complete replacement
profile and its current expected revision.
The continuation needs the original database and source; a future wake returns
incomplete and can be resumed after the reported eligibility time.

## Stop and resume a JSON graph

For a fresh, unconfigured object graph, use an empty dedicated database, an
existing private local CAS directory, and one worker. As on SQLite, the
codecs are built-in JSON v1, explicitly trusted pickle v1, or a packaged
custom codec whose installed wheel origin the SDK pins. Object tasks can
declare the bounded [classified retry](retry-details.md) of the unconfigured
scalar route (up to three retries with fixed or exponential backoff); a
retried attempt that commits its object is accepted in one transaction. A
run that keeps its objects in a [versioned S3 bucket](#share-managed-objects-through-a-versioned-s3-bucket)
with `--object-store` instead of a local root takes the same budget, joins,
cutoffs and `--max-attempts 1`; a pre-provisioned first launch takes the same
budget but no joins or cutoffs:

```sh
flow run dag.py --postgres --artifact-root /absolute/private/cas --max-attempts 1
flow inspect --postgres
flow resume dag.py --postgres --artifact-root /absolute/private/cas
```

An incomplete bounded run prints its report and exits 1. The SDK equivalents
are `local.run` and `local.resume` with `postgres=True` and `artifact_root=...`;
pass `max_attempts=1` to bound either command and catch `LocalRunIncomplete`
to read its report. Resume uses the original source, database and required
CAS bytes. It reuses accepted producer receipts and leaves uncertain attempts
under the normal recovery hold. The bound applies to this command only; it
does not cancel a dispatch or permit it to be repeated. Configured placement
and pre-provisioned first launch do not accept this option.

## Pre-provision one JSON first run

To move native schema creation ahead of a latency-sensitive launch, provision
an empty dedicated PostgreSQL 16+ database through a private local Unix socket.
Point `RUSTFLOW_POSTGRES_DSN` at that database. Prepare a private persistent
artifact root and use the same root throughout:

```sh
mkdir -m 700 /absolute/private/cas
flow provision-postgres --artifact-root /absolute/private/cas
# Save the incarnation from the JSON report, then explicitly use it at launch.
flow run dag.py --postgres --artifact-root /absolute/private/cas \
  --expect-incarnation "$incarnation"
flow inspect --postgres
flow resume dag.py --postgres --artifact-root /absolute/private/cas
```

The SDK equivalents are `flow_sdk.local.provision_postgres(artifact_root)`
and `flow_sdk.local.run(..., postgres=True, artifact_root=artifact_root,
expected_incarnation=incarnation)`. Provisioning initializes the durable
native schema and active deployment but submits no tasks and registers no
workers. The version-1 report gives the deployment `namespace`, `incarnation`
and `active` state. The launch pin applies only to the first unconfigured
built-in JSON v1 graph; inline scalar tasks can participate in
that graph, and tasks can declare the bounded classified retry of the
unconfigured route. The local worker, graph and result restrictions
still apply. Before any state, the launch refuses configured placement,
`all_done` joins, cutoffs and a shared artifact provider or object store;
run such a graph with a normal fresh `flow run`.

The exact active incarnation must still be pristine in the original database
when the native transaction admits the graph. Competing launches can commit
at most one plan. Normal `flow run` without the pin still requires a fresh database.
After admission, inspect and resume use the normal retained-plan path;
resume takes the exact original source (and manifest for YAML), without the
first-run pin. If an acknowledgement is lost, check `flow recovery-status
--postgres` against the intended deployment and inspect the retained graph
before resuming. On this route `recovery-status` reads identity only, before
or after admission. A missing report alone does not establish that the
original transaction aborted.

Earlier exact-wheel diagnostics at `4889f798` on stock PostgreSQL 16.4
matched all 14 schema and preview-marker batches in three runs of a six-task
generated DAG. Those batches took 685.64–702.38 ms of 880.9–919.3 ms to first
task body; logging-off controls took 875.8–906.0 ms. This motivated moving
the DDL earlier.

On the `da8c477c` wheel (CPython 3.14.7, Linux x86-64, stock PostgreSQL 16.4),
three alternating pairs ran the same six-task JSON DAG with one worker.
Median time from `flow run` to the first task body was 898 ms with
fresh initialization and 202 ms with explicit pre-provisioning. Provisioning
itself took a median of 824 ms. Counting both commands, the pre-provisioned
median was 1,016 ms to the first body and 1,456 ms to the report, versus
898 ms and 1,365 ms on the task route. Both used durable commits; database
creation was outside both timings. These local samples measure moving work
off the launch path, with no total throughput gain demonstrated.

## Renewal and lost replies

Unconfigured and placed scalar returns, raw byte returns, unconfigured and placed built-in JSON,
linked execution, stock named returns, configured checkpoints and one-shot
materialization use a renewable 35-second lease, refreshed about every 10
seconds while the same attempt prepares and executes. The child exchange,
artifact staging and supervision have independent limits described
under [Linux process controls](local-limits.md#linux-process-and-resource-controls).
An explicit retry remains a separate, fenced decision after a known task
failure. An unknown claim or retry reply does not authorize a new dispatch.

Allow four PostgreSQL connections per worker plus one for launch and final
status (nine total for two workers). Reserve dedicated command, renewal,
acceptance, and exact readback sessions before dispatch.
Startup and SQL commands have client deadlines. The same healthy sessions serve
successive attempts; these workers do not reconnect after a timed-out command.
Closing the local connection does not prove that PostgreSQL rolled back or
exited.

Each control exchange (connection startup, an idle poll, a claim, a renewal or
one completion transaction) must finish within one seventh of the lease: 5
seconds for the 35-second lease. Renewals and completions are also limited to
the remaining acknowledged lease, and PostgreSQL refuses a completion outside
its live fence and lease, however slow the link. A session prepares its
statements once, verifies the native schema format in full on first use, and
checks a catalog fingerprint in every later transaction. It verifies the format
in full again when the fingerprint changes and refuses a changed format before
deciding anything. The opening of each transaction, the fingerprint and the
deployment check share one network round trip. A steady idle poll takes 14
round trips, a claim 16, a renewal 6 and an inline completion 33 over two
transactions; creating or verifying the plan at launch takes 31 to 34. Exchange
time scales with the round-trip time to the server.
The independent-host journey
passes with 25, 50 and 100 ms of added round-trip time. Slower links are
unqualified, and a timed-out exchange still stops that worker.

After any required artifact verification, the runner commits the exact
completion envelope on the live original attempt before sending the final
acceptance transaction. The envelope includes its fence, stable commit key,
outcome and canonical result metadata. The envelope does not store task code
or the bytes of externally stored objects. If the preparation acknowledgment is missing,
the runner does not send final acceptance.

If acceptance's reply is lost, the worker may confirm the exact original
receipt and result from its readback connection. It retires after that attempt.
Other workers may continue; if queued work remains after the cohort exits, use
`flow resume dag.py --postgres` with the original source. For configured runs,
supply the replacement placement file, and keep the same artifact root for JSON.
Replacement changes future claims; the old worker can finish only its original
admission while that fence remains live. If exact readback
cannot confirm the reply, the runner exits with an error. Use `flow inspect
--postgres` to see retained state. An absent receipt is inconclusive; it
does not authorize repeating an effect. The default loss policy holds an
unresolved dispatch after its last lease expires. A durable prepared
completion without an acceptance stays held even when the author opted into
retry-safe recovery for lost dispatches. Inspection checks a retained receipt
against its original prepared envelope without loading source or reading the
artifact payload. It cannot resend the completion or authorize another attempt.

After an abrupt child exit, `inspect` can show the task and its dependents as
pending while the original lease is still live. Inspection leaves that state
unchanged. `flow resume dag.py --postgres` with the exact original source can
settle the expired attempt into a hold. Its dependents remain blocked, and
independent work that was still queued can run. A scalar task can explicitly
opt into [retry-safe loss recovery](recovery.md#resume-after-runner-loss),
which admits a fresh attempt of the same invocation after expiry. A selected
`rerun` cannot bypass a hold.

If cancellation definitively fences one worker, other workers can still
finish eligible tasks and the runner can report the retained outcomes.

If the PostgreSQL server crashes or stops responding while a task body runs,
the worker cannot confirm its next renewal. It stops the body it owns, starts
no further work, prints no report and exits `2` within about one renewal
interval. A body that returns while the server is unresponsive is not
published: the runner exits `2` with "completion not confirmed" because it
received no acknowledgement. Neither exit is evidence of rollback or of
success. Once the server is back, `flow inspect --postgres` shows the original
attempt as pending (or, if an already sent completion was applied, the exact
original result). `flow resume dag.py --postgres` with the original source
waits out the original lease. Under the default policy it then holds that
attempt, while independent work runs. A dispatched body is never repeated
merely because the backend was unavailable.

### Absolute task cutoff

In an unconfigured scalar Python or YAML DAG, set `deadline_at_ms` to a
positive Unix timestamp in milliseconds. Keep the original declaration on
resume. PostgreSQL caps the admitted lease and each renewal at that cutoff
and refuses acceptance at or after it. A task that reaches the cutoff
before admission reports `deadline_expired` without an attempt or receipt.
An admitted attempt that expires without acceptance stays held. An
already accepted receipt remains available after the cutoff.

The cutoff task cannot also declare classified retry or `retry_safe`.
Other tasks may use their normal retry policies; their eligibility and
lease remain separate. Resume the original database for execution.
[Settled cutoff graphs can be deactivated and validated on an offline copy](recovery.md#passive-validation-of-settled-scalar-cutoffs);
activation of that copy is refused.

An unconfigured object DAG run or resumed with `--artifact-root` or
`--object-store` pins the same cutoffs, applying them to managed object acceptance as well. Its cutoffs
can share the plan with `all_done` joins (on the join or a parent) and with
classified retries on other tasks, including `--max-attempts 1` bounded
commands; a cutoff task still takes no retry. A parent accepted before its
cutoff settles a join; one that expires unaccepted leaves it blocked.
Placement refuses cutoffs on object plans.
Configured scalar runs, linked runs, and materialization retain their separate
execution limits.

## Run several approved runs in one database

One deployment operator can keep several scalar runs in one
dedicated database and serve them with one worker cohort. Each run is an
exact plan; workers claim its tasks only while its approval is current.

```sh
export RUSTFLOW_POSTGRES_DSN="host=/run/rustflow dbname=flow_runs user=flow"
flow runs approve nightly.py --run nightly --postgres   # submit + approve
flow runs submit adhoc.py --run adhoc --postgres        # submitted, not approved
flow runs status --postgres
flow runs work --plan nightly nightly.py --plan adhoc adhoc.py --postgres --workers 2
flow runs revoke --run nightly --revision sha256:... --postgres
```

The first command on a fresh database initializes it for approved runs;
such a database cannot also hold a `flow run` plan. `work` needs each run's
exact original source; a changed source does not match the approval. A run
without a current approval is refused at claim, reported as `refused`, and
gets no attempt. Revocation is final for that plan revision and does not
stop an attempt admitted before it. Plans may use Hold or `retry_safe` loss
policy and task inputs or `after` edges; retry, deadlines, checkpoints,
hooks, assets, objects and placement are not supported here. The exit status
is 0 only when every supplied run has succeeded. The SDK offers
`flow_sdk.local.approve_run`, `submit_run`, `revoke_run`, `approved_runs`
and `work_approved_runs`.

## Own fixed scheduling domains

On dedicated socket-only PostgreSQL, add `domains` to a placement file for
a scalar graph, or for a managed-object graph run with
`--artifact-root` (see [placed objects](#place-managed-objects-on-the-same-host)),
to opt in. Assign each task to exactly one domain using tasks or existing
group selectors. Every domain must have a configured profile compatible with
all its tasks, and `owner_slot` must name one of those profiles. Owned mode
has no shared tasks: to keep a group such as `ingestion` beside an owned
`loading` domain, give it its own domain. `flow explain` and `flow run`
refuse a task in no domain or in two, naming each such task and its
domains, before a database is opened.

```json
{
  "groups": {"pipeline": {"tasks": ["extract", "load"]}},
  "profiles": {"original": {}, "replacement": {}},
  "domains": {
    "pipeline": {
      "members": {"groups": [{"name": "pipeline", "scope": "recursive"}]},
      "owner_slot": "original"
    }
  }
}
```

Start with `flow run dag.py --postgres --placement owned.json` (add
`--artifact-root /absolute/private/cas` for objects). On reopen, use the same
source, domain declarations and profiles, with the inspected
`placement_revision` added to the file as `expected_revision`, and the same
artifact root. `flow resume`
uses the applied ownership it reads at startup. Editing the file cannot change
the owner, the domain membership, or the eligibility of retained work.

Inspect the domain in a separate process, even with the source and placement
file offline:

```sh
flow placement-domain inspect pipeline --postgres
flow placement-domain drain pipeline --postgres --token "$token"
flow placement-domain handoff pipeline --postgres --token "$token" \
  --worker-incarnation "$replacement"
```

`$token` is the exact `token` from inspection; `$replacement` is an
incarnation ID from `eligible_registered_workers`. Drain keeps the token
valid for handoff, stops fresh admission, and lets admitted attempts renew
and complete on their original fences. After those attempts complete or
recovery settles them, handoff advances the generation once. If the
operator reply is uncertain, inspect again. A task held for recovery stays
held. Run `flow resume` again to use the replacement grant.

To transfer a drained domain without waiting for its active tasks, add
`--retain-active` to either handoff form (SDK: `retain_active=True`):

```sh
flow placement-domain handoff pipeline --postgres --token "$token" \
  --worker-incarnation "$replacement" --retain-active
```

Each active task keeps its own claim. Its runner can still renew it and
publish its result, and that result is accepted as usual. For an object task,
the original runner verifies its encoded bytes in the artifact root before the
one acceptance on that fence. The original
runner admits nothing further, because its grant is now stale. The
replacement cannot claim a task while it is active. If such a task's lease
expires, recovery settles it; a hold stays held. Drain is still
required first. The option does not stop user code or external requests.

A compatible initial profile declared offline queues its domain without
dispatch. You can hand the domain to an already accepted worker as above, or
register a fresh incarnation for a compatible retained offline slot:

```sh
flow placement-domain handoff pipeline --postgres --token "$token" \
  --worker-slot "$slot"
```

Use the same command with the incumbent's slot to replace a lost worker
after drain and settlement. If that incarnation also owns another domain,
hand off the other domain first. An expired attempt must settle through
recovery before handoff; `flow resume` can sweep expired attempts
while the domain is draining. Recovery retains any original receipt or hold.

`--worker-slot` commits the new registration and handoff together. It advances
the placement revision as well as the selected domain's generation. Reinspect
before operating on any other domain and use the new `placement_revision` as
`expected_revision` on resume. Keep the original source and profile declarations,
including the original `online` values. Existing cohorts retain their task fences;
refresh their execution authority by reopening. A registered candidate is a
policy fact, not proof that a process is running. Without `domains`, placement
is shared as before.

Object graphs in owned domains use the same object plan, derived decoder,
project and artifact-access requirements, input checks and acceptance as
shared placement. A resumed cohort verifies the required accepted object bytes
before any claim. `prefer`, `retain_offline` on resume and explicit
`supported` declarations stay outside owned domains.

The SDK uses the same placement mapping with `run` and `resume`. The
source-free equivalents are `inspect_placement_domain`,
`drain_placement_domain`, and `handoff_placement_domain`. Pass `worker_slot=`
to the last function to request a fresh registration instead of an existing
incarnation.

### Inspect an inactive owned-domain copy

The passive copy route supports a settled, closed owned **scalar** graph with
one-attempt prepared and accepted results, epoch-zero cancellations, or
original holds without a prepared outcome. It refuses live or queued work,
retry history, held prepared outcomes and owned managed-object graphs
(`recovery-status` reports them as unsupported). A hold remains unresolved; the
copy does not confirm a result or show that a worker or external effect stopped.

Use `flow recovery-status --postgres` to obtain the source incarnation and
`flow recovery-deactivate --postgres --expect-incarnation "$source"` to fence
the settled source. Take the complete offline PostgreSQL dump and load it
into a quarantined dedicated database. Point the existing socket configuration
at the loaded copy, then run:

```sh
flow recovery-validate --postgres --expect-incarnation "$source"
flow recovery-copy --postgres --expect-incarnation "$source"
flow recovery-validate --postgres --expect-incarnation "$fresh"
flow inspect --postgres
flow placement-domain inspect pipeline --postgres
```

`$fresh` is the new inactive incarnation returned by `recovery-copy`. The
validator checks the pinned graph, domain members and eligibility, recorded
generation and roster changes, and original task fences, predecessor
receipts and results. Both inspection commands work without source or
placement files. Domain inspection labels the copy inactive and returns no
operator token. The copied owner and generation are historical evidence.
Resume, claims, domain mutations and activation are refused.

## Place managed objects on the same host

A required-success Python or YAML DAG can combine `--postgres`,
`--artifact-root /absolute/private/cas` and `--placement FILE` for built-in
JSON v1, explicitly trusted pickle v1, or a packaged custom codec with
`output_codec={"id": "custom", "module": "project.codec", "version": 1}`.
The SDK pins the installed custom codec's wheel origin, and the runner derives
the same `decoder:…`, `project:…` and `artifact:managed` requirements as on
SQLite ([placement rules](task-placement.md)). Pickle and custom decoding
execute trusted code; use them only with trusted producers, packages and
artifact storage. Unconfigured PostgreSQL objects accept the same codecs
without placement; linked PostgreSQL objects remain built-in JSON. Use a dedicated database and the same private CAS for run and
exact resume. See [placed JSON](local-placement.md#place-a-python-json-object-graph)
for the command and replacement contract. The replacement verifies required
accepted input bytes outside SQL and rechecks the exact task cut in the
policy transaction before registering workers. A previously admitted worker
can still accept its result with its original fence after policy replacement.
With configured JSON placement, `@task(retry={"delay_ms": 1000})` opts a task
into one fixed-delay retry on an explicit `RetryTask` failure. A
[placed YAML declaration](yaml-dag-details.md#replace-the-cohort-of-a-placed-json-dag)
uses `retry: {delay_ms: 1000}`. The original
fence can record the failure after replacement; early resume preserves the
original eligibility time and accepted inputs. The next attempt uses current
placement. Unknown loss stays held. Placed objects keep this one fixed retry;
unconfigured PostgreSQL objects take the [bounded budget](retry-details.md#use-a-bounded-retry-budget-on-sqlite),
including [inside a linked JSON rerun](rerun-details.md#retry-tasks-inside-a-linked-object-rerun).
Configured JSON uses the bounded renewal, acceptance, and readback owners
described above. Replacement controls future claims; an admitted attempt keeps
its original fence and can renew through replacement. The worker verifies
staged object bytes outside SQL before fenced acceptance. Readback compares
the original receipt and canonical bundle, so a lost reply can be confirmed
without reading the CAS. An absent receipt still does not authorize repeat.
If a required object is missing, use
[`artifact-restore`](rerun-details.md#restore-missing-bytes-from-an-exact-backup)
with `--postgres`, the original CAS root, and an independent exact backup.
Restore reads the accepted JSON reference and codec without the source or
placement file. It does not change SQL history or overwrite occupied corrupt
bytes. Byte restore supports configured built-in JSON only; it refuses pickle
and custom objects. Settled configured JSON, trusted pickle and custom codec
cuts also support
[passive validation of an offline database load](recovery.md#passive-validation-of-configured-postgresql-json).
A validated load can be
[activated under a fresh incarnation](recovery.md#activate-a-restored-cut)
to run its never-dispatched tasks. This configured route excludes linked
execution and shared storage other than the versioned S3 store below.

## Share managed objects through a versioned S3 bucket

Separately provisioned runners that reach the same dedicated PostgreSQL
database can exchange managed objects through one S3-compatible
bucket with versioning enabled, instead of a same-host `--artifact-root`.
Write an owner-private configuration file (regular file owned by the runner
user, mode `0600`, at most 16 KiB, no unknown fields):

```json
{"endpoint": "https://s3.example.internal:9000", "bucket": "flow-objects",
 "region": "us-east-1", "access_key_id": "...", "secret_access_key": "...",
 "ca_file": "/etc/flow/s3-ca.pem"}
```

`region` defaults to `us-east-1`; `ca_file` (absolute, optional) replaces the
system trust roots for an `https` endpoint. Then pass the file's path:

```sh
flow run dag.py --postgres --object-store /etc/flow/object-store.json \
  --placement placement.json
flow resume dag.py --postgres --object-store /other/host/object-store.json \
  --placement replacement.json
```

From Python use `run(..., postgres=True, object_store=PATH)` or
`resume(..., object_store=PATH)`. Credentials never appear on the command
line, in reports, in diagnostics or in task processes: only the trusted runner
reads the file and signs requests (AWS Signature Version 4, path-style).

Before writing any state the runner checks that the bucket reports versioning
`Enabled`. Each output is uploaded to
`rustflow/artifacts/<workspace>/blob-<sha256>` with its digest as the signed
payload hash; the store must return a version ID (`null` or absent is
refused). Before fenced acceptance the worker reads that exact version back
and verifies key, version, length and SHA-256. The accepted
`artifact-ref-v1` reference has `backend: "s3"`, `bucket` and `version_id`,
so a later write to the same key never changes what a consumer reads. Resume
verifies every input needed by pending consumers before starting workers, and
dispatch reads and verifies each input version again before decoding. The run
records the storage choice in its object plan, so resuming with
`--artifact-root` (or a run started with a local root with `--object-store`)
is refused. Passive `flow inspect --postgres` and `inspect(postgres=True)` need
neither the store configuration nor the bucket: they report the retained S3
references (all objects of one run use the same storage) without importing
the source or codec packages.

Supported scope: fresh `run` and exact `resume` of a Python or YAML
required-success graph with built-in JSON, trusted pickle v1 and a packaged
custom codec. Without `--placement` the graph takes the same bounded
[classified retries](retry-details.md), `all_done` control joins,
`deadline_at_ms` cutoffs and `--max-attempts 1` commands as a local artifact
root: each attempt uploads its own version, and only the attempt that is
accepted under its current fence (and cutoff) has its exact version pinned. An
upload from an attempt that retried, lost its fence or failed its acceptance
read stays an unreferenced version in the bucket and is never read. With
`--placement` it supports per-slot interpreters, `retain_offline`, exact
placement replacement and the fixed one-retry policy. The runner refuses,
before writing state and with a diagnostic that starts
`--object-store supports`, named outputs, raw byte artifacts, keyed, mapped,
monthly or deferred graphs, owned domains, `--config`,
`--expect-incarnation`, linked reruns, `artifact-restore` and
`recovery-copy`. A fenced database can be
dumped, loaded, validated and
[activated with `--object-store`](recovery.md#restore-objects-held-in-a-versioned-s3-bucket)
under a fresh incarnation.

Failures are closed and never accepted. The runner prints
`flow-local: object store <operation> refused: <CODE>` and either refuses
before any write (exit 2) or records the attempt as a final failure
(`input_read` or `output_write`). Codes: `ARTIFACT_STORE_CONFIG` (unreadable,
non-private or invalid file), `ARTIFACT_STORE_UNVERSIONED` (versioning not
enabled, or no version ID returned), `ARTIFACT_STORE_DENIED` (401/403),
`ARTIFACT_STORE_UNAVAILABLE` (unreachable, timeout or 5xx),
`ARTIFACT_STORE_PROTOCOL` (malformed response), `ARTIFACT_UNAVAILABLE` (the
exact version no longer exists), `ARTIFACT_OBJECT_MISMATCH` (another key or
version was returned), `ARTIFACT_DIGEST_MISMATCH` and
`ARTIFACT_LENGTH_MISMATCH`. Grant the identity only `s3:GetBucketVersioning`,
`s3:PutObject` and `s3:GetObjectVersion` on the bucket; keep versioning
enabled and do not expire noncurrent versions that a run still references.
There is no garbage collection: an upload that is not accepted remains an
unreferenced version. Validated by
`tests/installed/ordinary_postgres_s3_objects.py WHEEL` against disposable
MinIO and PostgreSQL 16.

## Pass named JSON outputs to a task

An unconfigured Python or YAML DAG can use [two required JSON v1 slots and
one or two scalar consumers](local-python-tasks-details.md#pass-one-slot-from-two-named-outputs-on-sqlite).
Each consumer binds one argument to an exact producer slot.
Use a fresh dedicated database and an existing private local artifact root.
To stop after the producer accepts both slots, run with `--max-attempts 1`
and one worker. `resume` checks the original plan. With one consumer it refuses
missing or corrupt selected bytes before dispatch. With two consumers the
affected branch settles as `input_read` before its body runs, and the other
branch can finish with its own verified slot. An exact resume keeps all settled
receipts, including an `input_read` failure.

On a fresh dedicated Unix-socket database, the same JSON shape also supports
[configured placement](task-placement.md#retain-work-for-offline-profiles).
An offline consumer can stay pending while the producer and online sibling
finish. Resume with the original source and artifact root and the exact
accepted placement revision. The admitted consumer verifies just its selected
slot. Placed named runs support stopped `inspect` and `discover-placement`.
Once all tasks succeed, or one fanout consumer is cancelled before dispatch
and the producer and independent sibling succeed, use
[passive validation of the configured offline load](recovery.md#passive-recovery-of-configured-named-json).
Use the same slot repair command below for configured named JSON, with the
[read-only role and CAS owner requirements](rerun-details.md#restore-one-named-output-slot).
Linked rerun and named-only rekey remain for unconfigured runs.

`inspect` needs only PostgreSQL and reports the retained references and codecs.
Use `flow catalog upstream --postgres CONSUMER ATTEMPT` for the
successful consumer's supplied argument, exact slot and original producer
receipt. Each successful consumer can be inspected separately with the source
and CAS offline.

If a local CAS entry is missing, use
[`flow artifact-restore PRODUCER BACKUP --postgres --slot SLOT --artifact-root ABS`](rerun-details.md#restore-one-named-output-slot)
to reinstall the exact accepted bytes with the source offline. An occupied
corrupt entry is refused. Repair before resuming to let a pending consumer use
the repaired slot without repeating the producer. Once the producer and all
consumers succeed, the
[passive copy procedure](recovery.md#passive-copy-of-settled-postgresql-named-json)
retains every original receipt and verifies both slots before staging a fresh
inactive database identity. An independent branch can succeed while another
fails, but passive copy requires the whole graph to have succeeded.

### Recover one failed named-slot consumer

On a dedicated Unix-socket PostgreSQL database, select one consumer of a
stock JSON v1 fanout whose original attempt definitively failed before its
body with `input_read`. The producer and the other consumer must have accepted
success. Restore the selected slot's exact bytes, then rerun only that
consumer into a precreated empty dedicated database on the same socket:

```sh
# RUSTFLOW_POSTGRES_DSN points at the original database.
flow artifact-restore producer left.backup --postgres --slot left --artifact-root "$CAS"
flow rerun dag.py --postgres --task a_left --target-database flow_repair --artifact-root "$CAS"

# Point RUSTFLOW_POSTGRES_DSN at flow_repair.
flow resume-linked dag.py --postgres --artifact-root "$CAS"
```

Use the unchanged source and, for YAML, the same `--yaml dag.yaml` on both
execution commands. The SDK uses `rerun(..., postgres=True,
target_database="flow_repair", tasks=["a_left"], artifact_root=...)` and
`resume_linked(..., postgres=True, artifact_root=...)`. `--dry-run` replaces
the target option for a plan preview. The linked report retains the selected
slot and original failed receipt under `rerun.named_input`, and the original
producer receipt under `rerun.reused`. Only the selected slot's bytes are
needed; the complete producer bundle authenticates the slot. Resume needs
no connection to the original database. Inspection and exact
ancestry need neither the original database nor the CAS.

An original hold, an unsettled sibling, a changed binding or codec, and
selection expansion are refused. This route uses only the dedicated local
artifact store; it does not support placement, versioned storage, or
protected work.

## Rerun named tasks in a separate database

Keep `RUSTFLOW_POSTGRES_DSN` pointed at the original database and use the exact
original DAG source. For example, if `A` succeeded, `B` failed and `C` was
blocked, select `B` and `C` to keep `A`'s exact retained scalar result:

```sh
flow rerun dag.py --postgres --task B --task C --dry-run
flow rerun dag.py --postgres --task B --task C --target-database flow_repair
```

Precreate `flow_repair` as an empty dedicated database. Only the database name
changes; the Unix socket, port and role come from the source configuration.
Use an ASCII identifier of at most 63 characters. Dry-run only reads the
source and reports exact receipt pins. Execution creates a linked revision in
the target, leaving the original unchanged. Point the DSN at the target to
read its report and lineage with `flow inspect --postgres`.

The SDK equivalent is `local.rerun("dag.py", tasks=["B", "C"], postgres=True,
target_database="flow_repair")`. Use `dry_run=True` instead of a target for
planning. An omitted prerequisite needs an accepted success. Held or
otherwise uncertain work cannot be selected. Only repeat trusted
tasks whose external effects you can safely repeat.

PostgreSQL scalar reruns support the same [selection expansion and bounded
body repair](rerun-details.md) as SQLite. If the runner exits, point the DSN
at the linked **target** and use `flow resume-linked dag.py --postgres`, adding
`--repair-source fixed.py` if the revision pins a repair. The parent database
is not needed. Exact sources and retained pins are checked before workers
register. Accepted results and holds are not reset. Keep one authoritative
target; restarting a runner does not establish that a previous task stopped.

For an [scalar YAML DAG](yaml-dag-details.md), add `--yaml dag.yaml`
(`yaml="dag.yaml"` in the SDK) to both forms of `rerun` and to `resume-linked`.

A settled, unconfigured [linked JSON target](rerun-details.md#reuse-managed-json-on-sqlite-or-dedicated-postgresql)
also supports [passive recovery validation](recovery.md#passive-validation-of-linked-postgresql-json)
after deactivation and offline dump/load. The copy retains the original
incarnation and cannot be activated.
Keep both original files byte-for-byte; YAML linked execution does not
support repair, asset seeds or artifacts. The same source and target DSN
rules apply. For unconfigured `run` and `resume`, see
[task YAML JSON results](yaml-dag-details.md#pass-a-json-result-by-name).

## Use bounded local byte artifacts

On the same host, opt in with `--artifact-root /absolute/private/cas` on
`run`, `resume`, `rerun` (including dry-run), and `resume-linked`. Create a
private directory on persistent local storage and reuse the same trusted root
for the source and linked target. The SDK takes `artifact_root=`. Task returns
may be `bytes` up to 2 KiB; PostgreSQL stores the accepted reference, not the
bytes. A worker reads and verifies exact bytes before calling a consumer.

The [SQLite artifact walkthrough](rerun-details.md#restore-missing-bytes-from-an-exact-backup)
also describes the PostgreSQL behavior: missing or corrupt required inputs
block reuse without repeating the producer. For exact missing-object restoration,
point the DSN at the database holding the accepted receipt and use:

```sh
flow artifact-restore A /private/backup/a.bin --postgres \
  --artifact-root /absolute/private/cas
```

This does not change the database or overwrite a corrupt object. If there is no
backup and repeating the producer is safe, explicitly select it for a fresh
linked rerun with `--target-database`; the new revision records prior receipt
provenance without using the old bytes. `inspect` reads metadata only and does
not need the artifact root.

Configured placement with raw byte artifacts, distributed storage on this path
(other than the [versioned S3 store](#share-managed-objects-through-a-versioned-s3-bucket)),
and linked chaining are not supported. Restoring a blob is not restoring the
database; see [inactive local recovery](recovery.md) for the latter.

For an accepted output of a standalone whole batch or subset, the
materialized output of a mixed pair, or the sole required output of the
closed dependent scalar chain, use
[`artifact-restore-materialization`](local-asset-records.md#restore-missing-bytes-for-one-materialization)
with `--postgres` on the same trusted local socket. This is a separate command
from the task artifact restore above. For a one-of-two subset or a
selected pair from three or four declared outputs, it verifies the complete
selected receipt and repairs only the specified selected output.

## Capture an owner-issued orders window

Use a fresh dedicated PostgreSQL database over the trusted local Unix socket.
The stock capture command provisions its native store and a private
same-host artifact directory. Use the returned deployment identity in the
[owner plan](local-captures.md#run-an-owner-issued-orders-poll).

```sh
flow capture init ./orders-capture --postgres
flow capture task-poll ./orders-capture --postgres --plan poll.json \
  --snapshot sealed-orders.json
flow capture task-receipt ./orders-capture --postgres --plan poll.json
```

The owner pins the exact sealed snapshot, source predecessor revision and
cursor, schema, and either `batch` or `empty` coverage. The stock task reads
the source only after the native claim. A
[version-2 plan](local-captures.md#declare-the-owner-issued-poll-in-python)
also pins the stock Python declaration supplied with `--declaration`. The
declaration selects the reader and cannot attest a source read.

PostgreSQL checks the issued predecessor under the existing source lock.
It commits the source advance and original receipt in one transaction. A
nonempty result also commits the exact managed landing reference; explicit
empty coverage has no landing. The operator verifies nonempty bytes in its
private **local CAS**, with the existing 4 KiB stock bound. This reference
is neither an S3 object nor evidence of a shared versioned object. The
separate native S3 capture path still verifies the explicit version ID,
storage identity, byte count, and digest before acceptance.

After an uncertain response, use `task-receipt` with the original plan.
It reads retained PostgreSQL evidence without the snapshot, declaration,
or CAS. A held occurrence cannot be replaced by changing its source or
definition. This route does not enable shared workers, PostgreSQL
capture-to-DAG links, generic local-CAS capture, or independent-host recovery.

### Deliver a stock landing to the fixed local inbox

The source owner issues and accepts polls as above. A separate trusted
destination operator provisions a fresh inbox file in a private local
directory before submitting any consumption, with the original plan for the
first nonempty capture:

```sh
flow capture ordered-init ./orders-capture --plan first.json \
  --destination ./destination/orders.sqlite
```

Keep the returned `target_incarnation` and the inbox together. The inbox is
an append-only SQLite destination that applies one exact accepted
materialization to its transactional delivery table. PostgreSQL owns the
ordering and consumption progress. A source checkpoint or a standalone
destination row cannot advance that progress.

```sh
flow capture ordered-deliver ./orders-capture --plan first.json --cut 2 \
  --target-incarnation "$target_incarnation" --destination ./destination/orders.sqlite
flow capture ordered-deliver ./orders-capture --plan next.json --cut 3 \
  --prior-plan first.json \
  --target-incarnation "$target_incarnation" --destination ./destination/orders.sqlite
```

Here revisions 1 and 3 are nonempty; revision 2 explicitly completed empty.
The first delivery still finds revision 1 at cut 2. For a successor, supply
the exact previous nonempty plan; the native gate requires its confirmed
receipt in the same destination scope before reserving an attempt. A fresh
dispatch grant permits the inbox write. Only the inbox's verified durable
confirmation permits PostgreSQL to accept consumption.

PostgreSQL refuses an out-of-order request before any dispatch grant, so the
refusal is definite: no attempt, reservation, operation key or inbox write
exists, and except for `ORDERED_DECLARATION_REFUSED` no declaration either.
`ordered-deliver` then prints no report and exits with the CONFLICT status 7
and one of these codes:

| Code | The request |
| --- | --- |
| `ORDERED_SCOPE_ALREADY_INITIAL` | omits `--prior-plan` for a landing that is not the scope's initial landing |
| `ORDERED_PREDECESSOR_MISSING` | names a `--prior-plan` that is not the landing's immediate nonempty predecessor in this scope, for example one that skips a landing |
| `ORDERED_BATCH_OUT_OF_ORDER` | names a `--prior-plan` that is not earlier than the landing, for example an accepted landing redeclared after a later one |
| `ORDERED_CONTRACT_MISMATCH` | uses strict delivery on a grouped target, or a group on a strict target |
| `ORDERED_SELECTION_MISMATCH` | names landings that are not the adjacent nonempty landings up to `--cut`, for example a group that skips a landing |
| `ORDERED_DECLARATION_REFUSED` | is otherwise refused by the native declaration or claim, for example a declared delivery requested again with another `--prior-plan`, cut, empty origin, predicate or placement binding; no attempt was reserved. `ordered-status`, `ordered-recover` and `ordered-reconcile` report it for pins other than the retained declaration's |

Correct the pins and request again. An unregistered or stale
`--worker-incarnation`, or an inactive deployment, is refused definitely with
`worker registration or deployment is stale or absent` (exit 2). A worker that
placement does not accept is not an error: it is a
`not_admitted` report with its `placement_denial` (exit 0). Only `inbox
delivery not confirmed; resolve the exact retained plan, do not repeat` leaves
the outcome uncertain. Then use `ordered-status` with the original pins.

Keep the original delivery's plan, cut, scope incarnation, and any
`--prior-plan`. Use those same pins with `ordered-status` to read its original
capture receipt and consumption receipt or hold, without the source,
landing bytes or inbox. After an unacknowledged delivery, `ordered-recover`
uses the same pins and retains the original attempt as a hold once its
lease expires. It has no authority to apply again or settle destination
finality.

If the inbox still has the original terminal delivery, a trusted local
operator can reconcile that exact hold. Supply the `fence.attempt` and
`hold_generation` reported by `ordered-status` or `ordered-recover`:

```sh
flow capture ordered-reconcile ./orders-capture --plan next.json --cut 3 \
  --prior-plan first.json --target-incarnation "$target_incarnation" \
  --attempt "$attempt" --hold-generation "$hold_generation" \
  --destination ./destination/orders.sqlite
```

The operator opens the inbox read-only and verifies the original operation,
scope, receipt, and exact materialization delivery rows. PostgreSQL then
rechecks the current deployment and the original authorized hold. Positive
verification records the same original fence and completion key, audits the
local operator, and makes that exact confirmation available to successors.
Missing or mismatched evidence leaves the hold in place. A stale deployment
or inactive copy cannot reconcile. Exact replay returns the recorded receipt
without opening the inbox. Reconciliation does not read the landing bytes,
apply the operation again, or attest that a process physically stopped.

#### Read source progress and pending landings

`ordered-init` reports the target's ordering contract (`acceptance`, and
`order: previous-nonempty-source-acceptance`) and the pins for reading its
pending inputs: `consumer`, `target`, `policy` and, for the plain inbox,
`reader`. Name the deployment with any issued plan of the workspace:

```sh
flow capture checkpoint ./orders-capture sample-orders-v1 --postgres --plan first.json
flow capture pending ./orders-capture sample-orders-v1 --postgres --plan first.json \
  --cut 3 --consumer "$consumer" --target "$target" \
  --target-incarnation "$target_incarnation" --policy "$policy" \
  --reader "$schema=$reader"
```

Both are read-only. `checkpoint` reports source progress: the latest accepted
revision and cursor. `pending` returns, at the fixed accepted `--cut`, the
exact nonempty landings whose materializations this target has not confirmed,
in source order and with their schemas and reader pins (the same page format
as on SQLite). Neither reads the inbox or landing bytes, nor grants delivery.
Use `task-receipt --landing-schema --commit ... --materialization ...` to
verify one retained landing's bytes.

Source and target progress are separate. If a load fails, for example
because the inbox cannot commit, `ordered-deliver` reports `unconfirmed`; no
destination row or consumption is recorded. Later polls still advance the
checkpoint, and the batch stays pending, with its bytes retained. The
authorized attempt keeps its write reservation and, after its lease expires,
`ordered-recover` retains it as the original hold. A failed load is not
permission to apply again, and its successors report `not_admitted`.

#### Late and corrected batches

A strict target applies landings in source acceptance order: each batch
follows its previous accepted nonempty batch. A late or corrected batch is a
new accepted landing with its own revision and materialization, even when it
restates an older order or business period. `pending` discovers it by
identity at any later cut, including after empty polls. It is delivered with
the batch accepted immediately before it as `--prior-plan`. It is not
inserted before, or in place of, batches already applied. A declaration that
names another predecessor, or none, is refused, and so is a later batch that
skips it. Already confirmed versions are never reprocessed: repeating a
delivery returns its original receipt without a destination write. This route
offers no reprocessing generation. The plain inbox records each exact version
once; how a correction changes business rows is the destination policy (see
the normalized and merge targets below).

#### Root a target at an explicitly empty poll

To begin a strict plain-inbox target at an accepted explicitly empty poll,
declare what that poll must satisfy before its first nonempty successor:

```sh
flow capture ordered-init ./orders-capture --plan tuesday.json \
  --after-empty monday.json --predicate task-success \
  --destination ./destination/orders.sqlite
flow capture ordered-deliver ./orders-capture --plan tuesday.json --cut 3 \
  --after-empty monday.json --predicate task-success \
  --target-incarnation "$target_incarnation" --destination ./destination/orders.sqlite
flow capture ordered-deliver ./orders-capture --plan wednesday.json --cut 3 \
  --prior-plan tuesday.json --successor-plan tuesday.json \
  --after-empty monday.json --predicate task-success \
  --target-incarnation "$target_incarnation" --destination ./destination/orders.sqlite
```

`--after-empty` names the accepted empty poll and `--successor-plan` (default
`--plan`) the first nonempty poll after it; their source windows and the
predicate form the target's immutable policy. `task-success` is satisfied by
the empty poll's successful receipt. `materialization` requires a landing,
which an empty poll never has, so the successor stays `not_admitted` with no
attempt. The predicate is fixed when the target is provisioned; a declaration
with a different predicate is refused. Keep the same three options for every
delivery, status, recovery and reconciliation of this target. A nonempty poll
cannot be named as the empty origin. Empty-origin targets are strict plain
inbox targets only. They cannot be grouped, normalized, merged or used with
the sensor handoff.

#### Deliver to a stock PostgreSQL destination

Instead of the local inbox file, a strict plain delivery can target a
PostgreSQL 16 destination database, usually on another host. The destination
administrator provisions three things before `ordered-init`:

- a **writer** login with `CREATE` on the destination database. On first use
  `ordered-init` creates and owns the `rustflow_destination_v1` schema
  and binds the new target incarnation there. Use one writer role per destination database;
  a schema owned by another role is refused;
- a separate **lookup** login, granted only
  `USAGE ON SCHEMA rustflow_destination_v1` and `SELECT` on its tables, after
  the schema exists;
- network reachability from the delivering host to the destination.

Configure both roles as keyword DSNs in the environment, never on the command
line. Each names exactly one host (an absolute Unix socket directory or a TCP
host name or address), `dbname`, `user` and optionally `port` and `password`:

```sh
export RUSTFLOW_DESTINATION_POSTGRES_DSN='host=warehouse.internal dbname=warehouse user=rf_writer password=...'
export RUSTFLOW_DESTINATION_LOOKUP_DSN='host=warehouse.internal dbname=warehouse user=rf_lookup password=...'
flow capture ordered-init ./orders-capture --plan first.json --destination-postgres
flow capture ordered-deliver ./orders-capture --plan first.json --cut 1 \
  --target-incarnation "$target_incarnation" --destination-postgres
```

URIs, host lists, `hostaddr`, server `options` and `sslmode=require` are
refused. The connector does not negotiate TLS: run it over a private network,
a Unix socket or an operator-managed encrypted tunnel, and use SCRAM
authentication. Diagnostics never echo the DSN. `--destination-postgres`
cannot be combined with `--normalize-orders`, `--merge-orders`, `--grouped`,
`--sensor-evaluation` or `--worker-incarnation`.

A delivery verifies the exact local landing bytes, then the native ordered
gate admits and authorizes one attempt as for the local inbox. Under that
grant the writer makes one destination transaction: it inserts the landing
bytes and a receipt keyed by the stable native operation token, which is
derived from the target scope and the exact input. A second insert of the
same operation fails on that key, so it cannot add an effect. The same delivery
then reads the receipt back through the lookup role before PostgreSQL accepts
consumption. The lookup session must be read-only, must not be a superuser or
a member of the schema owner, and must have no write privilege on any
destination table; otherwise lookup is treated as unavailable. Every
destination call has a hard time limit and is never retried.

If the destination's reply is lost after its commit, the same delivery looks
up the original operation through the lookup role and, on a verified
receipt, accepts it once. If lookup is impossible (unreachable, denied or not
configured), the command reports `unconfirmed` and makes no other destination
call. After the lease expires, `ordered-recover` reports `held` with the
original fence; a repeated or new `ordered-deliver` for the same pins returns
that hold without contacting the destination, and the ordered successor
reports `not_admitted`. Reattach by the stable token with the held attempt:

```sh
flow capture ordered-reconcile ./orders-capture --plan next.json --cut 2 \
  --prior-plan first.json --target-incarnation "$target_incarnation" \
  --attempt "$attempt" --hold-generation "$hold_generation" --destination-postgres
```

Reconciliation needs only the lookup DSN. It reads the receipt and effect
rows read-only, recomputes the receipt from the stored bytes, and settles the
same attempt with an audited reconciliation; nothing is submitted again. If
lookup is still impossible, or the receipt is absent or does not verify, it
exits `2` and the outcome stays held (UNKNOWN). Absence is never treated as a
rollback. A held report means only that native write exclusion is
unresolved: it does not claim that the original destination session stopped.
A session whose lease expired can still commit afterwards; its effect does
not count until `ordered-reconcile` verifies that original receipt.

The destination plain inbox kind shares the fixed native `orders-inbox`
write resource with local inboxes in the same deployment, so a held
destination delivery also excludes other plain inbox deliveries there. Work
on independent resources, such as the merge target, continues. The installed
regression is `tests/installed/ordinary_postgres_remote_destination.py WHEEL`.
It runs the destination as a second disposable cluster behind a test-owned
TCP proxy that drops the destination's COMMIT reply, refuses the lookup
role, or holds a COMMIT until after native recovery. One host runs both
servers; this is not an independent-host or network-partition qualification.

#### Deliver an explicitly declared ordered group

Strict per-landing delivery is the default. To apply adjacent nonempty
landings as one atomic inbox operation, declare the **atomic group in source
order** contract when you provision a fresh plain inbox target:

```sh
flow capture ordered-init ./orders-capture --plan first.json --grouped \
  --destination ./destination/grouped.sqlite
flow capture ordered-deliver ./orders-capture --grouped --plan first.json \
  --group-plan second.json --cut 2 \
  --target-incarnation "$target_incarnation" --destination ./destination/grouped.sqlite
flow capture ordered-deliver ./orders-capture --grouped --plan third.json \
  --group-plan fourth.json --cut 4 --prior-plan second.json \
  --target-incarnation "$target_incarnation" --destination ./destination/grouped.sqlite
```

`--plan` is the first member and each `--group-plan` adds the next member in
source order; `--prior-plan` is the adjacent nonempty landing before the
group. The group checks only that external predecessor, which must already be
confirmed in the same target. A later group reports `not_admitted` while its
predecessor group is unexecuted or held. A held group's destination effect
does not count until `ordered-reconcile` confirms the exact original group.
Use the same `--grouped`, `--plan`, `--group-plan`, `--cut` and
`--prior-plan` pins with `ordered-status`, `ordered-recover` and
`ordered-reconcile`.

The contract is immutable per target incarnation: a strict target refuses a
group, a grouped target refuses a strict delivery, and `--grouped` cannot be
combined with `--normalize-orders` or `--merge-orders`. Every member keeps
its own application identity for this consumer, so an admitted landing is
refused when regrouped, delivered alone, or offered through another target
incarnation.

Under an active placement revision (see *Place the ordered destinations*), add
`--worker-incarnation` to a grouped `ordered-deliver`. The whole group is one
placed invocation of the fixed `orders-inbox` task: its claim checks the
current revision once, and a denied or unplaced group reports `not_admitted`
with its `placement_denial` and admits no member.

#### Normalize two historical orders schemas

Provision a fresh inbox with `ordered-init --normalize-orders`. For each
delivery, use `--normalize-orders --reader orders-v1` or `--reader orders-v2`
with the original plan for that batch; keep those options for exact status,
recovery and reconciliation. The fixed policy copies the order identifier and
quantity into `order_id` and `units`. It supplies SQL `NULL` for v1 currency
and preserves the nullable currency supplied by v2. An explicit-empty poll
can observe the new source schema without creating a delivery.

The native ordered recipe retains the selected batch's exact historical
schema and reader digest. The adapter decodes its verified local landing
before reservation. At the destination, SQLite independently reports the
actual `inbox_orders` columns, types, nullability and key positions. Only
the provisioned target schema is allowed. The destination transaction writes
normalized rows and their `inbox_order_effect` record together with the
original terminal receipt. That record contains the source schema, reader,
observed target schema and a per-operation effect version. The effect version
identifies those exact rows in this inbox; it is separate from the target
schema and from a version of the whole SQLite file.

Unsupported or crossed readers and changed target schemas refuse. Reconciliation
and delivery replay compare the inbox's schema and reader to the exact native
selection. Reconciliation also verifies the original normalized rows and target
observation against the original terminal receipt before confirming PostgreSQL
progress, including when the source and CAS are offline. There is no
policy-driven DDL, inferred target schema or general transform runner.

#### Confirm a no-op against the fixed local business row

Use `ordered-init --merge-orders` with a fresh destination and the first
nonempty plan. Supply `--merge-orders` and the original `--reader orders-v1`
or `--reader orders-v2` on delivery, status, recovery and reconciliation.
This provisions one fixed SQLite business row for a single order ID. It
normalizes the same fields as the audit adapter but compares business
values (`order_id`, `units`, nullable `currency`), not the source sequence.
A distinct nonempty capture of equal values therefore delivers once with
`changed_rows = 0`. SQLite's fixed conditional upsert produces that count;
the same transaction retains the original operation receipt, observed schema,
and before/after business versions. PostgreSQL advances that exact consumed
input without publishing a target materialization.

Before a new effect, the immediate SQLite transaction verifies the fixed
receipt-table definitions and refuses persistent triggers or added indexes
on the four tables it writes. SQLite constraints remain in force.

The merge has its own consumer, target incarnation and write resource.
An initialized file stays bound to one destination scope; a different
incarnation cannot adopt it. Merge attempts in the same deployment also
share the fixed native merge write resource. The append-only inbox uses a
different resource and can continue independently while a merge is held.
After a lost acknowledgment, reconcile with the original attempt and hold
generation as above. Readback checks the exact retained reader, scope and
historical effect against the receipt without running the merge again or
reading mutable current business values. The predecessor rule then permits
the next capture. This adapter has no arbitrary table provisioning, deletes,
multiple business keys, or external destination credentials.

If the original destination is unavailable before reconciliation, keep the
hold. With the exact pins, a missing inbox file makes `ordered-reconcile`
exit 2 without a receipt. The generic capture workspace/pins diagnostic is
not an instruction to reinitialize. The refusal does not create the file,
grant a new attempt, or advance consumption. Check that `ordered-status`
still returns the original attempt, fence and hold generation. Do not
initialize a replacement inbox or redeliver. Restore access to the original
file and retry `ordered-reconcile` with the same pins. Only the original
confirmation can settle the held input; its ordered successor remains
blocked until then. The audit consumer continues under its own destination
and resource.

The focused installed regression is `postgres-ordered-hold-restart`
(`tests/installed/ordinary_postgres_orders_merge.py --restart-held`). It
interrupts native acknowledgment after the real SQLite no-op receipt commits,
restarts the disposable PostgreSQL cluster, and moves that SQLite file away
and back at the exact same path. Its wheel source is
`ee4f8fe2f4b09abd7414f8ef47563bac3033a931` (CPython 3.14 Linux x86-64 wheel,
SHA-256 `2e58de284c30e591a7cdab6b31b53c393b751ca5bdbc3997a65691067950d92e`);
the distinct fixture file is pinned by Git blob
`360e91270c38d91309de8ee6482686412bee9b39`. This is a local subset,
not independent-host qualification. For remote submission and reattachment
see *Deliver to a stock PostgreSQL destination*.
`--once-cases` runs the same journey with additional checks. Completed,
held and reconciled deliveries that are requested again return their
original receipt or hold without a new attempt, including after the restart.
A freshly bound target incarnation cannot reuse completed B1.

The `postgres-ordered-hold-paused` regression
(`--paused-held`) covers a merge whose write claim expires while the
original process is still alive. The fixture holds the SQLite inbox write
lock so the authorized delivery waits before its destination write with no
PostgreSQL transaction open, then stops (does not kill) that process. After
the lease expires, `ordered-recover` reports `held` with the original fence;
the reservation stays unreleased, redelivery from a fresh process returns the
same hold and the ordered successor is `not_admitted`. When the original
continues, its business write commits to the inbox after the hold: native
fencing does not stop it or the destination. Its native confirmation is
refused (exit 2, `inbox delivery not confirmed; ...`) and the hold,
reservation, attempts and consumption are unchanged. The journey then
continues through the `--restart-held` restart, unavailable-destination
refusal and exact original-receipt reconciliation. A held report asserts only
the native hold; it does not claim that the original process stopped or that
the destination excluded it.

The source and destination roles are separate contracts on one host; this
preview does not provision separate OS identities. The fixed SQLite inbox
effect excludes SQL merges, warehouse or HTTP writes, arbitrary Python
adapters, shared object versions, and independent-host operation.

#### Hand off one scheduled stock window to the same merge

On a dedicated PostgreSQL capture workspace, add `scheduled_day` to the
private stock poll plan. It is the inclusive UTC date as days since
1970-01-01. Each registration covers one window and one date, with a tick at
00:00 UTC and a 24-hour lateness bound. Use a separate plan for each exact
source predecessor.

```sh
flow capture scheduled-register capture --plan window.json
flow capture scheduled-wake capture --plan window.json --observed-utc "$unix_seconds"
flow capture scheduled-poll capture --plan window.json --evaluation "$evaluation" \
  --snapshot sealed-orders.json
flow capture task-receipt capture --postgres --plan window.json
```

Pass the wake's `evaluation` to the handoff. Registration binds the plan;
the wake retains the evaluation and request without reading the source;
the handoff admits the canonical trigger root with the original coverage
and predecessor pins. Repeating the exact wake reports `evaluation-replay`.
Repeating a handoff may claim the retained root if it has never activated.
Once activated, a replay cannot start a second capture. A settled handoff
returns the original receipt without opening the snapshot. If using a
version-2 plan, supply the pinned `--declaration` before claim.

While the one attempt is unsettled or held, a repeated or concurrent handoff
claims nothing and reads no snapshot. It prints no report and exits with the
CONFLICT status 7 and `HANDOFF_ALREADY_CLAIMED`, naming the retained status.
This also applies when two hosts hand off the same request at once and one
loses the claim. If the winner is already accepted, the loser instead returns
the winner's original receipt. Use `task-receipt` to read the status
without a handoff, and repeat the handoff to obtain the receipt once it settles.

Manual and scheduled submission compete for one durable owner at each
stock source position. A crossed plan or a second owner is refused. An
accepted empty window advances only source progress and creates no landing.
Use the same plan for an accepted nonempty window with `ordered-init` and
the existing ordered merge commands; the verified landing comes from the
original schedule-owned capture receipt. A held merge still delays its
successor until destination confirmation. This is an explicit local
operator handoff; scheduled capture restore and autonomous wake delivery
are outside this route.

#### Wake the fixed merge from accepted capture history

After `ordered-init --merge-orders`, use the same initial owner plan and
target incarnation to evaluate one explicit accepted source cut. Start
with sensor revision zero and retain the returned evaluation and revision.

```sh
flow capture ordered-sensor-wake capture --plan first-window.json \
  --target-incarnation "$target" --cut 2 --expected-revision 0 --reader orders-v1
```

The wake considers only the oldest unconfirmed landing in this merge scope.
A completed-empty window has no landing, but a wake at that cut can still
hand off an earlier nonempty input. `awaiting_confirmation` means the earlier
input already has a handoff or unresolved execution; a later landing cannot
pass it. A discovery page verifies up to 32 source revisions. A non-null `continuation`
reports the last verified revision of an incomplete scan. Pass the returned
sensor `revision` as `--expected-revision` and keep the same source cut,
target, and initial plan to resume. That prefix contains only verified empty
coverage and destination-confirmed inputs. An exact wake replay returns its
original continuation even after a later page has been accepted.
Merge admission still verifies the exact predecessor suffix. If its distance
exceeds the native proof bound, the handoff refuses at that input.

A request acknowledges the durable merge declaration only. To apply it,
use `ordered-deliver --merge-orders --sensor-evaluation "$evaluation"` with
the selected capture's owner plan, its retained historical `--reader`, and
`--cut` equal to the request's `capture_revision`. Supply the immediately
preceding nonempty capture as `--prior-plan` when the request has a
`prior_commit`. The same selector works for `ordered-status`,
`ordered-recover`, and `ordered-reconcile`. Replay returns the original
request or outcome; it does not grant a second dispatch. Audit retains its
own scope and can progress while the merge is held.

#### Place the ordered destinations

Placement for this workspace selects which worker may deliver to each stock
ordered destination. Take every capture first: a stock poll is unplaced
work and, as for all unplaced work on PostgreSQL, is refused once a
placement revision is active. Then activate one complete revision from a
private file with any issued plan of the workspace:

```json
{
  "groups": {"merging": {"tasks": ["orders-merge"]}, "auditing": {"tasks": ["orders-inbox"]}},
  "group_routes": {"merging": {"pools": ["merge"]}, "auditing": {"pools": ["audit"]}},
  "profiles": {
    "merge-a": {"pools": ["merge"], "capabilities": ["destination:orders-merge"],
                "allow": {"groups": ["merging"]}},
    "audit-a": {"pools": ["audit"], "capabilities": ["destination:orders-inbox"],
                "allow": {"groups": ["auditing"]}}
  }
}
```

```sh
flow capture ordered-placement ./orders-capture --plan first.json --placement placement.json
flow capture ordered-deliver ./orders-capture --plan first.json --cut 2 \
  --target-incarnation "$target_incarnation" --merge-orders --reader orders-v1 \
  --worker-incarnation "$merge_a" --destination ./destination/merge.sqlite
```

The catalog has two fixed tasks: `orders-merge` (the merge, requiring
`destination:orders-merge`) and `orders-inbox` (the append and audit inboxes,
requiring `destination:orders-inbox`). Each profile is a logical slot with
optional `pools`, `queues` and `capabilities`; `allow` and `exclude` take
`tasks` and recursive `groups` (omit `allow` to allow every task).
`group_routes` and `task_routes` take `slots`, `pools` and `queues`. The
response reports `placement_revision` and the worker incarnation registered
for each profile. Every slot supports the exact stock definitions; capability
labels are trusted declarations. To change policy, supply a complete
replacement with `"expected_revision"` set to the current revision. Keep a
worker by giving its profile `"worker_incarnation"`; other profiles get fresh
incarnations, and a worker missing from the revision is no longer accepted.
A stale revision refuses without activating (workers it registered stay
unapproved).

`--worker-incarnation` makes the delivery's native declaration carry the fixed
placement of its kind. Its reservation checks the current revision in the claim
transaction, as for placed tasks. An incompatible or unapproved worker
gets `not_admitted` with `placement_denial` (`incompatible` with every hard
reason, or `worker_not_accepted`, which includes a delivery without
`--worker-incarnation` because its fresh worker is in no revision) and
consumes no attempt, operation key or reservation. Status, recovery and reconciliation use the same pins as before.

Placement never authorizes a repeat. A held delivery returns its original
hold to every worker, before any route is evaluated; neither a route or pool
change, regrouping, a replacement worker nor a new revision admits it or its
ordered successor. Independent eligible work, such as the audit consumer on
its own resource, continues under the current revision. Sensor handoffs are
not placed and are refused under an active revision. The installed regression
is `tests/installed/ordinary_postgres_placed_orders_merge.py WHEEL`
(`postgres-ordered-placed-hold`).

Moving the merge group to another pool or worker set is a complete
revision (regroup the task, change its route, replace the roster). It keeps
the ordered scope. `ordered-init` bound the scope's initial boundary to the
first accepted landing, and no revision changes it. A delivery admitted
before the move completes on its original fence and revision. Requests for an
accepted delivery return its original receipt to any worker, without another
attempt or destination write. On the new pool the next delivery is admitted
once, and its retained recipe pins its exact accepted predecessor. A request
that restarts the scope as initial, skips the accepted predecessor or
redeclares an accepted delivery after a later batch is refused with exit `2`
and no attempt. The diagnostic is generic (`inbox delivery not confirmed` or
`native store failed`); inspect with `ordered-status` rather than retrying a
different predecessor. A worker missing from the current revision gets
`worker_not_accepted`. The installed regression is
`tests/installed/ordinary_postgres_ordered_reassignment.py WHEEL`
(`postgres-ordered-reassignment`).

## Record completed-empty coverage

Reuse the [standalone no-input producer](local-materialize.md#record-completed-empty-coverage)
that declares one unpartitioned asset and returns `COMPLETED_EMPTY`. Point
`RUSTFLOW_POSTGRES_DSN` at a new, precreated empty dedicated database on the
[trusted local Unix socket](#install-run-and-inspect). Do not pass
`--artifact-root`, `--asset`, or `--dry-run`.

```sh
flow materialize totals.py --postgres --completed-empty
mv totals.py saved-totals.py
flow inspect-materialization sales:daily/totals --postgres
```

The SDK calls are `local.materialize(source, postgres=True, completed_empty=True)`
and `local.inspect_materialization("sales:daily/totals", postgres=True)`.
Success reports `status: "succeeded"` with `completed_empty: {"commit": ...}`
for the exact asset, not a materialization or artifact. After PostgreSQL
restarts, inspect the same database without the source, a worker, or an
artifact store. A task exception, `None`, or any bytes return (including `b""`)
does not assert coverage. If the worker is lost or no usable acknowledgement
arrives, inspect instead of retrying. A hold does not prove the task stopped
or authorize another attempt.

## Materialize one asset and record completed-empty coverage for its sibling

Reuse [`daily.py` from the SQLite walkthrough](local-materialize.md#materialize-one-asset-and-record-completed-empty-coverage-for-its-sibling).
Point `RUSTFLOW_POSTGRES_DSN` at a precreated empty dedicated database on the
[trusted local Unix socket](#install-run-and-inspect). Use an existing private
artifact store on the same host:

```sh
flow materialize daily.py --postgres \
  --artifact-root /absolute/path/to/private-store --empty-asset sales:daily/adjustments
mv daily.py saved-daily.py
flow inspect-materialization sales:daily/totals --postgres
flow inspect-materialization sales:daily/adjustments --postgres
```

The SDK calls are `local.materialize(source, postgres=True, artifact_root=root,
empty_asset="sales:daily/adjustments")` and `local.inspect_materialization(key,
postgres=True)`. The one standalone task declares exactly two unpartitioned
keys and returns an exact dict: `COMPLETED_EMPTY` for the pinned key and up to
2 KiB of bytes for the other. Empty bytes are a zero-byte artifact, not a marker.

Both scopes are reserved before running the task. The artifact is written and
verified before PostgreSQL accepts both outputs, the receipt, and the outbox
event together. Success reports `mixed_outputs` with one entry in `materialized`
and one in `completed_empty`, sharing the same commit. After PostgreSQL
restarts, inspect by either key for the same complete batch, with only `asset`
naming the inspected key. Inspection needs no source, worker, or artifact
store and does not verify current byte availability.

Invalid results, task failure, and rolled-back acceptance publish neither
output; this does not roll back the task's external effects. If the worker is
lost or an acknowledgement is missing, inspect the same database instead of
retrying. A hold on both scopes does not prove the task stopped or authorize
another attempt. As on SQLite, there is no selection (`--asset`),
`--completed-empty`, dry run, subsettable producer, larger batch, additional
task, dependency, retry, placement, continuation or restore, partition,
check, logical version, historical satisfaction, distributed storage, or
protected operation in this mode.

## Materialize assets from committed scalars

Use `flow materialize SOURCE --postgres --artifact-root /absolute/private/cas`
with a fresh dedicated database. The [bounded materialization graphs](local-materialize.md#materialize-declared-assets-from-one-task)
include a single producer that binds two named inputs to two distinct
roots. Both roots must commit scalar results (`None`, booleans, or signed
64-bit integers) before the producer can be claimed or reserve its assets.
Only the one-input graph accepts bytes from a prerequisite. The two-input graph
allows at most one control-only follower and publishes one to four exact assets,
up to 2 KiB total, on producer success. Run
`flow inspect-materialization ASSET --postgres` to read the retained batch by any
of its keys without the source or artifact root.

## Materialize one selected asset

Use the [same subsettable producer as on SQLite](local-asset-records.md#select-one-declared-key).
Point `RUSTFLOW_POSTGRES_DSN` at a fresh dedicated database on the trusted local
Unix socket, and use an existing private artifact store on the runner host:

```sh
flow materialize producer.py --asset warehouse:monthly --dry-run
flow materialize producer.py --postgres --artifact-root /absolute/private/cas \
  --asset warehouse:monthly
flow inspect-materialization warehouse:monthly --postgres
flow inspect-materialization warehouse:daily --postgres
```

In the SDK, use `local.materialize(source, postgres=True, artifact_root=..., asset=key)`
and `local.inspect_materialization(key, postgres=True)`. Preview needs no backend
or artifact store. A producer still previews all sibling keys and
executes only without `--asset`, when every declared output is required.

Selected execution is limited to one standalone `subsettable=True` task with
two to four unpartitioned declared keys. RustFlow passes the one exact
`requested_asset`, reserves only that key, and accepts up to 2 KiB of bytes for
it. As on SQLite, passive inspection uses the same version-1 `selection` and
reports `unrequested` without evidence for each sibling. It needs neither the
source nor artifact access. If execution returns no usable report, inspect rather
than retrying; the read is not permission to repeat the task.

## Materialize two selected assets

Use the [same pair producer as on SQLite](local-asset-records.md#select-two-declared-keys)
with a fresh dedicated database on the trusted local Unix socket and an existing
private CAS directory on the runner host:

```sh
flow materialize pair.py --asset warehouse:monthly --asset warehouse:daily --dry-run
flow materialize pair.py --postgres --artifact-root /absolute/private/cas \
  --asset warehouse:monthly --asset warehouse:daily
flow inspect-materialization warehouse:daily --postgres
flow inspect-materialization warehouse:monthly --postgres
flow inspect-materialization warehouse:annual --postgres
```

In the SDK, use `local.materialize(source, postgres=True, artifact_root=..., assets=[key_a, key_b])`
instead of `asset=key`. The producer is one standalone `subsettable=True` task
declaring three or four unpartitioned keys. It takes only `requested_assets`, a
sorted list of the two distinct selected keys, and returns a dict with exactly
those keys and `bytes` values, up to 2 KiB total.

RustFlow reserves only the selected scopes and accepts both outputs in one
native commit or neither. The version-1 execution report names the first
selected key in `asset`; passive inspection by either selected key returns
the same complete `materializations` map with the inspected key in `asset`.
The unrequested sibling report retains the selection, but has status
`unrequested` and no materialization evidence. After PostgreSQL restarts,
these reads need neither the source nor CAS. If no usable execution report
arrives, inspect rather than retrying. The read does not authorize repeat,
and atomic acceptance cannot roll back effects of user code.

Selected execution does not support more than two keys, dependencies,
retries, placement, continuation or restore, partitions, checks, logical
versions, historical asset satisfaction, distributed storage, or protected
operations.

## Verify a composed wheel

From a clean checkout containing the full PostgreSQL preview change, build the
exact wheel and run its installed journeys. This example uses an existing
local Docker daemon (`/var/run/docker.sock`) and cached official `postgres:16.4`
image, compatible CPython, and cached locked Cargo inputs:

```sh
set -eu
export TMPDIR=/tmp  # outside the checkout, with a short path for Unix sockets
out=$(mktemp -d "$TMPDIR/rustflow-pg-wheel.XXXXXXXX")
wheel=$(python3 -B tools/build_local_preview.py --offline --out-dir "$out")
python3 -B tests/installed/local_preview.py "$wheel"
python3 -B tests/installed/postgres_preview.py "$wheel"
python3 -B tests/installed/postgres_preview.py "$wheel" --renewal
python3 -B tests/installed/ordinary_postgres_placed_json_renewal.py "$wheel"
python3 -B tests/installed/ordinary_postgres_rerun.py "$wheel"
python3 -B tests/installed/ordinary_postgres_lifecycle.py "$wheel"
python3 -B tests/installed/ordinary_postgres_lifecycle.py "$wheel" --lifetime
python3 -B tests/installed/ordinary_placement.py "$wheel" --postgres --prepared
python3 -B tests/installed/ordinary_postgres_named_json.py "$wheel" --acceptance-ack
python3 -B tests/installed/ordinary_postgres_named_json.py "$wheel" --configured-acceptance-ack
python3 -B tests/installed/ordinary_postgres_artifact.py "$wheel"
python3 -B tests/installed/ordinary_subset_materialization.py "$wheel" --postgres
python3 -B tests/installed/ordinary_fault_boundaries.py "$wheel" --backend-loss --postgres
```

The PostgreSQL runner installs the wheel using offline `pip` in a fresh venv.
It starts a disposable PostgreSQL 16 cluster using only an in-memory data
directory and a Unix socket inside a private temp directory, precreates its
own databases, and removes the container afterward. The container has no
network and cannot expose a PostgreSQL TCP port. The negative test uses a
test-owned loopback socket only to detect unintended connection attempts. No
existing PostgreSQL instance is needed or used. `--image` can select a
compatible cached official PostgreSQL 16 image instead; the runner never pulls.

The overlap test holds both independent task bodies at a rendezvous, observes
simultaneous PostgreSQL sessions, and checks distinct worker identities and
exact dependent values including the signed integer limits. The failure case
checks blocked and independent work, refusal to reuse an occupied run
database for `flow run`, and no repeated effects.
Source-free inspection is exercised with read-only transactions the server
default and with before/after logical dumps. The runner also checks that an
invalid TCP setting creates no run, and checks credentials and task-output
sentinels for leaks. Its private server uses local `trust` authentication, so
the credential check covers data handling, not password authentication.
The renewal case waits beyond the first lease, withholds committed renewal
and acceptance replies through the actual Unix-socket transport, and verifies
that connection exhaustion prevents dispatch before any task body runs.
The configured named acknowledgment witness runs a producer past its initial
lease, withholds the final acknowledgment, and checks replacement consumption
of the exact named bundle. It also checks that an unconfirmed final write
leaves the original prepared attempt held after expiry.
The backend-loss case uses a disposable server with container storage. It
kills the server, freezes it with `docker pause` while the body is held, and
freezes it just as the body returns. In each case the worker publishes nothing
and starts no dependents, and the body runs once. A gated body is stopped. After
restart or thaw, the attempt is held and independent work completes. This is
a same-host process fault, not a network partition, failover, or power loss.

### Compare SQLite and PostgreSQL outcomes

```sh
python3 -B tests/installed/backend_parity.py "$wheel"
python3 -B tests/installed/backend_parity.py "$wheel" --concurrent-kill
```

The first command runs the same scenarios through the public CLI on a
fresh SQLite database and on a fresh database of one disposable PostgreSQL 16
server. The server runs as the invoking user behind an owner-private (0700)
socket directory, as `flow recovery --postgres-socket` owner commands
require. It compares each step's exit code, report or acknowledgement,
refusal diagnostic, body effects and durable attempts and acceptances. It
replaces worker, commit, incarnation and wall-clock identities with
placeholders. The scenarios cover:

- a branching DAG with a tolerant `all_done` join, a definitive failure and
  a blocked consumer;
- an explicit retry with an early and an eligible resume, and a three-attempt
  exponential retry budget;
- a lost body that is held in the same run while independent work finishes,
  and a `retry_safe` lost body that is replaced;
- a repaired linked rerun;
- task and run-wide cancellation, including a refused late completion after
  which queued independent work still runs;
- built-in JSON, trusted pickle and packaged custom codec objects without
  placement, trusted pickle under configured placement, named JSON outputs,
  placement routes and an asset materialization;
- a declared once-only scope that is held after loss and never repeated;
- manual resolution of held once tasks through `flow recovery
  --postgres-socket` on an owner-private socket: a reconciled result,
  a recorded deliberate repeat whose replacement `flow resume` runs once and
  the original adopts, a lost replacement that is reconciled, an exclusion
  release that keeps the once admission, a run-wide cancellation refused
  after a recorded repeat, and a rerun that refuses once selections while an
  unrelated task reruns.
- the workspace catalog export of recorded `flow run` asset outputs beside
  object passing, of a budgeted plan with DATA inputs and a control-only
  follower, and of a standalone materialization. On PostgreSQL the export runs
  through a SELECT-only login. The comparison covers the exported runs, plan
  budgets, lineage edges, assets, materializations and check results.

An unconfigured scalar worker keeps its renewal and acceptance owners after a
lost body whose renewals were acknowledged, or after a definitive stale
refusal of a late completion whose rollback was acknowledged. As on SQLite,
it leaves that fence to lease expiry and finishes other ready work, and the
run reports. Any unacknowledged exchange still retires the owner, and the
run then exits `2` without a report and with its precise diagnostic (for a
renewal, `local worker authority could not be confirmed`) after at most the
exchange budget (one seventh of the lease, 5 s for the stock 35 s lease).

Accepted values, outcome digests, artifact digests, attempt epochs and states,
and refusal codes must be equal. Rerun revisions and materialization IDs differ,
because each digests its own store's commit identities.
Each scenario also checks its expected outcome. `--only NAME` selects one
scenario, and `--dump FILE` keeps both normalized histories.

`--concurrent-kill` is PostgreSQL-specific. One `flow run` and three
`flow resume` processes, each with two workers, contend for 24 gated
`retry_safe` roots and a sink. Eight claims are held at once, on eight
incarnations. The runner sends `SIGKILL` to one engine while its two workers
hold claims, then opens the gate. Survivors finish all other work. A later
resume replaces each lost claim once, after its lease expires, under a fresh
fence. Every task has sequential epochs and exactly one acceptance. Every
other body runs once.

## Limits

The PostgreSQL target minimum is **16**. The qualified installed combination
uses **PostgreSQL 16.4** through a local Unix socket, with GIL-enabled CPython
3.13.15 or 3.14.7 on Linux x86-64/glibc. The cached Docker image is a fixture
pin, not a deployment requirement. The `flow_native_v1` schema and version-1
protocol are RustFlow contracts, not PostgreSQL version numbers.
Use `--pg-image` and `--pg-major` together on the maintained qualification
runner to test another server major. It verifies the running server version;
a smoke run alone does not qualify that major. Full evidence must include
schema initialization and reopen, claim and acceptance, replay, and restore.
Investigate differences in index definition output rather than bypassing
schema integrity checks.

For [one opt-in retry and exact resume](retry-details.md), reuse the
original task source. This preview does not support TCP or TLS database
addresses, general continuation, or protected operations. Nodes on other hosts
can join a run only through a host-local Unix-socket relay to the shared
server. That route is verified in isolated-host emulation,
not on separate machines. For bounded scalar/control
profiles see [local placement](task-placement.md). This does not qualify
production provisioning, arbitrary task effects, other PostgreSQL majors or
other operating systems.

## Publish every run of several databases as one catalog

`flow catalog export-workspace-postgres DIRECTORY PROFILE [PROFILE ...]`
reads every run of up to eight deployments of one workspace (for example the
execution-engine deployment of plain `flow run --postgres` runs, a database of
operator-approved runs and a materialization chain), each through its
SELECT-only Unix-socket reader in one `REPEATABLE READ` read-only snapshot, and
seals one static generation. Each profile has exactly `version`, `socket_dir`,
`socket_owner_uid`, `port`, `database`, `reader_role`, `namespace` and
`deployment_incarnation`; the namespace and incarnation pin one deployment,
read from the `deployment` table of the engine's `flow_native_v2` schema or the
old route's `flow_native_v1` schema. A database that holds both takes one
profile per deployment, and the reader role needs `USAGE` and `SELECT` on each
schema it reads:

```sh
psql -d "$DB" -c "GRANT USAGE ON SCHEMA flow_native_v2 TO $READER;
  GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v2 TO $READER"
psql -d "$DB" -Atc "SELECT namespace, incarnation FROM flow_native_v2.deployment"
```

Each source exports the same read model as its SQLite counterpart: engine runs
with their attempts, accepted outcomes and named DATA inputs, the
materialization chain's supplied inputs and asset key, recorded asset outputs
and check results of old-route `flow run` plans, and recorded plan budgets. Lineage edges of other databases, such as operator-approved runs,
are their retained predecessor lists (`declared`, not proof of reads). The export
is the versioned `rustflow.read/2` read model, served with the RustFlow web
app as its `index.html`. See
the repository's `web/catalog/README.md` (section `from-one-postgresql-deployment`).

## Publish exact local ordered merge evidence

Use `flow catalog export-postgres PROFILE DIRECTORY` with the existing
dedicated Unix-socket reader profile. Set `run` to
`local-postgres-stock-orders-merge-v1`, keep `assets` empty, and add
`ordered_consumption`. This selection cannot be combined with other catalog
selectors. Use a SELECT-only reader on the native schema.

`ordered_consumption` pins an `original` merge and an independent `audit`
delivery (the audit uses `local-postgres-stock-orders-inbox-v1`) for the same
supplied capture. Each point contains:

- `scope`: the exact `namespace`, `consumer`, `target`, `target_incarnation`
  and numeric `generation`.
- `invocation`: the exact `run`, `revision` and `task` from the retained fence,
  plus the fence's `attempt` as a separate point field.
- `producer_commit` and `materialization`: the original capture receipt's
  commit and exact supplied landing.
- `expected`: `{"kind":"held","generation":…}` for the original scoped
  hold, or `{"kind":"accepted","commit":"…"}` for an accepted receipt.

Optionally pin `changed` in the same merge scope as `original` and
`completed_empty` to an earlier completed-empty capture commit. The publisher
matches the exact original declarations in one passive PostgreSQL snapshot.
It refuses missing or crossed evidence before publication.

The stopped run page distinguishes a confirmed zero-row no-op from a changed
effect and a hold with unknown destination outcome. The confirmation does not
create an output materialization. Completed-empty evidence explains why an
empty poll adds no landing and consumes none of the previous backlog. Serve the
sealed directory over static HTTP; browsing needs neither PostgreSQL nor any
source, CAS or destination files.
