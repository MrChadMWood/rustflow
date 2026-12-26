# Supply captured data and assess freshness

Pass an accepted landing to a DAG and assess how recent a capture is. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Supply an accepted landing to a DAG

On SQLite, identify a nonempty stock orders landing by its original owner plan
and exact materialization ID from `task-receipt`. In the consumer Python
DAG, declare a JSON input producer as a root, then name it in the downstream
task's `inputs`. The root is a placeholder: linked execution supplies
the accepted landing, and never submits or runs that root.

```python
from rflow.local import task

@task(output_codec="json")
def captured():
    raise RuntimeError("requires linked capture input")

@task(inputs={"rows": captured})
def count_orders(rows):
    return len(rows)
```

```sh
rflow capture run-linked ./orders-capture consumer.py --plan poll.json \
  --materialization "$MATERIALIZATION" --producer captured \
  --db consumer.sqlite --artifact-root "$PWD/consumer-cas"
rflow inspect --db consumer.sqlite
```

Use a fresh target database and a separate private target artifact directory.
The command reads the original native capture receipt and its exact landing
from the source workspace, verifies the object, and stages the same bytes in
the target CAS. The retained link records the original receipt and artifact.
An empty poll cannot supply rows or replace an earlier accepted landing. The
downstream task can transform the supplied JSON as input; its result
does not attest a source read, advance the source, or confirm a destination.

For a deliberate stop after one attempt, pass `--max-attempts 1`. Inspect
the target and continue with `rflow resume-linked consumer.py --db
consumer.sqlite --artifact-root "$PWD/consumer-cas"`. The target uses the
retained exact input and does not need the original source workspace or
declaration. Missing target bytes refuse dispatch. After an uncertain run,
inspect the existing target; an absent response does not authorize repeating
an attempted task.

## Assess one exact capture landing's recency

Use the same revision, commit and materialization pins for a stock Linux SQLite
capture. Explicitly choose the evaluation clock cut and a positive maximum age:

```sh
rflow capture freshness ./orders-capture orders --revision "$revision" \
  --commit "$commit" --materialization "$materialization" \
  --at-ms "$evaluation_unix_ms" --max-age-ms 3600000
```

The `native_materialization_recency` basis is the SQLite store clock sample
recorded during successful acceptance of that nonempty capture. The JSON retains
the requested clock cut and policy, `fresh_until_ms` (sample plus maximum age),
and exact evidence including the original receipt and `accepted_ms`. The clock
values are decimal strings in Unix milliseconds; `max_age_ms` is a duration in
milliseconds. A cut before the sample yields `unknown`; the sample through the
instant before `fresh_until_ms` yields `fresh`; the deadline or later yields
`stale`. The deadline is the next transition for a fresh assessment. Missing or
crossed evidence, a completed-empty receipt, and an unrepresentable deadline
refuse without a report.

A later empty poll, replay, export, or read cannot change that sample. The query
does not open the source or CAS. It also works on a supported inactive copy under
the original incarnation, before activation. It makes no statement about
source-event time, completeness, artifact availability, clock health, or
current readiness.

## Assess one owner-attested event-time prefix

A fresh Linux SQLite capture directory can accept the first nonempty
`timestamped-sample-orders-v1` window from an owner who can attest that the
source is complete before a stated event-time boundary. The local capture
operator is trusted to obtain the source and policy pins from their respective
owners. The files must be regular and owner-private. SHA-256 checks bind those
exact bytes; they do not authenticate an upstream service or provide distinct
OS credentials for the two owners.

Prepare three canonical UTF-8 JSON files (sorted keys, no extra whitespace,
up to 4096 bytes each). The integers in these files are whole Unix seconds,
except `seq`, `sealed_through` and `cut`, which are all `1`:

| File | Fields |
| --- | --- |
| Snapshot | `stream: "timestamped-sample-orders-v1"`, `sealed_through: 1`, `row` with `seq: 1`, `order` and `event_at` |
| Source attestation | `kind: "fixture-owner-event-time-prefix-unix-seconds-v1"`, `coordinate`, `snapshot` (the exact snapshot digest), `cut: 1`, `observed_at`, `complete_before` |
| Policy | `format: "rustflow.native-pinned-prefix-unix-seconds.v1"`, `deployment` (`namespace` and `incarnation` returned by `capture init`), `producer` (`run`, `revision`, `task`), `coordinate`, `binding`, `snapshot`, `observed_at`, `required_before`, `expires_at`, `evaluated_at` |

For the policy producer, use run `local-preview-inbox-capture-v1`, task
`poll-attested`, and revision `sha256:` plus the SHA-256 of the UTF-8 bytes
`rustflow/empty-capture-contract/v1\0timestamped-sample-orders-v1\0` followed by
the ASCII digit `0`. `\0` denotes a NUL byte. The coordinate is
`asset_coordinate:sha256:` plus the SHA-256 of
`local-preview-inbox-capture-v1\0landing\0timestamped-sample-orders-v1`; the
binding is `asset_binding:sha256:` plus the SHA-256 of
`local-preview-inbox-capture-v1`. Use `sha256:<hex>` for file pins.

The source owner chooses `complete_before` from its knowledge of the closed
source window. The single row's `event_at` must be strictly earlier, and
`complete_before` cannot exceed `observed_at`. The policy owner pins the target,
source, observation, required exclusive prefix, exclusive expiry and evaluation
second independently. For example:

```sh
rflow capture poll ./timestamped-capture timestamped-sample-orders-v1 \
  --expect-revision 0 --after 0 --through 1 \
  --snapshot "$snapshot" --snapshot-sha256 "$snapshot_pin" \
  --source-attestation "$attestation" --attestation-sha256 "$attestation_pin" \
  --event-time-policy "$policy" --policy-sha256 "$policy_pin"

rflow capture freshness ./timestamped-capture timestamped-sample-orders-v1 \
  --revision 1 --commit "$commit" --materialization "$materialization" \
  --at-unix-seconds "$evaluated_at"
```

The second command reopens the exact accepted capture and both retained holds
with RustFlow stopped. The report shows the fixed cut, original receipt and
materialization/Result, closure commitment, both owner pins and time bounds.
An observable, unexpired prefix reaching the required bound returns `FRESH`;
an observable short prefix returns `SHORT`. At or after expiry it returns
`EXPIRED` if the testimony was observed before expiry. Testimony outside the
evaluation window returns `UNKNOWN`. Select the evaluation second in the
accepted policy; supplying a different second refuses. A nonempty
capture without an attachment has no source testimony and returns `UNKNOWN`.
An empty or crossed capture, or missing or damaged held evidence, refuses.
Capture acceptance time, row maximum, and sequence seals do not supply a prefix.

The operator keeps the immutable `event-time-source` and `event-time-policy`
holds in the capture directory. They are excluded from reservation release,
archive acknowledgement and artifact cleanup. Original input files and
landing CAS are unnecessary for this read. Repeating the exact poll after
a lost reply returns its original receipt using the exact pins alone; it
does not open input files, renew testimony or recreate lost holds. There is
no post-accept attachment or hold release.
The regular `--at-ms`/`--max-age-ms` query remains available for acceptance
recency. This is a manual first-window route for this bounded source.

### Publish the original attested assessment for stopped catalog inspection

Use the active capture deployment and its original immutable holds to export.
Enroll its `native.sqlite` in a [managed local history scope](local-history.md#export-retained-sqlite-history).
Archive the first attested acceptance on its own, before accepting later polls:

```sh
rflow history export-next "$history_profile" --limit 1 --run local-preview-inbox-capture-v1
```

Use that acknowledged manifest's `batch_id` as the single `batches` entry in
the managed request. Set `run` to `local-preview-inbox-capture-v1` and `assets`
to `[]`, supply a new `generation` and the normal `expected` predecessor pin
(or `null` for the first publication). The selected ACK batch must contain
only the original acceptance.

Create an absolute owner-private pins file containing exactly `source`
(`"timestamped-sample-orders-v1"`), integer `revision` (`1`), `commit`,
`materialization`, and integer `evaluated_at` (the policy's Unix second).
Use the commit and materialization from the original poll receipt:

```sh
rflow catalog publish-managed "$history_profile" "$generation_request" \
  --attested-capture-pins "$capture_pins"
```

Publication reopens the accepted receipt and verifies the original retained
snapshot, attestation and policy with the same proof as `rflow capture
freshness`. The original input files and landing CAS may be offline at export.
Crossed pins or missing or corrupt retained holds refuse a new publication
without changing the served head. An already completed publication can
acknowledge its exact retained request without reassessing the holds.

Serve the published files on static HTTP and open the capture run under
**Runs**. The browser needs no database, source, holds, CAS, or RustFlow
process. It shows the original landing and receipt, the owner's observation
and exclusive prefix bound, and the assessment at the policy-pinned second.
The original native acceptance clock sample appears separately; recency is
not evaluated in this view. There are no actual-read, version-check,
consumption, or activation claims. Managed publication uses the active
deployment; the passive copy below continues to support `rflow capture
freshness` under the original incarnation.

### Copy the attested capture for stopped inspection

The first attested landing and any settled completed-empty successors of that
source can be copied for passive inspection. Stop the capture owner and fence
the source using its original incarnation. Prepare a fresh `0700` target
directory under a trusted parent. Provision independent, byte-exact copies of
`cas`, `event-time-source`, and `event-time-policy` under that directory, with
the original workspace namespace and private modes. Do not hard-link the
objects. Use the trusted source or its retained backup; original exports and
policy input files are unnecessary.

```sh
rflow recovery-status --db "$workspace/native.sqlite"
rflow recovery-deactivate --db "$workspace/native.sqlite" --expect-incarnation "$old"
rflow recovery-copy --db "$workspace/native.sqlite" --expect-incarnation "$old" \
  --target-db "$restored/native.sqlite" --artifact-root "$restored/cas"
rflow recovery-validate --db "$restored/native.sqlite" --expect-incarnation "$old" \
  --artifact-root "$restored/cas"
rflow capture freshness "$restored" timestamped-sample-orders-v1 \
  --revision 1 --commit "$commit" --materialization "$materialization" \
  --at-unix-seconds "$evaluated_at"
```

Copy verifies and syncs the target snapshot, attestation, policy, and landing
bytes before publishing the inactive database. Only the database is copied by
the command. Missing, corrupt, or crossed evidence refuses before publication;
the source's artifact roots cannot substitute for the target's. Validation
rechecks the same proof. Stopped inspection reports the original receipt,
incarnation, cut, and verdict. The copy cannot be activated, accept work,
or release either hold. Unsettled capture, unrelated invocations and mixed
scheduled history are outside this copy route.

To export the validated inactive copy, keep its two private holds and a trusted
retained archive directory containing the original singleton ACK's manifest
and exact Parquet file. Use the same attested pins file as for the active
export. Prepare a separate, existing dedicated static directory with no
managed history enrollment:

```sh
rflow catalog export-sqlite "$restored/native.sqlite" "$static_dir" \
  local-preview-inbox-capture-v1 \
  --inactive-attested-capture "$namespace" "$old" "$retained_archive" "$batch_id" \
  --attested-capture-pins "$capture_pins"
```

The export verifies the explicit inactive deployment, settled attested history,
original receipt and SQL ACK from one read-only SQLite snapshot. It checks both
copy-local holds and the exact archived bytes. The original database, original
input files and landing CAS may be offline at export; retain the archive inputs
until export completes. The selected file's inactive identity does not certify
how the file was created: use the target from `recovery-copy` and
`recovery-validate`. This metadata-only export grants no activation,
acknowledgement, or archive retention authority.

Use the same static browser to open the run with the copy database, holds and
archive offline. The run labels the source as inactive and retains the original
assessment and separate acceptance clock. A crossed selection or missing or
corrupt proof leaves the previously served catalog head in place.

The Linux preview creates a new owner-private directory with `native.sqlite`
and `cas/` under a trusted parent on persistent local storage. Each directory
has an independent workspace identity. Keep the
directory and SQLite sidecars together across processes. Use a fresh path
for `init`; it never adopts an existing directory.
