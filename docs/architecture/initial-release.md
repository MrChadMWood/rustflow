# Adopted initial-release scope

**Authority: user adoption of RustFlow Plan Review r3.2, 29 November 2026.**
This replaces conflicting and additive earlier project requirements. It is a
scope correction before the first release, not a compatibility or migration
program. M0's documentation/authority correction is completed by this update;
normal implementation resumes with the M1 foundation.

The **initial release** in the adopted scope is the **initial beta**. The
Alpha Preview is the current development stage; alpha validation does not
qualify the beta scope.

## Authority and reading order

1. The user's current instructions, including no backward compatibility or
   migration documentation for the initial release.
2. This adoption and the current r3.2 [plan](r3.2/REVISED-PLAN.md),
   [protocols](r3.2/PROTOCOLS.md), [worked case](r3.2/WORKFLOW-CASE-STUDY.md), and
   [worker policy](r3.2/WORKER-PLACEMENT.md).
3. [Semantic detail](r3.2/SEMANTIC-DETAILS.md) and
   [OpenLineage detail](r3.2/OPENLINEAGE-TRANSFORMS.md), read under their current
   revision notes and the four documents above. The 142-row concept inventory is
   a semantic coverage map, not a requirement to clone every framework API.
4. Current ADRs and development catalogs implement that scope. They may choose
   engineering details but cannot silently add or remove product requirements.

The source packet is unchanged, including its manifest and historical material.
“Proposed” in that packet no longer means adoption is pending. Statements about
the reviewed implementation remain statements about that snapshot. Research,
source evidence, old packet revisions and acceptance scenarios are not runtime
test results. The original section heading “migration sequence” now names the
development sequence; it does not impose upgrade support.

The initial-release instruction explicitly removes the format-migration-horizon
clause from plan §14 journey I and any inherited old-reader or backward-format
qualification. **Inactive restore, reference integrity, new deployment
incarnations and preservation of fencing/admission history remain required.**
No migration guide, historical-reader program, compatibility shim or preservation
of superseded APIs is required. A version marker and clear refusal of unsupported
data remain useful correctness boundaries, not a promise of upgrade support.

## Product scope

- Tasks are the only execution unit. DAGs, task groups, sensors, schedules,
  checks, mappings, user-written maintenance and integration work use the same
  native engine; RustFlow's own housekeeping runs as engine maintenance jobs
  under the same authority.
  Assets/partitions express data identity, selection, evidence and lineage.
- Ordinary return values, including `False` and `None`, mean execution success
  unless the author selects another completion contract. Task success,
  completed-empty coverage, materialization, data change, checks and confirmed
  consumption are distinct. Routine IDs and native acceptance are automatic;
  ordinary work needs no publication ceremony or mandatory business check.
- SQLite serves local execution and multiple workers on one host. PostgreSQL
  serves shared persistent coordination. Common atomic commands and per-task
  claims replace the run-wide owner lock. No database transaction spans user code.
- Local files/S3 store immutable artifacts; indexed SQL serves current state and
  point reads; batched Parquet and exact manifests serve suitable history.
  S3-only coordination and internal Iceberg are outside this target.
- Workers declare compatible tasks and capabilities. Named task groups are
  first-class selectors with versioned expansion, exclusions and conflict rules.
  Basic group eligibility is M1/M2. Soft affinity and optional stable task-domain
  ownership preserve hard eligibility and task authority; ownership optimization
  is M6. There is no worker-to-asset routing or worker asset-ownership layer.
- Ordinary supported environments, packaging, CLI/SDK commands, durable retries,
  scoped resume/reconcile/cancel, selection, checkpoints and remote reattachment
  are required. Stronger reproducibility is optional. No custom interpreter,
  SQLite build or single filesystem is the definition of supported operation.
- Preserve rich data-platform semantics: independent per-input/output bindings,
  versioned partitions/mappings, multi-assets, resources/I/O, checks, sensors,
  schedules, bounded backfills, schemas, ordered work and evidence-based gates.
  Sparse batches can feed an unpartitioned target. Capture checkpoints and
  destination-confirmed consumption have separate atomic boundaries.
- Protected operations retain admission history and nonexpiring recovery holds.
  New runs, regrouping, definition edits, worker reassignment and lease expiry
  cannot manufacture repeat permission. Operator resolution is a normal CLI/SDK
  action with recorded effects. Unrelated safe work continues.
- Standard OpenLineage storage replay preserves origin/raw facets without
  native execution authority. Declared, execution and observed lineage remain
  distinct. A coherent static asset/run catalog works with RustFlow stopped.
  dbt/dlt/SQLMesh and other tools normally run as ordinary tasks/packages.

The absence of worker asset ownership does not remove the plan's native
overlapping-output admission and resource-generation checks. Those protect
concurrent producers and uncertain effects; they are not worker assignment.
Native fencing also does not guarantee exactly-once arbitrary external effects.

## Initial-release Python object passing

An ordinary Python task can return a supported object and a downstream task
receives the reconstructed value as an ordinary argument, including after a
restart or on a separately provisioned compatible worker. No task-body
serialization, artifact handle, filename or asset declaration is required.
Support structured values, Python-specific containers and importable custom
classes, representative NumPy and pandas/Polars values, and ordinary packaged
custom codecs. Document what each codec preserves, including numeric precision,
container type, and array/table dtype, schema, index, null and timezone
metadata. Reject unsupported values rather than silently changing their type or
falling back to another codec. Live handles and arbitrary Python stacks are not
portable values; resources are instantiated in the worker, and explicit
checkpoints retain their separate progress contract.

RustFlow retains an immutable, versioned output contract alongside exact native
receipt and byte identity. It resolves the same decoder and compatibility
requirements in dependency binding, retry, resume, selected rerun and checkpoint
re-entry. Ordinary scalar, structured and custom results use the same input
resolution, scheduling, placement, acceptance and recovery semantics. Small
inline values and external artifacts are representations, not separate execution
routes. Retire superseded preview handling as the shared implementation replaces
it, preserving the existing integrity guarantees. Use bounded control messages
and a separately bounded managed artifact
stream; encode and verify durable bytes before native acceptance. Required
outputs commit atomically. Exact replay compares retained metadata without
repeating I/O or codec work. Known loading, encoding and storage failures are
distinct from uncertain dispatch or acceptance, and do not authorize automatic
repetition of an effectful body. Passive operations never load object payloads,
import project code or require scientific dependencies.

Pickle and custom codecs are explicit trusted execution policies, not implied by
byte integrity. Importable project code and compatible packages use ordinary
environments, not exact host/interpreter paths. Explain and enforce decoder,
execution and storage-access compatibility before dispatch when known, and
report load failures without running the consumer body. The shared installed
journey uses PostgreSQL and reachable versioned storage, including S3, with
workers that cannot read the producer's private filesystem. Same-host tests
are incremental evidence only. Python 3.11 and PostgreSQL 16 are target floors;
record separately the versions and isolation actually qualified.

Python and YAML lower codec choices to the same model. Named outputs, resource
and asset I/O use that model without treating an ordinary object as asset
coverage. R32-M2-02 owns ordinary handoff, independently of the full asset
milestone. R32-M2-01 owns environments and shared access, R32-M3-02 exact reuse,
R32-M4-02 named outputs/resources/asset I/O, and R32-M6-02 integrated release
evidence. Existing native artifact qualification is foundational, not installed
object-passing evidence.

## Removed and changed scope

The old LF-T/LF-DX catalog, Q-case program, original-profile campaigns and held
proposal exit matrices no longer define release obligations. Retire their
requirements for exact interpreter trees, exact btrfs/host admission, a singleton
run writer, universal separate publication, private-only lineage, loopback-only
inspection, backward readers and migrations. The old universal numeric resource
profiles are not new performance targets. Preserve useful boundedness tests and
measure the actual r3.2 workloads with equal durability.

Existing candidate mechanisms may remain in source until their owning R32 task
replaces them. This is implementation debt, not an exception to the target.
Retain meaningful tests for immutability, atomicity, malformed inputs, secrets,
deadlines, reachability, stale claims and external uncertainty. Change tests whose
expected refusal merely enforces a withdrawn restriction as that behavior changes.
Historical PASS/DONE results are not inherited product completion.

## Portable microbatch processing and reproducible failure testing (2 December 2026)

This clarification is additive to the authorized 1 December 2026 Python-object
requirement and its existing owners and delivery order. It describes required
initial-release behavior, not implemented support or a test result. Keep the
imported r3.2 packet unchanged.

Support ordinary, unmodified dependencies and external systems, retaining the
Python 3.11+ and PostgreSQL 16+ support direction. Separate required correctness
capabilities, optional accelerators and actually tested versions/configurations.
Development locks and benchmark fixtures do not impose exact runtime versions.
Do not require a private interpreter/database fork, mandatory database extension
or another distributed service merely to obtain the optimized path.

Microbatch processing is repeated finite work through the ordinary task
lifecycle. Keep arbitrary supported Python values, variable task durations and
useful graph/payload sizes; document finite resource policies and diagnostics.
Fixed-size events, scalar-only returns, tiny preview caps, uniform task durations
or compulsory manual serialization/splitting must not define the benchmarkable
product. The object requirement owns the general codec, module, dependency and
managed payload contract. Ordinary tasks, capture, consumers, assets, checks,
user-written maintenance, backfills and integrations use one native lifecycle, with suitable
adapters and codecs rather than another scheduler, retry store or result engine.

Separate task/attempt deadlines, renewable claim leases, transport exchanges and
artifact-I/O budgets. Reuse native renewal and fencing for variable-duration
execution, encoding and staging. A fixed coordination lease or exchange must not
silently become the maximum task duration; restart must not reset an absolute
deadline. Failed renewal, cancellation or loss of a runner does not prove that
external effects stopped. Keep fresh task processes available and describe their
actual controls; process separation and process-group cleanup are not a security
sandbox or universal physical-stop guarantee.

Keep trigger evaluation progress, durable source capture and confirmed consumer
progress distinct. Evaluators durably identify occurrences/requests; capture
atomically accepts its cursor revision, exact immutable references or explicit
completed-empty evidence, schema evidence and completion; consumers account for
exact accepted inputs at a fixed cut under their selected destination/effect
contract. Empty polls preserve backlog. Confirmed no-op consumption need not
imply materialization or data change. Ordinary success gains no universal
external-receipt requirement. Logical source/application identities survive
restart and regrouping; request groups and page tokens do not define them.

Use atomic predecessor-evidence checks and applicable scope reservations for the
promised ordering stage, including cross-run history. Preserve strict per-unit
acceptance versus an explicitly declared grouped internal-order contract.
Unresolved protected work blocks its required scope while independent eligible
work continues. Bound outstanding requests, task slots, bytes, connections and
staging; reserve progress for renewal/cancellation/control work and maintain
useful fairness among microbatches, regular tasks, maintenance and backfills.
Basic operation does not depend on optional task-domain ownership or affinity.
External timers and optional loops may wake ordinary evaluators; all-off systems
make no scheduling progress until something wakes them.

Choose portable optimizations from measurements of equivalent real workloads at
equal durability. Preserve each task's invocation, attempt/fence, result and retry
authority when grouping physical I/O or metadata. Encode once before choosing
managed inline/external placement; keep bulk bytes separate from bounded control
messages. Cache verified immutable encoded bytes rather than shared mutable
decoded objects or current authority. Wake notifications are optional hints over
durable state; recover lost/reconnect/startup hints and time-based eligibility
without requiring a new notification. Do not infer or fuse arbitrary Python task
semantics or weaken durability to improve a benchmark.

Add reproducible failures incrementally around production decisions and existing
command/artifact ports. Distinguish known commit, known abort and unknown outcome;
an absent receipt alone does not authorize another logical attempt while the
original transaction can still commit. Retain exact prepared completion envelopes
for identity-preserving resolution, including grouped metadata failure. SQL
atomically publishes required result metadata/references and applicable outbox
records; file/S3 creation remains outside it. Unaccepted or uncertain bytes are
subject to reachability, in-flight and retention rules, not immediate deletion
because a reply was lost. Pair deterministic decision scenarios with real
SQLite/PostgreSQL barrier-controlled races and installed Python/process/storage
journeys. Simulated time or adapters do not qualify real backend behavior or
performance. No general simulator is a prerequisite for useful current work.

Preserve the object owners: M2-02 ordinary returns/arguments, M2-01 packaging,
environments and reachable storage, M3-02 retained reuse, M4-02 resources/named
outputs/asset I/O, and M6-02 integrated evidence. Build on the qualified local SQLite structured/custom handoff. Keep installed
shared object handoff, durable reuse and the common contract the next substantial
object outcome; finish remaining compositions through their owners without
waiting for all M4 work. M3-03 owns continuation/cancellation/deadline
recovery, M4-03 capture/consumption, M4-04 ordered admission and M4-05 automation;
native owners participate where their command semantics change. Keep demonstrated
G2/M1-03 credit unless a concrete regression appears. Extend existing exits and
acceptance cases, preserve the live ledger and frozen verification cuts, and add
no milestone, approval program or implementation/test-pass credit from this text.

## Project configuration, data lifecycle and worker roles (24 December 2026)

User decision, adopting `evidence/development/r32-project-config-research/REPORT.md`.

A RustFlow project is a directory with one project file that names where flows
and configuration live. `project plan` computes the difference between the
project and one backend and prints every value it would set, including
defaults, each marked explicit, defaulted or derived with its source.
`project apply` applies exactly one saved plan in one transaction and refuses a
plan computed against an earlier backend state. The backend is the only record
of applied state; there is no separate state file. A flow missing from the
project produces a warning unless pruning is requested; a pruned flow is
retired, and its unfinished runs, holds and admission history are preserved.

Users choose what RustFlow generates beyond the records execution requires.
Nothing is written to a lineage, catalog, contract or history destination until
that destination is declared.

Retention policies remove records and bytes by age or count, per data class.
Nothing is removed while an unfinished run, an open hold, a retained run, a
pending consumer, a pending export or a pin still references it. Admission
history, fencing generations and deployment incarnations are never removed by
policy. A removed run leaves a tombstone, and its run identifier is not
reusable. When an archive destination is declared, a record is exported before
it is removed.

RustFlow's own housekeeping (retention, history export, lineage emission,
catalog and contract generation) is engine maintenance: claimable jobs under
the same leases, fences, eligibility and one authority as tasks, performed by
any worker whose role allows it, in bounded batches. It is not a second
scheduler and needs no resident process. Maintenance a user writes remains an
ordinary task. Workers hold every role by default.

User decision of 25 December 2026: a run never applies the project file on its
own, on any backend. A run on a target that has not applied the project as it
is fails and names the apply to perform first; an opt-in flag on the run
applies it as part of the run, with every check of an apply, and never prunes
or takes ownership.

## Distributions and the opt-in web UI (25 December 2026)

User decision, adopting section 7 of
`evidence/development/r32-packaging-research/REPORT.md` with the names below.

The distribution, command and import package are all `rflow`: one
`py3-none-<platform>` wheel per platform holds the SDK, the CLI and the one
native engine, with OpenLineage, PostgreSQL, S3 and the worker. The catalog's
web app and single-run reader are the separate pure-Python `rflow-ui`
distribution (`py3-none-any`), with a SHA-256 manifest of its files and their
third-party notices. `rflow` provides the extras `ui` and `all`, each pinning
`rflow-ui` to its exact version; `rflow-ui` requires that exact `rflow`; both
share one version and one `Requires-Python`. The console finds `rflow_ui` by
module name (no entry points), refuses a catalog export when its version
differs from the core (other commands, including workers, never read it),
and names its directory to the engine, which embeds no web files and verifies
every file against the manifest. Without `rflow-ui` a catalog export writes its
data only and names `pip install "rflow[ui]"`. There are no other extras, no
engine variants and no aliases; `rflow-live` and `rflow-openlineage` are
reserved names only. A native capability gets its own distribution only under
the rule in [choose what to install](../get-started/choose-what-to-install.md).

Acceptance cases:

- PK01-1 core only: `rflow` installed alone runs the first tutorial; a catalog
  export writes data and no browser files, prints the documented message, and
  `pip check` is clean.
- PK01-2 exact extras: the extras resolve offline from exactly the cut's two
  wheels at one version, and a `rflow-ui` of another version is refused by pip
  and, when forced, by every catalog export at run time while other commands
  run; a changed web file is
  refused by the engine.

## Development control

The maintained `contracts/work-items.json` and `contracts/acceptance.json` name
the current deliverables and cases. No old catalog is an inherited live contract.
The catalogs are self-contained and do not track assignments or progress.

Old decision trees, diaries and source-specific procedures are non-authoritative
reference material. Exact original documents/catalogs are retained in
`docs/history/pre-r3.2-reference.zip`. Some original pages are kept byte-for-byte
because schema provenance or embedded fixtures hash them; their role is recorded
in `docs/authority-map.json`. Their old normative wording cannot restore a retired
requirement. Public docs/search use an explicit current allowlist.

At each implementation boundary, demonstrate the relevant user journey and
failure cases, update the owning docs/tests, and report actual source and limits.
No new approval ceremony, repeated restructuring phase or evidence bureaucracy is
introduced. M1–M6 are dependency milestones, not a requirement to serialize all work.
