> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# One local source-prefix grant (LF-DX021 candidate)

This is an opt-in local candidate, not task or release qualification. It adds
neither a required check nor a persistent health value. Default initialization,
`asset completeness`, ordinary Results and the observation projection retain
their existing meanings.

The workspace format is standalone: the exact default contract set plus the
freshness capability and grant. Both initialization and cold format admission
refuse combinations with other optional capabilities (including bound plans,
semantic module identity/layout, observation replay, monthly windows and V3
output-schema checks). This does not change those capabilities in non-freshness
workspaces. The candidate JSON schema is partial: tuple cells constrain the tag,
while native admission validates the corresponding typed contents and bounds.

## Operator and producer

Use the normal prepared Python workflow. Obtain the exact code snapshot ID
from `run`/`inspect` (`definition_ref.source_id`) and the producer binding ID from
`asset capture` in a disposable discovery workspace. Verify the intended source,
environment, definition and slot before authorizing them. A producer binding ID
covers the exact Definition, environment, deployment scope and output mapping;
the grant also names the particular task path and output name. The discovery
execution does not qualify as testimony for any other workspace.

Create a separate operator-controlled JSON grant (see
[`local-event-time-freshness-v1.schema.json`](../../schemas/local-event-time-freshness-v1.schema.json))
with the exact asset coordinate (asset key, deployment scope, partition-space
revision, typed tuple), those producer pins, the intended public *source command
intent* for the actual production, and the SHA-256 of the immutable data snapshot.
Select `PINNED_SOURCE_PREFIX_V1`, one absolute `required_complete_before` boundary
and one absolute `expires_at`. Pass the reviewed grant explicitly to
`flow init --workspace WORKSPACE --profile PROFILE --candidate-profile --intent INIT --event-time-freshness-grant GRANT.json --json`.
This uses the existing local workspace initializer authority, not a project trust
flag or a new access-control mechanism. Grant data is bounded to 1536 canonical
bytes. Do not include secrets.

The manifest and initialization fact bind the grant to the new workspace and
incarnation at sequence 1, before any producer. The reader authenticates the
genesis fact's workspace entity and generation-1 stamp, and compares its body
workspace and incarnation to the opened workspace. There is no grant update command;
initialization cannot change a populated workspace's grant, and an older reader
does not understand this manifest. The freshness assessment joins the grant's
source intent to the authenticated source-intention fact and matches the actual
completion's workflow and construction commands. It authenticates the selected
task admission and exact retained Python capture, validates the prepared package
from those bytes, and requires the ordinary Python executor rather than a provider
driver. A loose Python source can still run and be accepted but does not qualify
for freshness, even when it supplies a matching marker. The read also checks the
exact accepted coordinate, producer binding, slot and attempt. Equal Result bytes from another
invocation do not transport the grant. The native application owner is trusted;
this does not protect against an operator running a different native binary or
code already trusted to alter the workspace outside the supported commands.

In the named output, the approved Python producer returns ordinary JSON. For
example, after verifying the immutable local source snapshot and parsing its
affirmative completeness declaration:

```python
return {
    "rows": snapshot["rows"],  # [] is a valid data partition
    "event_time_completeness": {
        "kind": "SOURCE_PREFIX_COMPLETE_V1",
        "source_snapshot_id": snapshot_sha256,
        "coordinate_id": exact_asset_coordinate_id,
        "observed_at": snapshot["observed_at"],
        "complete_before": snapshot["complete_before"],
    },
}
```

The claim means: in this immutable source snapshot, for this coordinate, the
authorized producer attests to all expected source events with event time
strictly less than `complete_before`. It is producer testimony, not independent
proof of upstream behavior. Do not infer it from maximum row event time, execution
success, observation replay, external reference timestamps, or an empty result.
Run once with the selected source intent; capture and explicitly accept with the
normal publication commands. No assertion or freshness outcome affects acceptance.

## Passive assessment

`flow asset freshness READ.json --workspace WORKSPACE --profile PROFILE --candidate-profile --json`
takes the existing completeness request nested as `coverage`, zero-based
`member_index` of that exact space, and integer `evaluated_at`. All clocks are
non-negative whole Unix seconds through `9999-12-31T23:59:59Z`. The evaluation
clock is against the testimony, not a historical wall-clock selection of the store.
Read the existing coverage, then the per-member status:

- `UNKNOWN`: no compatible testimony, including missing accepted member,
  missing grant/marker, mismatched source/producer/coordinate/invocation, or a
  claim not observable by `evaluated_at`. `observed_at` is inclusive; a claim
  observed at or after expiry cannot support freshness. A malformed marker
  cannot change acceptance and is reported as `UNKNOWN` with a reason.
- `SHORT`: authorized and unexpired, but `complete_before` is below the pinned
  boundary. Equality at the exclusive boundary is sufficient.
- `FRESH`: authorized, observable, unexpired, and reaching the pinned
  boundary. This is a fixed-horizon assessment, not a rolling SLA.
- `EXPIRED`: otherwise qualified testimony evaluated at or after `expires_at`;
  `reaches_horizon` still shows whether it satisfied the fixed boundary.

For `SHORT`, `FRESH`, and `EXPIRED`, `observation_lag_seconds` is the requested
evaluation time minus the authorized testimony's `observed_at`. It measures the
age of that observation, not event-time lag or an independently verified source
delay. Unknown testimony has no reported lag; in particular, an observation
after the evaluation time is not treated as a zero-lag observation.
This additive candidate response extension precedes the command grammar's
public freeze; it does not claim that existing clients accept it. A legacy reader
that enforces a closed freshness object may reject the additional field even
though the version-1 command envelope leaves `data` unconstrained. No exact
prior freshness-response client has been qualified for this extension.

The operation authenticates accepted coverage before interpreting any marker;
integrity and resource refusals propagate. Historical acceptance is selected
explicitly, not inferred from the latest run. Availability is not separately
assessed and refresh is not selected by this command. Use `flow inspect` with an
explicit source intent to examine a selected refresh, independently of this
read. Inactive restores do not assess a grant. No provider, second scheduler,
historical wall-clock cut lookup or rolling multi-source policy is introduced.

## R32-M4-02: ordinary SQLite point-read fixture

The workspace candidate above and the ordinary native SQLite task store have
different evidence contracts. `catalog check-sqlite` takes an exact subject
commit and materialization ID plus an explicit evaluation commit. It reads
immutable accepted bundle metadata and filters retained checks by the full
materialization/result subject. It exposes neither an authorized source-prefix
watermark nor a pinned policy. A PASS is a quality verdict only; native
acceptance and catalog observation time are not source event time.

The private `native_point_freshness_needs_bound_source_testimony_even_with_pass`
fixture accepts a standalone materialization through a real native SQLite
claim, local CAS verification and fenced completion. The checked evaluator
commits an unmodified PASS about that exact version. The read-only fixture uses
the same exact store primitives as the catalog point read and the fixed-horizon
decision above. Testimony comes separately from a fixture producer reading an
explicit declaration in an immutable source snapshot; the independent policy
pins its digest, deployment, producer and output. The fixture joins the
testimony to the accepted completion and full materialization/result subject.
This in-memory handoff is trusted fixture input, not a native record.

At explicit Unix second 110 the declaration observed at 110 and complete
strictly before 100 reaches the required boundary of 100 (`FRESH`). A
requirement of 101 is `SHORT`; second 120 is `EXPIRED`, even when the horizon
was reached. A future observation, wrong source/version, missing testimony
with PASS, and a freshly observed acceptance alone all produce `UNKNOWN`.
After an equal-byte successor on the same coordinate and binding, the old
point still returns its original check and assessment at the same evaluation
clock. The new point cannot borrow either. Reopen uses neither the writer nor
the CAS; this does not attest to current artifact availability.

**Missing retained input:** to enable this for native reads, retain an
authenticated source-prefix observation (source snapshot ID, coordinate,
inclusive observation second and exclusive complete-before second) bound to
the exact accepted producer fence, subject commit, materialization and result.
Authorize the observation against an independently retained policy revision
covering the producer/output and source plus the horizon, expiry, clock and
prefix semantics. Retain or explicitly pin that policy revision and the
evaluation second with any reproducible assessment. The point reader must
authenticate both operands rather than accepting loose task metadata or
fetching a current policy by name. Missing or inapplicable evidence stays
`UNKNOWN`; no verdict, readiness, repair or acceptance changes. This fixture
does not decide how either operand is stored, add a format or public API, or
demonstrate installed support.
