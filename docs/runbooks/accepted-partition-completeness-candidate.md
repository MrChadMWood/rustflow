> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native accepted partition coverage — LF-DX008 development

This read-only assessment answers one exact question: does the selected accepted
publication contain a verified binding for every explicit tuple in the expected
space revision for this asset/scope? It is not source-event completeness, freshness,
availability, check PASS, publication permission or a scheduling certificate.

## Accepted data, not successful or captured work

Use the ordinary native workflow, capture, check, explicit publication-policy and
acceptance routes. Publication2 admits partition coordinates only after central
registered sparse membership/type/retirement validation. Producer eligibility,
check roles, full policy-member coverage, Result/materialization provenance and
acceptance CAS remain mandatory. A policy declaration/activation is not data evidence.

Supply the exact accepted data event, not a candidate or “latest” selector:

```json
{
  "expected_space_revision_id": "partition_space:sha256:<expected-revision>",
  "asset_key_id": "asset_key:sha256:<asset>",
  "scope": {"name": ["local"], "account_scope": "local", "resource_scope": "local"},
  "acceptance_event_id": "acceptance:r128:<exact-accepted-data-event>"
}
```

```sh
rflow asset completeness request.json --workspace workspace \
  --profile profiles/candidates/prepared-python-linux.json --candidate-profile --json
```

The expected space and full typed membership are authenticated at the current
snapshot cut. The selected acceptance ancestry, FULL root/policy and all bindings/
materializations/native JSON Results are authenticated at the acceptance's cut before
filtering. New expected membership may be born after the older evidence snapshot.
Missing references/corrupt proof error; they do not become healthy empty coverage.

## Exact revision semantics

The response dimension is EXPECTED_MEMBERSHIP_COVERAGE. COMPLETE means every expected
tuple has an exact SpaceID/asset/scope binding in that accepted root. INCOMPLETE lists
missing_member_indices. Matching values or equal Results in another revision do not
count; other_revision_bindings explains their presence without assuming an older/newer
ordering. Unpartitioned bindings and other scopes/keys cannot cover partition tuples.

When v2 adds a tenant, v1 evidence cannot complete v2—even unchanged v1 tuples lack
v2 revision evidence. Explicitly publish valid v2 materializations under the operator's
v2 policy, including required checks and removals. The v1 assessment remains reproducible
from its original immutable space/event inputs after later work and source removal.

An empty expected space reports COMPLETE/EMPTY_EXPECTED_MEMBERSHIP with count0 only
after authenticating the selected accepted evidence. It does not claim an empty data
Result or quality PASS. Freshness stays NOT_EVALUATED; native_checks remains NOT_RUN
and this read operation does not publish anything.

The versioned assessment_id fingerprints workspace/incarnation, expected space,
asset/scope, exact acceptance/root and derivation kind. It excludes incidental read
cut/wall clock. It is not a registered observation, reusable certificate or authorization:
future consumers must rederive native coverage from the immutable inputs.

## Inspect one member's observed consumers

For a bounded repair investigation, put the coverage request above under
`coverage` and add a zero-based `member_index` in the expected revision:

```json
{"coverage": {"expected_space_revision_id": "partition_space:sha256:<expected-revision>",
  "asset_key_id": "asset_key:sha256:<asset>",
  "scope": {"name": ["local"], "account_scope": "local", "resource_scope": "local"},
  "acceptance_event_id": "acceptance:r128:<exact-accepted-data-event>"}, "member_index": 0}
```

```sh
rflow asset repair-evidence member.json --workspace workspace \
  --profile profiles/candidates/prepared-python-linux.json --candidate-profile --json
```

For an accepted member, this composes the accepted coverage and its direct
observed registered-materialization consumers at one snapshot read cut and under
one operation budget. The acceptance evidence cut may be older: consumers can be
registered after acceptance. For a missing member, impact is null. Errors and
resource limits refuse the whole assessment rather than return partial impact.
The final emitted JSON envelope (or text-mode response), including its trailing
newline, must fit the loaded profile's `query_bytes`; refusal emits no partial
success. This is separate from the store's inherited read-operation limits.
Observed consumers are not a complete dependency or repair closure. The response
does not assess validity, availability or reuse, compute a repair plan, run checks,
authorize execution or publish; membership alone does not prove valid data.

## Diagnose a failed refresh without losing the accepted view

1. Run `rflow asset published` and note the accepted head. Use a known accepted
   **data** event for the coverage request above; a policy-only head is not
   a data acceptance.
2. Run `rflow inspect --intent COMMAND_ID` for the specific source run you
   want to diagnose. Use the same workspace and profile flags. That intent
   identifies the selected run; it does not establish the latest refresh for
   the partition. Inspection can read the retained outcome without the source
   files or interpreter.
3. Read the coverage and run outcome separately. A failed run can coexist with
   an older accepted binding and `COMPLETE` coverage. An accepted Result with an
   empty list still covers its expected tuple. This is different from
   `EMPTY_EXPECTED_MEMBERSHIP`, where there are no expected tuples at all.

These commands are separate reads, not a single snapshot. Use the coverage
response's `acceptance_event_id`, `evidence_cut`, and `read_cut` to identify what
was assessed. Neither a recent successful run nor a retained empty Result
proves that the source was complete through any event-time boundary. The
coverage response still reports `freshness: NOT_EVALUATED`.

## Compatibility and finite verification

Required publication:2 explicitly fences partition-publication support; physical SQL,
catalogue7 and old record identities remain unchanged. Historical exact boundaries
use matched readers; the publication1→2 boundary has its own crossed-reader test.

The original2→3 workflow/check/accept/assessment journey is retained beside diagnostics.
Its [earlier failures](../../qualification/progress/LF-DX008/completeness-v1/feedback.json)
remain failed evidence. Corrected code moves admitted request strings, filters each
binding once, shares completed exact-context constraints while preserving fresh proofs,
and admits actual fingerprint serialization/hash work. Full policy validation is retained.

Native complete-operation measurements include59,426units for v1,71,840for stale-v2
and99,844for complete-v2, with exact/one-short/zero/fresh/header+records controls. These
are narrow finite witnesses, not general coverage/history/scale capacity. The native
reply-boundary test changes only the final response predicate, not a public profile ID.
The [fresh 47-command integration campaign](../../qualification/progress/LF-T011/accepted-coverage-development-v2/receipt.json)
and [independent review](../../qualification/reviews/LF-DX008/accepted-coverage-development-review.md)
accept this bounded increment. The failed first campaign remains retained; independent
probes now use independent ordinary snapshots without renewing a query's finite lease.
LF-DX008 remains IN_PROGRESS, including windows/grains, predecessors and broader
calendar/support-capacity reconciliation before clean task qualification.
