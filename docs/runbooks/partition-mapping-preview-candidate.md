> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native sparse mapping preview — development candidate

Use `rflow asset map` to inspect a finite declared relation between two already
registered immutable partition-space revisions. Native forward/inverse traversal
uses the same pure partition semantics and aggregate operation limits as other
native readers. No author, worker or provider executes.

For example, an hour-to-day relation can contain four explicit edges:

```json
{
  "direction": "FORWARD",
  "source_space_revision_id": "<registered hour-space record ID>",
  "target_space_revision_id": "<registered day-space record ID>",
  "pairs": [[0, 0], [1, 0], [2, 1], [3, 1]],
  "member_indices": [1, 2]
}
```

Replace the two placeholders with exact IDs returned by `rflow asset register`
for `partition_space` records, then save the request as `mapping.json`:

```sh
rflow asset map mapping.json --workspace workspace \
  --profile profiles/candidates/builder-linux.json --candidate-profile --json
```

`FORWARD` selects source indices and returns target indices: the example selects
hours 1 and 2 and returns days 0 and 1. Set `direction` to `INVERSE` and
`member_indices` to `[1]` to inspect day 1's declared upstream hours `[2, 3]`.
Every index is relative to the exact named immutable revision; membership is
never expanded into an implicit Cartesian product. Pairs must be strictly
lexicographically ordered, and selected indices strictly increasing. Duplicates,
unknown fields, null values and out-of-space indices refuse the whole query.

The response includes direction, both exact revision IDs, selected/mapped
subsets and one snapshot read cut. It explicitly reports
`relation_authority: DECLARED_PREVIEW_ONLY`, native checks `NOT_RUN` and
publication `NOT_PUBLISHED`. Caller-declared edges are hypothetical: this preview
does not register execution dependencies, establish completeness, authorize
selective reuse/repair, or accept/publish results. A typed time axis must separately
verify local-day UTC boundaries against its pinned calendar; labels such as
`hour`/`day` in existing static spaces do not imply calendar semantics.

## Retain an immutable declaration

The registered-relation successor accepts a `partition_mapping` record whose
payload is the example's `source_space_revision_id`, `target_space_revision_id`
and `pairs`. Use the existing `rflow asset seal` / `rflow asset register` commands.
Sealing checks portable shape; the fenced writer independently resolves both
registered spaces and every index before registration. An out-of-space late pair
refuses the complete registration. Changing either membership revision creates a
different relation ID and never changes an older declaration.

Then pass a three-field request to the same `rflow asset map` command:

```json
{
  "mapping_relation_id": "<registered partition_mapping record ID>",
  "direction": "INVERSE",
  "member_indices": [1]
}
```

The response retains the exact `mapping_relation_id` and reports
`REGISTERED_DECLARATION_PREVIEW`. The reader loads native registration/birth
provenance and the two exact membership revisions at one cut; request-supplied
edge/endpoint overrides refuse. Source-free inspection and preview use no Python
or provider execution. Retained declaration provenance still grants no execution
dependency, completeness, reuse, repair, validation or publication authority.

This successor explicitly requires `partition-relations:1` under workspace lf/2
and adds one standalone lf/1 record domain/schema without physical SQL changes.
Use matched readers for older workspaces; there is no silent migration/resealing.
The earlier preserved mapping-preview packet/checkpoint predates this semantic
addition and does not qualify the registered successor.

## Development controls and limits

### Ordered registered chains

The LF-DX008 successor also accepts an ordered, nonempty sequence of exact registered
relations through the same public command:

```json
{
  "mapping_relation_ids": ["<hour-to-day record ID>", "<day-to-region record ID>"],
  "direction": "INVERSE",
  "member_indices": [1]
}
```

IDs are returned by the existing seal/register routes; no Python runs during preview.
Each adjacent target/source revision must be exactly identical. New same-label
membership does not replace the authored intermediate revision. Native membership,
registration/birth, owner and cut proofs cover every link before composition through
the existing metered sparse join. Chain order is significant; INVERSE changes the
query direction, not the authored link order. A single-link chain is also valid.

The response retains all ordered IDs, exact first/last spaces and its read cut, with
`REGISTERED_COMPOSED_DECLARATION_PREVIEW`. Sparse holes stay empty; overlapping paths
deduplicate output members. Mixed single-ID/pair/endpoint overrides and malformed
late selections refuse. Native checks remain NOT_RUN and publication NOT_PUBLISHED.
Composition constructs the complete finite relation before selection, including for
an empty selection; the existing work/representation caps can legitimately refuse
that join. No selected-only composition or general chain-length capacity is claimed.
This does not register a flattened relation, grant execution/repair dependencies,
infer completeness or turn static hour/day labels into verified calendar semantics.

This reuses existing pure composition and the snapshot reader because caller-side
flattening alone cannot retain/prove the intermediate registered chain at a native
cut. No new stored record, SQL, required workspace contract or scheduler is introduced.

[Fresh affected evidence](../../qualification/progress/LF-T011/mapping-chain-development-v1/receipt.json)
and [independent acceptance](../../qualification/reviews/LF-DX008/mapping-chain-development-review.md)
cover this bounded successor. LF-DX008's typed-axis/calendar/predecessor/completeness
joins and actual task exit remain open.

### Existing boundary controls

- Public native CLI controls exercise exact forward/inverse results after source
  deletion, semantic refusals, unchanged application tables and full workspace
  header, and no body execution.
- A record larger than a 1,024-byte public reply cap can support a smaller mapping
  response. Internal record proofs use document/work bounds, not the full-record
  inspection projection's response cap.
- Direct borrowed model queries cover malformed late values, exact/one-short
  aggregate representation bounds and every refusing parse/resolution callback.
- A genuine registered-record/snapshot fixture covers inherited work exhaustion
  across proofs, nested typed-copy preflight and the complete mapping operation,
  unchanged durable state and successful fresh-scope retry.

These are development controls, not clean qualification or a whole partition/G2,
scale/profile or release exit. The later [explicit TIME-axis binding](partition-time-axis-candidate.md)
joins finite TZif calendars to exact sparse-space revisions without changing this
mapping-preview authority. Its original time1 profile refuses POSIX footers; the
later [time2 candidate](future-calendar-bindings-candidate.md) compiles supported
finite future rules. Leap seconds and unspecified/unproven horizons still refuse.
No IANA-origin authentication or blanket ordinary-zone-file capacity is claimed.
