> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Typed sparse membership and retirement — LF-DX008 development

Sparse spaces still enumerate valid tuples explicitly. Optional axis_definitions
describe admissible values for named axes, not a Cartesian product. Omitted axes
remain label-only; old spaces without this field retain their exact payloads/IDs.
An explicit empty definition map or null is not a second spelling for omission.

## Immutable dynamic snapshots

Seal/register a partition_membership record through the existing native registry:

```json
{
  "axis": "tenant",
  "value_type": "TEXT",
  "previous_revision_id": null,
  "active_values": [{"tag": "text", "value": "a"}, {"tag": "text", "value": "b"}],
  "retired_values": []
}
```

All sets use native canonical ordering, with no duplicates/overlap. TEXT, INT and
BOOL are distinct types. A successor names the exact earlier membership ID. Every
previously known value remains explicitly active or retired; additions, retirement
and explicit reactivation are allowed. Initial retired values are operator declarations,
not proof that activity was observed. Successors may branch; there is no mutable
current/latest membership head or implicit global ordering.

For example v2 names v1 and declares active a,c and retired b. A new space can use:

```json
{
  "axes": ["day", "region", "tenant"],
  "axis_definitions": {
    "region": {"kind": "STATIC", "value_type": "TEXT", "values": [
      {"tag": "text", "value": "north"}, {"tag": "text", "value": "south"}]},
    "tenant": {"kind": "DYNAMIC", "membership_revision_id": "partition_membership:sha256:<v2>"}
  },
  "members": [
    {"day": {"tag": "text", "value": "day1"}, "region": {"tag": "text", "value": "north"}, "tenant": {"tag": "text", "value": "a"}},
    {"day": {"tag": "text", "value": "day1"}, "region": {"tag": "text", "value": "south"}, "tenant": {"tag": "text", "value": "c"}}
  ]
}
```

This has exactly two tuples. Other active but unused values remain valid domain
declarations, not scheduled combinations. Empty domains and empty spaces are valid;
a tuple using an empty declared domain is not. day above is still a label, not a
calendar or day-window assertion.

## Native use and historical meaning

Registration and every native typed-space consumer prove dynamic revisions and
ancestors at the caller's owner/cut, enforce datatype/static membership and reject
retired or undeclared values. This includes invocation selection, mapping endpoints,
TIME bindings/resolution and asset coordinates/closure reads. Sealing portable shape
alone is not registered-membership authority.

Use ordinary `rflow run ... --partition-space EXACT_SPACE_ID --partition-index N`.
The exact space identity already includes its definitions and dynamic revision refs;
no additional selector or lookup service is needed. A retirement changes the new
revision/space, not an old pinned space. An old b invocation can still execute,
inspect and replay against v1; a new v2 space excludes b and admits c. New membership
IDs change SpaceID even if tuples/Results match, so prior-revision reuse cannot silently
substitute. TIME-pinned reuse retains its separate conservative policy.

## Bounds and compatibility

Catalogue7 adds partition_membership and required partition-membership:1 fences the
new optional typed-space meaning under lf/2. Physical SQL, existing pins, old label
preimages and matched historical reader scopes are preserved. The membership successor
has its own exact required-contract/crossed-reader test.

The existing inherited operation bounds set encoding/search, predecessor continuity,
copies and full history/space proofs. Depth, total distinct closure records, work and
deadline are independent limits; query_rows is not a promise of that many revisions
in every surrounding graph. No delta-replay service or persistent certificate is used.
Registration/invocation does not prove freshness, completeness, check PASS, publication
or repair scope. A subsequent native completeness consumer is still required.

Current focused evidence includes real old/new pinned workflows, source-free replay,
retirement/reactivation/branching, all native consumers and an independent set oracle.
[Fresh affected integration](../../qualification/progress/LF-T011/typed-membership-development-v1/receipt.json)
and [independent increment acceptance](../../qualification/reviews/LF-DX008/typed-membership-development-review.md)
cover these behaviors. Native stale-completeness invalidation is the next consumer
join; registration and changed IDs alone do not supply that authority.
