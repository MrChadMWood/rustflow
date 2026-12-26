> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Exact registered-target authoring — LF-DX007

The subsequent [clean-source LF-DX007 task exit](../../qualification/reviews/LF-DX007/current-producer-graph-task-exit-review.md)
is accepted at prepared-Linux local native authoring scope. Increment evidence below
retains its narrower development scope; it is not rewritten as task qualification.

Python `registered_asset(key=..., target_binding_id=..., target_key=..., scope=...)`
and YAML `registered` entries pin a local declaration to one exact existing binding.
Obtain IDs through public `asset external`, `asset view`, `asset capture` or registry
responses, not metadata SQL. The expected target key and scope are independent
checks against that ID; this lane refuses partitioned targets.

The [Python fixture](../../tests/fixtures/authoring/registered_targets.py) and
[YAML fixture](../../tests/fixtures/yaml/registered_targets.yaml) compose a pinned
external binding and a historical managed binding through a VIEW and alias. Replace
their placeholders with exact public response IDs and prepare normally. A terminal
entry imports only `report`; it does not import or execute a same-key current
producer merely because the pin names that key.

Pins are metadata leaves, including PRODUCED targets. Descriptor inputs carry
EXACT_BINDING_METADATA_REFERENCE, DECLARATION_ONLY and NOT_EVALUATED physical
availability. Native admission verifies metadata identity, expected key/scope,
content/birth, original provenance, owner/cut and full target closure before any
Definition/task admission. This is not physical data/version availability, a
selected materialization, enforced read pinning or permission to reuse. Consumers
remain opaque/noncacheable; historical producers are not task dependencies.

`rflow asset graph SOURCE_ID ...` publicly shows the authored pins and their native
metadata verification at its stated cut, alongside static Definition footprints.
`rflow asset resolve EXACT_BINDING_ID ...` exposes existing declaration resolution
and strength labels without physical fetch, latest fallback, view evaluation or
materialization selection. These operations work without authoring source/Python.

## Register a local exact alias explicitly

Use the existing `rflow asset declare-source REQUEST.json ... --intent ...` route:

```json
{
  "source_command_id": "command:r128:<original source request>",
  "key": {"namespace": "demo", "path": ["historic-pin"]},
  "target_binding_id": null
}
```

Null selects the exact ID already authored in the retained construction. An
explicit caller ID must be that identical ID; another same-key/same-scope binding
does not substitute. This produces an ordinary exact alias through existing four
fenced registry members and their non-atomic prefixes/original receipts. It never
captures a target, creates a Result or infers physical availability. Source-bound
aliases/views can reference the local pin without reinterpreting the historical
producer against the current Definition.

Missing never-registered roots and authored key/scope mismatches are native
semantic rejections after validated builder output and successful observed exit.
Correct the request and use a fresh intent. The rejected original intent replays
its immutable failure even if that binding is registered later. Retained evidence
of a deleted record, corrupt birth/closure, I/O, owner, deadline and resource
failures are not relabelled as ordinary authoring mistakes or automatically repaired.

## Admission and compatibility

Required `asset-graph:3` fences unaware workspace readers. Empty `registered` is
omitted so preceding VIEW/alias/task Definition preimages remain intact. Legacy
portable binding records/identities do not change; no migration or resealing occurs.

Compile trust is consumed at the existing pre-grant point. Only the already-owned
read-only Store borrow is retained for native registry preflight; no handle enters
the worker grant. Authoritative commit and read checks independently establish or
inherit bounded operations. Retained reads verify the pin at the construction's
committed cut, so a later target birth cannot retroactively justify old source.

The representative tests demonstrate complete frontend meaning, exact older target
resolution despite a newer same-key binding, no historical or unintended current
production, native refusal/correction/replay and continued use, source-free public
inspection, and owner/cut/content/birth/provenance versus physical availability.
This does not complete whole LF-DX007 or profile/performance/release qualification.
The finite next work is the supported composition exit matrix, declaration semantic
source-map/retained-source coverage, public usability and actual task-exit review.

Reviewed evidence: [affected integration packet](../../qualification/progress/LF-T011/registered-targets-development-v1/receipt.json)
and [independent behavior/source/evidence decision](../../qualification/reviews/LF-DX007/registered-targets-development-review.md).
