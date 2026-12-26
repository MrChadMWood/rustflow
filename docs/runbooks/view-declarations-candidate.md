> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Nonmaterialized VIEW authoring — LF-DX007

Use `view_asset(key=..., inputs=[...], expression=...)` in Python, or YAML `views`
entries with `key`, `inputs`, `expression` and `scope`. Inputs form an unordered
dependency set: canonical ordering is shared and duplicates reject. Expressions
are nonempty opaque text, preserving whitespace and Unicode; they are not executed
or treated as positional input bindings.

The [Python fixture](../../tests/fixtures/authoring/view_declarations.py) and
[YAML fixture](../../tests/fixtures/yaml/view_declarations.yaml) compose two aliases
to one graph-backed managed producer, a VIEW, another alias and a reporting asset.
A prepared entry can import only `report`; finite object-identity discovery follows
aliases/views to the one shared producer. No ambient producer lookup by key occurs.

Reading a VIEW supplies a declaration descriptor with requested/terminal keys,
canonical `input_keys`, opaque `expression`, OPAQUE_VIEW_NOT_EVALUATED and
DECLARATION_ONLY. It does not supply evaluated values. The native validator requires
ordinary producer→consumer prerequisites for reachable local managed inputs. The
SDK lowers direct CONTROL edges unless a direct DATA/CONTROL pair already suffices.
These are ordinary physical producer tasks, not VIEW workers. Failed prerequisites
block consumers; CONTROL is not output availability or snapshot proof.

Consumers remain opaque/noncacheable. Declared view dependencies do not populate
observed `consumed_result_ids`; only independently bound actual DATA inputs do.
Views themselves create no attempts, Results or materializations. Existing
terminal-only exported CONTROL and the explicit entry-control recipe are unchanged.

## Explicit metadata registration

`rflow asset view REQUEST.json ... --intent ...` accepts exactly:

```json
{
  "key": {"namespace": "demo", "path": ["catalog"]},
  "scope": {"name": ["local"], "account_scope": "local", "resource_scope": "local"},
  "input_binding_ids": ["asset_binding:sha256:<exact existing target>"],
  "expression": "opaque text, not an evaluator"
}
```

IDs are a sorted unique set. Existing targets must have matching scope; this lane
is unpartitioned. Existing VirtualMeaning::View, native reference/closure validation
and four ordinary fenced registry registrations supply the persisted meaning.
No schema change to old standalone VIEW records or hidden physical execution occurs.

For source-derived selection, `rflow asset declare-source REQUEST.json ...` uses
`source_command_id`, `key`, `target_binding_id: null` and `input_binding_ids`.
Inputs are matched against authored logical keys and recursively selected meanings,
not zipped with ID sort order or looked up as “latest.” Exact expression/scope and
independent Source/construction/permission, owner, cutoff, content/birth and complete
target-closure checks remain. A managed target must already have its explicit
binding; declaration never performs capture or execution for the caller.

Registration is REGISTRY_MULTI_COMMIT. A committed key/definition-only prefix need
not reserve expression or exact binding versions before the VIEW member commits.
After the corresponding member is committed, changed fields collide. Deliberate
same-intent replay verifies original receipts and all member births, including
members with missing child intents under legitimate alternative births. No atomic
request reservation, automatic retry or arbitrary failure recovery is promised.

`rflow asset graph SOURCE_ID ...` exposes the retained declaration graph and static
full-Definition execution/write footprints without source or Python. Existing
`rflow asset resolve BINDING_ID ...` terminates at VIEW with its registered expression
and input IDs, OPAQUE_VIEW_NOT_EVALUATED, no selected materialization and no physical
availability/read evaluation. Neither operation evaluates an expression or grants
execution, publication, snapshot or reuse authority.

## Admission and scope

Required workspace semantic asset-graph:2 fences readers unable to enforce VIEW
dependencies; SQL and portable legacy VIEW identities are unchanged. Empty `views`
is omitted so accepted view-free Definition preimages remain intact. Admission
reuses native finite graph/cycle/budget checks. Borrowed validated metadata and
moved reply projections avoid discarded trees; genuine selected decode/copy work
and full public request envelope limits remain admitted before allocation/work.

This increment covers representative unevaluated views, not exact registered-target
authoring, every composition/source-map/usability case or whole LF-DX007 exit.
Those remaining obligations, performance/profile and release gates remain separate
from completed G2 remediation and the accepted LF-DX006 checkpoint.

Reviewed evidence: [affected integration packet](../../qualification/progress/LF-T011/view-declarations-development-v1/receipt.json)
and [independent behavior/source/evidence decision](../../qualification/reviews/LF-DX007/view-declarations-development-review.md).
