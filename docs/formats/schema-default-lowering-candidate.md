> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Explicit CFG-1 schema-default lowering candidate

LF-T009 component, D03.3/D04.3 and TRS CFG-1 / portable schema annotations;
partial VT-AUT-007/VT-YAM-005. Not full portable-schema or task-exit qualification.

## Explicit boundary

An optional request member selects where annotations become a defaults layer:

```json
"schema_defaults": {
  "layer": "component",
  "source_id": "example:component-schema",
  "pointer": "/schema"
}
```

Only `engine` or `component` is accepted. The descriptor is caller-declared schema
origin, not registered/approved authority. Its pointer names the schema root in
that logical source. Choosing this descriptor explicitly opts into lowering;
without it, schema `default` remains an unsupported keyword in the legacy
four-member structural request. No source origin, operational default or default
layer is guessed. This candidate adapter choice preserves CFG-1's six layers and
does not amend their precedence.

Native lowering inserts a partial schema-default map **before the explicit values
of its named layer**. Thus component annotations override engine defaults;
explicit component values then override/merge them. Engine annotations precede
explicit engine values. Project/DAG/task/permitted invocation layers retain their
normal precedence. Maps merge and lists/scalars replace. Required membership is
checked after all layers merge, not by mutating instances during validation.

The default is plain JSON literal data converted into tagged Values. Tag-shaped
objects/reference-looking strings remain data. This structural JSON path supports
null/bool/text/maps/lists and exact safe-range integers (absolute value below
2^53). Raw floating-point/default number lexemes outside that existing structural
transport subset reject; explicit tagged layer integers/f64 remain available.
Full portable numeric/schema vocabulary qualification remains ahead.

## Objects, lists, presence and origins

An absent optional object is not manufactured merely because a child has a
default. Give the parent its own object `default` to activate that subtree. Within
such an object, explicitly supplied parent-default members win over their child
schema defaults; absent members with their own defaults are filled recursively.
This is static defaults-layer compilation, not later per-instance filling. A map
first supplied by a higher layer does not trigger a second default pass.

Lists are atomic. An `items.default` never creates elements or rewrites supplied
elements; list annotation contents are preserved. All annotation values are
type/unknown-field checked, including inactive nested annotations and annotations
overridden by later valid data. Unknown/unsupported schema keywords still reject.
Partial defaults can leave required members for another layer; the final merged
instance must satisfy them.

Applied annotations are DEFAULTED, explicit higher-layer null is EXPLICIT, and an
unprovided optional field remains ABSENT with no Value. A schema-derived leaf's
origin points to its actual annotation (`/schema/properties/count/default`) or
member within an ancestor annotation (`/schema/default/count`). RFC6901 escaping
is retained. Replacing a nullable default object with null removes child origins.

Effective value/presence alone enter the configuration fingerprint; source labels
and pointers do not. The report identifies
`CFG1_STRUCTURAL_DEFAULTS_CANDIDATE`. Default-free four-member requests retain the
existing structural report and semantics. No computation reuse authority follows.

## Worker/store integration and bounds

The same request works in `@task(configuration=REQUEST)`. Native task lowering
seals effective values in the Definition, and Store recomputes the complete
request/report proof before commit and on retained reads. The existing fenced
permission path delivers the configuration to real worker/context references.
No Python resolver or SDK source growth is needed. Source-free terminal replay
and passive inspect retain default provenance.

Annotation conversion, recursive activation, validation and origin generation
share existing finite work/byte/depth/node budgets. Default expansion cannot
bypass invocation permissions. Failures return structured refusal and no partial
configuration result. These are logical bounds, not a new physical RSS claim.

The candidate store schema digest changes deliberately; older stores reject with
no migration or historical evidence reseal. Lock/external dependencies, profile,
SDK fragment/frame/aggregate and product/per-case deadlines are unchanged.

`tests/fixtures/config/schema-defaults.json` is checked against the delivered
editor schema and actual native resolver. `tools/tests/test_config_defaults.py`
has twenty real native CLI controls and three actual worker/history controls.
The red observation is retained under
`qualification/progress/LF-T009/schema-default-reproduction/`.

Remaining: full portable constraints/references/numeric annotation transport,
registered layer selection, YAML/blueprint parity, broader context/reuse/effects,
supported profiles, independent review and release.
