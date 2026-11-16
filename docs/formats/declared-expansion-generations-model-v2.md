# Portable generation Model foundation (isolated V2 unit)

This unit admits **portable** declaration format2 and derives static generation
plans. It does **not** admit format2 to native Store construction, workflow
intention, publication, dispatch or recovery. No generation capability is enabled
or recognized; shipped defaults are unchanged. Native `require_definition`
unconditionally returns `UNSUPPORTED_STORE_CONTRACT` for format2, regardless of
any optional/required labels. The full worker journey remains unimplemented.
The preceding `declared-expansion-generations-candidate-v1.md` remains an
unimplemented Store/seal/recovery proposal, not authority supplied by this unit.

## Portable declaration

`KeyedExpansions::parse` / `parse_with_limits` accept exact integer format1/2,
rejecting bool/null/float/string/other numbers. Closed declaration and template
entry fields are unchanged. `version()` returns the checked enum
`KeyedExpansionsVersion::{CompleteBatchV1,GenerationsV2}`;
`format_version()` on that enum yields1/2. `to_value()` preserves the version and
the existing canonical template/input ordering. Format1 output bytes, topology
refusals and all-selected semantics are unchanged. There is no auto-promotion.

Full Definition graph admission allows format2 transitive template ancestry
through ordinary tasks/logical assets. It still validates every declaration,
including unselected ones, and rejects direct template producers, collection
inputs on templates, unsupported generated outputs/joins, wrong FILE producers,
missing CONTROL edges, invalid slots, malformed task shapes and cycles.
The generated public Definition schema changes only the declaration version
property from const1 to integer enum[1,2]. Existing entry grammar, discovery,
collection syntax, domains, all join enums and unrelated records are preserved.

## Checked public plan API

```rust,ignore
use flow_model::keyed_expansions::GenerationPlan;
let plan = GenerationPlan::new_with_meter(
    &definition_record, &profile, &selected_paths, &mut charge,
)?;
```

`selected_paths` is `&[&str]`, the actual full selected task path set (a Store
caller can take the keys of its selected command map). No command IDs are
accepted/trusted, derived or allocated. Duplicate or unknown selections refuse.
The constructor first admits the full record, graph, supported task definitions
and identity. It uses the actual combined task/logical-asset adjacency returned
from the common admission pass, not another parser or task-only approximation.
The graph is private, computation-local and discarded after planning: no cache,
second planner/scheduler, durable truth or exposed unchecked graph constructor.

Ranks propagate through all admitted vertices: zero without template ancestors,
otherwise one plus the largest ancestor rank. Nonempty selected cohorts are
ascending by rank, with paths canonically sorted. Finite profile graph/work limits
apply; there is no special two-generation maximum. A rank is not an owner
generation or execution-segment number.

Each selected template must have its declared producer and **every transitive
template ancestor** selected, including ancestry through logical vertices.
Incomplete closure returns `INCOMPLETE_EXPANSION_GENERATION_SELECTION`, never
silently broadens legacy selection. Ordinary unrelated paths stay exactly as
selected. Empty selection or selection containing no template yields no cohorts.
Format1 is intentionally not converted into a generation plan: the constructor
returns `GENERATION_PLAN_REQUIRES_VERSION_2` for an otherwise valid format1 record.
Admission/identity errors may precede this diagnostic.

The plan has only private fields and immutable accessors:

- `definition()` and `profile()` borrow the exact constructor inputs for the
  plan's lifetime; alternate source/profile pairs cannot be injected later.
- `declaration()` returns the full checked declaration, including unselected
  members. `selected_paths()` iterates exact source-owned selected paths.
- `cohorts()` returns `&[GenerationCohort]`; `index()` returns its rank as usize,
  and `templates()` returns its canonical source-borrowed paths.

One profile parser-work allowance and the supplied inherited meter span the new
constructor's admission/ranking/closure computation; existing schema/graph/value
bounds still apply. Failure returns no plan and mutates neither input nor public
candidate. This proves portable meanings only, not permissions, native freshness,
actual cohort row/byte inventory, seals or runnable child authority.

## Store fence and future work

The common Store `declared_expansions::require_definition` is called by
construction commit, Definition persistence/read, workflow control admission/read,
role derivation and original-template rejection. SOURCE's constructed Definition
therefore cannot pass to the old single-seal writer. Permitted capture/environment/
owner setup before the construction fence is not whole-SQL no-mutation evidence.
No valid format2 Definition/WORKFLOW_INTENDED/child is published by this unit.
Unrecognized required generation semantics also continue to fail manifest
validation; optional labels grant no execution authority.

SDK/YAML opt-in, frontier/activation, plan-bound role IDs, cumulative authenticated
inventory/graph proof, atomic cohort seals/bindings, all-allocation reader audits
and closed multi-cohort recovery remain future coherent Store/runtime units.
Do not remove this hard fence until all those consequential authority paths are
complete. Format2 seal grammar/types are deliberately deferred from this unit.
