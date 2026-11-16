# LF-DX008 — next native mapped-DATA execution join

Implementation design, not another status ledger. Root `todo.md` owns
progress. Independent read-only reviewer `ses_e945771f0ffe5KYO6U2vdUEuAf` cleared this
premise after inspecting the actual execution seams. Nothing here is implemented
or qualified merely by documenting it.

## User journey and simpler existing machinery

An ordinary finite Definition contains two hourly producer occurrences and one
day-total consumer with two ordinary DATA input ports:

```text
hour_a.result -> day_total.first
hour_b.result -> day_total.second
```

Python/YAML authoring can already construct these distinct task occurrences. Reuse
that Definition, planner, frontier, scheduler, fenced writer and worker permission
path. No dynamic gather, graph-expansion scheduler or partition service is needed.

Ordinary timestamp arguments cannot establish native coordinates. Before this join,
execution assigned the workflow's single partition to every child and rejected
cross-partition DATA inputs. Separate workflows also fail the retained
construction/workflow scope checks. Mapping preview and observed-impact annotations
cannot authorize consumption.

## Actual current seams

| Surface | Existing invariant to extend deliberately |
|---|---|
| `flow-model/src/workflow.rs` | Common planner and public request admission consume validated per-task assignments |
| `flow-runtime/src/python.rs` | Dispatch uses the native progress view's derived task coordinate; omitted maps retain the parent's global selection |
| `flow-store/src/workflows.rs` | Both native child checks reconcile the common effective assignment; complete original-cut proofs precede planning |
| `flow-store/src/data_inputs.rs` | Legacy equality remains; guarded mapped path binds exact invocation commands/output/assignments and original-cut relation, without replacing independent workspace/incarnation/profile/construction/Definition/environment/completion proofs |
| `flow-store/src/asset_capture.rs` | Capture derives coordinates from the verified actual child at its completion cut and reconciles the workflow assignment |
| `flow-store/src/asset_impact.rs` | Registered relations annotate already-observed edges; exclusion never erases consumption |
| `flow-model/src/asset_graph.rs` | Registered target declarations remain metadata leaves, not executable data availability |

The joined request/Definition grammar admits the explicit mapped forms. Progress
derives selected coordinates from one local typed assignment parse per view;
ordinary JSON progress does not build/discard that dispatch map. This is scoped
operation-local derivation, not a persistent permission or execution cache.
The common reuse key refuses any per-task assignment or mapped declaration,
including declarations outside the selected task set. Required semantic-successor,
matched/crossed-reader, Python/YAML normalization and actual mapped execution
evidence must be joined before accepting the new public forms.

The reserved task-wide `mapping_id` and `partition_policy_id` are currently refused
by workflow validation. Do not reinterpret them as an existing per-input contract.

For the reserved SOURCE child workflow, `original_partition_cut` now selects the
original SOURCE intended cut for per-task/mapped declarations; later compilation
or workflow preparation cannot authorize a newly registered pin. Parent agreement
and terminal reconstruction compare the complete optional assignment map.
Independent workflows keep their own invocation cut after SOURCE completion.

The existing SOURCE rejection transaction has a prepared partition-selection
variant. It rederives the failure itself, verifies terminal builder cleanup and
absence of admissions, and retains a stable missing-at-original-cut outcome.
Unavailable explicit roots are classified at their exact lookup. Missing retained
ancestors, deleted registered roots and forged later birth metadata remain
corruption, not a reason to clear recovery. Runtime preparation routes only the
finite declaration-error set through that native verifier; unknown failures keep
their recovery fence. Acceptance requires the actual rejection→later registration→
source-free replay and full-operation rejection/replay controls. Current evidence
and unresolved gates are recorded only in root `todo.md`.

## First coherent execution increment

### Explicit assignments, one authoritative derivation

Add optional invocation `task_partitions`, mapping exact Definition task paths to
existing `PartitionSelection` objects. Retain global `partition` as the default:

```text
effective(task) = task_partitions[task] if present, otherwise global partition
```

Omission preserves existing normalized meaning and keys. Reject explicit null/empty
assignment forms, unknown paths and malformed late entries before durable invocation
admission. Validate all provided entries, including unselected tasks, so selection
cannot hide an invalid declaration. An override does not mean “unpartitioned.”

Prove every assigned space/membership/optional TIME binding at the original workflow
invocation cut. Source→workflow agreement binds the complete map. Dispatch, native
admission, worker context, historical verification and inspection use the same
derivation; a child cannot choose or drop its own override.

Each output/task-only PlanUnit uses its task's effective coordinate. DATA dependency
units use the producer's coordinate. Preserve sibling outputs and complete resource/
effect footprints under the ordinary planner/frontier.

### Named mapped DATA contracts

Use an explicit optional `mapping_relation_id` on a named output binding (or its
typed per-input normalized equivalent), not on a supplied Result-reference object.
Its exact registered `partition_mapping` relation is a dependency declaration.
Missing fields preserve the old wire meaning; present null/unknown forms refuse.
Python and YAML must normalize to the same binding contract.

Without this declaration, retain exact producer/consumer partition equality. With
it, validate the relation even when coordinates happen to be equal: full registered
closure, exact source/target SpaceIDs, both selected members and the ordered pair.
Both endpoint selections, including their distinct optional TIME pins, remain bound
to the intended invocation and separately proven. A pair of SpaceIDs is not permission
to drop/substitute either TIME binding or assume calendar equivalence.

Retain every existing producer task/output, committed command/attempt/Result,
workspace/incarnation/profile/construction/Definition/environment/workflow proof.
Equal Result values cannot substitute for the selected producer or relation.

Capture derives coordinates from the verified actual child completion/admission and
reconciles them with the authoritative workflow assignment. Observed dependencies and
impact retain the actual endpoint coordinates and exact relation used. Mapping
exclusion must still not erase an observed consumption edge.

Initially disable reuse for per-task/mapped invocations; current legacy fingerprints
and TIME exclusions only consider the global selection. Preserve legacy reuse.
Enable the new lane only with an explicit required semantic successor and matched/
crossed-reader evidence. Do not change physical SQL or silently reinterpret old stores.

## Required actual witness and controls

- Two real hourly producers feed a day consumer through two declared mapped DATA inputs.
- Plan/admission/worker context/captures/dependency inspection agree on all coordinates.
- Failed/missing producer prevents consumer admission; rejected requests leave no
  stranded invocation and a corrected fresh request runs normally.
- Missing/reversed/excluded/wrong-revision relation and substituted producer/output/
  equal-Result references reach their named native gates.
- Dropped/substituted child assignments and TIME pins fail scope/permission checks.
- Source-free inspection/replay retains assignment and actual mapping provenance.
- Omitted forms preserve old IDs/keys/behavior; late malformed input leaves authoring
  state unchanged; Python/YAML meaning agrees.
- Full native operations retain work/bytes/rows/depth/deadline, cleanup and exact/
  one-short/fresh controls. Run affected integration and independent actual evidence
  review at the coherent boundary.

## Scope after this increment

Two valid hour→day pairs establish explicit mapped consumption, not that every
required hour was consumed. The next window join must retain the exact TIME/window
specification and compare declared producer-member sets with native expected members,
including fold branches, tenant distinctions and sparse absence. A registered pair
list alone cannot establish that claim.

Bounded predecessor instantiation, POSIX calendar support and actual support/capacity
reconciliation remain required before the real LF-DX008 task exit.
