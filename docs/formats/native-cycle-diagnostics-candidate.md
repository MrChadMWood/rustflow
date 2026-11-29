> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native cycle witnesses and call-origin diagnostics — LF-T011 candidate

Public compile/run retains GRAPH_CYCLE, INVALID category, exit 2 and data:null.
The graph validator now returns a bounded native cycle witness to the authoring
bridge, which renders its task paths and available captured construction origins.
No Python-supplied cycle claim is trusted and no task body is executed.

## One semantic graph validator

`flow-model::definition::validate_graph_detailed` runs the existing shape, value,
task/port/link, duplicate-edge and finite graph checks. The existing code-only
`validate_graph` API projects the error from that same implementation. Core
normalization propagates native rejection metadata from that validator; it does
not introduce an alternate graph or scheduler.

After Kahn elimination, the residual can include acyclic downstream tasks. The
validator starts at the lexically first residual task and follows lexically
selected residual predecessors until one repeats. Only that repeated segment is
retained. It reverses the predecessor walk into actual edge direction, rotates
to the smallest member and closes the path by repeating the start. Thus every
adjacent witness pair is a real directed edge; blocked downstream tasks are not
reported as cycle members. This selects one deterministic cycle, not every SCC
or a globally minimum cycle. Scratch/work are bounded by the admitted nodes/edges;
the walk is iterative, with no recursion or graph-size limit increase.

## Public geometry and availability

Native diagnostic assembly joins the witness against actual task names and
directed edges and validates the supplied map against retained source bytes.
Task origins use the existing normalized path-order `/tasks/N` pointers. Only a
unique task-level map entry without an unresolved expansion chain becomes a call
origin; the whole-file root is never substituted for a missing call.

Details contain the closed `cycle_paths`, primary `task_path`, and a
`related_task_path` for a second member. At most two origins are displayed:
`ERROR` for the first member and `RELATED_TASK` for the next. These are task
construction expressions, not invented spans for a closing wiring operator.
A self-cycle has one member/origin. PRESENT means the requested first one/two
origins are present, not that every member of a longer cycle has a displayed
span. PARTIAL and UNAVAILABLE explicitly cover missing or ambiguous call maps.
Manual models still receive native path witnesses without fabricated locations.

The working command-result schema adds RELATED_TASK, PARTIAL and bounded closed
cycle detail fields. At most 1025 path strings of at most 1024 bytes are attached;
oversized optional context is omitted. Complete would-be error-envelope size is
checked against existing query_bytes, preserving the essential GRAPH_CYCLE and
DIAGNOSTIC_RESOURCE_LIMIT on optional quota loss. Source/frame/SDK/graph/profile
limits and the existing cleanup-uncertainty override remain unchanged.

## Evidence and limits

Nine actual public controls cover sorted task origins, lexically first blocked
downstream nodes, directed three-node cycles, self-cycles, declaration-order
stability, manual fallback, explicitly partial origins, grouped paths and a forged
coordinate rejected through the real native bridge. Two pure native controls
exercise witness/edge/name joins, ambiguous origins and explicit quota omission;
they are not relabeled as process-fault or transport-exhaustion tests.

The initial missing-public-origin failure is retained under
qualification/progress/LF-T011/native-cycle-diagnostic-reproduction/.
No main/bootstrap/startup observer source was changed; startup-v10/performance-v18
remain source-bound drafts with null approval. Earlier receipts keep their own
source scope. Type/port-contract conflict diagnostics, duplicate group origins,
remaining authoring/output/branch/wiring semantics, durable failure recovery,
whole Q07/parity/task exit/support/release remain open.
