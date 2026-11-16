# Immutable partition relations — LF-DX008 implementation successor

Under the adopted full native partition requirement, retain exact finite mappings
as content-addressed `partition_mapping` declarations through the existing asset
registry/fenced writer. Ordinary prepared Python remains the default way to
produce explicit pairs; Rust verifies their two registered membership revisions
and every index before registration. There is no additional scheduler or writer.

The payload contains `source_space_revision_id`, `target_space_revision_id` and
strictly ordered unique `pairs`. Empty and many-to-many relations are meaningful;
there is no implicit Cartesian expansion or dependence on current membership.
Sealing validates portable shape; registration and passive closure validation
resolve both exact registered spaces and reject out-of-space indices. A mapping
to a new membership revision is a different declaration, never an index rebind.

This adds one standalone lf/1 content domain, its strict record schema and required
workspace semantic contract `partition-relations:1`. Existing record preimages and
physical SQL remain unchanged. Current and pre-relation workspace readers require
their matched semantic manifests; there is no silent migration, resealing or
global header replacement. The existing importer retains independent prior-output
provenance, full preflight and interruption detection.

Registration establishes **immutable declaration provenance only**. A registered
preview may report that authority explicitly but cannot infer an execution edge,
complete impact closure, reuse eligibility, validation or publication. Binding
these declarations to actual asset/task dependencies and exact repair targets
retains its own native admission and evidence requirements. Typed time/dynamic
axes, pinned-calendar boundary verification and well-founded predecessor-state
dependencies remain separate parts of the same retained LF-DX008 obligation.
