# Native pinned static-coordinate invocation — in-flight G2 successor

The next native journey selects one member of an already registered immutable
partition-space revision and executes the existing finite workflow under that
coordinate. Native planning, child scopes, attempts, runtime context and exact
materialization provenance must agree. A user-provided label is insufficient.
Whole-definition execution/output/effect footprints remain conservative; no
Cartesian expansion, second scheduler or implicit remote cancellation is added.

Required `partition-invocation:1` is a semantic successor under lf/2 with unchanged
physical SQL. Existing ordinary invocations omit partition selection and retain
their identity preimages. Matched prior readers/stores must refuse unsupported
semantics without mutation; no migration/resealing is introduced.

This first execution scope binds one exact coordinate to the entire finite
workflow. Data dependencies must have the same optional partition selection;
dropping a coordinate or selecting a different revision/member is not an implicit
cross-partition mapping. Cross-coordinate/window/aggregate dependencies require
the later bound mapping contract rather than label-based input reuse.

The private EXECUTE_PERMISSION catalog adds one optional typed map `partition_key`
through the existing reproducible importer. It is emitted only after native
membership/context verification, and the worker requires exact agreement with
the runtime context. Other optional fields are not globally accepted. Ordinary
permission payloads retain their original field set; source/model/workspace
semantic contracts remain distinct from standalone record lf/1.

This document is implementation direction, not qualification. Full typed time and
dynamic axes, pinned calendars/DST, composable mappings, selection/repair/reuse,
recovery and full task/G2 exits retain their requirements. Sparse relation helpers
are pure validated native types and operations, not persisted planning authority.
