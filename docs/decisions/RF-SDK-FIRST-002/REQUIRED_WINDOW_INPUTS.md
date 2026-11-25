# Required sparse-window inputs

LF-DX008's reviewed window join adds optional task `input_windows`, a nonempty map
of diagnostic group labels to `{input_names, window}`. Each nonempty, duplicate-free
name list refers to that task's named mapped output bindings. The window uses the
existing closed TIME query with exact binding ID, HOUR/DAY grain and canonical
signed-i64 decimal strings for absolute anchor and nonnegative preceding grains.

At the original invocation cut, distinct producer coordinates in the exact source
space/TIME binding must equal the entire registered sparse window-member set.
Overlapping groups and separately named outputs at one coordinate are allowed;
duplicates do not add coverage. Fold branches and tenant-distinct members remain
distinct. No arbitrary subset filter, Cartesian expansion or inferred hourly grid
is introduced. Nonempty inputs cannot satisfy an empty expected set.

All declarations, including unselected tasks, are validated before relying on them.
Actual DATA consumption separately proves producer/output/command, completion,
admission, permission and provenance. Definition identity retains the window
assertion; historical reconstruction rederives it at its original cut. Later
membership/registration cannot rewrite a pinned old assertion. No check, accepted
data freshness, publication or reuse authority follows from coverage.

Required `partition-window-inputs:1` is a separate workspace semantic fence;
`partition-invocation:3` remains unchanged. Required-contract checks are
bidirectional: old invocation3 readers refuse new stores and new readers refuse
old stores missing the window key, even for omitted task fields. Keep matched
historical readers. No implicit migration, relabeling or resealing is authorized.
Physical SQL, catalogue domains, lf/2 headers and standalone lf/1 are unchanged.
Omitted task fields preserve existing Definition wire preimages.

Python `RequiredInputWindow` specifications and prepared YAML normalize to the same
task field and native engine. This document records implementation authority and
schema adaptation, not qualification. For live gates, use the [coordinator state route](../../development/WORKFLOW.md#start-or-recover).
