> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Finite future-calendar bindings (candidate)

Current native workspaces require `partition-time:2`. Register the existing
`partition_time_axis` payload with the exact TZif bytes as lowercase `tzif_hex`,
an existing sparse `space_revision_id`, its named axis and explicit `start_utc` /
`end_utc` decimal strings. The horizon is finite; it is not inferred from the
machine clock, timezone name, task or consumer.

Supported TZif v2/v3 POSIX footers extend the last explicit transition. The footer
must agree with the last stored offset where a subsequent second is representable;
a contradictory/unspecified boundary refuses. No-transition files use the footer
for the entire requested horizon. Empty footers retain explicit-only semantics and
exact prior calendar identities; they do not extrapolate. Pre-first-transition
history, unsupported versions, leap seconds and unproven horizons still refuse.

Use the existing `asset time-axis` and `asset time-window` commands with the exact
binding ID. A fold returns every UTC branch independently of sparse membership;
tenant-distinct members at one instant do not create calendar ambiguity. A gap is
not missing membership. HOUR/DAY queries retain local-civil durations, including
23/25-hour days. No check, data acceptance, publication or reuse is inferred.

Python and prepared YAML keep the existing explicit native partition assignments
and mapped/required-window inputs. The worker's `partition_key` context contains
the exact TIME binding, source digest, horizon and derived calendar contract ID.
New nonempty-footer calendars use `PINNED_TZIF_CALENDAR_V2` / finite POSIX identity;
the original bytes remain authoritative. Captured materializations retain complete
coordinates, not only member indices or space IDs. Completed source inspection and
replay reconstruct retained original-cut history without reloading source files.

Old time1 stores require their matched historical readers. New and old readers
refuse crossed stores in both directions, even when a particular task omits a TIME
pin. Invocation3/window1, SQL, lf/2 layout and standalone lf/1 remain unchanged.
There is no automatic migration, relabeling, resealing or new background service.

This is in-flight development, not activation acceptance or task qualification.
Whole-operation budgets remain unchanged; support/capacity is only as broad as the
recorded full-path witnesses. Synthetic footer oracles are not a claim that every
ordinary timezone file, horizon or composed history fits a profile.
