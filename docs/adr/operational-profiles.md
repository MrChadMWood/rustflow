# RF-DATAOPS-001 / RF-SDK-FIRST-002: bind operations to explicit profiles

**Status:** Adopted authority and qualification boundaries. No approved default
operational profile or cross-platform support is implied.

## Context

Filesystem behavior, process controls, storage authority, and resource ceilings
are part of the operation's contract. A permissive fallback could turn a safe
refusal into excess work or admit a workspace under different assumptions.

## Decision

The current data commands require a complete materialized candidate profile and
explicit `--candidate-profile`. Profile identity binds the canonical profile
payload, including target, store, feature selections, and limits; it is not a
filename. Use the workspace's exact profile for workspace operations. A profile
with raised limits is a different test input, not evidence for the original.

Charge bounded admission before growing data or starting work. Nested operations
borrow the containing resource allowance and deadline; a new helper, cache hit,
or restarted process cannot grant authority or renew an existing allowance.
Hard process-tree and memory enforcement marked `NOT_RUN` is not qualified by
successful parser or work-meter checks.

SQLite is the local architecture. **LF-DX024** retains PostgreSQL as the
selected shared transactional authority for delivery and qualification. It is
optional to deploy and does not gate local core. Shared authority must exist
before dispatch and preserve durable intents, fencing, and remote uncertainty;
uploading a SQLite copy at exit is not equivalent. Further unresolved deployment
selections are decision pending, not cancelled or qualified.

## Consequences

Profile selection, operation authorization, runtime activation, and qualification
are separate decisions. Use the [candidate capability table](../reference/candidate-capabilities.md)
to choose the actual local route and [storage operations](../runbooks/storage.md)
for workspace handling. LF-T043 target qualification and LF-T044 performance
verification remain separate from a focused run on one prepared host.
