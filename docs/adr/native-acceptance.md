# RF-DATAOPS-001 / RF-SDK-FIRST-002: native authority for durable acceptance

**Status:** Adopted product architecture. This decision is not a qualification
result for every provider, profile, or distribution.

## Context

RustFlow accepts declarations from multiple frontends and can run ordinary
prepared Python, including established external SDKs. Neither authoring nor an
external executor can establish that a result belongs to the exact subject and
version being accepted, or that the caller still owns the workspace transaction.
Treating provider success as publication would bypass those checks and could
change the current accepted version after a concurrent or uncertain operation.

## Decision

Python and YAML share one native planner and scheduler. Use prepared Python and
established SDKs for ordinary integration instead of duplicating vendor clients.
External execution can propose results; it cannot change accepted native state.
The store validates the exact expected parent and required checks independently,
then writes through a fenced transaction. Results are immutable; durable
acceptance changes pointers and history, rather than rewriting result bytes.

Trust is specific to the admitted operation. Credential-bearing ordinary Python
requires explicit permission under its applicable policy. Preserve the
restrictive mode, keep credentials out of stored provenance and fingerprints,
and do not promise non-exfiltration for arbitrary trusted code.

## Consequences

An integration can gain a new executor without gaining a new scheduler or
publication path. A failed, stale, or unverified check leaves the accepted
version unchanged. Inspection can show retained outcomes without importing the
author's code or contacting the provider. Uncertain external effects and inactive
restore remain distinct from ordinary reruns.

See [native engine boundaries](../architecture/engine.md) for component ownership.
