# RF-SDK-FIRST-002: use ordinary prepared Python for external integrations

**Status:** Adopted product direction, not provider, profile, or release qualification.

## Context

Most external integrations need an existing client library, not a new engine
extension. A broad maintained provider catalog would duplicate those clients and
tie local workflows to a catalog release. But letting SDK calls commit durable
results would put workspace ownership and validation outside the native engine.

## Decision

Use ordinary prepared Python and established SDKs by default. Python and YAML
lower to common native semantics: tasks and optional assets share one planner,
scheduler, and fenced writer. This supersedes RF-DATAOPS-001 where it implies a
broad maintained provider catalog or provider-only credentialed results; it does
not supersede the native data, repair, or lifecycle obligations.

- **E04 / LF-DX005:** Retain restrictive credential mode, plus a separate,
  explicit policy that lets authorized trusted Python use private credentials
  and return useful declared results. Trust to construct or execute is not
  validation, and neither is acceptance. Credentials and credential-derived
  fingerprints never enter stored provenance or reuse keys. Bounded diagnostic
  redaction cannot guarantee that arbitrary trusted code will not exfiltrate or
  transform a secret.
- **E08 / RF-DA-18 / LF-DX019:** Keep `provider_operation` as an optional,
  explicitly selected executor seam. It is not an adapter SDK, dynamic plugin
  system, or a prerequisite for ordinary Python. Delegate dbt transformations
  to dbt; RustFlow interprets declared artifacts and maps relevant facts to
  native assets and checks. New maintained providers need a concrete owner and
  a support-scope decision.
- **RF-DA-14:** Keep canonical, efficient incremental publication at approved
  scale, with exact-version checks and expected-parent acceptance. Choose the
  representation by correctness and measured cost, not by assuming a named
  algorithm is qualified. Provider success never grants native acceptance.

## Engineering guarantees

| IDs | Retained requirement |
| --- | --- |
| SF-01 / SF-04 | Rejected declarations and malformed binder inputs cannot panic or partially mutate calls, edges, paths, outputs, or occurrence counters. Valid naming stays stable. |
| SF-02 / SF-03 | Explicitly permitted prepared multi-module projects run with their declared dependencies, without ambient installation or site hooks. Separately authorized trusted Python can return useful results with private credentials. |
| SF-05 / SF-06 | Executor selection, descriptor grammar, artifact and semantic identity must agree. Keep physical layout, required semantics and provenance separate in `lf/2`. |
| SF-07 / SF-08 | Keep Rust and Python readable and public APIs explicit; preserve installed and embedded SDK behavior parity when qualifying both. Prefer validated domain types at consequential seams; serialize at wire and store boundaries, retaining their meanings. |
| SF-09 / SF-10 | Local assets, exact-version checks and inspection need no vendor catalog. Reuse, partitions, repair and concurrency use the same engine and need measured public-path evidence. |
| SF-11 / SF-12 | RF-A01–32 and R2-N01–03 retain their dispositions and ownership. Contributor entry points expose the product premise and affected engineering boundaries before changes. |

## Consequences

Local assets, checks, and repair need no vendor catalog. Partitions, conservative
reuse, producer-owned durable observations, finite automation, remote lifecycle,
and on-demand inspection remain product obligations, not features waived by the
local candidate. The [profile decision](operational-profiles.md) separates the
selected shared deployment from local core. The [native acceptance decision](native-acceptance.md)
explains why those paths share a writer.

Operator entry points: [explicit Python preparation](../formats/prepared-python-project-v1-candidate.md)
and [candidate capabilities](../reference/candidate-capabilities.md).
