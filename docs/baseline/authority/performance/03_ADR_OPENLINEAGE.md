# ADR RF-OBS-001 — Attempt-scoped, optional OpenLineage collection

**Status:** FEATURE_DIRECTION_APPROVED, NOT_IMPLEMENTED, NO QUALIFIED PRODUCER/RECEIVER.  
**Date:** 2026-10-15.  
**Existing architectural boundaries:** Rust-owned orchestration and mutable state authority; D06 IPC, D07 store, D08 worker supervision, D10 artifacts, D11 publication, D15 security, D16 reporting, D18 qualification.  
**Decision:** OpenLineage is a first-class **optional observability protocol**, not the transaction log, definitive success oracle, or mandatory infrastructure dependency.

## Core semantic rule

**Runtime observations describe producer-reported work; Rustflow controls durable orchestration facts, result validity, and publication.** A `COMPLETE` from Spark/DuckDB does not prove a Rustflow task attempt exited, output bytes were durably installed, all external writes committed, or a previously accepted workspace head should advance.

## Association/transport flow

```text
Task invocation (workflow run + task attempt + scoped observation intent)
    | bind unique OpenLineage parent Job namespace/name + Run UUID
    | issue per-attempt ingress route, credential and bounded policy
    v
Qualified data processor (PySpark, DuckDB via opted-in extension, dbt wrapper, etc.)
    | OpenLineage RunEvent(s), ParentRunFacet when supported
    | bounded authenticated loopback HTTP OR isolated per-attempt file spool
    v
Rustflow ingestion boundary [untrusted JSON, not user execution authority]
    | authenticate ingress context; validate schema/limits/version/facets
    | verify registered parent/scope; deduplicate exact receives; record gaps
    | append observations and coverage states through sole metadata owner
    v
Read-only attempt projections and cross-task dataset lineage graph
    | observations available to explanations, checks and optional export
    | only separately verified authoritative input/result contracts can
    | enable reuse or accepted revision publication
```

OpenLineage `ParentRunFacet` is the primary semantic convention for linking downstream jobs to the orchestrator task attempt. Spark supports `spark.openlineage.parentJobNamespace`, `parentJobName`, and `parentRunId`. The parent **Run ID must be generated per Rustflow attempt**, not per task name or DAG; one attempt can produce many child jobs/runs. Merely knowing a parent UUID is *not* authentication. A valid event also needs a scope-bound trusted arrival path (authenticated channel or verified guarded spool), an expected namespace/job and a permitted producer identity. Untrusted self-declared association is quarantined or marked unverified, not attached as if cryptographically proven.

For producers unable to set `ParentRunFacet`, explicit per-attempt spool/ingress binding can establish *arrival-channel scope*, but cannot be presented as producer-verified lineage. Retain `association_method = parent_facet_verified | scoped_ingress_only | unattributed | rejected`, with provenance.

## Minimum internal record contract (design-derived, NOT IMPLEMENTED)

```text
ObservationScope {
  workspace_incarnation; workflow_run_id; task_attempt_id;
  allowed_parent_namespace; allowed_parent_job; allowed_parent_run_uuid;
  selected_transport; expected_producer_ids; auth_scope_ref;
  observation_profile_id; expiry_and_flush_deadline
}
ObservationReceipt {
  receive_sequence; ingest_time_utc; event_time_utc_if_supplied;
  raw_event_digest; event_schema_url_or_version; event_kind;
  child_job_namespace_name; child_run_id;
  association_method; validated_parent_id_if_any;
  issuer_transport_id; observed_facets_and_digest;
  redaction_version; rejection_or_gap_reason_if_any
}
ObservationCoverage {
  scope_id; observed_child_run_count; received_events;
  duplication_and_loss_indicators; input_output_schema_lineage_presence;
  delivery_status; required_evidence_verdict; inspection_capability
}
```

These are logical records, not production JSON/Rust structs, DB schema or a claim of OpenLineage protocol version support. Actual schema/version, framing, size/time/collection limits and local security bindings must be qualified and locked. Preserve received producer event times as *observed timestamps*, not authority for ordering; Rustflow's receive sequence provides local causal ordering.

## Supported mode design

| Mode | Behavior | Failure/unsupported behavior |
|---|---|---|
| Disabled | No OpenLineage receiver; ordinary task still runs; no lineage coverage implied | No open port, SDK injected agent or mandatory account |
| Best effort | Configure a supported existing emitter and collect permitted events | Task still executes; missing/late/dropped events marked `INCOMPLETE`/`UNKNOWN`, not empty lineage |
| Required | Task requests named facets/datasets/producer-coverage policy; explicit observation barrier | `OBSERVATION_INCOMPLETE` prevents satisfying *that observation contract*; whether it also gates publication follows its declared check policy. It does not invent task process failure |
| External / remote | Operator-configured durable transport/collector when remote job can outlive ephemeral Rustflow receiver | Local ephemeral listener cannot promise future remote events; fail unsupported required coverage unless a qualified durable delivery arrangement exists |

**Local transports:** authenticated loopback HTTP `POST /api/v1/lineage` under a bounded task-scoped receiver, plus a designated per-attempt append-only file spool where client supports it. File transport is described by OpenLineage primarily as suitable for testing; for cluster executors it may write to inaccessible or conflicting files. Do not claim file transport is a universal durable remote-delivery mechanism. If Rustflow responds with HTTP success, that must follow durable receipt under the selected store policy. Closing the collector awaits qualified bounded flush/drain, but never assumes every async event actually arrived.

**Inbound event safety:** bound/decompress safely before allocation; validate spec/`_schemaURL`, allow known facet structures and preserve unknown bounded fields only under policy; enforce depth, string, total bytes/events/time and per-source queues; authentication without putting secrets into logs or URLs; reject cross-workspace/attempt spoofing and duplicate conflicting identities; persist exact duplicate digests idempotently; retain distinct events even when they share event time/kind; redact SQL literals/PII as configured **before** durable raw retention; escape values in UI/static exports; never turn event SQL, field expressions or URIs into executable code, filesystem paths or trusted backend query identifiers. No remote HTTP listener or telemetry by default.

## Data-aware planning boundary

OpenLineage dataset input/output facets and column lineage can populate an **observation graph** attached to the task-attempt execution graph. A graph edge may be `DECLARED`, `STATICALLY_INFERRED`, `RUNTIME_REPORTED`, or `INDEPENDENTLY_VERIFIED`; coverage and version strength are separate dimensions. An emitted source table name alone is **not** a stable snapshot or content version. Only qualified content/snapshot/freshness identity and existing conservative fingerprint/check/reuse contracts can drive caching, repair or publication. Lineage events are never a shortcut to SQL semantics or a promise of exactly-once remote effects.

**Emit direction (second increment):** Rustflow may emit its own OpenLineage job/run lifecycle and parent relationships to external catalogs using a qualified compatible producer. No external OpenLineage catalog is necessary to receive events locally. Namespace must be stable and privacy-safe across installed releases; job identity and attempt/run identity should be versioned and disambiguated. Outbound delivery failures are reported separately from core durable task completion, unless the user explicitly configures a required external-report contract.

## Accepted initial integration targets

1. Local synthetic event producer + official schema fixture: ingest, retain, inspect and correlate.
2. PySpark/Spark agent: inject parent facet, capture supported real `START`/completion and input/output records, test retry/child-job hierarchy.
3. DuckDB + optional DuckLineage extension: qualify actual extension release/build, queue loss/backpressure and supported query classes; do not silently install community extensions or claim complete transactional coverage.
4. dbt/other systems: consume existing OpenLineage events without forcing them into SQL parsing; optional SQLGlot remains an independent **static inference** adapter.

## Acceptance scenarios (NOT RUN)

- RF-OL-AT-01: two retries with same logical task name but distinct attempt UUIDs; all child events attach only to correct attempt.
- RF-OL-AT-02: 3 child jobs, reordered lifecycle events, duplicate identical receive and same-timestamp differing facets; preserve distinct facts, dedup exact duplicates, retain receive order.
- RF-OL-AT-03: spoofed parent UUID/cross-workspace ingress, wrong job namespace or unregistered producer; rejected/quarantined without attachment or unsafe command execution.
- RF-OL-AT-04: producer `COMPLETE` followed by Rustflow process failure, corrupt artifact or failed validation; published head remains unchanged, observation remains viewable as reported only.
- RF-OL-AT-05: missing/late/truncated event or async emitter drop; best-effort yields visible incomplete coverage; required contract blocks as specified; no fabricated no-change lineage.
- RF-OL-AT-06: hostile facet/SQL/URI/schema recursion/compression bomb and log injection; bounded memory/CPU/storage; safe escaped output; no privilege escalation.
- RF-OL-AT-07: kill receiver before and after durable receipt ACK, restart inspection and reconcile dedup; receipt cannot imply unpersisted event.
- RF-OL-AT-08: no OpenLineage support installed, all default R1 task behavior and offline inspection continue; no new network service.
- RF-OL-AT-09: actual Spark and DuckLineage integration coverage under a pinned, qualified producer version; document missing or unsupported facets explicitly and benchmark observability overhead separately.
- RF-OL-AT-10: remote job emits after local CLI exit; no false promise of captured event; durable external collector qualification required for guaranteed remote observations.

## Primary references

- https://openlineage.io/docs/spec/facets/run-facets/parent_run/
- https://openlineage.io/docs/integrations/spark/configuration/spark_conf/
- https://openlineage.io/docs/spec/object-model/
- https://openlineage.io/docs/spec/facets/
- https://openlineage.io/docs/client/python/configuration/
- https://openlineage.io/docs/client/java/configuration/
- https://github.com/duckdb/community-extensions/blob/main/extensions/duck_lineage/description.yml
