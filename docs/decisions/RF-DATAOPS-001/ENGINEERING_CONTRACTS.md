# Engineering contracts for the current implementation

This document specializes the adopted full-release report to the source actually supplied. Existing invariants remain unless an explicit amendment says otherwise. New names below are implementation contracts to introduce, not claims that the APIs already exist. Keep modules cohesive and adapt names to an existing equivalent symbol rather than creating two authorities.

## E01 — One engine and one set of meanings

The native `workflow.rs` / `PythonWorkflow` path already executes real work. Evolve it into a consumer of the common normalized plan/frontier contracts. Do not add an independent asset runner, provider-owned scheduler, Python policy evaluator or second mutable asset catalog.

Use the current seven-crate boundaries. Pure records and encodings belong to `flow-model`; normalization/planning/policy/eligibility functions to `flow-core`; Python/YAML/dbt conversion to frontends; transactions/receipts and derived indexes to `flow-store`; physical processes/data/provider operations to `flow-runtime`; read models to `flow-inspect`; command composition to `flow-cli`.

The current project uses `serde_json::Value` extensively. Add typed extension records at consequential boundaries and validate their serialized forms. This amendment does not authorize a wholesale rewrite of all existing values or a crate/service proliferation exercise. Share the same serialized schema registry and reason vocabulary.

## E02 — SDK bundle and bootstrap, not an ever-growing source string

**Current seam:** `python_worker.rs::AUTHORING_SOURCE/authoring_fragments`, the builder's `SDK.len() > 16384` check, `TASK_AUTHORING_SDK` delivery, `builder.py`/`bootstrap.py` reconstruction and `_install` in `authoring.py`.

**Selected direction:** One content-bound, versioned SDK bundle shared by the normal installed package, builder and worker. A small bootstrap obtains an explicitly authorized package handle/reference and loads only the manifest-declared modules. The whole SDK does not need to fit in one control-frame budget or one source file.

Introduce `SdkBundleManifest` with bundle format version, protocol compatibility, canonical relative module names, module digests/byte lengths, entrypoints and an aggregate content identity. Module ordering and names are canonical. Module traversal, duplicate names, ambient module substitution and undeclared imports from the project are rejected at the trust boundary. The bundle identity enters environment/implementation provenance where the existing embedded source identity did.

For local native workers, prefer an already materialized, native-verified, immutable host-local bundle behind the existing supervised worker/content-guard machinery. Open/verify the exact content under an appropriate guard or stable handle, not a pathname that can be swapped between verification and execution. Keep private descriptors/handles scoped to the invocation. Different OS mechanisms may implement the same contract. Independent provider jobs use an explicitly versioned prepared image/SDK capability, not a magic shared local path.

Do not require a live package server, network installation, `pip` at task launch, a resident Python interpreter or a private uv API. Shipping the wheel and its native bundle representation should be a build-time conversion of one source package; there must not be separate hand-maintained SDK implementations.

Define distinct finite profile budgets for total SDK bytes/modules, individual module size, package lookup/verification work and per-invocation memory. Derive and qualify usable defaults from the shipped full SDK and the existing performance targets. Do not insert guessed limits into the immutable baseline or inflate unrelated task payload/deadline allowances. Control frames remain bounded; package data counts against its own explicit artifact/bootstrap budget and the parent aggregate memory budget.

Qualification must cover wrong bundle/protocol, reordered/duplicate/missing modules, oversized declared or actual content, early EOF, modified or equal-content-replaced paths, source deletion, installed/injected parity, genuine worker execution and passive native inspection with Python unavailable. A failed package verification must precede author code execution. Fresh workers and permission/quiescence ordering remain.

## E03 — General output sets and actual stored-format history

**Current seam:** `scalar_output.rs`, `task_output.rs`, `task_completions.rs`, `scalar_outputs.rs`, `task_files.rs`, `schema.sql`, `data_inputs.rs`, SDK `Task`/`OutputRef`/output metadata.

Introduce a `DeclaredOutputSet` and validated `OutputSlotSet` for zero, one or multiple named outputs. Single `result` remains an ergonomic default; named/multiple scalar and file outputs use the same contract. A user should not need different orchestration patterns merely because a port is named or optional.

Each completed declared slot has explicit presence. `PRESENT(null)` is not `ABSENT`; an empty managed file is present; `FAILED` is an execution outcome, not an absence marker; an omitted required evaluation or omitted completion field is not inferred success. A successful optional omission must be explicitly reported according to the registered protocol. Zero-output effect tasks are allowed under their declared effect/acknowledgement contract without inventing a dataset.

Validate the full proposal before committing any output-set acceptance. Required slot coverage, optional omission declarations, duplicate/unknown port names, codec/schema compatibility, aggregate size and task/attempt binding are independent native checks. A worker never supplies authoritative ResultId, publication authority or ownership generation.

Store and lookup outputs by an exact producing attempt/command and port key, with unique content ResultId separate from provenance. Where an admission command currently identifies one attempt, preserve that relationship explicitly; do not silently reuse command identity for replacement attempts. A generalized projection key must accommodate multiple ports. Keep scalar/file storage mechanics behind a common validated output-set boundary rather than persisting overlapping authorities.

Multiple file stages need individually named, native-owned staging records and aggregate reservations. All installation/receipt/publication ordering must retain crash safety and descriptor cleanup. Shared computation does not automatically imply atomic asset publication; release grouping is a separate policy.

**Compatibility:** The current exact SQLite signature/digest guard is intentional. Keep it. Register a successor schema/format boundary and enumerate actual candidate digests/readers before changing it. Retain original data, receipts, ResultIds and old schema bytes. Old store refusal is acceptable when explicitly documented; silent mutation or destructive recreation is not. Define supported upgrade/import cases from actual retained versions. Imported backups remain inactive and do not acquire remote continuation authority. Pure historical candidate fixtures can use matched readers without creating permanent compatibility shims for every unshipped intermediate state.

Required tests include equal content through different ports, mixed scalar/file sets, optional absence, wrong selected port, forged producer, stale stage, malformed proposal, budget exhaustion, atomic failure, interrupted commit/ACK, source-free readback and old-store handling. Preserve the current eight named-port witnesses rather than replacing them with mocks.

## E04 — Credential use must permit ordinary data operations safely

The existing secret-bearing task mode deliberately limits output to an acknowledged null/failure and drops sensitive logs. Preserve its compatibility and negative tests. Generalized output support must not accidentally accept secrets simply by admitting more codec or port shapes.

Add a `CredentialUseContract` and result-reporting mode for trusted shipped provider operations. It binds authorization to the exact driver/build, account/resource scope, requested operation, declared report/output subjects and private credential delivery mechanism. The driver reports permitted nonsecret dataset/version references, checks and metrics through native validation. Raw credentials, connection strings and credential-revealing hashes are never part of identity, provenance, intent parameters, stored errors or reports.

A standard credentialed SQL/dbt/object job must not force the author to bypass the SDK's credential mechanism or write an orchestrator wrapper to produce its data result. Support this through shipped components with explicit allowed output semantics. More general Python tasks need an explicit reviewed reporting policy; do not grant arbitrary output authority merely because a credential was supplied.

Use baseline D04/D15's honest threat model: credentials resolve only at the authorized worker/adapter boundary; streaming known-literal redaction/minimization is bounded; transformed secrets and malicious exfiltration are not comprehensively detectable. Do not promise automatic general information-flow control. Any expansion of the reporting policy must state exactly which guarantees it offers and preserve the restrictive mode.

Move hostile completion tests toward stable protocol-level injection or qualified fake-worker fixtures so an innocent `_output_metadata` refactor does not stop a security test from reaching the native guard. Assert both the expected rejection boundary and absence of persisted sensitive data/credential-derived identity. Retain existing failure history.

## E05 — Assets bind data, not process names

Add `AssetKey`, scoped `AssetDefinition`, `ProducerBinding`, `AssetBinding`, `MaterializationRecord`, qualified `ExternalDataRef` and virtual definitions. Reuse existing attempts, results, check/acceptance concepts and facts. Changing the task path, physical table URI or provider implementation does not silently change logical identity or bypass definition/environment invalidation.

Normalize task-only, asset-only, mixed, external and virtual authoring into one `DefinitionBundle` / `NormalizedGraph`. Preserve data dependencies, control dependencies and observed lineage as distinct edge classes. Track selected outputs, necessarily produced outputs and actual declared write/effect footprint. One dbt operation can produce multiple assets without a process per asset or duplicate authored task declarations.

External references expose identity strength, read-pinning capability and expiry. A mutable location plus observation timestamp is useful but not immutable. Checks can inspect unpublished candidates; they must not require prior acceptance and introduce a circular gate.

## E06 — Shared plans, partition relations and full composition

Introduce native `PartitionSpaceRevision`, sparse `PartitionSubset` and composable `MappingRelation` with bounded forward and conservative inverse queries. Include static/time/dynamic axes, explicit valid tuples, calendar/tzdb identity, retirement and membership revisions. Do not allocate every combination of several dimensions. A logical self-edge with a bounded lag can be an acyclic instantiated dependency chain.

Policy input explicitly includes captured evaluation time, facts/projection cut, domain memberships and durable temporal state. A `PolicyExpr` supports the report's full Boolean/event/status/time/correlation/quantifier/temporal composition. Separate demand, readiness, planning, resource admission and acceptance. TRUE/FALSE/UNKNOWN is semantic; UNKNOWN under negation cannot authorize work.

Stable `Demand` identity includes the appropriate causal occurrence/version, target/cohort and policy revision. Repeated evaluation of a still-true predicate is not unlimited new demand. Commit cursor advancement, state transition and retained demand/outbox intent atomically. Temporal predicates, debounce, coalescing and budgets survive invocations. A bounded evaluation must retain continuation and next-wakeup requirements rather than scanning all history or quietly dropping work.

The common planner accepts normalized definitions, exact snapshot facts and explicit planning budgets and returns a retained `PlanProposal`: targets, selected producers, pinned input references, readiness classes, required checks, footprints and explainable actions. The existing public source workflow becomes a client of this path, not a separate shortcut with weaker semantics. Reference and optimized planners must agree on reasons and input identities as well as selected tasks.

## E07 — One publication snapshot with independently useful bindings

Keep D11's one expected-parent acceptance authority. Publish selected independent asset changes by updating the relevant bindings inside one immutable snapshot; define explicit release groups when consumers need a consistent set. Do not invent separately authoritative mutable per-asset heads.

The selected persistent map has canonical structurally shared nodes and a new registered identity/version. Independently derived golden vectors must demonstrate order/batching invariance and domain separation. Keep old identities untouched. Validate references and hold reader/candidate/accepted roots through GC. Make actual O(N) legacy cost and O(changed paths) successor work observable; no benchmark result is assumed.

Publication validation includes relevant read subjects, release/member-set predicates, check/context revisions and expected prior state—not just overlapping writes. The A+B≤1 disjoint-write counterexample and new-member phantom witness from the report remain required tests. A successor/rebase is an explicit new retained plan, not hidden mutation of an approved plan.

Physical visibility has three different contracts: managed/staged; provider-atomic within its precise supported unit; and observed in-place. A rejected candidate preserves prior physical data only where the storage contract actually supports that statement. A local metadata CAS is not a transaction across arbitrary warehouses.

## E08 — Provider and finite-operation contracts

Separate `JobDriver`, `DataAdapter` and `Publisher` capabilities internally. Shipped user resources/components compose them so common work does not require custom glue. Declare stable submission token/lookup scope, handle retention, response uncertainty, cancellation confirmation, source-version/read capability, schema/partition inspection, validation, staging and publication atomicity separately.

Durable intent precedes permission/dispatch. Lost responses are reconciled using the original identity or remain UNKNOWN. CLI exit is neither job failure nor termination; remote reservations remain until observed terminal release under policy. Cleanup owns recorded resources and survives restart; it never guesses destructive targets.

Keep OpenLineage as producer-owned observation interchange. Preserve distinct discovery/ingestion/application cuts and event identity; runId is not a unique event key. No new live receiver or implicit remote execution authority.

Portable PostgreSQL is an optional deployment profile through the same logical transactions. SQLite local storage remains the default local architecture. Shared pre-dispatch authority is mandatory on replaceable runners. Fencing native metadata writes does not cancel already-issued external requests; takeover reconciles unresolved work. Backup/restore remains inactive unless a separate qualified continuation protocol applies.

## E09 — Practical user experience and full-release proof

Shipped profiles hide routine budget/configuration repetition while keeping consequential choices visible. Standard asset/task declarations, SQL/dbt execution, partition mappings, check selection, historical repair, notifications and wake recipes must be usable without custom cursors, polling loops or acceptance ledgers.

Passive inspect uses stored facts and versioned read models without importing Python, connecting to providers or writing state. Show as-of time/cut, observation lag, current accepted health, latest refresh outcome and completeness independently. A read-only browser must be authenticated, bounded, accessible and optional to start. Unknown state must not be painted healthy.

Retain the original numerical performance targets and operator support program. Add differential, fault, provider/platform and usability workloads for the expanded model. No task count, synthetic service or source checksum substitutes for end-to-end qualification. Installation of this change kit changes none of the existing approval or qualification outcomes.
# Effective supersession

Read [RF-SDK-FIRST-002](../RF-SDK-FIRST-002/DECISION.md) first. It amends
E04/LF-DX005 to explicit trusted ordinary-Python results and E08/RF-DA-18/
LF-DX019 to SDK-first external execution, rather than a maintained provider
catalogue. Native semantics, boundedness, private credential delivery, exact
checks/acceptance and selected support/profile obligations remain required.
Provider PASS is not a native exact-version check or publication acceptance.
