# LocalFlow — Final reference register

**Revision:** 1.1-final · **Primary-source review date:** 2026-10-14

## Authority and freshness

Current operator instructions and supplied authoritative material control product intent. Primary sources constrain factual claims; they do not add features or approve release targets. A02 consists of design recommendations, not a complete original operator transcript. The finalizer did not consult the previous author’s hidden reasoning.

The 39 external entries were reopened and inspected at the indicated sections. CURRENT_VERIFIED means the narrow factual observation was supported on the review date, not that the dependency was installed, security-qualified, licensed for redistribution, or guaranteed unchanged in the future. HISTORICAL_CONTEXT denotes a dated precedent even when its page was successfully rechecked. CANDIDATE_NOT_QUALIFIED is the status of possible implementation use. UNVERIFIED_CURRENT and SUPERSEDED are reserved for unresolved or displaced external claims; no necessary active premise is hidden under either label. NOT_APPLICABLE is used for non-web authority classification, not to waive product evidence.

No byte-exact web snapshot was retained, so external content hashes are deliberately null. Source URLs, inspected sections and access limitations are supplied instead. All locally supplied inputs are retained and digest-bound. Source-currentness is a point-in-time audit, not continuous monitoring.

## Supplied and reconstructed sources

<a id="a01"></a>
### A01 — Original TRS author instructions

File: [inputs/01_TRS_Author_System_Prompt.md](inputs/01_TRS_Author_System_Prompt.md). Supplied process authority; not an approval of candidate implementation choices.

SHA-256: `aff40f349b8bb50406e15340f385e7d8ccf7887f9afa42e4ce92f7ad27a545ae`.

<a id="a02"></a>
### A02 — Three supplied project-design comments

File: [inputs/02_project_reference_notes.md](inputs/02_project_reference_notes.md). Supporting product-design proposals. Source for requirements interpretation, not a verbatim operator approval transcript.

SHA-256: `c9d5a94b0bb5dec2255f4f38c71a62a46a0df383b5f4f6ad09694391e8d3b292`.

<a id="a03"></a>
### A03 — Current independent finalizer instructions

File: [inputs/03_TRS_Finalizer_System_Prompt.md](inputs/03_TRS_Finalizer_System_Prompt.md). Current delegated audit/repair instructions and required final deliverables; highest supplied task authority beneath the user message.

SHA-256: `737955cf49d326124609bf469f6f95f7cca58469bdb6baef06624fb2b6feec49`.

<a id="a04"></a>
### A04 — Recovered operator-context summary

File: [inputs/operator-context-reconstruction.md](inputs/operator-context-reconstruction.md). Secondary contextual reconstruction; cannot supply missing detailed approvals.

SHA-256: `6864060b9bceeb6f0788f9a10106de9ae27de641b42015b8c0bdafd3eaa93642`.

<a id="a05"></a>
### A05 — Original candidate archive

File: [candidate/LocalFlow_TRS_v1.0_2026-10-14_ORIGINAL.zip](candidate/LocalFlow_TRS_v1.0_2026-10-14_ORIGINAL.zip). Historical candidate retained byte-for-byte; final package supersedes its normative authority, not its historical existence.

SHA-256: `73eb75638bb863d2c47f3abf69b45146c13beeda051b99003757829f6f6439a7`.

## Primary sources

<a id="s01"></a>
### S01 — Apache Airflow release notes

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Apache Airflow release notes](https://airflow.apache.org/docs/apache-airflow/3.3.2/release_notes.html). **Observed revision:** 3.3.2; release dated 2026-09-17. **Checked:** 2026-10-14.

**Inspected:** 3.3.2 release entry, dated 2026-09-17.

**Supported claim:** The reviewed stable documentation identifies Airflow 3.3.2. This is the chosen comparison baseline, not a runtime dependency.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s02"></a>
### S02 — Airflow 3.3.0: Stateful Tasks and Multi-Language Support

**Publisher:** Apache Software Foundation. **Fact status:** HISTORICAL_CONTEXT. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Airflow 3.3.0: Stateful Tasks and Multi-Language Support](https://airflow.apache.org/blog/airflow-3.3.0/). **Observed revision:** 3.3.0; 2026-07-06. **Checked:** 2026-10-14.

**Inspected:** Publisher release article dated 2026-07-06; state stores and task-language scope.

**Supported claim:** State stores, selected crash-safe job reconnection, expanded partition capabilities and experimental language-task support already exist; these are not blanket product novelty claims.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s03"></a>
### S03 — Dags: task dependencies, branching and trigger rules

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Dags: task dependencies, branching and trigger rules](https://airflow.apache.org/docs/apache-airflow/3.3.2/core-concepts/dags.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Trigger rules and branching; early one_success; dependency behavior.

**Supported claim:** Documents familiar authoring constructs and trigger-rule behavior, including early one_success eligibility. Reference for the bounded familiarity profile.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s04"></a>
### S04 — Dag Runs: status and task-instance history

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Dag Runs: status and task-instance history](https://airflow.apache.org/docs/apache-airflow/3.3.2/core-concepts/dag-run.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Dag Run Status and Task Instance History, including leaf-status and XCom-history caveats.

**Supported claim:** Documents leaf-based run status, clearing and retained attempt history. Historical XCom/rendered-field preservation is not assumed from that history alone.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

**Access qualification:** Initial retrieval failed; retry of pinned 3.3.2 URL succeeded; relevant history/status section verified.

<a id="s05"></a>
### S05 — Dynamic Task Mapping

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Dynamic Task Mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html). **Observed revision:** Observed banner: Airflow 3.3.2; stable URL is mutable. **Checked:** 2026-10-14.

**Inspected:** Named mapping and task-generated mapping; observed page version banner 3.3.2.

**Supported claim:** Mapped tasks and map_index_template display naming already exist. Stable business-key identity in this TRS is an explicitly defined local contract, not a claim that Airflow has no mapping.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

**Access qualification:** Pinned path failed twice in retrieval; same primary documentation accessed through stable alias with explicit 3.3.2 banner.

<a id="s06"></a>
### S06 — Public Interface for Airflow 3.0+

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Public Interface for Airflow 3.0+](https://airflow.apache.org/docs/apache-airflow/3.3.2/public-airflow-interface.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Public interface and airflow.sdk.

**Supported claim:** airflow.sdk is the documented authoring surface. It is a vocabulary reference; this specification does not promise namespace or provider compatibility.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s07"></a>
### S07 — Deferrable Operators and Triggers

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Deferrable Operators and Triggers](https://airflow.apache.org/docs/apache-airflow/3.3.2/authoring-and-scheduling/deferring.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Deferrable operators, triggerer and continuation limitations.

**Supported claim:** Airflow deferral uses a triggerer. A finite-lifetime local implementation needs explicit wake-up invocations instead of claiming work happens after all processes exit.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s08"></a>
### S08 — Blueprint README

**Publisher:** Astronomer. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Blueprint README](https://github.com/astronomer/blueprint). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Template/component declarations and custom configuration-validator documentation.

**Supported claim:** Blueprint composes typed, versioned templates into Airflow DAGs through YAML. Its documentation distinguishes JSON Schema constraints from custom Python validators.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s09"></a>
### S09 — Blueprint dependency manifest

**Publisher:** Astronomer. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Blueprint dependency manifest](https://github.com/astronomer/blueprint/blob/main/pyproject.toml). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Project dependencies in mutable main pyproject.toml.

**Supported claim:** Manifest declares apache-airflow as a dependency. This supports excluding that package from the mandatory native runtime.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s10"></a>
### S10 — Plans

**Publisher:** Tobiko Data / SQLMesh. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Plans](https://sqlmesh.readthedocs.io/en/stable/concepts/plans/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Forward-only plans, previews, reuse restrictions and environment references.

**Supported claim:** Change plans, model variants, environment references, effective dates and restatements provide design precedents; promotion reuse has documented exceptions.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s11"></a>
### S11 — Auditing: Plan vs. Run

**Publisher:** Tobiko Data / SQLMesh. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Auditing: Plan vs. Run](https://sqlmesh.readthedocs.io/en/stable/concepts/audits/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Audits in plan versus run.

**Supported claim:** The plan path audits before promotion; the ordinary run path audits already updated production tables. Local managed publication requirements are deliberately narrower and stronger.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s12"></a>
### S12 — Caching

**Publisher:** Apache Hamilton. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Caching](https://hamilton.apache.org/concepts/caching/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Cache-key/data-version separation and reuse.

**Supported claim:** Separates cache keys and data versions; unchanged results can limit downstream work. This does not prove arbitrary Python purity or justify copying default serialization policies.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s13"></a>
### S13 — Defer

**Publisher:** dbt Labs. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Defer](https://docs.getdbt.com/reference/node-selection/defer). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** State-aware deferred reference resolution.

**Supported claim:** dbt already supports resolving selected references against another environment. No claim that environment reuse is absent from dbt is retained.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s14"></a>
### S14 — State and Plan Encryption

**Publisher:** OpenTofu. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [State and Plan Encryption](https://opentofu.org/docs/language/state/encryption/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** State and plan encryption scope.

**Supported claim:** State and plan encryption is an existing feature. Encryption remains distinct from not persisting secrets.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s15"></a>
### S15 — Refactoring

**Publisher:** OpenTofu. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Refactoring](https://opentofu.org/docs/language/modules/develop/refactoring/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Moved declarations and refactoring.

**Supported claim:** Moved declarations are a precedent for preserving logical identity through refactoring; they do not establish computation equivalence.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s16"></a>
### S16 — Ephemeral values in resources

**Publisher:** HashiCorp / Terraform. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Ephemeral values in resources](https://docs.hashicorp.com/terraform/language/manage-sensitive-data/ephemeral). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Ephemeral values and persistence limitations.

**Supported claim:** Some values can be excluded from persistent plans/state. This supports the secret-reference distinction rather than a general privacy guarantee.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s17"></a>
### S17 — Write-Ahead Logging

**Publisher:** SQLite developers. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Write-Ahead Logging](https://www.sqlite.org/wal.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Concurrency/read-only behavior and WAL-reset bug/fix/backports.

**Supported claim:** The current WAL page records the WAL-reset defect and fixes in 3.51.3 and the named backports 3.44.6 and 3.50.7. Qualification needs the actual linked build and every enabled writer/checkpointer path; a numeric version comparison alone is not sufficient.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s18"></a>
### S18 — PRAGMA synchronous

**Publisher:** SQLite developers. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [PRAGMA synchronous](https://www.sqlite.org/pragma.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** PRAGMA synchronous; WAL NORMAL versus FULL and power-loss behavior.

**Supported claim:** WAL NORMAL and FULL have different power-loss durability behavior. The baseline does not trade acknowledged durability for throughput.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s19"></a>
### S19 — SQLite Online Backup API

**Publisher:** SQLite developers. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [SQLite Online Backup API](https://www.sqlite.org/backup.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Online Backup API and consistent snapshot mechanism.

**Supported claim:** Supported snapshot/backup operations avoid treating a raw copy of an active main database file as a complete consistent backup.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s20"></a>
### S20 — Overview of DuckDB Internals

**Publisher:** DuckDB Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Overview of DuckDB Internals](https://duckdb.org/docs/current/internals/overview). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Execution, vectorized processing and DataChunks.

**Supported claim:** DuckDB uses vectorized processing. This is an architectural analogy, not an orchestration performance baseline or measured speed guarantee.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s21"></a>
### S21 — Concurrency

**Publisher:** DuckDB Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Concurrency](https://duckdb.org/docs/current/connect/concurrency). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Concurrency within one process versus multi-process client/server options.

**Supported claim:** Ordinary in-process embedded operation has process-boundary concurrency constraints; the documentation also describes multi-process client/server alternatives. This does not establish that DuckDB universally lacks multi-process access, and those server options do not meet a no-required-service design by themselves.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s22"></a>
### S22 — uv documentation and installation

**Publisher:** Astral. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [uv documentation and installation](https://docs.astral.sh/uv/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Overview, installation and environment/project management.

**Supported claim:** uv is Rust-based and has standalone and Python-distribution workflows. Its speed claims do not transfer to this project.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s23"></a>
### S23 — uv crate README

**Publisher:** Astral. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [uv crate README](https://raw.githubusercontent.com/astral-sh/uv/main/crates/uv/README.md). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Internal workspace crates and frequent breaking changes.

**Supported claim:** uv workspace members are documented as internal and subject to frequent breaking changes; prefer a qualified CLI integration over linking internals.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s24"></a>
### S24 — uv Cargo workspace manifest

**Publisher:** Astral. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [uv Cargo workspace manifest](https://raw.githubusercontent.com/astral-sh/uv/main/Cargo.toml). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Workspace dependency/lint/build organization.

**Supported claim:** Workspace-level dependency, lint and build-profile organization is an engineering precedent, not a prescribed crate count or copied configuration.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s25"></a>
### S25 — ty: Python type checker and language server

**Publisher:** Astral. **Fact status:** HISTORICAL_CONTEXT. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [ty: Python type checker and language server](https://astral.sh/blog/ty). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Publisher design discussion of incremental checking and diagnostics.

**Supported claim:** Incremental analysis and contextual diagnostics are stated design priorities. Benchmark ratios from this article are not adopted.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s26"></a>
### S26 — Salsa overview

**Publisher:** Salsa contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Salsa overview](https://salsa-rs.github.io/salsa/overview.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Deterministic input/query model.

**Supported claim:** Salsa assumes deterministic computations over explicit inputs. It is a planning candidate, not a durable external-effect engine.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s27"></a>
### S27 — spawn_blocking

**Publisher:** Tokio contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [spawn_blocking](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Cancellation and shutdown limitations of started spawn_blocking work.

**Supported claim:** An already running blocking task is not cancelled by abort. Arbitrary Python work therefore cannot inherit hard-cancellation guarantees from this API.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s28"></a>
### S28 — Bindings: bin

**Publisher:** Maturin contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Bindings: bin](https://www.maturin.rs/bindings.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** bin bindings and binary wheels.

**Supported claim:** Maturin can package Rust binaries into Python wheels. Distribution feasibility does not establish this product has built wheels.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s29"></a>
### S29 — How does Pants work?

**Publisher:** Pants project. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [How does Pants work?](https://www.pantsbuild.org/stable/docs/introduction/how-does-pants-work). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Rust engine/Python rules boundary.

**Supported claim:** Rust engine plus Python rules is an existing architecture precedent; no Pants dependency is required.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s30"></a>
### S30 — The Arrow C data interface

**Publisher:** Apache Software Foundation. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [The Arrow C data interface](https://arrow.apache.org/docs/format/CDataInterface.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Same-process C interface and its intended scope.

**Supported claim:** The C interface targets same-process zero-copy sharing; process-to-process persistence uses other mechanisms such as Arrow IPC.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s31"></a>
### S31 — JSON Schema generation

**Publisher:** Pydantic contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [JSON Schema generation](https://pydantic.dev/docs/validation/latest/concepts/json_schema/). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** JSON Schema generation; portable structure versus custom behavior.

**Supported claim:** Pydantic generates JSON Schema. Arbitrary Python validator semantics are not thereby made statically executable in Rust.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s32"></a>
### S32 — YAML language server README

**Publisher:** Red Hat / contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [YAML language server README](https://github.com/redhat-developer/yaml-language-server). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Schema validation, completion and hover.

**Supported claim:** Schema-based validation, completion and hover are available through existing tooling; a dedicated editor extension is not required for initial integration.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s33"></a>
### S33 — YAML specification

**Publisher:** YAML language development team. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [YAML specification](https://yaml.org/spec/1.2.2/). **Observed revision:** 1.2.2. **Checked:** 2026-10-14.

**Inspected:** YAML 1.2.2 specification.

**Supported claim:** Provides the language baseline. This project intentionally defines a strict, bounded subset and documents rejected features.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s34"></a>
### S34 — JSON Schema specification

**Publisher:** JSON Schema project. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [JSON Schema specification](https://json-schema.org/draft/2020-12). **Observed revision:** Draft 2020-12. **Checked:** 2026-10-14.

**Inspected:** JSON Schema draft 2020-12 dialect and vocabularies.

**Supported claim:** Provides a portable schema dialect. The supported vocabulary and custom-validator gap must be explicit.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s35"></a>
### S35 — Caching and resuming

**Publisher:** Seqera / Nextflow. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Caching and resuming](https://docs.seqera.io/nextflow/cache-and-resume). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Execution cache and output-availability requirements for resume.

**Supported claim:** Resume depends on execution metadata and available outputs, supporting separation of history from artifact availability.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s36"></a>
### S36 — Reports

**Publisher:** Snakemake contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Reports](https://snakemake.readthedocs.io/en/stable/snakefiles/reporting.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Self-contained workflow reports.

**Supported claim:** Self-contained reports provide a precedent for inspectability without a running service.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s37"></a>
### S37 — Automatically generating unit tests

**Publisher:** Snakemake contributors. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Automatically generating unit tests](https://snakemake.readthedocs.io/en/stable/snakefiles/testing.html). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Generating unit tests from execution and retained outputs.

**Supported claim:** Execution-derived test fixtures are feasible; recorded output is not automatically a correct test oracle.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s38"></a>
### S38 — Standalone Activity

**Publisher:** Temporal Technologies. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Standalone Activity](https://docs.temporal.io/standalone-activity). **Observed revision:** Version/banner or mutable page as observed on 2026-10-14; no dependency pin inferred. **Checked:** 2026-10-14.

**Inspected:** Activity ID deduplication versus side-effect idempotency; retained-record window.

**Supported claim:** Activity-ID submission deduplication is distinct from side-effect idempotency during retries, and completed-ID reuse protection depends on retained records. This is precedent for bounded dedup contracts, not a Temporal dependency or a proof of LocalFlow exactly-once effects.

**Limit:** Point-in-time primary-source observation, not an installed dependency or LocalFlow test. No byte-exact web snapshot retained; recheck consequential facts when selecting or releasing a build.

<a id="s39"></a>
### S39 — Defense Against the Dark Arts / SQLite security guidance

**Publisher:** SQLite project. **Fact status:** CURRENT_VERIFIED. **Implementation use:** CANDIDATE_NOT_QUALIFIED.

**Source:** [Defense Against the Dark Arts / SQLite security guidance](https://www.sqlite.org/security.html). **Observed revision:** Current official guidance observed 2026-10-14. **Checked:** 2026-10-14.

**Inspected:** Untrusted SQL and untrusted database-file defenses.

**Supported claim:** Untrusted SQL/database files require defensive controls appropriate to the threat model, including limits and restrictions on executable application behavior. Merely opening a file read-only is not a complete untrusted-input defense.

**Limit:** Guidance informs a conditional implementation gate. No SQLite build, extension policy or security configuration is qualified by this document.

## Consequential current facts and limits

S17–S19/S39 constrain a possible SQLite design: choose and verify a fixed linked build, preserve acknowledged durability, use a consistent backup method and defend passive readers. SQLite is recommended for evaluation, not mandated as the only viable implementation. A different metadata engine needs equivalent behavioral and fault-model evidence.

S03–S07 are a vocabulary reference for AF-FAMILIAR-1, not a declaration of provider or namespace compatibility. The stable alias used for S05 displayed version 3.3.2; that alias is not a durable dependency pin. S10–S16 and S35–S38 are precedents only, and their operational guarantees are not inherited.

S23 discourages private uv-crate coupling; S27 does not support hard cancellation of already-started blocking work; S30 does not promise cross-process C-interface zero copy. These observations prevent unsafe assumptions, not mandate specific libraries.

Exact dependency versions, patches, advisories, licensing, distribution costs and hardware feasibility remain unqualified. There are no claims about a latest product version beyond the explicitly observed reference identity. R1 needs a fresh dependency/advisory review at selection and release under LF-SEC-014, LF-SEC-015 and LF-VER-009.
