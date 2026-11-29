# OpenLineage for RustFlow's extract → load scenario

Research date: 2026-11-29. Scope: documentation and standard metadata mapping only; no product implementation. The task is `extract → load`; the logical assets are `source_table → landing_batches → target_table`. Landing is sparse and keyed by poll time; target may be unpartitioned.

## Decision in one paragraph

Keep RustFlow's asset identity, schema history, materialization records, and transform metadata as native concepts, then map their portable portions to OpenLineage. Standard OpenLineage can carry each step's input/output dataset identities, observed field schemas, available data-store versions, SQL text and dialect, column value dependencies, indirect join/filter influences, and per-run subsets. It does **not** automatically collect those facts, create a schema registry, enforce contracts, prove MERGE correctness, or identify which concrete source row changed each target row. For a browsable, machine-readable MERGE explanation, retain the SQL and add a small optional RustFlow transform facet with ordered branches, predicates, match expressions and assignments. These are conclusions from the schemas below plus the proposed RustFlow mapping, not a claim that every producer or consumer already supports them.

## Current-source qualification

The official documentation currently labels itself **1.55.0**; the 1.55.0 release page is dated 2026-10-29. Its recent MERGE fixes themselves show why specification capability and integration coverage must be evaluated separately. Current official docs also contain the newer **Lineage Job Facet** and **Lineage Dataset Facet**, both backed by `LineageFacet.json` version `1-0-0`. A description of current OpenLineage as supporting only an all-inputs/all-outputs graph is now incomplete. [S1, S2, S3]

Some individual documentation examples link older facet revisions. The SQL page links a query-only `1-0-0` schema, whereas the current generated Python API includes optional `dialect`; release 1.35 explicitly records its addition. Likewise, the schema page links `1-1-1`, while the current generated API also has `ordinal_position`. The field-shape and absence-of-schema-ID conclusions below were checked against the linked schema and the current generated API. Direct retrieval of some newer JSON URLs was unavailable; do not mistake a stale example URL for the current API's full capability. [S4, S5, S6, S7]

## Support matrix

| Requirement | Standard representation | What producer/integration must supply | RustFlow addition, if needed |
| --- | --- | --- |
| `extract` and `load` executions | A Job plus RunEvents for each execution, with inputs/outputs | Stable namespace/name; run identity; execution events | Existing native task/run graph remains authoritative for scheduling |
| `source → landing → target` | Dataset identities on each job's events; explicit job-owned `lineage.entries` in current standard | Correct physical identities and actual dependency edges | Map native logical asset IDs to physical OpenLineage identities |
| Observed schema at every boundary | `dataset.facets.schema.fields` | Catalog/engine/result metadata or explicit declared metadata, labeled appropriately in RustFlow | Immutable schema snapshot/version ID bound to the boundary observation |
| Independent schema version | No standard `schemaVersion` member in the examined SchemaDatasetFacet | RustFlow must compute/store or obtain an actual schema identifier | Optional `rustflow_schemaVersion` facet when the identifier must travel externally |
| Data snapshot/version | `dataset.facets.version.datasetVersion` | Store-defined or otherwise clearly defined data version | Keep separate from schema version and run ID |
| SQL text and language flavor | `job.facets.sql.query`, optional `dialect` in current API | Actual query or intentionally recorded template; correct dialect | Preserve query provenance, parameters/redaction policy, fingerprint or code reference where useful |
| Output value's source columns | `columnLineage.fields[*].inputFields[*].transformations`, or current explicit lineage field maps | Declared mapping, SQL parser result, or engine plan extraction | Record coverage/provenance; unknown remains unknown |
| Match and filter column influences | `INDIRECT` transformation, e.g. `JOIN` / `FILTER`; dataset-wide dependencies can be compactly represented | Identify the columns and their role | Do not claim these edges reconstruct ordered MERGE semantics |
| Poll-time landing partitions / selected batch files | Input/output `subset` facets with partition or location conditions | The actual subset read/written | Native sparse materialization ledger, empty-poll state, consumed-batch references |
| MERGE's ordered update/insert rules | SQL text can preserve them; transformation descriptions can annotate them | Query capture and any extraction or declaration | Optional structured transform facet for match pairs, guard predicates, branch order/actions and assignments |
| Quality checks and row statistics | Quality assertions/metrics, input/output statistics | Execute the check or obtain metrics from the engine | Policies and contract enforcement are RustFlow/executor work, not facet side effects |
| Per-row outcome or a semantic proof | Not supplied by these standard lineage schemas | Separate engine evidence or specialized row-level provenance system | Explicitly out of scope for lightweight lineage |

The matrix is a proposed mapping using [S2–S12]. It is not a list of producer guarantees.

## Schema versions: preserve four separate identities

1. **Asset/dataset identity:** which logical or physical dataset this is.
2. **Schema version:** which column/type structure or contract is being described.
3. **Data version/materialization:** which snapshot, batch or write result was used/produced.
4. **Task run:** which execution observed/read/wrote it.

OpenLineage's `_schemaURL` identifies the JSON schema for a **facet's metadata format**, not the user's table schema. `SchemaDatasetFacet` carries field definitions: names, optional type and description, nested fields, and—in the current generated API—optional ordinal position. Its presence does not supply a schema history, stable schema ID, compatibility decision, primary-key guarantee, or migration policy. These are native RustFlow responsibilities if required. [S5, S7, S11]

`DatasetVersionDatasetFacet` has a string `datasetVersion`; the object model describes data-store-defined versions, such as an Iceberg snapshot ID. A data snapshot can change without changing its schema. Conversely, a schema can change while a logical dataset keeps its identity. Therefore, do not put a schema hash into this facet without an explicitly documented dataset-version convention, and preferably keep schema IDs separate. [S8, S12]

Recommended native behavior: snapshot a canonical schema and link its ID to each input observation and committed output materialization. Preserve source observed schema, written landing schema and resulting target schema independently; they need not match because extraction can add metadata columns and load can rename or cast fields. If source or target schema capture is unavailable, record its absence rather than infer it from an empty batch or invent a version. If landing partitions can have different schemas, bind schema observations to the actual batch/partition, not only to a mutable latest-schema field on the logical asset. These are design recommendations.

For the load step, capture the target's pre-write schema as an input observation if the MERGE reads it, and the post-write schema on the successful output. Retain historical observations in RustFlow; current-facet replacement semantics alone are not a schema-history database. [S11]

## MERGE: what the standard explains and what it cannot

An illustrative transformation, authored for this scenario:

```sql
MERGE INTO target_table AS t
USING selected_landing_batch AS s
ON t.id = s.id
WHEN MATCHED AND s.updated_at > t.updated_at THEN
  UPDATE SET value = s.value, updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (id, value, updated_at)
  VALUES (s.id, s.value, s.updated_at);
```

The standard SQL job facet can retain the query, including the ON predicate and WHEN clauses. Current client metadata supports dialect as well. SQL storage is useful evidence, but merely emitting text does not parse it, resolve aliases/catalog names, execute the operation, or validate its semantics. [S4, S6, S7]

### Value derivation and influence are different

For this example, the following is a producer's plausible lineage interpretation:

| Relationship | Meaning | Mapping |
|---|---|---|
| `s.value → target.value` | A value is copied on applicable update/insert paths | `DIRECT / IDENTITY` |
| `s.updated_at → target.updated_at` | A value is copied on applicable paths | `DIRECT / IDENTITY` |
| `s.id`, `t.id` | Decide the MERGE match | `INDIRECT / JOIN` |
| `s.updated_at`, `t.updated_at` in the WHEN guard | Decide whether the update branch applies | An indirect predicate influence; `FILTER` or a documented conditional interpretation, depending on producer convention |
| Existing `t.value` | Survives when the existing row is not changed, or may contribute to an expression such as `coalesce(s.value, t.value)` | Include as a source dependency when the producer models that path; a computed assignment is `DIRECT / TRANSFORMATION` |

The specification distinguishes value derivation (`DIRECT`) from influence without value derivation (`INDIRECT`). Its documented indirect subtypes include JOIN, FILTER and CONDITIONAL; the CONDITIONAL examples are IF/CASE/COALESCE, so do **not** assert that all producers universally classify MERGE WHEN conditions in that exact way. The mapping above is an application interpretation. [S9]

`ColumnLineageDatasetFacet` 1-2-0 provides per-input transformation entries with `type`, optional `subtype`, `description`, and `masking`; its `dataset` list represents influences affecting the whole output. The older output-level `transformationType` and `transformationDescription` properties are deprecated. A producer may conservatively summarize dependencies over several branches, but this loses which branch used each input. An ON expression's keys are influences, not automatically columns from which all output values are copied. [S10]

Neither these column entries nor the newer explicit Lineage facet define a MERGE branch AST with branch priorities, separate match-key pairs, update/insert action objects, or row-by-row execution outcomes. Free text can describe these, and generic extension properties may be accepted, but that does not make their interpretation standard. A structured branch summary is therefore a reasonable **optional custom facet**, not a prerequisite for emitting useful standard lineage. [S3, S10]

### Include the prior target where it is a real input

The illustrated MERGE reads the target to match IDs and compare timestamps. Model it as an input as well as an output, with the same stable dataset identity. Its input/output versions and RustFlow run/materialization context distinguish before/after states where available. Do not invent a different dataset name just to suppress a self-edge. This is a modeling recommendation based on the query semantics, not a claim that every OpenLineage integration emits the target identically.

The column-lineage input reference names namespace, dataset and field; it does not identify a concrete source row. Even the new explicit lineage dataset input has no row identity or input snapshot-version member. Version interpretation comes from event/dataset context. A run event containing a dependency graph therefore must not be presented as proof that every referenced column or branch contributed to an actually changed row. [S3, S10]

### SQL semantics remain engine-specific

PostgreSQL's MERGE documentation describes source/target matching followed by ordered WHEN evaluation, with at most one action per candidate change row. That motivates preserving branch order. Snowflake documents duplicate-match cases in which a MERGE errors or can select an unspecified source row depending on configuration. Thus `ON t.id = s.id` does not itself prove uniqueness, determinism, or safe deduplication. If RustFlow reports those properties, it needs configured contracts and/or observed checks, plus the engine/dialect context. [S13, S14]

## New explicit lineage facets: account for them, keep compatibility realistic

Current `job.facets.lineage` contains entries for target datasets or jobs, each with its own inputs; dataset targets may also have field maps. It can distinguish actual source-to-target edges when a run has several unrelated outputs. On a JobEvent it represents declared lineage; on a RunEvent it represents lineage observed during that run. The documentation instructs consumers not to add an all-inputs/all-outputs Cartesian product when this facet is present, and gives it precedence over overlapping ColumnLineageDatasetFacet information. [S2]

`dataset.facets.lineage` on a DatasetEvent represents structural lineage such as a view or catalog-curated relationship without requiring an execution job. It too supersedes overlapping legacy column-lineage information. [S15]

Recommendation: the plan can say “standard dataset/column lineage, including explicit Lineage facets where supported” and preserve existing event input/output arrays for schema facets and compatibility. Avoid making a minimal plan revision depend on immediate support for this newer facet in every consumer. The standard permits job-to-job data-flow edges, but these do not make OpenLineage a scheduler; RustFlow's task dependency graph retains its own execution semantics.

## Landing partitions and unpartitioned target

Current standard subset facets can describe selected object locations, partition dimension values, field-to-literal conditions, and combinations of supported conditions. Put per-run read subsets under `inputFacets.subset` and write subsets under `outputFacets.subset`; dataset field schemas remain in `facets.schema`. [S16]

For this scenario, represent landing's poll timestamp as its own partition dimension. Source cursor/event-time bounds are separate metadata. The batch selected by `load` can be a landing subset even when the target is a single unpartitioned table. No rule requires those datasets to share a partition scheme. Native sparse-state behavior—no batch, explicitly empty batch, skipped extraction, committed batch, retry or already-consumed batch—still requires RustFlow's materialization/run semantics. A declared subset is a description, not a completeness guarantee or an instruction to fill absent calendar windows. These are proposed modeling rules.

## Lifecycle, statistics and quality are supporting evidence

The verified lifecycle schema's enum is ALTER, CREATE, DROP, OVERWRITE, RENAME and TRUNCATE. It has no MERGE, UPDATE, INSERT or UPSERT operation value. Do not report MERGE as ALTER or OVERWRITE merely because it mutates rows. Keep SQL/write strategy in transform metadata; emit a lifecycle facet only when the corresponding dataset lifecycle change actually occurred. [S17]

Standard input statistics describe rows/bytes read; current output statistics describe rows, bytes and files written. These aggregate counts do not independently explain update/insert branch outcomes or a table's complete post-write size. Use actual observed metrics with explicit meanings; branch-specific counts can be optional custom execution metrics when the engine supplies them. [S7, S18]

Data-quality assertions can record executed dataset/column checks, their success, severity and—in the current schema—richer details such as expected/actual values and test content. A uniqueness or schema-compatibility check could supply evidence for the chosen MERGE policy. The facet records outcomes; it does not execute tests or enforce policy. [S19]

Integration coverage remains specific to producer, engine and version. Spark documentation, for example, says its JDBC query-string parser path lacks input field types and transformation types. Recent releases include fixes for MERGE assignment dependencies, predicate subqueries and nested source datasets. Treat automatic extraction as best effort and report coverage/provenance; never infer that standard support means the fields will be populated. [S1, S20, S21]

## Concrete minimal metadata mapping

These field names are a suggested native contract, not mandatory OpenLineage names:

| Boundary or object | Minimal native record | Standard export |
|---|---|---|
| `extract` input | source asset ID; run ID; observed schema ID/snapshot; cursor/read subset; source version if exposed | Input dataset + schema; subset; optional version |
| Landing write | landing asset ID; materialization ID; poll-time key; object/manifest reference; written schema ID/snapshot; commit/empty status | Output dataset + schema; partition/location subset; optional statistics/version |
| `load` input | actual consumed landing materialization(s), each schema ID; target pre-state/schema where read | Input datasets + schema; landing subset; optional versions |
| Load operation | SQL/dialect or transform reference; declared/extracted provenance; optional structured MERGE summary | SQL facet; standard field/influence lineage; optional `rustflow_transform` |
| Target write | target asset ID; unpartitioned or explicitly declared target partition key; committed materialization/data version; resulting schema ID | Output dataset + schema; optional version/statistics; subset only if meaningful |

An optional custom transform payload could be as small as:

```json
{
  "operation": "MERGE",
  "matchPredicate": "t.id = s.id",
  "matchKeys": [{"target": "id", "source": "id"}],
  "branches": [
    {
      "when": "MATCHED",
      "predicate": "s.updated_at > t.updated_at",
      "action": "UPDATE",
      "assignments": {"value": "s.value", "updated_at": "s.updated_at"}
    },
    {
      "when": "NOT_MATCHED",
      "action": "INSERT",
      "assignments": {"id": "s.id", "value": "s.value", "updated_at": "s.updated_at"}
    }
  ],
  "captureMethod": "declared"
}
```

This is an illustrative payload, not a complete OpenLineage facet or proposed mandatory schema. In a real optional `rustflow_transform` JobFacet, add the required `_producer` and an immutable, versioned `_schemaURL` pointing to the custom facet definition. Resolve aliases via existing input/output identities or include explicit source/target identity mappings when ambiguous. Array order preserves branch order. Keep the full `matchPredicate` authoritative: `matchKeys` is only a convenience for known equality keys and must not pretend every ON condition is an equijoin. Omit an unknown summary rather than fabricate it; `captureMethod` can distinguish declaration from parser or engine evidence. For machine consumers this is metadata to inspect, not executable authorization. [S11]

## Suggested minimal architecture-plan amendments

1. Add one concrete worked case: task edge `extract → load`; asset flow `source_table → landing_batches[poll_time] → target_table`; target partitioning is independent and may be absent. Bind load to actual committed landing materializations.
2. Clarify that schema snapshots/version IDs are captured per input/output observation or materialization, including schema changes and mixed historical landing schemas. Separate schema version from data version, partition key and task run.
3. Add lightweight transform metadata: SQL/dialect or code reference, declared/extracted provenance, value-column lineage, and predicate/match influences. Structured ordered MERGE metadata is optional and may be declared directly.
4. Correct the OpenLineage boundary: standard facets are the interoperability projection; producers supply facts. Mention current explicit Lineage facets, optional custom schema-version/transform facets, and integration/consumer coverage. Do not require a new parser or complete automatic lineage extraction for the first implementation.
5. State the non-goal narrowly: no automatic row-level attribution, arbitrary MERGE semantic proof, or implicit schema-contract enforcement. Observed checks and available engine metrics may be attached without broadening that scope.

## Primary sources

All cited sources are official project schemas/docs or primary database documentation. URLs are suitable for citations in the final plan; the links identify the reviewed primary material.

| ID | Source | Use |
| --- | --- | --- |
| S1 | https://openlineage.io/docs/releases/1_55_0/ | Current version/date; MERGE extraction fixes |
| S2 | https://openlineage.io/docs/spec/facets/job-facets/lineage/ | Explicit job-owned edges; precedence and compatibility |
| S3 | https://openlineage.io/spec/facets/1-0-0/LineageFacet.json | Actual field definitions, no branch/row model |
| S4 | https://openlineage.io/docs/spec/facets/job-facets/sql/ | SQL query metadata |
| S5 | https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json | Verified schema field model |
| S6 | https://openlineage.io/docs/releases/1_35_0/ | Addition of dialect to SQL facet |
| S7 | https://openlineage.io/docs/client/python/development/api-reference/openlineage.client/ | Current generated schema/SQL/statistics APIs |
| S8 | https://openlineage.io/spec/facets/1-0-0/DatasetVersionDatasetFacet.json | Actual datasetVersion field |
| S9 | https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet/ | Direct/indirect meanings and subtype semantics |
| S10 | https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json | Actual transformation entries and dataset influences |
| S11 | https://openlineage.io/docs/spec/facets/ | Replacement semantics, custom prefix, immutable schema URL |
| S12 | https://openlineage.io/docs/spec/object-model/ | Dataset identity; schema vs per-run facets; store-defined versions |
| S13 | https://www.postgresql.org/docs/18/sql-merge.html | Engine-specific matching and ordered branch semantics |
| S14 | https://docs.snowflake.com/en/sql-reference/sql/merge | Match/guard/assignment structure and duplicate behavior |
| S15 | https://openlineage.io/docs/spec/facets/dataset-facets/lineage/ | Structural dataset lineage and legacy-facet precedence |
| S16 | https://openlineage.io/docs/spec/facets/dataset-facets/subset/ | Partition, location and predicate subset descriptions |
| S17 | https://openlineage.io/spec/facets/1-0-0/LifecycleStateChangeDatasetFacet.json | Actual lifecycle enum, no MERGE enum |
| S18 | https://openlineage.io/spec/facets/1-0-0/InputStatisticsInputDatasetFacet.json | Read row/size statistics; output API corroborated by S7 |
| S19 | https://openlineage.io/spec/facets/1-1-0/DataQualityAssertionsDatasetFacet.json | Observed assertion results and current richer fields |
| S20 | https://openlineage.io/docs/integrations/spark/spark_column_lineage/ | Producer mechanics and JDBC extraction limitations |
| S21 | https://openlineage.io/docs/1.54.0/releases/1_54_0/ and https://openlineage.io/docs/releases/1_53_0/ | MERGE computed assignments and predicate-subquery extraction fixes |

### Research limits

No claim here depends on a specific RustFlow implementation or installed OpenLineage consumer. Selected JSON schemas were read in full where retrieval permitted; current API docs were used to catch stale linked examples. A deployment decision should pin actual library/adapter versions and validate producer/consumer support for desired facets. This document recommends a small metadata extension and projection, not a general SQL provenance engine.
