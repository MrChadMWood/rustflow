# Primary sources and evidence

**Checked 29 November 2026.** External sources establish the underlying storage behavior or reference semantics. RustFlow recommendations, proposed defaults and failure cases are design analysis. They are not reported product test results or third-party endorsement.

## Storage and coordination

### S01 PostgreSQL queue locking

[PostgreSQL SELECT documentation](https://www.postgresql.org/docs/current/sql-select.html), locking clause. Documents row locks and SKIP LOCKED, including its queue-consumer use and inconsistent-view limitation. Supports short queue-claim transactions, not a claim that SKIP LOCKED alone implements a durable scheduler.

### S02 SQLite WAL

[SQLite Write-Ahead Logging](https://www.sqlite.org/wal.html), overview and concurrency. Documents one-host/shared-memory requirements and concurrent readers with serialized writers. Supports local mode boundaries.

### S03 S3 consistency and atomicity

[Amazon S3 data consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel). Documents strong object reads/list visibility after successful writes, atomic updates per key and lack of cross-key atomic updates. This is the current authority for S3 consistency; older table-format explanations that call S3 eventually consistent are historical context.

### S04 S3 conditional writes

[S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) and [PutObject API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html). Documents conditional create/update, ETag comparisons, conflicts and current-version behavior. Relevant to immutable artifact creation/publication; S3 is not a coordination backend in revision 3.2.

### S05 Enforcing conditional writes

[S3 conditional-write policy enforcement](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html). Describes bucket policies requiring preconditions. Relevant to preventing accidental unconditional mutation of control objects; not a substitute for the full protocol.

### S06 Iceberg specification

[Apache Iceberg specification](https://iceberg.apache.org/spec/), optimistic concurrency and table metadata publication. Iceberg has atomic metadata publication through a correct table-tracking/catalog implementation. The proposed rejection concerns workload fit and complexity, not an absence of transactions.

### S07 Iceberg reliability and maintenance

[Iceberg reliability](https://iceberg.apache.org/docs/latest/reliability/) and [maintenance](https://iceberg.apache.org/docs/latest/maintenance/). Explain metadata trees, conflict validation, retries, snapshot expiration and orphan-file cleanup. Those mechanisms are useful when their table requirements are present.

### S08 Iceberg catalog capabilities

[Iceberg REST catalog protocol](https://iceberg.apache.org/docs/latest/rest-protocol/) describes requirement-validated commits and an optional multi-table transaction endpoint. [S3 Tables open-source integration](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html) documents a managed REST endpoint. No claim is made that all Iceberg deployments need a self-hosted catalog or that every catalog has the same capabilities.

### S09 Parquet format

[Apache Parquet overview](https://parquet.apache.org/docs/overview/) and [file format](https://parquet.apache.org/docs/file-format/). Parquet is a column-oriented file format with encoding, compression and row-group metadata useful for selective analytical scans. It is not a mutable queue or transaction service.

### S10 Dataset partitioning and publication

[Apache Arrow tabular datasets](https://arrow.apache.org/docs/python/dataset.html), partitioning performance, manual dataset specification, and transactions/ACID sections. Explains pruning and file-count tradeoffs and explicitly states that the dataset API supplies no transaction guarantees. File-list publication and concurrency control remain application responsibilities. The particular RustFlow layout and sizing experiments are recommendations, not copied universal thresholds.

### S11 Sequence allocation

[PostgreSQL sequence functions](https://www.postgresql.org/docs/current/functions-sequence.html). Sequence allocation is multiuser-safe but independent of commit order. The delayed-transaction export example in the plan is a deduction from these semantics: an allocated sequence value must not be treated as proof that all smaller transactions committed.

## Academic foundations

### S12 Leases

Cary G. Gray and David R. Cheriton, **Leases: An Efficient Fault-Tolerant Mechanism for Distributed File Cache Consistency**, SOSP 1989. [Paper](https://www.cs.cmu.edu/afs/cs.cmu.edu/academic/class/15712-s12/www/papers/gray89.pdf).

Used for the distinction between a time-based lease's assumptions and failure recovery. It does not establish that expiration proves external work stopped.

### S13 Fencing delayed requests

Mike Burrows, **The Chubby Lock Service for Loosely-Coupled Distributed Systems**, OSDI 2006. [Paper](https://research.google.com/archive/chubby-osdi06.pdf) and [conference entry](https://www.usenix.org/conference/osdi-06/chubby-lock-service-loosely-coupled-distributed-systems).

Section 2.4 describes sequencers and delayed requests after loss of a lock. The protected destination must participate in enforcement.

### S14 Safety and progress

Leslie Lamport, **Paxos Made Simple**, 2001. [Paper](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf).

Diego Ongaro and John Ousterhout, **In Search of an Understandable Consensus Algorithm**, 2014, extended version. [Paper](https://raft.github.io/raft.pdf).

Used for fault-tolerant agreement, durable state and the separation between safety and timing-dependent progress. RustFlow is not proposed to implement a new Paxos/Raft network.

### S15 Completion records and external effects

Collin Lee, Seo Jin Park, Ankita Kejriwal, Satoshi Matsushita and John Ousterhout, **Implementing Linearizability at Large Scale and Low Latency**, SOSP 2015. [RIFL paper](https://web.stanford.edu/~ouster/cgi-bin/papers/rifl.pdf).

Discusses durable completion records and their atomic relationship to effects. Relevant to why arbitrary external effects cannot become exactly-once merely through an orchestration lease.

## Reference orchestration semantics

### S16 Airflow tasks

[Airflow task concepts](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html). Reference for task instances, retries, rescheduling and lifecycle distinctions. The RustFlow plan adopts familiar behavior without requiring API identity.

### S17 Dagster re-execution

[Dagster execution API](https://dagster.io/docs/api/dagster/execution), execute_job and ReexecutionOptions. Supports from-failure execution, parent runs, selection and retained-output/I/O considerations.

### S18 Dagster assets and partitions

[Dagster assets API](https://dagster.io/docs/api/dagster/assets) and [partitions API](https://dagster.io/docs/api/dagster/partitions). Reference for asset definitions, multi-assets, subset execution, time-window families and dependency mappings. The inspected API presents version 1.13.31.

### S19 Dagster sensors and automation

[Schedules and sensors API](https://dagster.io/docs/api/dagster/schedules-sensors) and [declarative automation](https://dagster.io/docs/guides/automate/declarative-automation). Reference for structured evaluation results, run keys, cursors and composable conditions.

## OpenLineage

### S20 Object model and event families

[OpenLineage object model](https://openlineage.io/docs/spec/object-model/) and [schema 2-0-2](https://openlineage.io/spec/2-0-2/OpenLineage.json). Reference for RunEvent, JobEvent, DatasetEvent, identity and design-time versus runtime facts. The inspected documentation presents version 1.55.0; a product must declare its actual supported spec range.

### S21 Facets and lineage

[Facets and extensibility](https://openlineage.io/docs/spec/facets/), [column lineage](https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet/), and [Lineage Job Facet](https://openlineage.io/docs/spec/facets/job-facets/lineage/). Reference for extensible facet preservation, whole-facet replacement and more precise dataset/job/column relationships.

## Incremental extraction, schemas and transformation lineage

### S22 Dataset schema and data-version metadata

[Schema Dataset Facet](https://openlineage.io/docs/spec/facets/dataset-facets/schema/), [schema definition](https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json), and [DatasetVersionDatasetFacet](https://openlineage.io/spec/facets/1-0-0/DatasetVersionDatasetFacet.json). The schema facet carries field structure; datasetVersion is a separate data/store-version property. Native schema identity/history, compatibility policy and the worked case's schema binding are RustFlow design recommendations. A facet's _schemaURL identifies its metadata format.

### S23 Explicit lineage edges

[Lineage Job Facet](https://openlineage.io/docs/spec/facets/job-facets/lineage/), [Lineage Dataset Facet](https://openlineage.io/docs/spec/facets/dataset-facets/lineage/) and [LineageFacet schema](https://openlineage.io/spec/facets/1-0-0/LineageFacet.json). Current documentation describes precise target/source relationships, optional field maps, and precedence over overlapping older column-lineage information. It instructs consumers not to add a Cartesian product of event input/output arrays when explicit lineage is present. This does not confer scheduling authority.

### S24 SQL and column transformation metadata

[SQL Job Facet](https://openlineage.io/docs/spec/facets/job-facets/sql/), [dialect addition in release 1.35](https://openlineage.io/docs/releases/1_35_0/), [Column Lineage documentation](https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet/) and [ColumnLineageDatasetFacet schema](https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json). Support query/dialect retention and direct value versus indirect JOIN/FILTER influence. Detailed MERGE branch interpretation remains producer-dependent; the inspected standard facets are not a structured MERGE execution/proof model.

### S25 Dataset subsets

[Subset Definition Facets](https://openlineage.io/docs/spec/facets/dataset-facets/subset/). Documents location, partition and supported logical predicate subsets. These describe read/write portions; native exact batch consumption and sparse coverage are RustFlow responsibilities.

### S26 MERGE semantics

[PostgreSQL MERGE](https://www.postgresql.org/docs/current/sql-merge.html). Documents source/target matching, ordered WHEN evaluation, at most one action per candidate change row, and repeated target-match restrictions. The worked SQL assumes a declared source-version contract and deterministic source preparation; it is not a universal claim of idempotence or cross-engine behavior.

### S27 Extensibility and producer capability

[OpenLineage facets and extensibility](https://openlineage.io/docs/spec/facets/) specifies namespaced custom facets and immutable versioned schema URLs. [Spark column-lineage integration](https://openlineage.io/docs/integrations/spark/spark_column_lineage/) illustrates producer-dependent extraction limits. A small optional RustFlow transform facet is a proposed use of extensibility, not a new standard facet. The full research note is OPENLINEAGE-TRANSFORMS.md.

## Supplied evidence

- Current project archive: rustflow-backup-20261126.tar(1).gz.
- Proposed assessment revision 2: rustflow-architecture-assessment-2026-11-26-v2(1).zip.
- Supplied concept inventory: Pasted text(1).txt.

INPUT-PROVENANCE.json records the exact input sizes and SHA-256 digests. SOURCE-EVIDENCE.md and source-evidence.json record specific inspected paths and facts. The source comparison establishes equality of the supplied trees; it does not establish runtime correctness.

The detailed semantic appendix and concept matrix contain additional primary URLs for the supplied inventory. Design proposals remain proposals regardless of how extensive the reference documentation is.

## Task assignment and performance boundaries

### S28 Stable name-based placement

David G. Thaler and Chinya V. Ravishankar, *Using Name-Based Mappings to Increase Hit Rates*, IEEE/ACM Transactions on Networking 6(1), 1998. [Author-hosted paper](https://www.cs.ucr.edu/~ravi/Papers/Jrnl/HRW98.pdf). HRW/rendezvous mapping gives a stable name-to-server preference with limited reassignment under its stated assumptions, including a common server view. RustFlow can use a versioned mapping to propose task-domain placement; this paper does not make hashing an ownership or failure-recovery protocol.

### S29 Locality as a bounded performance analogy

Robert Kallman et al., *H-Store: A High-Performance, Distributed Main Memory Transaction Processing System*, PVLDB 1(2), 2008. [VLDB paper](https://www.vldb.org/pvldb/vol1/1454211.pdf). Sections 2-3 distinguish local/single-sited transactions from distributed execution and explain the value of partition locality. This motivates measuring reduced cross-domain coordination; it is not evidence that RustFlow tasks will achieve H-Store performance or single-node equivalence.

### S30 Accepted-commit durability

[PostgreSQL 18: Asynchronous Commit](https://www.postgresql.org/docs/18/wal-async-commit.html). Asynchronous commit may lose recently acknowledged transactions on database crash and is unsuitable when external actions rely on their durable record. The documented group-commit distinction supports batching without silently changing the promised acceptance boundary. RustFlow placement benchmarks must retain the same durability contract.
