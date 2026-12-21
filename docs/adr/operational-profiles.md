# Local and shared deployment profiles

**Current decision, adopted r3.2.** See the adopted scope (`docs/architecture/initial-release.md`).

SQLite provides local coordination, including several same-host workers.
PostgreSQL provides shared persistent coordination across hosts. Both use the
same logical transitions and native policy outcomes. The selected backend's
actual durability/concurrency capabilities must be tested. A single exact btrfs
build or host digest is not the support definition of local storage.

Profiles name practical connections, artifact locations and worker execution
capabilities. Workers need outbound backend/artifact/task-service access; there
is no required peer network, broker, inbound worker port or resident RustFlow leader.
Compatible code, credentials and durable inputs are still necessary.

Files/S3 store immutable artifacts and suitable history/static exports. S3 is
not a coordination backend. Current indexes and point reads stay efficient in
SQL; analytical history uses bounded Parquet batches/manifests. Internal Iceberg
and a separate raw-file control engine are outside the current target.

Resource limits protect actual operations. Qualify documented OS facilities and
measure real workloads with equal durability. The old candidate profiles and
universal numeric campaigns are reference fixtures, not inherited release gates.
