# SDK and ordinary integrations

**Current decision, adopted r3.2.** The [scope](../architecture/initial-release.md)
replaces the earlier prepared-only interpretation of RF-SDK-FIRST-002.

Python, CLI and declarative definitions use the same native tasks and semantic
results. Ordinary packages, interpreters, venvs and optional containers are the
default environment model. Immutable bundles/locks may strengthen reproducibility
without becoming a gate for a simple function. Use standard packaging; do not
preserve the exact candidate interpreter tree as product policy.

dbt, dlt, SQLMesh, Spark and other integrations normally use ordinary tasks and
maintained packages. Let those tools own their graphs, cursor/interval state and
execution model. Preserve the recovery state actually needed by a replacement
worker. Resource injection, configuration and I/O handlers have explicit lifetimes;
they are not a distributed lock or another scheduler.

Native boundaries validate results and authority. User code and adapters run
outside SQL transactions. Keep secrets out of durable provenance and avoid
claims that redaction proves arbitrary code cannot exfiltrate a secret.
