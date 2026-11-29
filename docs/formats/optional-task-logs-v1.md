> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Optional task diagnostics, artifact version 1

This remains the grammar of immutable legacy end-of-invocation reports. Current
`run --retain-task-logs` writes the independently versioned
[completed-task v2 segments](optional-task-logs-v2.md); existing v1 bytes are never
updated, appended, migrated or resealed. Passive readers still accept v1 exactly
as described here. Future optional artifact formats require an explicit version
and closed grammar; this does not reinterpret standalone lf/1 or workspace lf/2.

This is independently versioned, non-authoritative controller testimony, not a
new record domain, SQL schema, required format-catalog capability, semantic manifest
or result fingerprint. Diagnostic bytes are never interpreted as native outcomes,
lifecycle/acceptance authority or execution permission. Native Store still owns the
only writer/fence. A digest detects corruption, not a hostile same-user controller.

## Layout and compatibility

Under an already valid private workspace, optional `task-logs-v1/` is owned mode
0700. Each immutable report is named `command:r128:HEX.report` using validated
native SOURCE command IDs, and is a single-owned regular mode-0600 file. Existing
Store/Snapshot startup validates database/catalog/header independently and does not
reject extra root entries; no allow-list exception, schema upgrade, reseal, or
owner-semantic waiver is needed. Existing stores with no directory work unchanged.
Old matched readers ignore this optional directory. Unknown contents *within* the
directory refuse diagnostic read/retention; they are not pruned or adopted.

The first UTF-8 JSON line has exactly `format: rustflow-task-logs/1`,
`authority: OPTIONAL_CONTROLLER_DIAGNOSTIC`, `source_command_id`, `workspace_id`,
`incarnation`, integer `native_cut`, string `source_birth`, and `payload_digest`.
Remaining bytes are newline-terminated closed `TASK_LOG` NDJSON followed by one
`TASK_LOG_SUMMARY`, as documented in scoped-secret-worker-candidate.md. The digest
is the ordinary blob digest of those complete payload bytes, never credentials or
credential patterns. Summary counts/whole-entry loss and retained encoded bytes
are checked. There are no arbitrary worker diagnostic fields. Only the native
SOURCE observer can supply runtime capture; the public Store API explicitly
requires `ControllerAttestedTaskLogs::attest`. Structural parsing does **not**
prove redaction; callers of that controller API must already have applied policy.

Store authenticates the known native SOURCE birth under its current fence, binds
workspace/incarnation and the existing native sequence at retention. Task-entry
association is trusted controller observation, not a new durable native relation.
The source need not have a terminal outcome (a later task may have errored).
Snapshot authenticates the native birth, workspace/incarnation and sequence bound.
Its separately captured bounded file inventory fixes the diagnostic view: later
files are not silently imported into an older Snapshot; replaced/modified receipts
(device/inode/length/mtime/ctime) refuse. The captured diagnostic inventory is not a
new native fact/sequence, nor a claim that every earlier task had retained logs.

## Finite budgets and failure

Builder profile remains unchanged: log memory/spool/query caps are 65536. Durable
capture reserves 2048 bytes for association/response framing and 512 for its fixed
summary **inside** min(log_spool_bytes, log_memory_bytes, query_bytes); entries are
admitted whole into the remaining capacity. Tiny budgets reject optional retention
if a complete summary will not fit. Legacy transient capture is unchanged, including
its separately streamed summary. Native per-task raw caps remain independent.
The file's actual header + newline + payload size is admitted before file creation.
Workspace aggregate admission across **both v1 and v2** charges max(actual file bytes, 512) per directory
entry; both metadata/file count and bytes stop at log_spool_bytes. Even empty/torn
files consume a reservation. No recursive walk, unbounded scan, implicit GC,
replacement or removal of existing files occurs. Exhaustion refuses new optional
retention while preserving native outcomes and all earlier reports. A single
per-report cap is not an unlimited workspace retention policy.

Writes use held-root relative no-follow directory/file acquisition, exclusive
create, bounded bytes, file sync and directory sync. Symlinks, hard links, special
files and wrong ownership/modes refuse. Exclusive final-file publication plus
complete digest/grammar validation means a crash or write failure can leave a
reserved **corrupt** file, never an acknowledged complete report. No pre-existing
file is deleted, even if corrupt. No arbitrary pipe is accepted as a log sink.
Reads check captured length before allocation, read exactly that finite length,
probe one additional byte and recheck metadata; final JSON response is query-bound.

Optional write/allocation/report failure never fabricates native success or hides
the original execution error. All output occurs after Store teardown; failed or
blocked stderr delivery cannot retain writer authority. An invocation snapshot is
not per-attempt/channel streaming durability. Logs merge native stdout/stderr;
transformed/undeclared secrets and malicious trusted Python remain outside literal
redaction guarantees. No receiver, service, scheduler or grants are added.
