> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Optional completed-task diagnostics, artifact version 2

`rflow run SOURCE ... --retain-task-logs --json` uses the existing native SOURCE
completion handoff. After a newly committed, quiescent task (semantic SUCCEEDED or
FAILED), the existing fenced Store synchronously publishes its optional immutable
segment **before the next workflow scheduling step**. Ordinary task/SDK logging
cannot provide this boundary: it cannot attest native commit/quiescence or own the
Store fence. No streaming receiver, callback registry, service, scheduler, second
writer, SQL table, native fact, profile change or execution permission is added.

## Layout and compatibility

Private owned `task-logs-v2/` (0700) contains exclusive regular single-link owned
0600 files named `SOURCE_COMMAND_ID.TASK_COMMAND_ID.report`. Both IDs use the native
`command:r128:HEX` namespace. The first JSON line has exactly:

* `format: rustflow-task-logs/2`, `authority: OPTIONAL_CONTROLLER_DIAGNOSTIC`;
* `source_command_id`, `task_command_id`, `workspace_id`, `incarnation`;
* integer `native_cut`, integer `completion_sequence`, string `source_birth`;
* `payload_digest`, the blob digest of the remaining complete payload bytes.

Payload is exactly one closed `TASK_LOG` followed by one closed `TASK_LOG_SUMMARY`,
both newline-terminated and with `coverage: COMPLETED_TASK_SEGMENT`. Other fields
are the v1 closed fields; summary `observed_tasks` is 1, `dropped_entries` and
`dropped_log_bytes` are 0, `truncated` is false, and `retained_report_bytes` counts
the encoded entry including newline. Raw/no-pattern counters are null. Suppressed
secret logs have empty hex, null raw/redacted counts and an unsigned discarded
count. Literal-redacted logs have unsigned counts, raw minus discarded equals hex
decoded bytes, and redacted does not exceed raw. No arbitrary worker JSON enters
this policy or grammar; the private observer borrows only native closed fields.
Credentials, their hashes and matcher fingerprints are never persisted.

Store rechecks owner/fence/current stamp and native SOURCE birth. It cross-checks
the native indexed task completion, corresponding TASK_COMPLETED fact, terminal
admission and existing workflow-task parent association. Completion is between
source birth and report cut. This narrow consistency check is **not** a new native
task relation or a substitute for native result validation: the artifact remains
trusted native-controller diagnostic testimony, not proof against hostile native
code. Unsupported/unassociated completions refuse optional publication.

[v1 reports](optional-task-logs-v1.md) remain immutable and independently readable.
Old matched readers may ignore v2; their v1 report remains valid, not newly
complete. No existing file is overwritten/deleted, including a corrupt/torn file.
A duplicate v2 task name preserves the old segment after coherent validation.
Terminal replay does not execute, allocate a new writer, resolve credentials or
change any report. Resume may add segments for later newly committed tasks only;
native unfinished-launch/recovery/quiescence guards are unchanged.

## Finite shared budgets and failure ordering

The unchanged builder profile caps log memory, spool and query at 65536 bytes.
Capture owns one reusable buffer, not a growing history. Borrowed entry admission
counts full JSON escaping before resize into a fixed-capacity slice. The original
invocation allowance is never renewed per task: each admitted segment charges its
payload plus 2048 header/framing bytes against the remaining allowance, with an
initial 2560-byte final-entry reserve. Each actual header is smaller than that
reservation. Whole entries that do not fit are dropped with fixed saturating
observed/retained/dropped-byte/dropped-entry/failed counters; no per-task status list
grows. Failed publication also spends its admitted capture allowance.

One workspace inventory spans v1 **and** v2, charging max(actual header+payload
bytes, 512) per file. The same 65536-byte / 128-file maximum applies to both Store
admission and Snapshot, across all sources and invocations. Empty, corrupt and
unlisted objects do not receive free metadata work; count admission precedes stat.
No implicit GC, recursive traversal or separate per-format quota exists.

Passive reads fix optional inventory when opening Snapshot, then verify held-root
no-follow acquisition and device/inode/length/mtime/ctime receipts before and after
exact bounded reads. Later files are not imported into an older Snapshot. Headers,
digest, closed grammar, native cut/birth and available native completion association
are checked. Corrupt optional inventory is deferred and does not disable unrelated
native source/result/asset reads. Before collecting segment trees, response
admission reserves 2048 shell bytes plus each selected file's bytes +128; this
covers repeated headers, entry arrays and optional legacy wrapping. The final
response is also query-bound. At most 128 fixed-shape reports and 65536 encoded
file bytes are parsed/retained: a conservative 64-times-encoded-byte plus 2048
bytes/file component bound is under 4.5 MiB (including transient parsed/encoded
copies and fixed-field Value overhead). This is not an aggregate 64 MiB native
execution memory proof. Diagnostic SQL uses an independent finite native read
operation, never renews the invocation execution allowance, and performs no worker
or source/interpreter/grant resolution.

Publication uses the shared tested exclusive-create/write/file-sync/directory-sync
publisher. IO, capacity, malformed optional state and sync failure cannot replace
the original native outcome or error. A torn file remains reserved and corrupt,
not acknowledged complete. No pipes or special files are accepted. The fixed CLI
retention status is emitted only **after Store drop**, so blocked stderr cannot
hold the fence. If the controller dies, no final counters are invented.

## Passive operator view and limits

`rflow inspect --workspace DIR --intent SOURCE_COMMAND_ID --profile PROFILE
--candidate-profile --task-logs --json` returns v2 `associations` in native completion
sequence order and their entry/summary pairs in `entries`, with
`coverage: RETAINED_COMPLETED_TASK_SEGMENTS_ONLY`. An existing v1 report appears
separately as `legacy_report`; v1-only responses remain unchanged. This view is
**not invocation-complete, exhaustive, live or in-flight coverage**, even after a
normal run. CLI end-status counters describe only this live invocation's observer.

There is an unavoidable window between native completion commit and optional
segment publication. They are not one atomic native transaction. Only successfully
published/synced segments are promised to survive a later controller death. Once
the next dependent task actually starts, the earlier successful publication has
already completed. Native task/source FINISH never requires logs. Later resource
failure or controller termination cannot rewrite earlier native completion or
published diagnostic files; the later unfinished task is not declared canceled or
completed by this artifact. Native stdout/stderr remain merged. In-flight/no-EOF
crash logs, transformed/undeclared-secret detection, malicious trusted Python,
physical full-disk qualification and full LF-T035/Q28 remain outside this increment.
