> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native staged blobs — LF-T007 foundation, not result success

This layer implements one launch-bound staging slot and durable unreferenced
content in the existing private Linux/Btrfs workspace. The separate
[opaque argv output transaction](file-output-candidate.md) now commits output
intents, ResultRecords and verified-at-commit availability. JSON orphan reports
remain data, not commit authority; workflow lineage/reuse/publication and the
complete LF-T007 exit remain open.

The coordinator computes a staging locator under its held, verified workspace
root, binds it into the explicit argv launch request, commits the existing launch
intent, then exclusively creates `artifact.stage.pending` with mode 0600. A
nonserializable ArtifactStage retains the root/file handles, inode, launch and
owner generation. There is one slot; existing incomplete bytes are never truncated
or implicitly reclaimed. A locator is data, not execution or install permission.

The real native gate runs the selected argv producer only after durable permission.
The producer may write the staging file, but no managed-object overwrite API is
provided. Runtime ObservedExit is constructed only after gate death, launcher reap
and log EOF. It records that local exit before asking the native store to install
the blob. The store independently requires the matching successful QUIESCENT fact
and current owner/root/stage identity. No worker-supplied quiescence flag is used.

Final verification rereads the parent-held file with a fixed 65,536-byte buffer,
checks actual type/owner/mode/single link, bound byte count, digest and metadata
stability, synchronizes the file, then uses held-root no-replace installation as
`blob-<sha256 hex>`. The declared early digest is only a comparison hint: changed
final bytes reject. Replaced stage paths/inodes and unsafe links reject. Equal
existing content is reread/hash-verified/synchronized rather than trusted by name;
unequal content is preserved and installation fails. Directory sync and final
installed-entry checks precede a successful durable-orphan report.

The store's source/owner invocation deadline bounds cooperative verification work.
Snapshot inspection holds the existing content guard, closes its DB transaction
before file streaming, and uses the original snapshot-open deadline rather than
renewing a read window per call. A separate native inspector can verify an orphan
digest/size after the producer/coordinator exits, without Python on PATH.

Responses explicitly say DURABLE_UNREFERENCED, result_record NOT_COMMITTED,
output_commit NOT_COMMITTED and reusable_result false. Early/failing install
retains staging bytes or an identifiable unreferenced object; this layer deletes
only its verified duplicate staging entry after equal-object verification. It
performs no general orphan sweep, root reclamation or erasure. Stage/result
recovery and output-intent accounting remain pending.

The current native controls exercise empty and 1 MiB files, real final mutation,
pre-quiescence rejection, producer/parent path replacement, equal/unequal existing
objects, passive reopen and reader expiry. Complete 5 GiB/native process-memory/
IPC-byte accounting, disk-full/sync/crash sweeps, output facts/ACK replay, general
concurrent hostile VFS and power-loss qualification remain open. A free-space
precheck/final reader cap is not a hard producer disk quota or global reservation
proof; producer-side write accounting/broker integration remains required. Managed
API immutability does not sandbox trusted same-user task code. No dependency,
identity format, store schema, support/default or performance approval is added.
