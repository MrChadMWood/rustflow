> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Decorated managed-file output candidate

LF-T008 selected decorated tasks support one required builtin `file`/v1 result:

```python
from flow_sdk import DAG, TaskContext, task

@task(codec="file", max_bytes=1_048_576)
def produce(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(b"payload")
    return output

with DAG("local_file") as workflow:
    produce()
```

`max_bytes` is a positive finite signed-file-offset-sized integer. It becomes the
task's staging reservation, checked against the native profile. The bridge still
binds all other resources. The selected-task request must bind that exact finite
RLIMIT_FSIZE and the native-owned stage locator; missing/mismatched limits refuse
admission. The native gate applies the existing qualified soft/hard per-file bound
before starting Python. This is not aggregate disk/memory enforcement or a sandbox.

## Authority and durability order

1. Commit the normal task admission/launch intent with output contract, resource
   reservation and stage locator. Create one exclusive private stage and commit
   the existing `ARTIFACT_STAGE_REGISTERED` root/device/inode observation.
2. Register/permit the native process. Typed permission reconstructs Definition
   inputs/configuration/output/resources and rechecks the current registered stage.
   No task or SDK/file access executes before the typed grant.
3. The worker receives a `ManagedFile` through typed context. `open()` opens the
   precreated slot without create/symlink traversal, checks device/inode/link count,
   then truncates and returns a binary stream. Returning that same object proposes
   only the required slot name/presence/codec/version/schema. No path, digest, byte
   count, Result ID or payload bytes are accepted in the completion proposal.
4. Observe local process-tree quiescence and persist its exit. Reuse LF-T007's held
   native stage handle and final fixed-buffer hash, file sync, NOREPLACE installation,
   equal-object verification and directory sync. The computed-digest entry point
   shares that implementation; the older expected-digest entry point still compares
   its expected digest. Both produce only nonserializable `InstalledBlob` authority.
5. Verify that capability against the same root/owner/launch and declared size.
   One fenced transaction inserts/reuses the six-field Result payload, appends
   `BLOB_AVAILABLE_VERIFIED`, `TASK_FILE_OUTPUT_COMMITTED`, `TASK_COMPLETED`, updates
   projections/read cut/deduplication and releases the local reservation. No receipt
   acknowledges a Result before installation and metadata commit.

The Result uses codec `file`, version `1`, null schema/value, final native blob
digest and actual byte count. An empty file is PRESENT with the empty-byte digest
and count zero; it is neither missing output nor a PRESENT JSON-null scalar.
Equal content preserves blob inode/Result identity and distinct attempt/output
provenance. Readers check the exact contract/record, availability facts, earliest
Result birth, registered launch, producer completion and projections.

## Worker code and bounded transport

`python/rustflow_worker/task.py` holds the execution implementation formerly inline
in the bootstrap. It is captured as a builtin environment dependency, checked
against the native binary's embedded bytes and delivered as data; the isolated
bootstrap loads it only after matching EXECUTE_PERMISSION. This keeps literal argv
and its native request within the existing bounds. There is no fallback executor.

Decorated-worker SDK bytes now travel in at most four 4,096-byte UTF-8 fragments,
each bound to channel/source/environment/full digest/index/count, then are loaded
only after permission. Builder SDK bounds stay the same. Initial config, every
fragment/header and all later frames consume the same existing 16 KiB frame /
64 KiB aggregate and profile partial-frame budgets. No product/profile deadline
or frame/aggregate cap is increased. The new environment and internal schema
identities invalidate older candidate execution/store bindings; no migration or
baseline reseal is supplied.

## Passive inspection and failure scope

Historical task completion replay needs no source, SDK or interpreter. The native
candidate `task_context inspect-task-file` also verifies current blob bytes under
the captured reader/content guard and reports that separately from historical
availability. Corrupt current content fails verification without rewriting history.

Before/after-install owner loss, quota failure, replaced/unregistered stages,
forged return paths/proposals, missing InstalledBlob authority and actual WAL-growth
SIGXFSZ leave no acknowledged Result; unfinished admission prevents blind rerun.
Failed stages and durable unreferenced installed blobs are retained. General task
stage recovery/quarantine/GC is not implemented by this component.

`tools/tests/test_python_file.py` exercises actual native processes/storage and
current-content inspection, including a 1 MiB payload outside IPC. The older
LF-T007 5 GiB source remains historical, not requalified by this increment.

The [managed-file DATA increment](managed-file-data-candidate.md) adds shared-run
file producers/consumers and read-only input handles using this output boundary.
Public source-to-run client, full environment closure, Q07/Q10/Q12, full storage
fault/support matrix and release qualification remain open. LF-T008 remains active.
# Successor transport

RF-DATAOPS-001 / LF-DX003 replaces the historical SDK fragments below with
[SDK bundle v1](sdk-bundle-v1.md). Managed file installation, parent validation
and positive output acceptance retain their existing authority and order.
