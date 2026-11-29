> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Managed-file DATA in the finite native DAG

LF-T008's native shared-Run coordinator now accepts builtin required json/v1 and
file/v1 outputs in its existing finite `all_success`, opaque/noncacheable subset.
The ordinary authoring path is:

```python
from flow_sdk import DAG, ManagedInputFile, TaskContext, task

@task(codec="file", max_bytes=1_048_576)
def produce(*, context: TaskContext):
    output = context.output_file()
    with output.open() as stream:
        stream.write(b"payload")
    return output

@task
def consume(value):
    assert type(value) is ManagedInputFile
    with value.open() as stream:
        return len(stream.read())

with DAG("local") as workflow:
    consume(produce())
```

The normalized graph still uses the existing named output binding and DATA edge.
Rust selects ready tasks and exact parent commands/ports/Result IDs. Python does
not decide dependencies or launch another task. File producers use the same
registered-stage/quiescence/native-install/atomic-completion boundary as
[decorated-file-output-candidate.md](decorated-file-output-candidate.md), now within
one native Run/Plan with fresh attempts and interpreters. A file consumer may also
produce a new managed file through its own separately authorized stage.

## References, bytes and permission

The existing producer join checks apply before codec dispatch: committed success,
required availability, exact command/output/Result, declared producer task,
construction/Definition/environment, workspace/profile/incarnation and workflow
scope. There is no latest-task, matching-blob or content-only fallback.

The core Value grammar is unchanged. Private `input_bindings` encodes a file
Result reference as tagged text containing its Result ID. Only a separate native
`file_inputs` grant, derived from actual output bindings/provenance, interprets
that named argument as a file. Literal text equal to the same Result ID stays a
string; the descriptor is not inferred from its contents or shape.

Under Store's existing shared content guard, native preparation opens private
regular blob files through the held workspace root, checks count, hashes final
bytes with the existing fixed buffer/deadline and checks stable file/entry
identity. Metadata records exact Result/digest/count, locator, device/inode and
mtime/ctime observations. Each preparation reserves the sum of declared input
byte counts against the existing managed-artifact `staging_bytes` verification
cap before hashing; size mismatch refuses before a full read. No payload is copied
into metadata or IPC. This is a conservative read-work bound, not another disk
reservation or a process-memory enforcement claim.

Admission captures these observations. Before the typed grant, Rust reconstructs
the joins from immutable Definition/command, rehashes inputs and compares the
observations to the admission and initial channel data. Corruption, disappearance,
lost guard or even equal-byte inode replacement refuses permission. Preparation
can rehash during review, admission, connection and grant; no single-pass claim
is made. No store transaction spans copying/hashing or worker execution.

After permission, the builtin SDK maps only granted names to `ManagedInputFile`.
It exposes read-only Result ID/digest/count and `open("rb")`. The worker opens an
`O_RDONLY|O_NOFOLLOW|O_CLOEXEC` descriptor and checks exact native observations and
private-file shape before returning a binary reader. Descriptor writes and write
modes are unavailable. No native FD inheritance/SCM_RIGHTS mechanism is claimed:
the worker opens the verified immutable locator under the invocation's held
content guard. The borrow of the native permission keeps Store/guard alive through
execution and observed exit. Qualified deletion/retention must acquire the
exclusive guard; a real lock control observes exclusion until consumer exit.

This is the trusted-code managed-content contract, not same-user hostile-code
sandboxing or protection against an actor bypassing the filesystem/guard API.
Arbitrary mutation during consumption by such an actor is outside this candidate
claim. File helper objects have no Result/publication authority and cannot be
implicitly serialized or promoted to an output instead of an authorized stage.

## Evidence and compatibility

`tools/tests/test_python_file_workflow.py` uses actual native processes/storage:
empty/1 MiB and file-to-file flows, one Run/exact parent, read-only access,
corrupt/missing bytes, grant-edge rehash/equal-byte replacement, actual guard
exclusion/loss, wrong Result/wrong task despite equal content, literal references,
producer failure, no-interpreter lost-ACK replay and verified denied-network
execution. Missing data blocks consumer execution without rerunning producers.
Passive history needs neither Python nor current task source.

The candidate schema digest explicitly changes for file-input context semantics;
old stores are rejected without migration. Value/Result identities and frozen
baseline bytes are unchanged. SDK/executor bytes remain captured in environment
and native build identity. Fixed frame/partial/aggregate/profile/per-case/product
deadlines are unchanged; this increment retains the 720-second outer developer
batch established for the previous growing suite.

The [public source command increment](public-source-command-candidate.md) exposes
this execution path through native compile/run and the thin client. Full editable/interpreter/environment
closure controls, frontend parity, general triggers/recovery/GC, supported targets,
whole Q07/Q10/Q12 and release qualification remain open. LF-T008 is not DONE.
