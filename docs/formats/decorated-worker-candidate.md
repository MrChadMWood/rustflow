> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Fresh decorated literal-task worker — LF-T008 candidate

The native task-context review can now select a root decorated task from a
validated construction. Its callable is exactly a simple captured-module name
or that name's `.__wrapped__` attribute, not arbitrary attribute traversal.
Outgoing edges do not create a prerequisite for that root. Any incoming edge
still returns UNRESOLVED_TASK_DEPENDENCIES: no parent-status shortcut or unresolved
DATA reference is turned into execution permission.

For decorated callables, the task context records the SDK digest from the bound
environment. Permit input preparation rereads/verifies that environment, captured
source and SDK identity. The runtime matches the SDK digest to immutable builtin
bytes and places those bytes/digest in an optional closed `authoring` input.
The builder and worker use the same builtin SDK installation routine; there is
no project-path SDK lookup or environment installation.

Inputs/source/SDK code may be transmitted as bounded data during HELLO/ACCEPT,
but the verified worker waits for the matching typed EXECUTE_PERMISSION before
compiling/loading SDK code or importing captured project code. The parent
reseals all prepared inputs immediately before granting permission. SDK and
source digests, AST/implementation descriptor, qualified module/name and actual
function source filename are checked. The decorated export must be exactly the
builtin Task declaration type; its preserved original function is invoked with
decoded literal keyword arguments. Legacy context-first literal tasks retain
their existing dispatch. No task/function result is interpreted with eval/pickle.

Each explicit command spawns a fresh supervised namespace/interpreter. Module
globals cannot carry into the next default worker. Durable segment registration,
runtime/typed permission, process death/reap/log EOF and terminal deduplication/
resource-release rules remain native-owned. SDK metadata corruption after
negotiation, owner loss before grant and forged wrappers cannot execute a body
or produce a successful completion.

This is the existing no-output execution pilot extended to decorated callables:
only a None return is accepted. It is not encoded as a scalar/null Result.
Local execution SUCCEEDED does not satisfy a declared output: required_outputs
remains NOT_RUN and output_commit NOT_COMMITTED. In particular, such completion
does not release a dependent DATA consumer. Typed runtime context for decorated
tasks, scalar/file output proposals/commits, native two-task orchestration and
actual denied-egress execution remain LF-T008 work. No new temporary execution
mode, scheduler, frame/profile cap or generic writer is introduced.

Six real native controls cover withheld permission/import/body, actual owner-loss
cleanup, two fresh workers with module-global mutation, dependency refusal before
and after output-less parent completion, SDK environment corruption at the grant
edge and substituted wrapper refusal after authorized import. Qualified LF-T006/
007 receipts retain their own source scope; current component checks are not a
full LF-T008, Q07/Q10/Q12, supported-profile or release qualification.

The [scalar completion increment](scalar-task-output-candidate.md) supersedes the
decorated None-only output pilot: returned supported values, including PRESENT
null, now commit native inline Results atomically with completion. Nondecorated
legacy tasks remain output-less, and dependent DATA scheduling stays unsupported.
