> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Explicit scalar DATA inputs — LF-T008 candidate

A selected native task run may include `arguments.input_results`, a closed map
from declared input name to `{producer_command_id, output_name, result_id}`.
The enclosing command already binds workspace/incarnation/profile and exact
construction/request digest. References are local to that workspace; no global
task-name or latest-result lookup exists. Literal inputs cannot be overridden by
this map, and arbitrary reference fields/unknown input names reject.

The native resolver derives expected producer task/output from the immutable
Definition. It reads the exact named committed producer completion, verifies its
Result/output/fact/earliest-birth/process joins, and requires successful execution
with COMPLETE/COMMITTED output before the captured cut. Producer command, declared
task/output, construction request, definition, environment, workspace/incarnation
and profile must match. A matching content ID from a different task is not a
substitute. Failed/unknown/uncommitted production cannot release a consumer.

Only verified PRESENT inline json/v1/null-schema Values materialize in this
increment. PRESENT tagged null becomes Python None, not missing data. Native
code validates/copies the selected immutable value into typed worker bindings;
the fresh worker decodes the tagged value,
the worker still waits for matching typed EXECUTE_PERMISSION before import/body.
Actual user data obeys the inline bound; IDs/provenance remain metadata/control.

Admission records exact input_provenance (producer command/task/output/Result,
run/attempt and completion/output sequences) alongside captured input bindings.
Those producer references also enter the native selected-task plan's structured
reason arguments, binding plan identity even for equal values. Immediately before
execution, permit preparation re-derives required joins from Definition/command,
not from the presence of a provenance index; changed/corrupt producer metadata
fails rather than using a stale or caller-supplied value. Command digest binds
selection: changing a reference under an already-used command ID collides.

Historical child completion retains the actually captured consumed bindings and
provenance. It does not rewrite that history if a producer later becomes missing/
corrupt, nor claim current producer availability or computation reuse. New
consumption/grant must perform the current checks. Control-edge eligibility and
non-inline/custom/file DATA contracts are still unsupported and conservatively
blocked; no Python scheduler or implicit repair/retry is introduced.

This is an explicit selected-task API, not yet one ordinary native DAG invocation.
The current two-command producer/consumer tests use fresh workers and commit both
scalar Results but create separate native admission/run scopes. The native DAG
coordinator/run aggregation, builtin file/context outputs and actual denied-egress
fixture remain LF-T008 work. Internal DATA context v4 changes schema digest with
no migration or inferred provenance for older candidates. Full Q07/Q10/Q12,
support/performance/independent release qualification remain open.
