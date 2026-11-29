> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Declared contract completeness — LF-T011 candidate

Successful public SOURCE compile/run and source-intent inspection now expose a
`contract_validation` read view derived natively from the committed Definition.
Its working schema is `schemas/contract-validation-report.schema.json`.

## Inspected contract boundary

The current TaskDef has bindings and OutputContract declarations, but no consumer
input type/schema declaration. Binding carries literal, output, parameter, context
or secret selection, not an expected consumer type. OutputContract supplies a
codec/version and optional schema identity; neither establishes what an opaque
Python consumer accepts. Ordinary Python annotations are not captured as portable
schema contracts and must not be evaluated or promoted to type-safety evidence.

Consequently every current input binding is explicitly UNCHECKED with
CONSUMER_INPUT_CONTRACT_UNDECLARED. A managed-file producer connected to a Python
parameter annotated int is not reported as statically compatible or incompatible:
that annotation is not an enforced native input contract. Expressible declared
type conflicts still require their own declaration/diagnostic slice; this report
does not waive LF-AUT-012 or close the task.

## Independent dimensions

The report binds the exact Definition ID and DECLARED_SHAPE_AND_LINKS_ONLY scope.
Graph links receive PASS only after native shape/link/cycle validation and content
identity verification. Input compatibility is UNCHECKED when bindings exist, or
NOT_APPLICABLE when none exist. CONTROL edges do not fabricate input bindings.

Output schema references and required custom-validator references are counted
separately. Their presence yields NOT_RUN, never PASS; a reference label is not
schema resolution or validator execution. Absence yields NOT_APPLICABLE, not an
assertion that opaque task return values are type-safe. Counts describe validator
references, not unique executed checks. Pure-model reference tests do not claim
that the current product execution profile accepts custom schemas/validators.

Binding details sort by full task path and input name. Output bindings display
the producer's declared port/codec/version/schema label. Literal bindings show
only the already validated Value tag; literal values, parameter selectors,
context selectors, secret reference IDs and capability labels are not echoed.
This is minimization in this report, not a universal secret-erasure claim.

## Passive derivation and bounds

The store derives this additive read view from its existing verified construction
join. No report is persisted as an authoritative receipt, added to Definition
identity, or used to authorize workers, validation, reuse or publication. Terminal
source-command facts and their comparisons are unchanged. Passive replay reads
retained records without Python, project source or a metadata writer.

Definition validation uses existing profile limits. Detailed rows are bounded by
the admitted Definition, at most 4096 rows, canonical metadata limits and the
report's query-byte allowance. Detail loss is atomic: rows become empty with
OMITTED_RESOURCE_LIMIT and CONTRACT_REPORT_RESOURCE_LIMIT. Counts and UNCHECKED/
NOT_RUN dimensions remain intact. The fixed essential summary can survive a
profile too small for details; this is not qualification of every whole-command
reply size or an increase to any profile/IPC/SDK limit.

## Evidence and remaining work

Six actual compile/replay controls cover annotations, JSON/file producer labels,
control-only graphs, literal/runtime binding minimization, full grouped paths,
source-free/no-Python replay and unchanged fact counts. Three native controls
cover unresolved schema/validator labels, forged identity/broken links and detail
quota loss. Initial missing-report evidence is retained under
qualification/progress/LF-T011/opaque-contract-report-reproduction/.

Consumer contract declarations and conflict diagnostics, named/optional outputs,
complete list/group wiring, branch/callable semantics, parity, clean task exit,
independent review and support/license/distribution/performance/release remain
open. Startup-v10/performance-v18 remain unchanged, source-current and unapproved.
