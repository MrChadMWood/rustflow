# Independent native full-value checks — candidate successor

G2 native check work retains one fenced writer and immutable Results. An ordinary
task can compute data, but task/provider success alone cannot testify that an
independent contract evaluated the exact named materialization vector. Checks
therefore consume existing native materializations independently of production.
No new worker, scheduler or provider is involved in full-value predicates.

This first local contract uses the existing `contract` and `check` identity
domains, with explicit `NATIVE_CHECK_CONTRACT_V1` and
`NATIVE_CHECK_EVIDENCE_V1` payload kinds. It does not reinterpret historical check
payloads or change D03 hashing/lf/1 standalone transport. The live structural
schema is `schemas/native-checks.schema.json`, embedded reproducibly into the
self-contained central schema. The lf/2 required semantic manifest adds
`native-checks: 3`; older semantic cuts refuse without migration. Revision 2
requires operation-wide work/deadline enforcement and complete response admission
before the commit handoff, preserving honest durable outcomes. Record payload
version 1 and existing identity domains are unchanged.

Revision 3 adds the explicitly separate NATIVE_CHECK_CONTRACT_V2 grammar and
INTEGER_SUM_AT_MOST predicate needed for the executable A+B<=1 publication witness.
V1's three-predicate grammar is unchanged and rejects that new opcode. V2 retains
the existing predicates and adds exact signed canonical-integer addition/comparison
under the unchanged input digit bound; an internal carry may need one extra
temporary digit, with no float conversion or enlarged accepted input. Evidence
payload version 1 still binds the exact contract and current evaluator identity.
The separate v2 structural resource is
`schemas/native-check-contract-v2.schema.json`.

Contracts declare a canonical complete named subject set, revision and full-value
predicate: typed Value equality, exact tag, or two-subject equality. Evidence
records the exact materialization/Result pairs, contract ID, source-bound native
evaluator fingerprint, profile, explicit read cut and captured evaluation time.
Sampling is explicitly FULL. Unsupported codecs produce ERROR, not PASS. The
writer rederives subjects, provenance and verdict before retaining evidence.
Only the native run API can originate evidence; a public sealer can declare a
contract but cannot author a verdict. Failed/errored evaluations remain durable.
Same-intent replay retains the original clock/cut/evidence; changed inputs under
that intent are collisions. Inspection never loads author code or uses providers.

The pure exact-PASS eligibility function compares every named subject, contract,
context and implementation before requiring PASS. FAIL, ERROR and NOT_RUN are
never sufficient. Explicit native acceptance uses this prerequisite; it does
not enable reuse. There are no freshness/time-validity
predicates in this first local contract: a recent evaluation does not establish
source freshness. Broader schema, SQL and cross-resource checks, contextual
compatibility, source clock/completeness semantics and full LF-DX011 qualification
remain required. For live status, use the [coordinator state route](../../development/WORKFLOW.md#start-or-recover).

## Opt-in exact output schema checking

The task output declaration path does not implement this journey: static reports
label declared schemas `NOT_RUN` and native inline output admission requires a
null `schema_id`. The check instead evaluates a registered exact materialization
independently, using the existing validated tagged Value and Result machinery.
Ordinary Python validation remains useful inside tasks, but cannot independently
attest to an existing version or satisfy the publication policy by task success.

`NATIVE_CHECK_CONTRACT_V3` is a separate grammar, not a reinterpretation of V1
or V2. Standalone record and evidence envelope versions remain 1. Fresh init
with `--candidate-profile --output-schema-checks` adds the required contract
`output-schema-checks: 1`; ordinary init and old genesis are unchanged. Older
readers refuse the opt-in manifest, without migration. A standalone declaration
can be sealed without a workspace, but registration needs the opt-in. No
existing manifest or check record is rewritten. Default stores retain the legacy
evaluator fingerprint; opted-in stores bind the combined evaluator set for all
checks so one publication validation can include both grammars.
