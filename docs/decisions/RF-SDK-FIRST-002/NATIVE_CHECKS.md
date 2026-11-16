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
never sufficient. This is a prerequisite to native acceptance, not an acceptance
implementation or an enabled reuse rule. There are no freshness/time-validity
predicates in this first local contract: a recent evaluation does not establish
source freshness. Native extension/schema/SQL/cross-resource checks, contextual
compatibility, source clock/completeness semantics and full LF-DX011 qualification
remain required; root todo is the sole live status ledger.
