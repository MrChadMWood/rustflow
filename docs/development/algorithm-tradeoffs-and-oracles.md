# RF-A20 — current algorithm trade-offs and reference obligations

This evaluates implemented mechanisms, not an instruction to replace them or to
finish every owning product task before reviewing an algorithm choice. Original
closure needs analytical/alternative scale-cost justification and reference
oracles for shared-invariant conflicts, sparse correction impact and temporal
uncertainty. Independent source/evidence review remains required.

Ordinary tasks/SDKs produce data. They cannot replace atomic expected-parent
acceptance, canonical native identities or same-cut registered relation proofs.
Conversely, no new repair scheduler, temporal truth framework, index or provider
catalogue is needed merely to establish these finite algorithm references.

## 1. Narrow DDL identity: terms and alternatives

Let B be acquired SQL/catalogue bytes, T lexical tokens and C catalogue rows.
`flow-store::ddl::tokens` advances one cursor; quote/comment scans advance the
same cursor rather than restart it. Its work is O(B+T), with O(T) borrowed-slice
metadata. Framed token hashing reads token bytes and lengths. Byte/token limits
are checked, so malformed or excessive input is refusal, not partial identity.

This is **not the complete SQLite guard's cost**. `sqlite::signature` queries
sqlite_schema in name order with LIMIT129, owns acquired strings, and compares
the admitted table/index catalogue. Expected-schema construction invokes SQLite;
validation computes catalogue digests more than once. Include acquisition,
SQLite preparation/order cost and repeated token/hash passes separately. The
admitted catalogue has at most128rows,262144aggregate metadata bytes and32768
tokens. LIMIT does not prove an oversized foreign catalogue was visited in only
129steps before SQLite sorted/rejected it.

| Alternative | Cost/benefit | Correctness and selection |
|---|---|---|
| Hash raw schema source | O(B), simplest | Harmless source comments/formatting change the hash and conflate provenance with physical compatibility. Retain it as provenance, not the sole physical compatibility test. |
| Current lexical catalogue | Bounded scan plus catalogue costs | Ignores whitespace/comments only outside quotes; operators/literals/constraints remain significant. Conservative refusal of different token structure is intentional. |
| SQL AST/equivalence engine | Broader grammar, policy and maintenance; parsing alone does not establish equivalence | Could accept additional rewrites but must prove CHECK/FK/index/collation/trigger semantics. That larger promise is not required by the current guard. |

Physical catalogue, required semantic contracts and raw source provenance remain
separate lf/2 checks. A source comment is not a semantic migration; a required
contract change is not hidden by identical SQL. Existing actual constraints,
populated history, interrupted initialization and paired-reader controls remain
the native acceptance witnesses. No second lexer or resealing is proposed.

## 2. Canonical map: bounded sharing rather than a universal log-height claim

For a fully verified ASSET_RADIX_V1 tree with K>0 distinct prefix-free keys:

- K leaves and K−1 binary branches give2K−1tree nodes;
- a separate root record gives2Krecords for fresh complete construction;
- strictly increasing split bits give h≤min(K−1,Lmax_bits).

The actual key is version1 plus three u64-length-framed fields: asset-key ID,
canonical deployment scope and explicit optional partition JSON. Full field
lengths prevent proper-prefix keys. Keys are bounded by record limits and the
u32 split-bit representation. Long shared prefixes and skew can yield h=K−1:
**O(logK) height is not guaranteed.** VerifiedRoot certifies prior canonical
structure, not availability, provenance, ownership/cut or current-limit admission.

Lookup/update uses O(h) node traversals with bounded sibling checks/ancestor
reconstruction. Total cost also includes variable key/prefix/record bytes,
validation/encoding/hashing, and ordered staging/cache lookup. For kchanges, use
a sum of changed-path costs; paths may share, but constant cost per update is not
claimed. An existing-key replacement prepares at most its leaf, ancestor path and
root; a no-op may retain the same content root while still participating in a
new acceptance event at the writer layer.

| Alternative | Regime and trade-off |
|---|---|
| Canonical sorted full map | Simple complete representation; arbitrary edited current-map SHA requires complete serialized bytes. Restricted append-only prefix-hash tricks do not solve general sorted edits. |
| Balanced AVL/B-tree | Bounded logarithmic lookup/path copying; physical shape/hash is not automatically insertion-order canonical. A separate canonicalization/identity policy is necessary. |
| Persistent hash-routed tree | Fixed hash depth can help lookup, but raw-key collision/tie behavior and identity require their own policy. It does not preserve this selected raw-key canonical root by substitution. |
| Current compressed raw-key radix | Deterministic shape, prefix-free identity and sharing, explicit height/key-byte bounds; full validation remains full-content work. No need to implement competing trees just to establish this analytical choice. |

Native publication is **not O(changed paths)**. `publication.rs` verifies roots,
exports/constructs a complete view where required, proves provenance and all
policy subjects, validates complete checks and parent/cut before short CAS commit.
That can read O(K)content plus bytes/history/check work even for one changed key.
Map prepared-node statistics exclude this wider path. Memory buckets are finite
but not aggregate RSS/instruction bounds; persisted old/shared nodes are not GC
qualification. Historical map/cache/native publication measurements retain their
exact source scope, not current publication70capacity qualification.

The current finite reference makes the unfavorable regime concrete: comb64has
height63; replacing its deepest binding reads all127nodes and prepares65records/
48,583bytes, exceeding the37,121-byte flat binding value. Conversely, replacing
one binding among2048reads23nodes/prepares13records/6303bytes while complete
verification still reads4095nodes. Sharing is regime-dependent, not universally
cheaper and not permission to omit full native publication validation.

## 3. Shared invariants: strict parent serialization

The native INTEGER_SUM_AT_MOST predicate is compared with independent Python
integer arithmetic, including carry/sign boundaries. The real public publication
witness uses A+B≤1, not a mock conflict algorithm:

1. Accepted(0,0); disjoint proposals(1,0)and(0,1)each independently pass.
2. Accept left against the exact parent; right against the old parent refuses.
3. Explicit successor right against(1,0)recomputes the full(1,1)subject vector
   and fails. Candidate-era check IDs/context cannot authorize that successor.
4. Required membership/release-group changes similarly invalidate the old parent
   or refuse incomplete members; a candidate cannot delete the invariant's scope.

Per-key CAS without shared read/predicate protection permits write skew. The
chosen whole-parent CAS is conservative and can reject even commuting proposals
whose invariants are independent. Its cost includes conflict/revalidation work;
it avoids pretending disjoint keys imply independent correctness. Serializable
predicate locking could offer a different concurrency trade-off but needs the
selected shared backend's implementation/qualification. This local native
reference does not deliver PostgreSQL or distributed acceptance.

## 4. Sparse correction impact and honest dense costs

Pin orientation: relation(c,p)means consumer c requires producer p. Inverse of
changed producer indices yields affected consumers; producer→consumer relations
would instead use forward. Exact revisions prevent old indices being rebound.
The reference recomputes complete injective consumed-input vectors before/after
a correction, rather than sums whose changes can cancel. It covers sparse,
half-open trailing windows, two-stage windows, no-hit/disjoint, all-to-all and
cumulative predecessor dependencies, with sequential-inverse/composition equality.

Current `partition::traverse` scans all Epairs and performs selected/result binary
searches and sorted-vector insertion. With Rdistinct results, movement can be
O(R²). Composition depends additionally on matching path multiplicity J, not just
the final pair count: O(E1logE2 + Jlog(1+R) + movement + emitted bytes), with the
implementation's explicit finite work/representation admission. These are
decompositions, not exact CPU counts or RSS guarantees.

An inverse adjacency index costs O(E)extra storage and O(ElogE)or suitable ordered
construction, then selected-degree work; membership revisions and maintenance
must be charged. An interval index can give output-sensitive queries for interval
relations but adds construction/update policy and still reports genuinely dense
closure. The finite explicit relation is a valid smaller regime; no
output-sensitive or delta-only computation claim is made. Dense/cumulative
reference results deliberately demonstrate when correction impact is not sparse.

Native `asset map` consumes registered relations/spaces at one cut and reports
REGISTERED_DECLARATION_PREVIEW. `asset impact` can join observed consumption and
relation status. Neither authorizes repair, proves unobserved lineage complete,
or implements repair dispatch. Those product obligations remain; the A20 oracle
tests the actual correction-impact primitives rather than a pretend scheduler.

## 5. Temporal uncertainty: a refusal is not a known empty set

PinnedCalendar's finite explicit TZif subset is compared with an independent
Python parser plus exhaustive UTC enumeration, not `calendar.intervals()` as an
expected-value source. The candidate inspects bounded TZif bytes; resolution
scans Ioffset intervals and emits qUTC candidates: O(I+q), plus bounded vector
growth. An interval index could amortize repeated queries but needs construction,
maintenance/revision and query-regime evidence; small finite calendars do not
require it by architectural decree.

The oracle preserves the actual contract:

- unique instant→one candidate;
- known gap→Ok([]);
- fold→all ordered UTC candidates;
- outside the conservatively provable half-open local horizon→
  CALENDAR_HORIZON_UNPROVEN;
- horizon intersecting `-00`→CALENDAR_LOCAL_TIME_UNSPECIFIED;
- unsupported future rules/leaps remain refusals, not guessed clock certainty.

Changed exact bytes/horizon change the pinned identity as appropriate. Work
exhaustion returns no partial calendar/query authority and a fresh scope remains
usable. There is no production calendar consumer outside tests and no generic
PolicyExpr readiness/negation evaluator in current core. A20 establishes native
calendar uncertainty preservation, **not** implementation of temporal UNKNOWN
truth logic, source completeness/freshness, timers or full temporal repair. Those
remain required product tasks; no unnecessary truth framework/CLI is added to
manufacture a consumer for this review.

## Evidence and exit boundary

The finite native `algorithm_oracles` example invokes actual DDL, map, relation,
calendar and check APIs. Python references independently reconstruct complete
results/root/node records and retain inputs/outputs/stats; they grant no native
authority. Current public shared-invariant and registered-relation/impact controls
bridge the relevant native consumers. Existing successful map golden/cost,
publication/cache and calendar/relation evidence is inherited at precise source
scope, not recreated just for reporting.

Original A20 closure requires the source-bound integrated evidence and independent
criterion decision. Publication70/history/current-proof/cache-pressure remains
independently OPEN. Shared backend, GC, complete repair/temporal automation,
performance/profile and whole-product/release exits remain separate. The full
product scope and all prior accepted findings are preserved.

Original RF-A20 is now independently SATISFIED at the native algorithm/reference
development scope: [affected packet](../../qualification/progress/LF-T011/algorithm-tradeoffs-development-v1/receipt.json)
and [original-criterion review](../../qualification/reviews/LF-DX012/algorithm-tradeoffs-review.md).
The reviewer confirms the actual analytical assumptions, native reference
comparisons and public conflict/mapping/observed-impact consumers. This outcome
does not deliver the broader repair/temporal/shared-backend engines described as
remaining product work above or close publication70/release.
