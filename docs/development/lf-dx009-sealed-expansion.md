# LF-DX009 — finite expansion and sealing

Root `todo.md` is the live ledger. Gated sequential leaf execution is in flight;
public dynamic authoring and complete expansion-family lifecycle are not active.

## Current boundary

Durable workspace seal publication and Store/Snapshot readers are implemented;
see the [workspace contract](../formats/workflow-expansion-seal-candidate.md).
The writer freshly authenticates private complete workflow batches, retains one
flat payload per invocation, and atomically writes original-template reservations
and a workflow-keyed binding fact/projection. Ordinary admission and cancellation
use indexed target/workflow evidence, authenticating the retained record before
absence inference. They no longer scan unrelated record history.

Current controls combine corrupted identifying fields with deleted slots through
actual publication, admission and cancellation, test binding rollback/agreement,
and measure 117 native guard units at each of 0/1,000/10,000/34,000 injected
unrelated Result rows. These are development diagnostics, not capacity approval.
Earlier sections below retain their increment-specific limits and evidence;
statements that persistence was absent describe those earlier cuts only.

The current development journey uses a real managed-file producer, complete
finite discovery/seal, two sequential child workers, immutable scalar Results
and matching passive Snapshot receipts. It reuses the ordinary dispatch, worker
permission and completion pipeline; child identity is native, not an overriding
Python TaskDef. Native allocation facts agree with existing workflow task/slot
projections. Resource reconstruction includes generated members and the shared
declared-safety check is wired into admission when generated work is involved.
Actual conflict/uncertainty controls for this newest join remain pending.

`workflow-expansion-child-members:1` depends on the seal capability and is
recognized only as a gated development successor: the shipped initialization
manifest does not declare it. The real-worker test explicitly constructs a
matched private successor header/genesis, without adding a product migration.
Original authored-path/foreign-workflow substitutions, namespace reuse and forged
receipt sequences refuse. Membership/task/list proofs may be reused only inside
one native operation; a fresh review/permission still authenticates complete
producer membership. Fixed-DATA native admission now measures 165,900/200,000
unchanged work; the simple real-worker test passes its original 100k profile.
Neither is capacity/support qualification.

Distinct [native leaf-family outcomes](../formats/workflow-expansion-family-candidate.md)
now join successful, failed and observed-empty collections to workflow completion,
passive inspection and completed-workflow new-owner reopen. Both child and family
capabilities remain unshipped. Complete authenticated private row spools are reused
within an operation, with file-stability checks across candidate callbacks; later
writers and permission operations still authenticate the producer afresh. The
same two-child witness measured 31 → 19 access-bearing OPEN epochs, not a timing,
syscall or capacity benchmark.

Terminal-only [quiescent recovery](../formats/workflow-finalization-recovery-candidate.md)
now handles controller loss after child completions, before family publication,
with one bounded atomic close and no repeated workers. Incomplete-family execution
recovery remains open; old generation-bound expiry is not bypassed. A newer gated
join lets ordinary `step()` select sealed child ordinals and family completion
under the existing native frontier, rather than an example manually enumerating
every child. This initial sequential join is not shipped activation or concurrency
support. Full operators/nesting, branch/join and durable setup/cleanup retain
the actual LF-DX009 contract. Existing all_success-only public admission is not
expanded by a seal or prepared handle. Root todo records current source evidence;
the earlier sections below remain historical development increments.

## Journey and boundary

Prepared Python may discover files/chunks and call ordinary SDKs. A producer can
also calculate a filter or reduction. Those bodies cannot authoritatively admit
native children, bypass finite limits, or release conflicting work while a later
manifest page may still contain a duplicate key. Reuse the existing native
invocation and fenced writer, not an SDK scheduler or second mutable catalog.

Persistent data partitions are not transient work-item expansion. Native expansion
must retain source order separately from business-key identity, validate complete
bounded discovery, and durably seal it before paging eligible children. A retained
empty manifest is not proof that an absent required dataset exists.

## Implemented: pure source-position preflight only

`flow-core::expansion` checks a finite layout before materializing rows:

- positive source-arity and output-cardinality ceilings;
- map length and checked cross-product cardinality;
- explicit strict/shortest/longest zip policies;
- longest zip requires a validated D03 fill value, with tagged null distinct
  from raw JSON null or missing configuration;
- product order follows declared sources, rightmost source varying fastest;
- one row lookup allocates only an arity-sized list of source positions.

`SourcePosition::Input(index)` addresses the source corresponding to its row slot;
`Fill` is a marker, not a fabricated source item or output receipt. Checked product
overflow refuses before row construction. Any zero factor produces zero rows even
if an earlier partial product would overflow; source admission remains separate.
Empty source lists reject, rather than inventing a unit of work.

The private validated layout stores only lengths. Metered constructors charge
each metadata visit and the bounded copy; row lookup charges allocation and each
source visit. Failure returns no partial result, stops callbacks immediately and
does not mutate inputs. Capacities are ceilings, not allocation-success promises.
Counts are process-local usize values, **not** a persisted cardinality encoding.
Native callers must later derive bounds from the admitted profile, authenticate
source counts, and check portable conversions.

This API is neither a complete map operator nor a sealed manifest, filtering/
reduction engine, resource authorization, task outcome or launch permit. It adds
no Python/YAML grammar, profile, schema, manifest capability or Store/runtime
consumer. The existing D03 validator is reused; no expression language or second
JSON lexer is introduced.

## Verification and next actual boundary

Five focused controls include780 independent finite length-vector cases. The test
oracle materializes small Cartesian products with nested loops; implementation
decodes positions by forward strides. Controls cover zip modes, positive map/
strict rows, overflow, arity/limit/exact/empty cases and zero/short/exact meter
stopping for product, zip and row lookup. Missing-module RED remains retained.

After review follow-ups, the source-stable complete native workspace passes572
tests/0 failures/16 existing ignored diagnostics; Clippy/format pass. Packet:
`target/lf-dx009-expansion-layout-final-v1/receipt.json`, product SHA
`220f16c1882c17fa0307de7b9f41a7fed327534e22f192354239cc1e25248826`.
This is mixed-tree development evidence, not clean qualification or a public
expansion journey. [Independent review](../../qualification/reviews/LF-DX009/expansion-layout-development-review.md)
found no blocker in the bounded preflight.

## Implemented: private keyed validation staging, not a durable seal

`flow-model::expansion::KeyedRowContract` validates exact key/inputs rows and
declared D03 bindings. NFC applies only to text-key identity; original key/data
remain unchanged in canonical row bytes. Empty keys and slashes are text, not
filesystem paths. Row-document and inline-value limits are separate.

`flow-store::expansion_spool::KeyedRowsDraft` uses a private SQLite FILE TEMP
index with an empty in-memory main catalog. It reuses pinned-build preflight and
defensive setup. SQL uniqueness detects normalized collisions. Any failed page
permanently poisons the draft and rolls back its SQL prefix. Only consuming
`finish` creates a validation-only paging handle; no handle is deserializable or
a publication permit. Summary digests separately frame domain/count/lengths for
sorted keys, source-order keys and source-order canonical rows.

Logical aggregate spool bytes count canonical rows **plus** normalized keys under
`map_total_bytes`, independently of `staging_bytes`; per-key, row count and query
page limits also apply. SQLite TEMP database pages are capped at half staging
capacity, with finite cache settings. That unused half is headroom, not proof of
a total journal/temp-file ceiling. These settings are not total heap bounds or
proof of physical disk spill. The isolated controls below now demonstrate spill
and rollback after spill at diagnostic headroom. Peak disk/heap qualification
remains open; no profile completeness is claimed.

Model traversal, SQLite VM execution, digest scanning and paging consume a shared
finite work/deadline budget. Transaction-control operations are reserved before
execution and not interrupted: SQLite can call its progress hook after COMMIT,
and an exhausted hook can interrupt rollback itself. A reached one-short test
found both issues; failures remain in `target/lf-dx009-keyed-affected-v{3,4}.log`.
The correction reserves BEGIN/rollback and checks commit budget/deadline before
commit, explicitly rolls back on error, and makes no postcommit budget refusal.
This does not interrupt within normalization, encoding, hashing or filesystem I/O,
nor promise a hard wall-time bound on transaction control.

Three model, seven spool integration and five native unit controls cover NFC/data
preservation, late malformed/duplicate rollback and poisoning, independent exact
digest frames, inline exact/one-over, large-value aggregate refusal, actual TEMP
settings and every short append budget through exact success with a prior page.
The latter sweeps model/SQL/precommit boundaries and verifies autocommit, prior
rows, failed-page key absence and restored interruption state. Missing-module
RED, intermediate compile/fixture failures and prior packets remain retained.

Final stable-source development packet:
`target/lf-dx009-keyed-development-v3/receipt.json`, product SHA
`963d8d8350a11c6c364fbbda98fbf888ed99a9b6754480fdb8665c9fb9359428`:
587 native PASS/0 FAIL/16 existing ignored diagnostics, Clippy and format PASS.
All source scopes match before/after and protected staged entries/diff remain.
[Independent review](../../qualification/reviews/LF-DX009/keyed-spool-development-review.md)
found no remaining code blocker for disposable development staging, not profile
qualification or task exit. No public authoring/runtime expansion caller exists.

## Reached physical spill and page-cap controls

Linux-only `expansion_spill_tests.rs` executes each control in an exact-test child
process so other parallel tests cannot supply its `/proc/self/fd` observations.
The unchanged 1 MiB TEMP cache spills to a real unlinked SQLite temporary inode:
the focused packet observes a 1,404,928-byte file. A late duplicate rolls back six
valid rows in that page, preserving all 180 earlier ordinals, key bytes and row
bytes. A separate diagnostic 384-page ceiling reaches SQLite primary `DiskFull`
before error mapping, after 179 accepted rows and physical spill. All earlier
rows remain byte-for-byte unchanged, autocommit is restored, and the poisoned
draft cannot finish. Consuming either draft closes all observed TEMP descriptors.

These controls expand test-local logical/work headroom only; neither creates a
public profile nor changes production limits. The smaller page cap is test-local.
File length is not allocated physical-device space; descriptor closure is not
durability or a total temporary-file/heap high-water bound. These controls prove
rollback **after the index has spilled**, not a measured peak within every failed
INSERT or every journal operation.

`target/lf-dx009-keyed-spill-v2.log` retains named physical observations. Complete
stable-source packet `target/lf-dx009-keyed-spill-development-v1/receipt.json`
records 589 native PASS/0 FAIL/16 existing ignored diagnostics, Clippy/format PASS;
product SHA `4a7ee2e0efa0adc42e81ad7cc02169d0234f9e171b9cecce8e71c317711b69bc`.
Before/after product, verification and control scopes match, with protected staged
entries/diff unchanged. [Independent read-only review](../../qualification/reviews/LF-DX009/keyed-spill-development-review.md)
found no blocker to this bounded control unit, not profile/task/release approval.
No production execution behavior changed; new observer/module are test-only.

## Producer-bound read-only preparation

`Store::prepare_keyed_discovery` now authenticates the exact existing native
completion for a producer command and selected output port, requiring successful
execution, complete required outputs and a present managed file Result. An
installed orphan without committed completion is not discovery authority. The
same owned managed blob is checked for mode/owner/link count, expected length,
inode/metadata stability and reopened pathname identity while its entire stream
is hashed and validated. Stream digest/count must match the immutable Result.

Transport `rustflow-keyed-rows-jsonl:1` is one strict JSON row per LF, including
final LF. Existing zero-byte successful output means empty discovery; missing
production does not. Blank lines, truncated final rows, duplicate JSON fields,
oversized lines and late invalid/duplicate business keys refuse. The existing
strict parser and D03 row contract are reused; no second lexer or vendor path.
The shared native operation meter/deadline charges scratch work too, rather than
resetting the native read allowance after producer authentication. Per-line
buffers are capped before parsing; logical row and total staging caps remain.

The returned non-deserializable `PreparedKeyedDiscovery` exposes summary, declared
input names and authenticated producer references only. It exposes no paging,
writer, seal or launch capability. Its private scratch index retains the original
operation's meter lifetime: a later publisher must establish a valid operation,
revalidate owner/workspace and producer references, and not reuse a spent read
state as authority. No new persisted record/manifest meaning is activated here.

Genuine native managed-file fixtures cover valid two-row and empty output, late
duplicate/invalid rows, truncated stream, duplicate fields, absent output/command,
uncommitted installed orphan and same-length valid-byte substitution. Failed
preparation changes no main-catalog state, exact replay is stable. A reached
scratch/model hook consumes the inherited remainder after authenticated file
selection and real scratch BEGIN; no handle escapes, outer refusal remains
latched, and a fresh operation succeeds. The earlier owner-precheck exhaustion
control remains separate and does not claim to reach scratch validation.

Stable-source packet
`target/lf-dx009-producer-discovery-development-v2/receipt.json`: 591 native PASS/
0 FAIL/16 existing ignored diagnostics; four Store doc tests (including handle
non-deserialization), Clippy/format PASS. Product SHA:
`f4e06c3be5efbd79378418c019b9f7a959dbf16841a812d6b002b5924f82fc49`.
All before/after source scopes match; protected staged-entry/staged-diff scope
unchanged. Pre-reconciliation STORAGE_IO failure and predecessor packets remain
retained. [Independent read-only review](../../qualification/reviews/LF-DX009/producer-discovery-development-review.md)
found no code blocker and accepted the reached inherited-meter follow-up. This is
development preparation, not durable discovery publication or task exit.

## Immutable producer-owned discovery publication

`flow-model::discovery` and `Store::publish_keyed_discovery` now publish a typed
immutable discovery observation through the existing records/facts/intents and
fenced transactional writer. [Versioned candidate contract](../formats/keyed-discovery-candidate.md).
The dedicated discovery domain is necessary because the generic observation
shape cannot express exact producer/validation binding without abusing its
kind/scope/validity-policy meanings; expansion remains reserved for the later
construction/template/effect seal. No new DDL, scheduler or secondary writer.

The record binds authenticated producer/transport/profile/blob/byte count and
completion references, sorted declared inputs, NFC identity codec, cardinality
and independent key-set/order/canonical-row digests. Native publication consumes
preparation but reauthenticates exact producer bytes under a fresh valid operation.
It does not consume a spent scratch callback as writer authority. Immutable equal
intent replays and equal content under distinct intents are independently checked.

Review found that new-intent publication could otherwise bless existing content
with damaged birth provenance or recreate an orphan publication intent. The writer
now authenticates requested absence and existing birth publication before writes.
Reader requested/birth-intent fact uniqueness is shared, and operation/entity/
digest metadata are admitted before owned export. Corruption controls challenge
both shared-content reads and new-intent writes, preserving header state and no
new intent. These native integrity checks are not signatures against a hostile
native controller rewriting all provenance.

Genuine managed-file controls prove actual record and fact writes precede a late
receipt-insertion abort and roll back, then success/replay/deduplication/collision.
Empty discovery remains retained. Full source-free Snapshot reconstruction after
Store closure requires no takeover. The initial attempt to reopen this unfinished
workflow as a writer correctly returned WORKFLOW_RECOVERY_REQUIRED; that failure
remains retained, and no recovery guard was weakened. Process-kill/durability
qualification is not inferred from passive reopen and SQL rollback.

New required `keyed-discovery:1` fences persisted meanings. Current readers retain
base interpretation when absent; discovery writers/consumers require the label.
A matched test-owned legacy header/genesis association refuses native publication
without mutation. The actual pre-feature debug CLI and all543 product sources are
retained at `target/lf-dx009-discovery-predecessor-v1/`: product SHA
`f4e06c3be5efbd79378418c019b9f7a959dbf16841a812d6b002b5924f82fc49`, binary SHA
`4a7bac3ff06b13d771a018796389bcdb781a39bc8386bb60cdbf3431c71720f8`, archive SHA
`83c780274023b661fee34f466bc37b845f3472146e1149e03b90f8590c422ecd`.
Actual binaries prove old-reader/new-store refusal, current-reader/old-store
success and byte-unchanged legacy header; only this required-label delta changes.
No migration/reseal, pin or profile-limit change.

Final stable-source development packet:
`target/lf-dx009-discovery-publication-development-v2/receipt.json`, product SHA
`57fb437cbfb059f831bd4d41cd415667d71d2cc054eca290a4ea2a9d6888a202`:
593 native PASS/0 FAIL/16 existing ignored diagnostics, four Store doc PASS,
53 complete affected public PASS, Clippy/format PASS. All before/after source
scopes match; protected staged entries/diff unchanged. [Independent review](../../qualification/reviews/LF-DX009/discovery-publication-development-review.md)
accepted the bounded unit after actual provenance/bounds fixes and final evidence.
This is mixed-tree development, not clean task qualification. Missing-module RED,
domain-catalog omission, Clippy failures, correct writer-recovery refusal and
earlier public packets remain. The first source-stable packet's public51 PASS
plus one missing-jsonschema import ERROR is not a complete passing cohort; v2
uses the prepared interpreter plus existing prepared dependency path, no install.

## Constructed-template/discovery preflight

`flow-model::expansion_template::KeyedTemplate` now validates the existing full
workflow definition and pins its identity, selected task path, canonical full-task
digest, profile and complete existing effect declaration. Explicit named row
slots may replace **only literal values**. Output, parameter, context and secret
bindings are not replaceable row slots. Fixed bindings remain unchanged. This is
an explicit hypothetical overlay, not a mutation of the original Definition.

Asset reads may also be represented by literals: replacing those would erase
native provenance, so selected asset-read literals refuse. Fixed asset reads are
preserved. A selected managed-asset producer refuses static-coordinate repetition
until explicit per-child coordinate/mapping semantics are implemented. These are
named unsupported boundaries, not permission to drop assets from the full task.

Row projection validates exact input membership and D03 values before copying or
overlay, returns only canonical-key identity plus projected bindings, and never
returns a child task/path/permit. A separate pure contract hash binds exact input
names/profile to the durable discovery ID, count, blob and three digests. Neither
hash is a registered persisted record or evidence of effect isolation. OPAQUE and
PURE remain the original task declarations; no purity/disjointness/resource
reservation is inferred from them.

`Store::prepare_keyed_expansion` authenticates the committed construction and
durable discovery through existing readers, then derives this join under the
inherited native operation. The private non-deserializable result exposes compact
construction references, validated discovery and contract inspection data. It
adds no writer, paging, scheduler, public authoring or persisted semantic meaning.

Six model controls cover literal/fixed projection, unchanged candidates, effect
identity, exact/short/zero constructor and row callbacks, reached asset-read and
fixed-coordinate refusal, and discovery-name/profile mismatch. Constructor
canonicalization remains document-bounded **before** its proportional charge;
this is not preallocation admission or hard interruption. The buffer is dropped
before graph validation. Eventual child construction must still validate complete
aggregate TaskDef bytes/nodes/depth and authenticate fixed dependencies.

Genuine native controls now include durable named input `x` with two D03 rows,
alongside zero-input and empty cases. The constructed `up.x` literal joins; the
same discovery selecting `down.x` reaches refusal because that is an existing
output binding. Task staging accommodates the actual fixture bytes within the
unchanged candidate profile. Exact replay contracts and missing task/construction/
discovery controls leave main state unchanged. This is native authentication/
contract joining, not an end-to-end Python child-execution witness.

Stable-source packet `target/lf-dx009-template-preflight-development-v1/receipt.json`:
599 native PASS/0 FAIL/16 existing ignored diagnostics; five Store doc PASS,
53 complete affected public PASS, Clippy/format PASS. Product SHA:
`84e42120723a2a44c415f1e211821bfb42d2c2209253887c03fcd696394d9827`.
Before/after source scopes match and protected staged entries/diff are unchanged.
[Independent read-only review](../../qualification/reviews/LF-DX009/template-preflight-development-review.md)
accepted this bounded increment and reconciled actual logs/source hashes. No
schema/manifest/profile/pin/runtime-authoring change or task exit; missing-module
RED and all prior evidence remain retained.

## Complete TaskDef candidates and all-row native preparation

`KeyedTemplate::candidate` now produces a complete private TaskDef candidate,
not merely overlaid bindings. Its deterministic logical path retains the authored
group prefix and appends a fingerprint of template contract plus NFC business-key
identity. Arbitrary key text never becomes a path segment. Existing authored-path
collision checks and ordinary definition validation share the same segment-wise
normalization helper, including legal repeated segments.

An exact checked byte-replacement calculation refuses an oversized complete task
before cloning it. The entire candidate is then canonically encoded under the
document byte/node/depth bounds and validated with the existing compiled TaskDef
schema, D03 inline limits and ordinary supported-workflow/resource predicates.
The ordinary predicate extraction changes no admitted trigger/effect grammar.
The implementation, fixed bindings, outputs, configuration, policy and original
effect declaration remain intact; only the selected literal values and logical
instance path change. This type is data, not an authenticated child command.

Ten model controls now include individually valid values, rows and bindings whose
complete task exceeds bytes, nodes or depth; independent complete-object oracles
verify those distinctions. Pure limit candidates are rehashed/parsed test-local
profiles, not changed source profiles or support promises. Candidate exact/short/
zero work controls return no partial candidate and preserve caller input.
Review caught the initial whole-path identifier check incorrectly rejecting
`group/work`; the corrected grouped/repeated-segment positive isolates arbitrary
business-key text and retains the original definition/row. The duplicated TaskDef
schema helper was removed in favor of existing compiled-type dispatch.

Store preparation now reopens the exact authenticated producer stream with a
private native validator, constructs/checks every candidate one at a time, and
matches the full producer/count/discovery summary before returning any prepared
handle. A validation-only `candidate_count` and `candidates_digest` frame domain,
count and length-prefixed normalized keys/complete canonical TaskDefs in source
order. They are not new persisted records, an expansion seal or a paging permit.
The implementation retains one row/candidate at a time, not all TaskDef bodies.

Native controls independently concatenate expected digest frames for named,
zero-input and empty discovery. A test-only inherited-budget hook runs **after
the first complete candidate**; the second candidate's ordinary model charges
refuse, no prepared handle escapes, the outer refusal stays latched and main
state remains unchanged. A fresh operation succeeds with the original digest.
This reaches late complete-preparation refusal, not a live child-launch race:
child admission is still disabled.

Stable packet `target/lf-dx009-candidate-preflight-development-v1/receipt.json`:
603 native PASS/0 FAIL/16 existing ignored diagnostics, five Store doc PASS,
53 complete affected public PASS, Clippy/format PASS. Product SHA:
`0df3933b6433a308df30685b298e15547d3653da46ce6136b6e897e2a2acb2f8`.
All before/after scopes match; protected HEAD/staged-entry/staged-diff scope stays.
[Independent read-only review](../../qualification/reviews/LF-DX009/candidate-preflight-development-review.md)
accepted the bounded increment after the grouped-path fix and reconciled actual
final evidence. Missing-API RED, pre-fix logs and all previous evidence remain.
No new schema/manifest/profile/pin/public grammar or persistent meaning is added.

## Invocation-bound fixed inputs, not effect authority

`Store::prepare_workflow_keyed_expansion` now binds preparation to an exact native
workflow invocation and its allocated task command. Existing cancellation,
admission and shared all-success readiness gates precede preparation. Store uses
the existing DATA materializer and managed-file verifier to authenticate exact
producer commands, ports, results and partition coordinates. The pure borrowed
dispatch-reference projector now lives in model and is re-exported by runtime;
reference selection is shared, not promoted into provenance authority.

Every candidate overlays declared literal row values on known fixed bindings,
validates the complete known D03 map under aggregate limits, and frames its NFC
key and canonical map into `rustflow-keyed-known-inputs-v1\0`, followed by a u64
row-count footer. Returned fixed bindings exclude row slots. Context and secret
declarations remain deferred, absent from known values: no runtime values,
credentials or credential fingerprints are supplied. File inspection metadata
comes only from authenticated DATA provenance, never result-looking literal text.
Discovery must belong to the same invocation/run and completed producer sequence.
The private non-deserializable handle is not a reservation, seal or launch permit.

Genuine native controls join mapped `label` values with fixed managed-file `x/y`,
parameter `seed`, and deferred context/secret declarations. Independent digest
framing overlays each row on the fixed map. Pending/canceled parents, canceled or
already-admitted targets, output-binding overwrite and foreign-invocation
discovery refuse without new catalog state. A post-DATA-proof diagnostic byte
ceiling demonstrates pieces fitting separately but refusing in aggregate; this
control does not independently reach node/depth overflow. The workflow-bound
late-budget control completes the first known-input candidate, then refuses with
no partial handle, latched outer failure and fresh-operation recovery. Diagnostic
ceilings are not valid profiles or support promotion.

Stable packet `target/lf-dx009-fixed-inputs-development-v1/receipt.json` records
604 native PASS/0 FAIL/16 existing ignored diagnostics, six Store doc PASS,
53 complete affected public PASS and Clippy/format PASS. Product SHA:
`772a6ebdd2affa3a5fd560e8c16a669e1e78030b1062fb2d1fef8e1215d4fd6f`.
All three before/after scopes match and protected HEAD/index/staged diff remain.
Earlier missing-method RED, model E0282, SOURCE-finalization prerequisite failure,
ordinary same-owner/baseline V1 policy collision and incomplete public timeout
remain retained. The foreign-scope control uses existing explicit reuse-eligible
request grammar and asserts EXECUTE; it does not repair the ordinary collision.
[Independent review](../../qualification/reviews/LF-DX009/fixed-inputs-development-review.md)
resolved the reached-control gaps; final evidence reconciliation is recorded there.

## Single-template task-graph envelope

`KeyedTemplate::task_graph_envelope` now checks a conservative task-only envelope:
all authored tasks plus all candidates, and all authored edges plus a copy of
every template-incident DATA/CONTROL edge for each candidate. Both incoming and
outgoing edges count, including separate named DATA edges sharing one parent.
Unselected tasks, the original template and unrelated edges are retained rather
than subtracting nodes according to an unimplemented replacement policy. Empty
discovery therefore retains the authored graph. Counts use checked u64 arithmetic
and the existing `graph_nodes`/`graph_edges` ceilings, with no graph allocation.

Store authenticates discovery first, then checks this envelope using its declared
cardinality before the subsequent complete-candidate validation pass. Initial
discovery authentication already scans producer bytes; this is not a zero-read
refusal. The non-authoritative prepared handle exposes the checked envelope.
It is not an expanded Definition, graph topology, join contract or reservation.
Existing asset validation remains, but joined task/asset totals and copied asset
read relationships are not accounted for by this task-only envelope. Multiple
templates, nesting and additional join machinery need composed accounting before
any admission. No whole expanded-invocation capacity proof is claimed here.

Two new model controls compare counts against an independent materialized-edge
oracle and cover empty/exact/one-short, addition/multiplication overflow, profile
mismatch and zero/exact callback allowance without input mutation. Genuine native
template-only and workflow-bound paths reach exact and one-short task/edge
ceilings before any candidate validation; test observers distinguish the named
gate from earlier refusals, with unchanged catalog state and fresh recovery.
Same-ID injected native ceilings are diagnostic, not admitted profiles; model
profiles are explicit rehashed test candidates, not support promotion.

Stable packet `target/lf-dx009-graph-envelope-development-v2/receipt.json`:
606 native PASS/0 FAIL/16 existing ignored diagnostics, six Store doc PASS,
53 affected public PASS, Clippy/format PASS; product SHA
`4702a4a59a065653f5062381d34d902584d6f2065b65a032f03592ec4c3caea3`.
All before/after scopes and protected HEAD/index/staged-diff match. The v1 packet
retains Clippy's test-helper argument-count failure; the redundant command-ID
argument was removed instead of suppressing the lint, then all suites reran.
[Independent read-only review](../../qualification/reviews/LF-DX009/graph-envelope-development-review.md)
found no bounded task-only preflight blocker and required the scan/asset/composition
qualifications above; final evidence disposition is recorded in that review.

## Single-template joined task/asset envelope

`KeyedTemplate::graph_envelope` now adds fixed logical asset vertices/edges and
one copy of each template-declared asset read per candidate to the conservative
task envelope above. Managed, external, alias, view and registered vertices remain
shared singletons. Managed producer edges, alias links, view inputs and declared
reads use `AssetGraph::logical_size`, extracted from ordinary native admission's
existing counter formula rather than duplicating it. Managed outputs on the
selected template still refuse; no repeated managed coordinates are invented.

There is one explicit conservative distinction from legacy authored admission:
when optional `asset_graph` is absent, legacy validation skips its logical
extension; expansion still counts any managed-only declarations and producer
edges. A dedicated control proves conservative expansion accounting without
changing legacy reads or validation; its authored positive does not independently
isolate the legacy omission, which was inspected in source. This is not a silent
reinterpretation of stored definitions.

Store checks and exposes joined capacity after discovery authentication and
before candidate validation. The genuine mapped-label fixture now retains fixed
external-asset descriptor bindings/read declarations on both producer and target.
No external SDK access or worker grant is implied by those descriptors. Exact
joined `(6 nodes,10 edges)` succeeds; one-short node/edge diagnostics refuse
while task-only totals still fit, zero candidates validate, main state stays
unchanged and a fresh operation recovers.

Model controls construct real expanded definitions with all five asset kinds,
copy task edges and declared reads, independently enumerate expected totals and
run ordinary native graph validation at exact and one-short limits. Zero/short/
exact operation charges stop at their named callbacks. The managed-only control
separately reaches conservative joined-node refusal. Constructor parsing and
validation remain document-bounded, not hard-interruptible or heap-qualified.

Stable packet `target/lf-dx009-joined-graph-development-v2/receipt.json` records
609 native PASS/0 FAIL/16 existing ignored, six Store doc PASS, 53 affected public
PASS and Clippy/format PASS; product SHA
`e5801035536a96a7b4589b49c93fc21fb6e3c6d325f78c280d41c0546577c135`.
Before/after scopes and protected HEAD/index/staged-diff match. The v1 complete
PASS packet remains the earlier pre-managed-only-follow-up source cut.
[Independent read-only review](../../qualification/reviews/LF-DX009/joined-graph-development-review.md)
found no bounded single-template blocker and required the explicit managed-only
distinction/control; final source/evidence reconciliation is recorded there.
No schema, required semantics, profile files, pins or persisted meanings changed.

## Flat-template composition and all-or-nothing construction batches

`GraphEnvelope::composed` now accepts distinct validated templates from one exact
Definition/profile. For each authored task edge it counts the Cartesian product
of retained-original/candidate endpoint families. This includes cross-template
terms that summing independent envelopes omits. Fixed logical assets count once;
declared reads multiply only with their consumer task family. Empty batches and
zero candidates retain the authored graph. Checked arithmetic, graph ceilings,
duplicate-template, foreign-definition/profile and inherited-work gates apply.

This is a conservative capacity envelope, **not** a runnable mapped-join relation.
In particular, counted DATA cross edges do not replace fixed output bindings or
authorize extra producers. Nested generated templates, new joins and lifecycle
graphs are not described by this flat authored-template composition.

`Store::prepare_keyed_expansions` reuses single preparation for explicit
`KeyedExpansionRequest` members under one inherited operation, then validates the
composed bound before returning a private non-deserializable batch handle. It
retains only complete prepared members, not all candidate bodies. Late missing
discovery, budget exhaustion and aggregate refusal expose no partial batch and
make no main-catalog change. This API is construction/discovery-bound inspection;
it does not authenticate each member's invocation-bound fixed inputs. It cannot
be substituted for workflow preparation or a seal/admission permit.

Independent review caught a model-boundary identity gap: legacy
`workflow::validate_definition` checks semantics but not payload-derived record
identity. Store already verifies this at construction read. Template construction
and composition now independently authenticate content IDs using existing bounded
`CanonicalValue`, charging exact payload bytes before hashing. Stale-ID renamed
task/edge definitions, reverse foreign pairing and forged IDs refuse; correctly
rehashed equivalents pass. No legacy reader or persisted meaning changes.

Model oracles materialize16 small two-template CONTROL graphs, copy read relations,
enumerate cross terms and reach ordinary exact/one-short node/edge validation.
They cover order invariance, empty composition, single-template equivalence,
duplicates, foreign IDs/profile, overflow and zero/short/exact meter stopping.
Native DATA fixtures reach exact `(7 nodes,18 edges)` or joined `(8,24)` and
one-short composed edge refusal **after both complete individual preparations**.
They also exercise late missing discovery, exhausted inherited work after one
complete member, latched outer refusal and fresh recovery, without batch prefixes.

Stable packet `target/lf-dx009-composed-graph-development-v2/receipt.json`:
612 native PASS/0 FAIL/16 existing ignored, seven Store doc PASS,53 affected public
PASS, Clippy/format PASS; product SHA
`7e74af8a96b11d82c37a6eef8ffea220c3ee3f4f59e49b5cc9617b0dfabd2220`.
Before/after source scopes and protected HEAD/index/staged-diff match. The earlier
complete PASS v1 packet predates the identity correction; model E0308 shadowing
failure is retained separately. [Independent review](../../qualification/reviews/LF-DX009/composed-graph-development-review.md)
found the identity correction resolved its finding; final evidence reconciliation
and exact development scope are recorded there. No clean qualification/task exit.

## Invocation-bound complete batches

`Store::prepare_workflow_keyed_expansions` now applies composed capacity after
every requested member passes existing invocation-bound preparation under one
shared operation. The batch authenticates the workflow's exact Definition and
reuses each member's readiness, cancellation/admission, producer discovery,
DATA/file proof, known-value digest and deferred-binding checks. No caller-supplied
prepared handle bypasses fresh preparation. Duplicate template paths refuse.
Only the complete private non-deserializable batch is returned; no prefix escapes
when a later member or the aggregate graph bound refuses. Empty batches retain
the authenticated base graph and confer no task authority.

The genuine native label fixture now explicitly selects `down` and `unused` in
both SOURCE and workflow requests, allocates all three task-command slots, and
gives `unused` a literal label slot. `unused` has no new asset read. After `up`
publishes discovery, both unadmitted targets prepare against that same invocation.
Batch members' known digests, fixed bindings, provenance and deferred declarations
match independent single preparations. Exact `(8 nodes,10 edges)` succeeds;
diagnostic7-node refusal reaches composition after two complete members, while
both single preparations fit. Late missing discovery, already-admitted target,
target cancellation and exhaustion after one complete member yield no batch,
preserve catalog state and (for budget refusal) keep the outer error latched.
Fresh preparation recovers. These controls do not independently reach an aggregate
edge-only overflow in this workflow shape; composed model/construction controls
retain that separate coverage. Foreign-invocation discovery remains covered by
the reused single-member native control, not a new late foreign batch witness.

The foreign-invocation fixture explicitly cancels both still-unadmitted targets
and completes original workflow/SOURCE before allocating the next invocation;
existing reuse-eligible grammar and EXECUTE assertion remain unchanged. Existing
profile files/limits and failed evidence are preserved. Two-target preparation
is diagnostic native testimony, not a new real-worker authoring/launch witness.

Stable packet `target/lf-dx009-workflow-batch-development-v2/receipt.json`:
612 native PASS/0 FAIL/16 existing ignored, eight Store doc PASS,53 affected public
PASS, Clippy/format PASS; product SHA
`413e913c0d2d223848d4ff4ac45260b52a9e1c8c6fc852484904e481348bc212`.
All before/after scopes/protected HEAD/index/staged-diff match. Complete PASS v1
remains its earlier pre-late-admitted-control source cut.
[Independent read-only review](../../qualification/reviews/LF-DX009/workflow-batch-development-review.md)
found no bounded correctness blocker; final evidence disposition is recorded there.
No reservation, effect-isolation proof, seal, mapped join or child admission is
issued by these handles. Later sealing must freshly validate native authority.

## Declared effect/resource dispatch constraints

`flow-model::expansion_safety::ExpansionSafety` now authenticates a Definition and
retains declared requirements for every authored task, ordinary or template.
Explicit `PURE` permits proposed overlap subject to aggregate capacity; every
other currently supported effect requires exclusivity against any supplied
active instance, symmetrically. OPAQUE, OBSERVATION and MANAGED declarations do not
gain disjointness from adapter/scope/dedup IDs. This is conservative serialization,
not a new scope algebra or proof that trusted PURE code has no side effects.

`check_dispatch` uses existing `ResourceUsage` parsing, checked addition and native
worker/CPU/memory/staging/log-memory/log-spool ceilings. Repeated template paths
represent distinct instances and consume resources separately. It does not sum or
reserve resources for all future rows at once. Profile matching assumes the
existing validated, unchanged `OperationalProfile`; comparing its ID is not
authentication of arbitrarily mutated same-ID profile contents.

Workflow-bound batches expose these constraints only after complete member and
graph validation. The check consumes a **hypothetical** active set and is not an
admission permit. A future authoritative dispatcher must reconstruct every
unresolved active instance from durable facts, retain uncertain/unreleased work,
account for foreign invocations, and apply the conflict rule when ordinary work
is admitted too. Missing from a caller's iterator is not proof of quiescence.
Ordinary admission is unchanged; no current mapped admission consumes this helper.

Four model controls include340 independent requested/active combinations,
repeated-instance accounting, exact/over limits for each resource dimension,
zero/short/exact stopping, stale Definition/profile mismatch, malformed/unsupported
inputs and optional provider OBSERVATION/MANAGED declarations remaining exclusive.
No shipped provider is added. The genuine native workflow batch exposes all three
authored OPAQUE tasks as exclusive, admits a hypothetical empty active set and
refuses a conflicting hypothetical member. This is not a live launch/concurrency,
UNKNOWN recovery, reservation or lifecycle-release witness.

Stable packet `target/lf-dx009-expansion-safety-development-v3/receipt.json`:
616 native PASS/0 FAIL/16 existing ignored, eight Store doc PASS,53 affected public
PASS, Clippy/format PASS; product SHA
`8435993997e21826e6708741af041b9e420f05e86e084af980a7705684d54018`.
All source scopes/protected HEAD/index/staged-diff match. v1 retains unused-import
Clippy refusal, v2 retains import-layout format refusal; neither is relabeled PASS.
[Independent review](../../qualification/reviews/LF-DX009/expansion-safety-development-review.md)
found no bounded logic blocker and required those verification fixes and the
active-membership/profile qualifications above. Constructor encoding/validation
remains document-bounded, not hard-interruptible allocation enforcement.

## Complete proposed seal binding, not durable publication

`flow-model::expansion_seal::WorkflowExpansionContract` and the native batch's
`seal_contract` now produce the closed binding described in the
[candidate format](../formats/workflow-expansion-seal-candidate.md). It pins exact
workflow/construction/Definition/environment identity, sorted template command and
discovery references, candidate/known/fixed/provenance/deferred-declaration digests,
composed capacity and named rules. Fixed bindings retain a digest even for zero
rows; runtime secrets and volatile file inspection metadata are never hashed here.
The model candidate has a contract-domain ID, **not** a persisted expansion ID.

Review caught/fixed inconsistent references to one immutable discovery receipt:
shared intent now requires one ID/sequence/count, and shared record IDs retain
equal cardinality across separate publication intents. Four model tests exercise
closed late-member validation and counts/identity; native controls compare all
digests/references against genuine preparation and prove identical payload/ID
under reversed requests. Ambient read cuts are deliberately not identity inputs.

Stable `target/lf-dx009-seal-contract-development-v2/receipt.json`:620 native
PASS/0 FAIL/16 existing ignored, eight Store doc PASS,53 public PASS, Clippy/format
PASS; product SHA `f28218e9a469cee1f4b04e718f0a9e25cce157726ece6561c5c1cfaa534442a6`.
Before/after source scopes/protected HEAD/index/staged-diff match. Complete PASS
v1 predates the shared-reference correction and remains retained.
[Independent read-only review](../../qualification/reviews/LF-DX009/seal-contract-development-review.md)
resolved its model consistency finding; exact final evidence outcome is recorded
there. No live schema/manifest/reader/DDL or persisted record meaning changed.

Next implement explicit reader fencing/schema succession and the fenced writer
that durably pins the complete
template/discovery/candidate binding before native paging/admission. Per-TaskDef
checks do not prove the whole invocation fits, grant dependency authority, certify
effect isolation or reserve resources. Constructor canonicalization still occurs
under document limits before proportional charging; hard heap/I/O interruption
and profile qualification are not inferred from these controls.
Late duplicates, normalization collisions and final-page malformed rows must not
leave launchable prefixes. Preserve producer-owned immutable observations, exact
sealed discovery on replay, empty/filtered accounting and distinct K/B/U meanings.
Then join bounded groups, filter/reduce, planning/frontier and native invocation
guards through the same authoritative writer. New persisted meanings require an
explicit reader fence; no source-only special-case executor is authorized.
