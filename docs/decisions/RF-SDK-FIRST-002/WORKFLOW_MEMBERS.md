# Workflow member persistence

This implementation contract versions a storage representation correction; it is
not owner approval, increment acceptance, task exit or release qualification.
For live progress, use the [coordinator state route](../../development/WORKFLOW.md#start-or-recover).

The measured six-state predecessor workflow cannot begin at the unchanged 65,536
transaction-byte cap: its 28,083-byte intended body is written to fact, receipt and
projection, for a complete 92,526-byte transaction estimate. Those writes are real;
lowering the accounting multiplier or increasing the cap is not a correction.

Required workspace `workflow-members:1` selects compact member references in
workflow intended and terminal bodies. The discarded construction-only prototype
used `workflow-construction:1` and still overflowed terminal writes; its partial
fixtures remain failed evidence and are not reinterpreted by this successor.
Use a workflow-specific closed reference containing format1, construction intent,
request digest, committed sequence and existing member-format1 Definition/source-map
identities. Do not change `constructions::compact_outcome` or its earlier contract.
The authoritative construction receipt remains the full verified source. Terminal
task references contain format1, COMPLETED kind, command ID, request digest and
completion sequence. Reused references instead bind their exact resolution command,
origin workflow/command/completion and reuse-decision/committed sequences. Native
completion or origin proofs remain independent; Result equality is not identity.
Exact references are compared only after authenticating full receipts, reservations
and ordinary DATA proofs.
New and old readers must refuse crossed stores in both directions, including
omitted-predecessor workflows. Preserve the earlier exact predecessor-only reader
pair with its owned immutable reader. No migration, header relabeling or resealing
is selected. Physical SQL, workspace lf/2, standalone lf/1, time2/invocation3/window1
and predecessor1 remain unchanged.

The in-flight Rust borrowed progress API now returns `WorkflowInitialView`, with
immutable logical indexing and no implicit JSON/Deref/serialization, rather than
`&Value`. Owned JSON APIs retain the former full logical shape. A typed slot in the
existing bounded operation cache retains the separately verified construction;
retention accounts both raw and member representations. Logical encoded length
composes from independently canonical subtrees, while a charged traversal checks
the combined node/depth bounds before attachment or owned assembly.

The same operation-local child may retain exact command/run/plan encoded lengths
from already-required request and immutable-record verification passes. These
lengths apply only to unchanged authenticated subtrees, never substituted JSON.
They establish byte bounds, not permission to copy: reserve their checked sum
before proportional owned cloning. Shared terminal SOURCE views use the existing
bounded operation cache only after full outcome verification and charged logical
sizing; cut/owner/producer/output checks remain separate. Pending/errors are not
cached. This representation does not by itself establish whole-envelope pre-copy
admission, aggregate surviving-handle memory capacity or operational qualification.

Terminal assembly may consume the verified initial view and release only its exact
cached raw allocation. Unique command/run/plan fields move without a deep copy;
surviving readers require the ordinary precharged copy. No generic raw ownership
conversion may expose persisted references. Carry the terminal builder's admitted
logical length into SOURCE wrapper composition, not a new uncharged serialization.

SOURCE finalization authenticates the joined construction/workflow inside the
fenced transaction and prepares the complete owned logical return before terminal
writes. Bind append preflight to exact body/profile/sequence/workspace; after
handoff consume only that prepared mutation and return the prepared result. No late
postcommit reconstruction or quota/semantic reread may replace durable success with
a resource failure. Production boundary controls and full physical journeys remain
qualification gates.

An admitted immutable terminal value may also retain its exact node count and
maximum relative depth beside encoded length. These are computation bounds only,
not native authority. For SOURCE's explicit top-level null workflow placeholder,
compose nodes as wrapper minus one plus workflow nodes, and depth as the maximum
of wrapper depth and one plus workflow depth. Check arithmetic overflow, byte,
node and depth limits against both caller and inherited operation limits. Keep
the summary attached to the same immutable value on cache insertion/hits/eviction
and count summary retention. This removes repeated subtree traversal without
removing full combined admission or any independent semantic/producer/output proof.

Native asset capture may borrow a private operation-bound SOURCE execution view
instead of constructing the owned inspection response. Both paths share native
construction/workflow argument and historical owner agreement, original-cut TIME
proof, terminal-index/unique-fact/authenticated-body and exact-reference/sequence
checks. Construction independently validates graph/Definition identity; completion
readers validate failure context. Omitting presentation is not omitting validation.
Rejected histories still undergo native rederivation, pending is not completion,
and authenticated compile-only history is not an execution view. Link, trust and
requested-cut authorization remain independent, as do selected producer success,
reuse refusal, actual coordinate, declaration and output proofs.

The view exposes borrowed command/construction/workflow accessors only, not generic
JSON/Deref or publication permission. Its operation token must still be active,
installed on the same connection with exact state identity, before handoff, and
within inherited work/deadline bounds. A nested token cannot authorize work after
its outer scope ends or a replacement scope starts. No new cache is introduced;
full inspection response and owned-output bounds remain separate obligations.

SOURCE initial may retain one computation-only command length from its existing
canonical request-digest verification buffer. Attach it only after native initial
authentication; preserve the same immutable allocation association and account the
extra retained metadata. This is an exact trusted-loader invariant, not a generic
validation API for arbitrary supplied lengths. Public SOURCE assembly composes the
admitted workflow with the command as an additional top-level member (11 encoded
key/separator bytes plus command length), checked additive nodes and relative depth,
under both caller and inherited limits before command transfer. Release only the
exact profile-qualified initial cache allocation; move a unique command or reserve
its complete copy before cloning when another reader survives. Do not reencode its
already-validated scalar strings or expose a partial initial record as public JSON.

SOURCE free-capacity guards use shared complete native terminal-history verification,
not an owned inspection/report response. Retain all initial/terminal/construction/
workflow/group/reservation and original-cut TIME proofs. Compile-only completion
can close history but cannot authorize an execution view; rejections require full
native rederivation and pending history remains fenced. Omitting presentation is
justified only where graph/identity/failure-context validation is independently
retained in native readers. This creates no projection-only or cross-operation
completion authority and does not establish whole-task capacity.

SOURCE begin prepares append and receipt inside one immediate stamped transaction,
after all native history/partition/assignment, workspace/incarnation, parent/child
namespace, exact sequence and transaction quota checks. Receipt preparation binds
canonical bytes and digest; its consuming write performs only INSERT. Preserve
ordinary receipt-wrapper semantics including the `admit_task` namespace exemption.
Check the original owner's lock/deadline and inherited reader admission before
handoff. Thereafter only bounded prepared writes and commit remain; actual SQL/I/O
failures must error and roll back. Prepared write-tail SQL intentionally stops
consuming read-proof work/deadline, not transaction byte/event accounting. Existing
bounded fact/projection serialization still executes; do not claim all work prepaid.
Exact/short/expiry/binding and actual rollback controls are narrow gates, not full
workflow capacity or qualification under a different metadata admission bound.

Historical documents and prospective mutations have separate resource boundaries.
Authenticate bounded history and expanded logical responses under
`metadata_document_bytes` plus structural/integrity and inherited work/deadline
guards. Do not apply the next transaction's smaller write quota to retained
construction, admission, completion, receipt or record history. Actual new write
documents retain both metadata and prospective write-document admission; complete
aggregate byte/event and filesystem/WAL guards precede mutation/handoff. A
deduplicated existing record is historical authentication, not a new INSERT.
Projection encoding must be admitted before closing its prior interval.

Finite limits are required; the unapproved candidate profile's particular work
and batch values are not universal ceilings. Keep existing profiles and exact
regressions while evaluating real CPU, allocations/memory, I/O and accumulated
history before selecting a supported profile or recalibrating heterogeneous work
weights. No larger budget chosen solely to turn one failed witness into PASS is
qualification. Encoded payload-copy accounting is not physical SQLite/WAL bytes.

Workflow free-capacity guards may verify non-reuse terminal history without
constructing the expanded public outcome. Share that native verifier with public
reconstruction: authenticate the initial construction and original SOURCE-cut/group
proofs, terminal index and unique fact, every completion/reference/output, all
reservations and quiescence, receipt-before-terminal ordering, frontier coverage,
requested-output presence and exact terminal header including command/run/plan.
Reuse retains its complete existing origin/substitution proof path. Borrow existing
completion maps without allocating another collection; use the same portable
frontier/presence meaning and inherited meter. Public assembly still admits full
logical bytes/shape and charges surviving-owner copies before returning complete
JSON. Omitting discarded presentation creates neither summary authority nor an
exemption from native evidence, and does not establish whole-workflow capacity.

Workflow preparation may pass the exact command's already-resolved partition as
the existing syntax-only task-assignment hint. Reauthenticate membership/TIME and
all declarations at the original SOURCE cut; current-cut resolution grants no
earlier registration authority. Immutable mapping content may retain its validated
typed payload through the existing counted asset-payload representation. Borrow
that payload for relation construction, while retaining requested-cut registration,
both endpoint proofs, canonical order/index/size/membership checks and charged
construction. Avoiding a synthetic query parse is not omitting stored-document
admission. Count typed retention and do not infer surviving-handle or workflow
capacity from focused cache/cut controls.

Inside one task-assignment traversal, predecessor groups may reuse the relation
map and explicit-selection proofs already established at that same owner/cut.
Prove an inherited global on first actual use; an unused global must not become a
new requirement. Unseen/seed-only relations still undergo native authentication.
These private map/flag invariants are not transferable authorization capabilities.
Keep complete expected civil derivation, relation equality and state/seed/input
instantiation checks. Native group association may omit standalone subtree
serialization only after the complete immutable containing Definition has been
authenticated and admitted at those same caller limits. Keep standalone admission,
closed-shape/numerical/ID/allocation and complete task/port/binding checks. New
callers or tighter-profile substitutions must establish this precondition rather
than inheriting it from an unrelated cache hit. This adds no calculation cache,
persisted summary, producer/output permission or workflow-capacity claim.

Assignment retention may decode selections from a fully shape/wire-admitted map
without encoding each selection again. Preserve field/endpoint and strict canonical
structural-number checks; tagged integer precision is not a new structural-index
restriction. Private sorted-vector storage preserves the selected JSON map's
canonical iteration order and existing linear lookups. Reserve complete storage
before allocation and actual string scans/copies, validation prefixes and fixed
field work before retaining entries; validation-only must not construct a discarded
container. This is cooperative work admission, not CPU/allocator calibration or an
aggregate surviving-handle claim. A mapped-binding admitted parser similarly may
omit only standalone encoding when both group and task/binding subtrees belong to
the complete immutable Definition already admitted at these same limits. Keep all
binding grammar/identifier/association checks and native authority independent.

Context readers may consolidate fact classification/length/scalar queries and
reuse registration receipt metadata within the same lookup call. Preserve
publication's existing special admission, ordinary/grouped bounds and complete
provenance checks. Before namespace rejection, registration metadata must not
materialize separately stored request/digest strings: fetch only bounded scalars,
then load body/digest after namespace and body-length admission. Keep refusal
priority, digest/canonical/field checks and final receipt–fact equality. This is
query reuse, not cached registration authority. Preliminary global-need detection
may merge already-canonical state/assignment paths, but first actual inheritance
still requires native proof and every state still undergoes complete instantiation.

Before reconstructing the logical workflow view, verify the persisted fact/intent
receipt, exact compact member/metadata equality against the separately authenticated
construction, subject digest/identity and sequence/owner/profile association. Keep
original SOURCE cut and independent partition/relation/state/seed, actual DATA,
permission and completion checks. Return the same bounded full logical view; never
use compact encoded size as the larger reconstructed tree's retention/copy bound.
Publication projections and transaction accounting must describe bytes actually
written, not the expanded runtime view. Validate and reserve any logical return
before commit; no late allocation/bounds error may replace a durable outcome.

Corruption, crossed references, malformed/extra metadata, missing members, wrong
sequence/cut and bounded or expired reads must refuse without writes. Preserve the
six-state/two-tenant execution, restatement, exact materialization and source-free
history assertions and all failed evidence. Passing workflow creation alone does
not establish DATA, history or impact capacity. No second scheduler/writer, live
observation receiver, new reuse authority or implicit repair is introduced.
