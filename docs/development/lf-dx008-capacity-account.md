# LF-DX008 — complete predecessor journey capacity account

**Historical development account:** LF-DX008 subsequently reached DONE at its
recorded E2 prepared-Linux/local-SQLite scope ([receipt](../../qualification/tasks/LF-DX008/e5817198e1dd/prepared-linux-sparse-partitions/receipt.json)).
Pending qualification/review statements below apply to their dated source cuts,
not the current ledger. Original failures and profile/performance/support/release
limitations remain unchanged.

Development diagnosis, not acceptance. The pre-convergence ledger snapshot of
2026-10-27 is retained as private provenance; it is not required to use this account.

## Controlling workload and source

Do not change `tools/tests/test_predecessor_groups_execution.py`: both Python and
prepared YAML must refuse a missing state, execute all six states/two tenants,
capture six exact coordinates, restate with changed seeds, capture six new exact
versions, then inspect/replay both immutable histories without authoring source.
At the current preserved 100,000-unit candidate, both frontends execute six tasks
and complete the first workflow, but the first SOURCE completion remains pending;
neither first captures nor restatement are reached. The earlier second-run
refusal retains its earlier source cut. Current exploratory 150,000/200,000-unit
profiles complete all unchanged assertions, including twelve materializations and
final source-free replay. Those profiles are not supported or approved.

The current engine is protected HEAD
`8e85df0eaf29c774be40232d5a191ea5404fda22` plus the preserved mixed tree, including
compact workflow members, native history guards, typed relation retention,
admitted assignment decoding and metadata-query consolidation. No limit/profile,
authority, workload or stored Result change is part of this diagnosis. The added
live-owner finalization example is a test driver, not a replacement execution path.

`prepared-python-linux.json` is **CANDIDATE_UNQUALIFIED**, with no approval ID.
Finite, enforceable resource limits are required; 100,000 work units and 65,536
batch bytes are not universal product ceilings. Preserve that existing profile,
its exact-bound regressions and historical evidence. A supported successor needs
representative measurement and an explicit support decision, not a larger number
chosen merely to turn the current failure into PASS.

## Measured verification work

`target/lf-dx008-convergence-phases-v1.log` is a **diagnostic** run of the unchanged
Python journey at this engine cut. Its workspace is
`target/mapped-execution-atipjurd/workspace`. Temporary phase printing was removed
immediately afterward; it is not clean qualification evidence. Units are the
existing cooperative parser/SQLite work meter, not elapsed time or CPU cycles.

### Earlier restatement prefix: one inherited 100,000-unit operation

| Phase | Work left | Phase delta | Interpretation |
|---|---:|---:|---|
| Entry | 100,000 | — | Cold operation/cache |
| Prior workflow history authenticated | 21,982 | 78,018 | Dominant cost: original initial/construction/partition/group proofs and all terminal task/admission/output proofs |
| Outstanding admissions checked | 21,940 | 42 | Uses already authenticated history |
| File/launch checks, scope and SOURCE parent | 16,426 | 5,514 | Combined measured interval; individual components not yet separated |
| New construction authenticated | 14,682 | 1,744 | Reuses immutable content already reached through parent verification |
| Resolve partition, Definition and original cut | 14,193 | 489 | Before new assignment traversal |
| Assignment syntax/path admission | 9,587 | 4,606 | Exact command map and Definition paths, not producer authority |
| Explicit selections proved | 9,527 | 60 | Contextual immutable proofs already available in this operation |
| Mapped-input associations/registered relation | 6,017 | 3,510 | Includes producer/consumer and original-cut relation proofs |
| Complete predecessor group verification | Refused | **Not fully measured** | Expected civil relation, exact comparison and every state/space/TIME/seed/input association remain mandatory |
| Child-command validation, reuse decision, new Policy/Plan/Run, reservations and intended write | Not reached | **Unknown** | Must be included in the correction's capacity target |

The preceding metadata/merge trace reports a 356-unit instantiation reservation
with 140 left (`target/workflow-members-context-metadata-physical-v3.log`). This
is a localization, not the amount sufficient to finish workflow creation. A binary
assignment search worsened that prefix to 82/356 and was removed; its failed
evidence remains in `target/workflow-members-binary-lookup-trace-v1.log`.

### Repeated history and reconstruction

Within the measured preceding-workflow proof, assignment traversal at original
cut 25 ends at 57,879 units; historical Policy/Plan/Run reconstruction then costs
**5,353**, leaving 52,526. The remainder of native terminal proof leaves 21,982.
Thus removing that record reconstruction alone cannot be assumed to supply all
new planning, admission and write work. `records_inner` also has target-only copy
charges; this workload has no targets, so deleting target-only allocations does
not explain its measured shortage.

The same original-cut history is independently reauthenticated by separate public
operations: prior SOURCE checking, SOURCE begin, construction/review and workflow
begin. The log records several original-cut-25 reconstructions at 5,353 each.
These are **not one shared budget**; do not add them and claim a single-operation
saving or share old contextual authority across operations. SOURCE begin's own
history interval consumes **72,176** (82,058 → 9,882), including a reconstruction
of the same size. Its subsequent namespace/quota/write-tail work is not separately
measured in this log.

### Retained allocations

The workflow-begin cache grows from 54 entries / 370,344 counted bytes after old
history to 69 entries / 415,601 bytes before the new group. The configured cache
cap is 134,217,728 bytes. This does not suggest byte-cap eviction at the observed
gate. Counts include existing conservative typed/wire retention charges; they
are **not RSS, total live allocations or unique physical allocation sizes**.
Transient canonical buffers, rebuilt record bundles, dependency vectors, external
surviving handles and peak aggregate allocation remain unmeasured.

## Persisted transaction payload bytes

Read-only SQL against the same diagnostic workspace measured the following. These
are encoded fact/receipt/projection payload lengths, **not SQLite pages, indexes,
WAL growth, filesystem traffic or CPU work**. Existing WAL/filesystem admission
is separate and must remain.

| Native event | Sequence | Fact / entity projection / workspace / new intent receipt | Encoded persisted sum |
|---|---:|---|---:|
| Corrected first SOURCE intended | 25 | 3,496 / 3,496 / 410 / 3,496 | 10,898 |
| First WORKFLOW intended | 38 | 11,233 / 11,233 / 410 / 11,233 | 34,109 |
| First WORKFLOW completed | 93 | 11,348 / 11,348 / 410 / none | 23,106 |
| First SOURCE completed | 94 | 1,197 / 1,197 / 410 / none | 2,804 |
| Restatement SOURCE intended | 136 | 3,498 / 3,498 / 412 / 3,498 | 10,906 |
| Restatement construction committed | 148 | 4,475 / 4,475 / 412 / 4,475 | 13,837 **plus member records; not a full batch total** |

The existing SOURCE append quota conservatively charges `3 × body + workspace`
even at completion (4,001 for the first completion), whereas the measured
completion writes above contain two body copies. No charge is changed here.
Workflow completion correctly uses `2 × compact body + workspace`; intended
workflow persists three copies. Restatement workflow begin/finish and SOURCE
finish byte totals were not measured in this earlier dataset; the later sweep
does reach them, but no complete prospective batch-byte account is claimed here.

## Read/write quota policy: coherent correction selected

Frozen `docs/baseline/supporting/limit_catalog.json` assigns
`metadata_document_bytes` to bounded record parsing and `transaction_batch_bytes`
to prospective transaction admission. The earlier shared store `canonical()` applied
the write quota even while authenticating old history and assembling expanded
logical results. Many historical loaders additionally took the minimum of those
two unrelated limits. A compact next write can consequently fail on a larger,
otherwise admissible historical construction before reaching its write gate.

Independent actual-code review `ses_e80dc03abffep3B8ndwB8ubWzj` confirms that changing
only construction/context/file caps is insufficient. The coherent correction is:

1. Historical document bounds and canonical authentication use the unchanged
   metadata/node/depth/numerical limits and inherited work/deadline/cache bounds.
2. Actual new write-document preparation keeps its unchanged prospective write
   bound, including record inserts, facts, receipts, projections, full construction
   rows and distinct full admission rows. Existing aggregate byte/event checks
   precede mutation/handoff; filesystem/WAL checks remain separate.
3. A deduplicated existing record is historical authentication, not a new write.
   Expanded logical responses are not confused with compact persisted bodies.
4. Cold exact-write positives must authenticate larger history and commit; one
   short/zero negatives must reach the actual write-admission gate and leave the
   complete SQL image unchanged. Existing authority/corruption/limit controls stay.

This removes an identified **cross-operation resource-contract conflation**, not
the 100,000-unit work shortage by itself. Its expected complete-path benefit is
that compact finalization, historical verification, capture and replay no longer
inherit the size of the next write as a historical-document cap. The boundary is
now implemented in the working tree: metadata-only historical admission, separate
write-document encoding, preserved aggregate/event/WAL guards, and pre-mutation
projection encoding. Focused validation is in progress. Existing profile values
have not changed. This is not support-profile calibration or a claim that all
newly reachable dependency controls pass.

After that boundary is correct, choose a repeated-history correction from the
78,018-unit dominant phase, accounting for **all** downstream planning/admission,
execution, capture and replay costs. A local 216-unit saving, an unproven cache,
or an asymptotically better lookup that worsens the actual prefix is insufficient.
Conversely, unnecessary optimization solely to meet an uncalibrated candidate
number is not an engineering requirement. Compare actual costs and justified
charging weights before choosing implementation work versus profile calibration.

## Charging model and exploratory resource measurements

The current unit is heterogeneous; it is **not** a measured nanosecond, allocation,
byte of RSS, or universal CPU-cost equivalent:

| Charge family | What is currently counted | Qualification limitation |
|---|---|---|
| SQLite progress handler | One unit per VM instruction, outside commit handoff | Native built-in parsing/hashing inside an instruction need not have constant cost; callback/atomic overhead is real |
| Canonical/copy preparation | Encoded or conservative escaped bytes, nodes, and storage reservations | CPU and allocation traffic differ; a byte reservation is not measured peak memory |
| String/index comparisons | Key lengths and conservative tree/scan bounds | Repeated shared prefixes and implementation-dependent traversal can dominate a small budget without proportional user-visible CPU |
| Container retention | Wire plus typed size estimates, counted in the finite operation cache | Does not measure external surviving handles or concurrent process-tree RSS |
| Fixed reservations | Constants such as 64/128/256/1,024 at specific constructors | Need attribution to actual work/allocation, not a presumption that every constant is calibrated |
| Aggregate writes | Encoded prospective payload copies and event counts | Not physical SQLite page/index/WAL bytes; independent filesystem/WAL guards remain |

`release_cached`, for example, precharges `(key_bytes + 1) × (2 + floor(log2(cache
entries)))` before lookup/removal. This is an implementation-bound estimate, not
measured time. Review actual comparisons, copies and allocations rather than
deleting charges for retained work or treating the estimate as a product ceiling.

A separate exploratory **unchanged Python journey** run now records OS resource
usage in `target/lf-dx008-capacity-timing-v2/measurements.json`, with selected source,
binary and unchanged profile hashes. A stdlib parent wrapper uses `wait4` on the
native CLI; build/setup occurs outside each measurement. No profile value or
workload assertion was changed. Its retained workspace is
`target/mapped-execution-5bcj3rtx/workspace`.

| SOURCE call | User CPU s | System CPU s | Wall s | Reported max process RSS KiB | Input/output block counters | Outcome |
|---|---:|---:|---:|---:|---|---|
| Missing-state refusal | 0.218037 | 0.048264 | 0.415040 | 31,100 | 0 / 3,680 | Expected native refusal |
| Corrected first execution | 2.299891 | 0.162491 | 2.768607 | 31,192 | 0 / 16,416 | Six tasks succeeded; journey subsequently captures six materializations |
| Restatement | 0.345258 | 0.040286 | 0.526890 | 31,428 | 0 / 4,744 | RESOURCE_LIMIT before second workflow |

These are single uncontrolled **release-executable** samples, not p95, a speedup claim,
or a selected supported profile. CPU usage includes waited-for descendants;
maximum process RSS is not summed live process-tree memory. Block counters are
not byte counts. The preceding `timing-v1` attempt could not start its command
because `/usr/bin/time` is unavailable; its workspace remains retained. The v2
wrapper avoids installing or adding a dependency. The original JSON mistakenly
labels the run debug; preserve it alongside its `MEASUREMENT_SCOPE_CORRECTION.md`.

Native allocation counts, peak concurrent memory, physical I/O bytes, statistically
qualified release timing and broad representative-history scaling remain
**unmeasured**. The data establishes that refusal at 100,000 units is not itself
proof of excessive CPU or memory; it does not prove a safe replacement budget.
Calibration must distinguish worker execution from native verification, cold/warm
proof paths, history length, task/edge count, sparse/calendar complexity and
response size while retaining independently enforced document/structural,
cumulative-work/deadline, memory/retention and prospective transaction guards.

## Remaining measurements and gates

- Completeness positive still refuses at `publication/completeness_tests.rs:54`;
  the accepted historical complete query's 99,844 cost is an older source cut,
  not a current measurement. The fresh refusal reaches `fingerprint_work` at
  `completeness.rs:220`: 1,982 left / 4,064 requested. Exact compact-write positives
  now pass: pure 10,748 bytes and mapped 13,054 bytes, with reached one-short
  aggregate refusal and cold replay. Two dependency tests fail later: eligible
  reuse near line 2824 and mapped combined replay/dependencies at line 864.
- Combined-coordinate/selection reuse request 5 still fails. Earlier SOURCE
  ownership-release trace 30/987 belongs to its older cut. The current trace is
  125/987 at `release_cached → into_source_command → assemble_outcome →
  finish_source_command`.
  Preserve `target/reuse-history-trace-preserved-3qm7b16l`; its observations file
  remains present. Its earlier trace does not establish current localization.
- Complete-operation costs are now sampled below. First-run success is not a
  bound for later history; broader history scaling remains unmeasured.
- Live-owner equal-repeat now passes through the ordinary runtime and writer
  (`target/workflow-members-source-finish-live-repeat-v2.log`), with two task
  completions, exact full response/database equality and source-free passive replay.
  Protocol controls pass separately. This is not first-finalization/fault or hard
  aggregate-memory evidence. The rejected persistent-trigger experiment remains
  `tools/tests/diagnose_source_finalization.py` and its failed log/workspace;
  production correctly disables persistent triggers, and no setting was weakened.
- Keep focused diagnosis distinct from affected integration, independent review,
  accepted increments, source-bound task exit and release. All failed evidence,
  original workload assertions and original-cut authority remain intact.

## Completed exploratory journeys and operation costs

`target/lf-dx008-budget-sweep-v1/` retains prospective 75k/100k/150k/200k
measurements, profiles, binaries and workspaces. Python and YAML fail earlier at
75k and at restatement at 100k; both complete twelve task completions, twelve
materializations and exact source-free replay at 150k and 200k. Reuse fails earlier
at 75k, at request 5 at 100k, and passes all eight requests at 150k and 200k.
Original candidate hashes match before/after; none is selected or promoted.

`parser_work` also derives the existing JSON-node allowance. Largest sampled
persisted predecessor documents contain 429 values / 811 values-plus-keys; this
does not bound every transient document or isolate a single admission dimension.

`target/lf-dx008-budget-sweep-v3/` decomposes native and waited-child CPU. At 150k,
Python restatement sampled 2.03 s native + 0.56 s child CPU / 2.864 s wall;
source-free history operations sampled roughly 0.02–0.03 s native CPU. Reported
maximum-process RSS is around 31 MiB, not aggregate concurrent memory. Process
privacy denies `/proc/<pid>/io`; v2 instrumentation failures remain retained and
v3 records the counter unavailable without weakening security.

`target/lf-dx008-complete-operation-trace-v1/` samples complete successful native
operations at 150k, not just the final refused charge:

| Operation | First / later measured work units |
|---|---:|
| Predecessor workflow begin | 46,410 / 109,835 |
| Workflow finish | 83,267 / 83,627 |
| SOURCE finish | 91,324 / 91,685 |
| Capture proof | approximately 85–86k |
| Source-free replay | approximately 94.6k |
| Reuse workflow begin, maximum sampled | 121,337 |
| Reuse SOURCE finish, maximum sampled | 100,547 |

Thus removing only the 5,353-unit reconstruction or the latest refused 987-unit
charge does not establish complete-path capacity. These figures do not calibrate
heterogeneous weights or justify removing native authentication. Temporary Rust
tracing is removed; instrumented executable archives remain distinct from clean
binaries, and their timing is not comparable to uninstrumented samples.

Independent read-only review `ses_e80a77521ffeg3jnJVM11eWb0m` found useful feasibility
evidence but no profile approval. It identified observer timeout ownership and
evidence-error cleanup defects. The runner now owns and kills the observer/native
process group before interrupted-call inspection, always runs cleanup around
evidence capture, reports capture errors separately, and executes the retained
binary rather than the mutable build path. Four focused controls pass, including
an actual sleeping native-child timeout. This does not prove termination of
independently detached descendants or provide complete engine/test source binding;
the old datasets remain exploratory and are not retroactively strengthened.

## Coverage query cost, charging attribution and accumulated history

Three explicitly ignored diagnostics now live in
`crates/flow-store/src/publication/completeness_tests.rs`. Replay their exact
ordinary-profile inputs through `tools/project.py test-native` with
`FLOW_COMPLETENESS_100K_FIXTURE` supplied as a named `--input`; see
[fixture-dependent native controls](build-and-test.md#fixture-dependent-native-controls).
The checked-in DX008 input does not replace this history. The original controlling
test retains its original profile, expectations and exact/short/zero controls; its
hash-checked fixture setup is extracted without changing the copied inputs. The
diagnostics **inject only an outer cooperative-work budget** into the existing
private operation. Actual snapshots, document/node bounds, policy and stored
profile identity remain original. This is an internal experiment, **not a valid
successor profile**, original-candidate admission or qualification. Native growth
operations also use this explicit injected headroom; no stored profile is resealed.

The budget probe requires the observed 100k-complete refusal and success in all
other sampled cases, with full returned-JSON equality across successful budgets.
All modes use the original 100,000-node document bound, separating the meter from
the node-allowance change in the earlier generated-profile sweep. At both 150k and
200k injected work, complete coverage uses **104,400** units; first historical
coverage uses **59,556**, and stale membership **72,903**. Therefore the original
fingerprint refusal (1,982 remaining / 4,064 requested) understates the whole
query's 4,400-unit excess. This does not prescribe a 104,400-unit product budget.

Temporary per-charge-site tracing reconciles **all 104,400 admitted units** in
`target/lf-dx008-completeness-charge-families-v1.log`:

| Charge site/family | Units | Meaning / caution |
|---|---:|---|
| SQLite progress callback | 30,128 | Actual VM instructions, not CPU-equivalent to string/typed work |
| Dynamic membership matching | 11,363 | Canonical axis-set preparation and membership comparisons |
| Generic copy reservation: string / object keys | 8,712 / 5,064 | Existing 24× UTF-8-byte weights; not measured allocation traffic |
| Selected immutable content decode reserve | 5,108 | Existing 4× payload-byte plus constructor allowance |
| Membership successor validation | 4,078 | Native typed transition checks |
| Coverage fingerprint reservation | 4,064 | Canonical/hash/escape-growth estimate, not measured elapsed cost |
| SOURCE construction reference copies | 3,960 | Original native terminal agreement remains required |
| Cache release lookup/removal estimates | 2,937 | Heterogeneous comparison estimates, not CPU time |
| Cache eviction scans | 1,792 | Fourteen 128-entry scans under the original finite cache cap |

The table is a subset of the reconciled sites, not a sum of the entire operation.
The retained instrumented binary, `read_operation.rs`, diagnostic test source and
enumerated native-input hashes are under
`target/lf-dx008-completeness-charge-families-v1/`. Temporary tracing is removed.
Its allocation/CPU overhead invalidates comparisons with uninstrumented timings.
No charge is deleted or reweighted based only on this attribution. It identifies
which weights and repeated work need calibration; it does not prove their ratios
or justify weakening native membership/context/producer proofs.

### Unrelated records versus accepted ancestry

`target/lf-dx008-coverage-diagnostics-v6.log` records **3 diagnostic PASS / 42 query
samples**, plus sampled prepare/accept calls. `summary.json`, an archived clean
test executable and enumerated native-source/schema/profile hashes are retained
under the matching directory. This selected source binding is not the complete
qualification input closure. Prior v1/v2 observations and failed v3/v4 runs remain.

Adding **512 unrelated asset keys** through the existing native registry grows
the fixture from 186 to 701 facts, including ordinary owner acquisitions. Complete
coverage remains the same three accepted bindings. Cold-operation cost grows
104,400 → 113,880 units. Warm, same-operation cost grows 27,365 → 30,965 and is
stable after the first growth step. Cold/warm full responses are equal at each
snapshot. “Cold” refers only to the operation proof cache, **not OS/disk caches**.

The separate ancestry probe performs ordinary no-op prepare/accept publication
pairs, preserving those three bindings while extending actual accepted ancestry:

| Additional accepted publications | Complete-query work | Sampled call wall ms |
|---:|---:|---:|
| 0 | 104,400 | 38.9 |
| 16 | 128,105 | 42.4 |
| 32 | 152,692 | 49.7 |
| 64 | 218,014 | 66.1 |
| 128 | 312,606 | 92.6 |

Each pair uses a fresh ordinary writer invocation; there is never a second live
writer. Both the 1,024 ms operation reader deadline and 10,000 ms writer-invocation
deadline stay unchanged. The earlier v3/v4 probe held one writer over many pairs
and expired its **cumulative invocation lease**, not a single query's deadline:
v4 refused an accept call after about 98 ms with 120 extra publications completed.
Those retained failures are not evidence of a 1,024 ms query timeout. With one
owner lease per independent pair, all 128 pairs complete. The last sampled pair
uses approximately 281,920 units preparing and 290,014 accepting; these are also
injected-budget observations, not original-candidate admissions.

The reader collects raw `/proc/thread-self/stat`, `/proc/self/io` and process
status before/after calls, or explicit unavailable errors. Native CPU samples are
10 ms-quantized and **observer-inclusive**, not precise query-only CPU. At 128
extra publications the sample is about 0.10 s CPU; process RSS/HWM is about
16,072 KiB, not a per-query heap or hard concurrent-memory bound. OS `rchar` grows
about 1.11 → 3.50 MB; sampled `read_bytes`/`write_bytes` stay zero with warm OS
caches. These are OS accounting counters including observer reads, **not proof of
zero physical storage traffic**. Wall time covers the complete query call under
the outer meter, excluding snapshot open, outer setup/finalization and cache drop.
No-write assertions cover selected header state plus connection `total_changes`,
not a full database-image comparison.

Independent read-only review `ses_e809bb30effeIhUoz7X7PJgZ6b` found no remaining
narrow diagnostic blocker after stronger success/full-response controls and the
counter caveats; it grants no task/profile approval. That review's first scope
covered ancestry through 16; the later extension and owner-lease correction are
additional coordinator measurements. The source still forbids unsafe code and
the prepared environment exposes no valgrind/heaptrack/perf/strace executable;
no allocator instrumentation, pin change or installation was introduced.

**Engineering consequence:** neither 150k nor 200k is a defensible blanket choice
from the initial small histories. Conversely, 100k refusal is not evidence of
excessive native CPU/RSS on these samples. Fixed coverage with aging history has
real native ancestry/SQLite work and heterogeneous reserve costs. Evaluate larger
coverage/task shapes, combined histories, allocation traffic, controlled timing
and exact guard semantics before selecting a supported profile or changing work
weights. The current completeness/dependency/reuse failures and full LF-DX008 exit
remain open; these diagnostics do not turn the baseline campaign green.

## Reused terminal verification and builder-rejection gate correction

The later native pure-reuse test had expected `UNFINISHED_LAUNCH`, but its actual
refusal was workflow-history work exhaustion (2,856 remaining / 3,725 requested).
`target/lf-dx008-reuse-builder-gate-trace-v1.log` reaches
`workflows::ensure_free` from `reject_source_builder` before the launch fence.
The builder rejection path now checks its existing indexed launch fence before
workflow-history reconstruction, still after original SOURCE/owner/replay and
runtime/output checks. Successful rejection retains the complete workflow proof
and transactional validation. This is an early **refusal**, not new success or
publication authority. The unchanged pure test now reaches its actual rejection
write near `dependency_tests.rs:2894`, which still returns `RESOURCE_LIMIT`.

Native reused-workflow verification no longer builds a discarded current-workflow
public report. Both lanes use the existing `verify_completed_tasks`: authenticate
each receipt (including exact origin/substitution and fresh current-activity checks
for reuse), compare complete compact reference objects and all paths, validate
reservations, compare exact command/run/plan and every remaining terminal-header
field. Public reconstruction uses that same proof and then unchanged
`assemble_completion` byte/node/depth/shape admission and response projection.
Origin report authentication remains where its actual fields are consumed; this
does not claim it has been eliminated. The unused `completion` forwarding wrapper
was removed rather than hidden behind a dead-code suppression.

`tools/prepare_reused_terminal_fixture.py` produces a new scalar fixture through
two real ordinary-Python SOURCE invocations: EXECUTE, then REUSE, followed by exact
source-free inspection. The original builder candidate profile stays unchanged.
After synchronous native commands terminate, SQLite backup creates an inactive
coherent metadata image; WAL/SHM sidecars are not copied as a raw main-file-only
backup. The checked-in scalar fixture is
`tests/fixtures/store/workflow-members-one-reuse-meter-v3/`. Its manifest pins
the release executable and selected inputs from `0480e376`, the original
profile, and the fixture files; it is not a qualification receipt. The image
retains absolute paths in a deliberate synthetic scratch namespace, not a
developer checkout. Terminal, launch, authority-lane, cohort-scope and expansion
role-audit controls read v3. The exact v2 image, including its SQLite sidecars,
remains separately pinned for private historical replay. New exploratory launch
scaling may use v3; those observations do not replace historical evidence. The
ignored terminal capacity control still needs its independent genuine
generation-writer fixture and profile.

For any new trial, pass both `--out` (fresh evidence under `target/`) and
`--fixture-out` (a fresh absolute directory whose parent exists). The outputs
must not overlap each other or write into the protected v2 or v3 trees, including
via symlink aliases. Generate alongside the maintained fixture, not over it.
Top-level copying is specific to this scalar fixture, not a general backup tool.

The current SOURCE declaration and registered-target pin controls instead read
`tests/fixtures/store/workflow-members-one-source-meter-v2/`, a separate
registered-target journey image on the original prepared-Python profile. The
manifest pins the copied inputs. The image retains synthetic absolute paths;
these Store controls do not need the recorded interpreter or project. V2 uses
the newer native capability set and is not an older-reader fixture. The retired
SOURCE, mixed declaration, VIEW declaration, and registered-target meter
images remain in private custody and Git history, including both SQLite
sidecars for each. The corresponding Python compatibility cases still
initialize and populate fresh workspaces with their pinned readers; these
retired images are not reader inputs. Six earlier completeness meters likewise
remain in private custody and Git history, not in the current source tree.
Store controls still use the two workflow-members completeness meters. The
ordinary-profile meter is supplied explicitly for specialized replay; the
fixture preparer retains `--dx008-envelope` for fresh DX008 generation, not
historical reproduction. The registered-target SOURCE recipe still uses its
packaging helper. The completeness inputs and terminal v3 are unchanged.

The original v2 terminal campaign established these controls in
`workflow_terminal_verification_tests.rs`; the v3 controls derive their exact
budgets and expected report from the selected image rather than pinning v2's
measurement values:

- **17 canonical-but-altered terminal cases × cold/warm × native/public = 68**
  semantic corruption refusals. Every reused-reference field (including format,
  resolution command and all sequence fields), extra reference keys, missing/extra
  paths, command/run/plan and changed/extra header fields are challenged. The
  modified canonical fact and matching digest are admitted before each negative,
  so these are not merely digest refusals.
- Both native fencing and public reconstruction freshly refuse injected current
  reused-task admission/completion state after warming initial/origin proofs.
  Deferred FK checks occur only inside rolled-back test corruption; no production
  setting or constraint is weakened.
- On the hash-checked real fixture, full public output remains exactly equal to
  the recorded native output. Native fencing costs **44,523** units versus
  **47,046** for public reconstruction. Each has exact/one-short/zero work controls
  including latched outer finish. Public query response succeeds at **7,250** bytes
  and refuses at **7,249**, while native fencing succeeds under both query caps.
  The existing independent
  `receipt_composition_matches_full_encoding_and_combined_limits` control retains
  exact/one-short logical byte/node/depth and work boundaries. This is supporting
  renderer evidence, not a new reused-expanded-document-bound witness.
- Warm native/public operations refuse after the unchanged **1,024 ms** reader
  lifetime, including outer finish, without writes/header change. A fresh reader
  reconstructs the same output afterward. This is expiry before re-entry, not a
  mid-proof deadline-injection claim.

No-write assertions cover the queried connection's `total_changes`, selected
header state and restored terminal fact bytes, not full-database equivalence.
Independent read-only review `ses_e808e1a27ffeeqvZuAu0JMODJr` found no concrete
production proof regression or blocker in these controls; no task/profile approval
was granted. Severe-load sensitivity of deliberately expired-reader tests remains
explicit. Concurrent native/public campaigns produced two earlier deadline
failures on retained readers; a later isolated native campaign restores the
ordinary dependency positive. Do not hide that failed evidence or classify it as
an established production regression.

Latest coherent campaigns: `target/lf-dx008-reuse-unified-native-v9.log` has
**432 PASS / 3 FAIL / 3 ignored diagnostics** (store 85/3/3);
`target/lf-dx008-reuse-unified-affected-v6.log` has **59 PASS / 2 FAIL** across 61
Python cases. Public builder-rejection recovery controls pass. Completeness,
mapped combined replay/dependencies, actual pure builder-rejection completion and
public reuse request 5 remain resource failures. Clippy v8 and focused terminal
controls v8 pass after removal of the unused wrapper; no numeric profile limit,
stored contract, workload assertion or accepted evidence changed. The v9 native
campaign is after wrapper removal; the Python campaign predates only that removal
of an unused production wrapper/test-helper forwarding call. The measured
2,523-unit report saving is not presented as a complete-path solution.

## Complete rejection/mapped costs and shared-reader cache retention

`dependency_tests.rs` now has two explicitly ignored full-path diagnostics. The
ordinary controlling tests pass `None` to the helper and retain their original
candidate profile, assertions and operation budgets. Diagnostics explicitly
inject 200,000 outer work units **only** at the already-localized operation, with
the original 100,000-node document limit and unchanged deadlines, read/write and
authority guards. This is not a valid successor profile or original-candidate
admission. All subsequent genuine-helper assertions still run; the mapped probe
also reaches actual warm expiry, corruption refusal and fresh retry controls that
the baseline budget could not reach.

`target/lf-dx008-complete-paths-retained-v6.log` records three ignored diagnostic
PASS (these two plus the coverage budget probe). Its matching directory retains
the executed test binary, selected native-input/source hashes and measurements;
the named final workspaces remain present. Earlier successful pure diagnostics
inherited the helper's ordinary success cleanup, so their workspace paths no
longer exist. Raw logs remain; they are not retroactively described as retained
workspace/binary evidence. The final helper skips success cleanup only for the
explicit diagnostic mode. Failed ordinary runs remain retained as before.

| Complete operation, final source cut | Work | Sampled call wall |
|---|---:|---:|
| Builder rejection after actual reused workflow history | 129,000 | 36.0 ms |
| Mapped SOURCE replay | 61,398 | Included below |
| Dependencies after that replay, same inherited operation | 46,562 | Included below |
| Combined mapped replay + dependencies | 107,960 | 23.7 ms |

Work is the existing cooperative meter, including SQLite instructions before
commit handoff, not CPU cycles. Timing excludes fixture construction and outer
operation setup/finalization/cache teardown. These are uncontrolled optimized
test samples, not qualified tails, allocation measurements or a supported profile.
Both original 100k controls remain failing; the probes do not relabel them PASS.

### Rejected receipt-reservation hypothesis

The writer owns its supplied process receipt and moves it into the rejection
without a proportional clone. A trial replaced its generic `copy_value` reserve
with actual logical-input admission. That trial's retained
`target/lf-dx008-builder-complete-cost-v2.log` measured 115,373 units and completed
the ignored full helper with injected headroom. **The production change was not
kept.** Independent read-only review `ses_e807b9143ffeS0k7Vc2woGTKV6` found that
native launch authentication still allocates two stored bodies, hashes, parses
and canonicalizes them without a proportional charge at that loader boundary.
Absence of an input clone alone did not justify deleting the old reservation;
some actual authentication work may have been implicitly covered by it.

Separate probes, with the original production accounting restored, measured a
714-byte receipt (`target/lf-dx008-builder-complete-original-meter-v4.log`):

| Probe | Current work units | Sampled wall ns |
|---|---:|---:|
| Existing upstream reservation | 14,364 | 1,893 |
| Logical-input traversal/admission alone | 737 | 3,745 |
| Native receipt authentication alone | 112 | 64,279 |

The reservation is prepaid work, not an actual copy executed during that probe.
The native count is largely SQLite VM work, **not complete proportional charge
for authentication**. These samples expose heterogeneous accounting and an audit
gap, not calibrated replacement weights or proof that no work should be charged.
Keep document/node/depth/integrity, cumulative-work/deadline and write guards while
attributing actual loader work at its boundary. Whole-envelope preallocation and
native allocation traffic remain unresolved. No input-admission or profile-number
change from that trial remains in production.

### Kept ownership correction: do not evict for an impossible move

Before the correction, `ReadValue::release_cached` evicted the matching cache
allocation even when another reader meant `Arc::try_unwrap` would fail. The
consumer then paid the existing proportional clone charge anyway, while later
checks lost the bounded immutable proof for no ownership benefit.

The existing cache mutex/key/allocation checks now also require two strong raw
owners (cache + consumer) before attempting eviction. A shared consumer retains
the cache entry and takes the existing charged clone path. A unique consumer
still evicts and transfers without copying. `try_unwrap` remains the decisive
safe ownership test; the reference count is only an optimization hint. No new
cache key, success authority, profile/cut/owner exemption, retention allowance,
work reset or deadline renewal is introduced. Rows/bytes and operation cleanup
remain bounded, but these caps do not prove total surviving-handle/process memory.

The unchanged mapped sequence previously used **109,202** units (61,398 replay +
47,804 dependencies); it now uses **107,960**, saving 1,242. Cache state after
replay changes from 22 proofs / 137,392 counted bytes to 23 / 139,577; after
dependencies it is 47 / 385,082 in both cases. Both snapshots remain below the
128-row cap. These end-state counts are not a complete eviction trace, but they
do not suggest capacity pressure at those observation points. They are retention
estimates, not unique allocation/RSS measurements. The original baseline still
fails, so this small correction is not presented as the complete solution.

All 25 read-operation controls pass in
`target/lf-dx008-shared-proof-controls-v2.log`, including the extended unique/shared
ownership control: exact/one-short/zero costs remain enforced; a failed shared
copy preserves the cache and latches exhaustion; cache reuse preserves allocation
identity; mutating the owned public result cannot change the retained reader or
cached proof. Independent read-only review `ses_e80750a5dffeLq5L20MmwF4A93` found no
blocking correctness issue in this local predicate, without granting approval.

Final native/affected validation is
`target/lf-dx008-retained-proof-native-v7.log` (**432 PASS / 3 FAIL / 5 ignored**;
store 85/3/5) and `target/lf-dx008-retained-proof-affected-v7.log` (**59 PASS / 4
FAIL across 63 cases**). The affected campaign explicitly reruns both unchanged
predecessor group journeys: both still refuse restatement at the original 100k
candidate; the other failures remain public reuse request 5 and completeness.
Native failures remain completeness, actual builder rejection and combined mapped
replay/dependencies. Clippy v7 and Rust formatting pass. Profiles, protected
HEAD/index/staged digests, all 88 task rows and historical evidence remain intact;
no task/profile exit or calibration approval is claimed.

## Current public predecessor/reuse sweep after stricter asset admission

No source, tool, test or original profile changed for this sweep. The existing
`tools/diagnose_predecessor_capacity.py` ran the unchanged Python/YAML predecessor
methods and eight-request reuse method at 100k, 150k and 200k. It retained nine
case workspaces/inputs, valid recomputed profile IDs and the same post-setup native
binary **`a2429d9bde497a62de51a5dbbc074165b98277c7c115f26fb6ca89dd77c3cae6`**.
All evidence-error lists are empty; original profile before/after hashes agree.
The archive is selected after `case.setUp()`, which already initializes its
workspace: this binds subsequent workload execution, not independently the
initialization executable or complete Python/toolchain input closure.
The process's successful exit is not a workload PASS: case results are inspected
separately. All variants remain `CANDIDATE_UNQUALIFIED`, `approval_id=null`.

| Work variant | Python | YAML | Eight-request reuse journey |
|---|---|---|---|
| 100,000 | First SOURCE completion refuses | First SOURCE completion refuses | Request 5 refuses |
| 150,000 | All unchanged assertions pass | All unchanged assertions pass | All unchanged assertions pass |
| 200,000 | All unchanged assertions pass | All unchanged assertions pass | All unchanged assertions pass |

**Phase correction:** the current 100k Python/YAML failures are earlier than the
previously retained restatement failure. Both have six task completions whose
native bodies record `SUCCEEDED`, `QUIESCENT`, `resources_released=true`; their
workflow completed successfully at sequence 93. SOURCE command `cccc…` was
intended at 25 and still has no terminal sequence. The deliberate missing-state
command `bbbb…` was rejected at 23. There are **zero materializations**, one
workflow and two SOURCE commands: no first captures or restatement took place.
This establishes a refusal after successful workflow completion and before SOURCE
completion publication—not the exact internal finalization substage. Failed
workspaces were preserved; no owner resumption, publication or recovery was tried.

Each successful Python/YAML case has two completed workflows, **12 successful
task completions and 12 distinct materializations** across identical coordinates
with changed versions. The unchanged methods check expected seed/dependent values,
quiescence/resource release, deletion of `entry.py`/`tasks.py`/`workflow.yaml`, exact
source-free inspect/replay equality for both histories, unchanged materialization
records and unchanged logical database dump. Retained copies confirm authoring
files absent. Each successful reuse case completes its eight-request assertion
sequence; this does not mean every request chooses REUSE.
Each passing reuse case records **three REUSE and five EXECUTE** requests.

The profile setting also changes the existing derived JSON node bound. This is
therefore **not a pure work-only experiment**. Other profile fields are unchanged.
Successful predecessor cases' largest retained fact/record has 429 values / 811
values-plus-keys / 11,357 bytes; largest observed returned JSON has 1,200 values /
2,373 values-plus-keys and about 42.9k UTF-8 bytes. These are far below 100k nodes,
but do not establish bounds on every unobserved intermediate or isolate the
limiting internal charge. No new coefficient or support budget was selected.

The observer covers nine measured source calls per passing predecessor case and
eight per passing reuse case. Asset commands/observer CPU are excluded from
native CPU samples; do not sum these as whole-journey CPU or allocation traffic.
`wait4` maximum RSS may include a pre-exec launcher floor and is neither isolated
native heap nor summed concurrent process-tree RSS; block counters are
not physical I/O bytes, and `/proc` I/O may be unavailable without weakening native
process privacy. Fixed ordering, uncontrolled warmth and one workload sample per
budget do not qualify performance tails, allocator traffic or hard memory bounds.
The four existing diagnostic supervision controls pass; detached-descendant and
broader executable-input closure limitations remain. They do not independently
prove normal-exit descendant absence or hard process-tree enforcement.

Raw inputs, profiles, per-call observations, inactive workspace copies, archived
binary and both analysis summaries are retained under
`target/lf-dx008-admission-journey-sweep-v1/`; log
`target/lf-dx008-admission-journey-sweep-v1.log` records **six diagnostic case PASS /
three case FAIL**, not task qualification. This does not repair the default native
suite's **461 PASS / 5 FAIL / 10 ignored** or select a profile. The first SOURCE
completion budget now needs profile-aware, read-only attribution on the retained
pending state—not automatic re-execution or resumption of its inactive owner.

Independent read-only review `ses_e7ef9dfdfffennjeZv5cZMAKQR` verified all nine
profile/measurement/database hashes, the archive, original-profile preservation,
the pending-SOURCE phase correction, source-free replay equality and action mix.
It challenged node-bound coupling, initialization/input closure and cleanup scope;
those limitations remain explicit. No profile, performance, task or release
approval. Selected source/log/binary/input hashes are bound under
`target/lf-dx008-admission-journey-evidence-v1/`; actual mixed scope is
`target/lf-dx008-admission-journey-source-scope-v1.json`.

## Profile-aware passive first-SOURCE reconstruction

The ignored `pending_source_diagnostics.rs` control opens only a `Snapshot` on
each retained 100k Python/YAML workspace, uses its original measurement profile,
and requires one pending SOURCE plus six successful/quiescent/released tasks.
It reconstructs `initial → joined_prepared → assemble_outcome → into_owned` at
hypothetical sequence `last_sequence + 1`. No writer is opened, inactive owner
resumed, worker executed, terminal appended, acceptance or publication granted.
The existing configured-source diagnostic uses the builder profile, so it cannot
attribute these retained inputs under their original decoded structural limits.
No production machinery was added; the new module is test-only.

| Passive stage | Python work | YAML work |
|---|---:|---:|
| Initial authentication | 17,944 | 17,944 |
| Joined preparation | 81,863 | 81,809 |
| Response assembly | 5,577 | 5,577 |
| Final ownership | 1 | 1 |
| Complete hypothetical data | **105,385** | **105,331** |

With the original 100k outer work, Python reaches `joined` with **193** remaining,
YAML with **247**; both refuse within assembly, construct six contract entries and
make **zero workflow ownership transfers**. Successful deductions before refusal
are 99,993 / 99,994, not proof that the rejected charge costs the remaining work.
At injected 200k, both complete with one workflow transfer; hypothetical data is
42,558 / 42,555 bytes. The injection changes only the outer meter's payload work
setting while preserving decoded bytes/nodes/depth/rows and profile identity.
It is deliberately **not a valid successor profile** or support recommendation.

This passive failure is consistent with response assembly being expensive, but
does **not identify the exact live writer guard**. Actual finalization additionally
checks artifact ownership, owner generation/incarnation, prior outcome, prospective
write admission, transaction/stamp/state, terminal body, append preparation,
handoff, write and commit. Those paths and their cache effects are absent here;
105k is neither full writer cost nor a calibrated minimum supported budget.
Two uncontrolled elapsed-time samples do not qualify CPU weights, allocations,
peak memory, physical I/O or performance tails.

Each operation checks zero SQL changes, equality of 14 selected table images and
the SOURCE still pending. Original metadata file SHA-256s match the public sweep;
original profile hashes and copied profile bytes match too. These are selected
SQL/file checks, not whole-filesystem equivalence. Input backups restore inactive;
outputs are explicitly hypothetical data without a command-success envelope.
The v1 logs/artifacts and failed Clippy bool-assert check remain preserved. The
corrected v2 diagnostics each pass, formatting and workspace Clippy pass, and
the focused store library run is **108 PASS / 5 FAIL / 11 ignored** (including
**12 SOURCE PASS / 2 ignored**). The five original failures remain blockers.
Evidence, actual release diagnostic binary and source snapshots are retained in
`target/lf-dx008-pending-source-evidence-v2/`; v2 logs identify exact executables
instead of assuming focused and workspace binaries are interchangeable.

Independent read-only review `ses_e7eecb85effeb5JG5H1vBIxvkH` found no blocking
safety defect within this scope, verified the stage/counter/output measurements
and challenged writer-cost equivalence, no-mutation scope, invalid injected
profile identity and provenance closure. It noted the original-budget outcome is
recorded rather than asserted: this is an exploratory attribution harness, not a
regression oracle requiring failure forever. The unaffordable charge is rejected
without deduction, explaining nonzero work remaining at refusal. Successful tool
exit statuses are recorded alongside log hashes; an empty format log alone is
not PASS evidence. No capacity/profile/task/release approval was granted.

The workspace command exited 101 at the store failures: **445 PASS / 5 FAIL /
11 ignored**. Its skipped store integration tests, xtask and doctests were run
separately: **10 + 2 + 4 PASS**. Combined native coverage is therefore **461 PASS /
5 FAIL / 11 ignored**, not a passing suite. The five failure names match the
preceding cut; the additional ignored test is this passive harness. Exact binary
paths/digests are separately bound for focused, workspace, integration and release
diagnostic runs. The mixed source scope is
`target/lf-dx008-pending-source-scope-v2.json`. Follow-up read-only review verified
the executable/archive, source snapshots, artifact/log hashes, original input
preservation and consequential-source inventory; full toolchain closure remains
outside this diagnostic claim.

### Passive pending lookup and append preflight extension

The next diagnostic-only cut additionally calls the actual pending `outcome`
lookup after `initial`, constructs `terminal_body` before assembly, and drops the
actual `prepare_append` result after ownership conversion. It still opens only
`Snapshot`; no ownership check/acquisition, prospective `admit_write`, writer transaction,
handoff, write or commit is called. In particular `admit_write` is **not pure**:
it may checkpoint/truncate the WAL and therefore cannot join this passive probe.
No new production mechanism is needed for this measurement.

Both frontends add **35 metered units** for the pending-outcome lookup and **19**
for append preflight. Terminal-body construction adds **zero metered units**;
that does not imply zero CPU, allocation traffic or memory. Complete hypothetical
preparation costs **105,439 Python / 105,385 YAML** units at injected 200k. The
unchanged original-profile append-size/event guards pass there. Hypothetical data
is byte-identical to v2, at **42,558 / 42,555 bytes**. The original 100k cases still
refuse within assembly, now after `joined`/`terminal_body` with **158 / 212** work
remaining, six constructed contract entries and zero workflow transfers.

This narrows the measured omission to other writer-only operations but still
does not reproduce writer authority, transaction/cache history or the exact live
refusal guard. Snapshot opening itself uses a read transaction: references to
excluded transactions in diagnostic labels mean **writer/finalization**
transactions, not absence of every SQLite transaction. The prepared append is
dropped without its write method; no
commit handoff is attempted. Passing read-only append preflight is not publication
or acceptance. The original metadata/profile file hashes remain equal to v2 and
the public sweep; no failed owner is resumed. v3 logs, archived executable,
source snapshots, backups and hypothetical outputs are retained under
`target/lf-dx008-pending-source-evidence-v3/`. Original v1/v2 evidence is unchanged.
Formatting and workspace Clippy complete with exit 0; both corrected ignored
diagnostics pass. The complete workspace `--no-fail-fast` rerun exits 101 with
**461 PASS / 5 FAIL / 11 ignored**, including all integration targets and doctests.
The five failure names remain unchanged. The mixed source cut is recorded in
`target/lf-dx008-pending-source-scope-v3.json`; no task/profile approval.

Independent read-only review `ses_e7ee7afa4ffe02jNOfzFHmFktA` found no blocking
passive-safety defect and confirmed inherited-operation/cache behavior and
byte-identical hypothetical outputs. It challenged the transaction wording above
and noted append preflight allocates canonical encodings without proportional
native-work charges. Thus **19 units is an observed debit, not complete CPU or
allocation cost**. Terminal-body clones and preflight encodings remain concrete
accounting/allocation gaps; this experiment cannot calibrate their coefficients.
No profile, qualification or task-exit approval was granted.

Follow-up review verified the archived/current diagnostic executable, source
snapshots, artifact/log hashes, prior manifest link and selected mixed-inventory
entries. It did not verify every inventoried file or establish reproducible-build
or full toolchain closure. Its manifest transaction-wording concern is corrected
in the final manifest; raw historical diagnostic labels remain preserved and
must be read with the writer/finalization-transaction clarification above.

### SOURCE append sizing: bounded charged walk instead of discarded encodings

The next production cut changes only SOURCE append preflight and parameterizes
the existing `CacheSize` visitor; it adds no serializer, cache, scheduler, writer
or coefficient. `prepare_append` now begins/inherits an existing operation and
computes body/workspace encoded lengths with the existing borrowed size walk.
It no longer creates two canonical byte vectors solely to discard them after
reading `.len()`. Actual fact/projection persistence still uses the unchanged
canonical writer. This is not allocation-free: workspace/header construction,
terminal-body clones and actual persistence encodings remain.

`admit_logical_with_limits` intersects caller and inherited bytes/nodes/depth,
retaining the caller body-byte cap at `min(metadata_bytes, transaction_batch_bytes)`.
The original checked **3 × body bytes + workspace bytes** aggregate and event
guards remain. The supplied limits are validated; `integer_digits` remains a
carried limits field, **not a newly enforced integer-string bound** (the canonical
writer also does not consume that field while encoding arbitrary JSON strings).
The same visitor still owns ordinary cache/logical sizing.

Three native controls pass: independent canonical length oracles with Unicode
ordering, UTF-8/escaping/null/nesting; exact/one-short aggregate and zero events;
proportional encoded-size work growth and inherited exact/one-short/zero work;
caller/inherited byte/node/depth limits and invalid structural numbers. The
prepared body remains borrowed. Selected 14-table images and zero SQL changes
remain equal. Existing full SOURCE finalization controls and affected integration
are being rerun. The initial missing-`integer_digits` compile failure is retained
in `target/lf-dx008-append-sizing-focused-v1.log`; corrected focused v2, formatting
and workspace Clippy pass.

Passive pending reconstruction now costs **107,075 Python / 107,021 YAML** units,
including **1,655 units** in append preflight instead of 19. This is necessary
existing traversal/scalar-byte accounting, not a weight fit to preserve PASS.
Original 100k assembly refusals are unchanged; no guard, quota, original profile
or native regression assertion was weakened. Hypothetical output, no stale-owner
resumption and no writer/finalization transaction limitations remain.

Independent read-only review `ses_e7ee144c6ffeu7Q4f34WvN0hB5` found no blocking
safety defect in the inspected contribution and judged parameterizing the
existing walk narrower than new machinery. It challenged **error precedence**:
the size walk prepays punctuation and visits map order, whereas canonical encoding
emits incrementally in UTF-16 order. Equivalence here means valid-body size and
acceptance bounds, **not identical error selection for competing malformed-number
and byte-limit failures**. Canonical persistence and upstream native semantic
authentication remain unchanged. Review also noted standalone exhaustion/deadline
cleanup and preflight-after-handoff are not directly covered by the new tests;
no new lifecycle guarantee is claimed. Handoff still intentionally disables
cooperative work/deadline charges. This does not qualify CPU coefficients,
allocator traffic, full writer cost or the exact live refusal guard.

The complete native workspace rerun is **464 PASS / 5 FAIL / 11 ignored**:
three new passing controls and the same five dependency/coverage/pressure
failures as the preceding cut. Public contract reporting/result controls are
**9 PASS**. The existing public sweep again runs all nine unchanged cases with
one post-setup binary (`88ed911385dfee1f89ac63b16a5c6e89d10b17df0116920466b3b0fa700aab8a`):
Python/YAML/reuse pass at 150k/200k and fail at 100k, with no evidence errors.
Retained SQL confirms both 100k frontends still leave first SOURCE pending after
six successful/quiescent/released tasks and one completed workflow, with zero
materializations. Successful frontends retain two workflows, twelve task
completions/materializations and all unchanged restatement/source-free replay
assertions; passing reuse remains three REUSE/five EXECUTE requests. Original
profiles stay unqualified and unchanged. Coupled node limits, post-setup rather
than initialization binary binding, observer scope and cleanup limitations retain
their earlier meanings; the passing cases are diagnostic, not qualified budgets.
`target/lf-dx008-append-sizing-evidence-v1/` retains source snapshots, exact
diagnostic/workspace/public binaries, per-case hashes and raw input/output paths.
The affected external campaign completes **96 PASS / 4 FAIL across 100**. Its
four failing test names match the preceding admission cut: accepted completeness,
Python/YAML predecessor journeys and combined reuse history. Current retained
headroom sweep cases supply the successful full journeys, not replacements for
those original-budget failures. Three new native sizing controls and all current
SOURCE finalization/corruption controls pass; none turns the overall cut into
passing validation. Final mixed scope is
`target/lf-dx008-append-sizing-scope-v1.json`; protected HEAD/index/staged diff,
original profiles, 50 package pins and all 88 task rows remain unchanged.

### Complete terminal copy reservation and borrowed terminal verification

The next production cut reserves the generated ten-field SOURCE terminal before
allocating its map/keys or cloning any field. A fixed borrowed nine-field array
feeds construction and verification; `committed_sequence` is generated separately.
Root/key/value and generated decimal-string costs use the existing copy family,
not new weights. `copy_string_length` centralizes the same 16 + 24 × UTF-8-byte
policy already used by `copy_string`; decimal length is calculated before
formatting, including signed `i64` extremes. Test-only markers occur only after
the complete reservation and before the actual owned construction.

Historical verification no longer clones an expected terminal just to compare it.
It requires the exact ten-field map, compares each borrowed field through `get`
(missing remains distinct from null), and compares canonical sequence text without
allocating an expected string. Parsing alone is insufficient: `+1`, `01`, `-01`
and `-0` remain rejected. Existing construction/workflow cuts must still precede
the terminal sequence. This changes no wire schema, provenance or publication
authority; it removes an unnecessary expected-record allocation.

Independent read-only review `ses_e7ed6a5b2ffe7AlvMLWbHIT0rn` found a redundant
old reservation: `definition_ref` still charged for two objects, including the
terminal member now covered by complete terminal admission. The correction retains
its original per-copy byte/key/node policy but charges the **one actual joined
reference** it now builds. The internal ownership-count assertion changes from
two copies to one, retaining identical inputs and exact/short/zero checks; no
public journey assertion or original budget is weakened. The preceding source,
binaries and duplicate-reserve result remain under
`target/lf-dx008-terminal-copy-review-v1/`, explicitly superseded. Its native run
was 467 PASS / 5 FAIL / 11 ignored. The first external run can straddle the review
correction through per-class CLI rebuilds and is not a single-source qualification
claim; the entire final native/external/journey campaign is rerun on frozen v2.

Four new controls cover complete reservation equality against an independently
built expected value's generic copy cost; exact/short/zero work with pre-clone
markers; compile/run nulls, all missing/changed fields, unknown fields/nonobjects
and equal/future child cuts; signed/extreme/adversarial decimal text; and exact
depth 3 versus one-short 2 before cloning. Negative/extreme synthetic sequences
exercise formatting/copy cost only, not native rights to append those sequences.
Completed SOURCE controls are **19 PASS / 2 ignored**; formatting/Clippy pass.

The corrected passive original-profile preparation costs **132,855 Python /
132,801 YAML** units under injected 200k, including **26,440** for complete terminal
reservation and **1,655** for append preflight. Hypothetical data remains
42,558 / 42,555 bytes. At original 100k, both now refuse during terminal reservation
before any terminal construction or workflow transfer; this is earlier than the
preceding passive assembly refusal. Joined preparation leaves 818 / 872 units;
successfully deducted work before refusal is 99,454 / 99,400,
not the size of the rejected charge. Inactive owners are never resumed.

Follow-up independent review confirmed the duplicate-reservation correction,
exact field/sequence semantics and new depth evidence, with no blocking finding.
Whole-body byte/node admission still occurs at append preflight **after** terminal
construction; the new depth control varies caller limits, not inherited-operation
limits. Header construction, persistence encodings, other proportional accounting,
allocation traffic, hard memory, calibrated CPU weights and full writer/commit cost
remain open. No profile, performance, qualification or task-exit approval.

Final frozen-v2 native coverage is **468 PASS / 5 FAIL / 11 ignored**; the five
failure names match the preceding append-sizing cut. Public contract controls are
**9 PASS**. The repeated nine-case public sweep still has **six diagnostic PASS /
three FAIL**, no evidence errors. Python/YAML pass at 150k/200k with all unchanged
restatement/twelve-capture/source-free assertions; original 100k still leaves first
SOURCE pending. Passing reuse retains three REUSE/five EXECUTE requests, while
100k reuse now refuses **request 3 rather than request 5**: earlier resource refusal
is an availability impact of necessary terminal-copy accounting, not a passing
capacity result. Profiles/limits remain unchanged and unqualified. The post-setup
executed binary is `8e5d58f57875aaf4f4bac90d4dc10f632a8edd8377fd9ff122544ff23e9ea022`;
initialization/toolchain/observer/cleanup closure limitations remain.
`target/lf-dx008-terminal-copy-evidence-v2/` retains current source, actual binaries,
input backups, hypothetical outputs and per-case file bindings.

Final external-v2 is **95 PASS / 5 FAIL across 100**, not the preceding 96/4.
The additional failure is
`test_native_preparation_refusal_terminalizes_only_unstarted_source_and_preserves_use`:
its **first run refuses SOURCE completion**, before the intended second-request
native-preparation rejection, source-free replay/collision and subsequent-use
assertions. Thus the original negative oracle is no longer reached at 100k.
The unchanged test and its failing evidence remain; no assertion or charge is
removed. A separate finite 100k/150k/200k run of that exact method through the
existing diagnostic runner retains workspaces/inputs to attribute the lost gate;
all **three diagnostic cases fail the unchanged method**, with no evidence errors:

- **100k:** first SOURCE `…05dc` remains pending after a completed workflow and
  two successful task completions; the intended second request is never reached.
- **150k:** first SOURCE completes, but second SOURCE `…05dd` remains pending
  after a second completed (reused) workflow. Exit 8 alone is not the named oracle:
  no `SOURCE_COMMAND_REJECTED` exists, and the test's terminal-row access fails.
- **200k:** both SOURCE commands complete and the second request succeeds by REUSE,
  contrary to the test's expected preparation refusal. Larger headroom removes
  that workload-specific rejection instead of restoring the negative gate.

Retained cases are under
`target/lf-dx008-terminal-copy-preparation-refusal-sweep-v1/`. No failed owner was
resumed and no profile selected. This loss of reached rejection/replay/collision/
subsequent-use coverage remains a blocker; a separate fresh-owner native control
must reach the preparation limiter deliberately rather than treating an unrelated
SOURCE-completion limit, exit code 8 or a larger-profile success as that proof.
The final actual mixed source scope is
`target/lf-dx008-terminal-copy-scope-v2.json`; evidence is bound in
`target/lf-dx008-terminal-copy-evidence-v2/manifest.json`. Protected HEAD/index/
staged diff, original profiles, 50 package pins and 88 task rows are preserved.
This cut remains nonpassing/unvalidated, including the new external coverage loss.

### Deliberately reached native plan-preparation refusal control

A test-only, connection/command-scoped one-shot guard consumes the existing
operation's remaining work **after native workflow validation and reuse decision,
before plan construction**. It does not return a fabricated error. The next real
planner charge is observed failing through the existing meter; the native
`begin_workflow` wrapper drops the exhausted operation and uses its unchanged
separate refusal operation to reauthenticate owner, committed/reaped builder,
SOURCE binding and absence of workflow/admissions before appending rejection.
No profile, numerical charge, release-path policy or production authority changes.

The fresh-owned store fixture requests reuse eligibility for its existing opaque
unit. Its reuse decision is `GROUP_NOT_ELIGIBLE`, followed by ordinary plan
construction: this is **not an exact-REUSE-origin or real-Python long-task-name
workload**. New builder/task process receipts use explicitly synthetic controller
testimony, as the surrounding store controls already do. The immutable input
fixture retains its separate real-worker history. A small private fixture split
stops after completed construction, preserving the existing helpers' ordinary
completion behavior and matching the trusted-builder arguments to the SOURCE.

The reached control observes **89,804 work remaining**, consumes it legally,
then records the real **20-unit planner charge** refusing. Assertions establish:

- Exactly one `SOURCE_COMMAND_REJECTED` with `NATIVE_WORKFLOW_PREPARATION`,
  `NOT_STARTED`, `QUIESCENT` and null workflow; no new workflow/admission/task
  completion and an unchanged immutable fact prefix.
- Unrelated rows in the 14-table image remain unchanged. Repeated workflow begin
  refuses the rejected parent; passive outcome replay and a **valid** changed
  SOURCE intent prove immutable replay/collision without SQL changes.
- A distinct fresh SOURCE completes on the same owner, and cold Snapshot replay
  of the rejection makes no SQL changes. No stale owner or failed command resumes.
- A separate probe-isolation control checks another connection, mismatched
  command, unconsumed-guard drop, rearming and one-shot observed refusal. The
  scoped guard clears its state on drop; it grants no authority.

The first focused test failed because explicit `reuse_eligible=false` is invalid
SOURCE syntax and therefore correctly refused as `INVALID_COMMAND_INTENT` before
the collision gate. The corrected collision removes the optional flag, validates
that changed intent first, then reaches `INTENT_COLLISION`. The failed v1 log is
retained; no production validator was relaxed. Corrected focused v2, current
SOURCE controls, isolation, formatting and workspace Clippy pass. The full native
rerun completes **470 PASS / 5 FAIL / 11 ignored** with the same five native
failure names. Current SOURCE controls are **20 PASS / 2 ignored**; the new
probe-isolation control separately passes.

This restores a **scoped native limiter/refusal/replay/collision/subsequent-use
control**, not original-budget availability or the unchanged public long-name
test's reached oracle. Earlier external **95 PASS / 5 FAIL**, six-pass/three-fail
journeys and all three failed preparation-refusal budget diagnostics retain their
production source scopes. These edits are cfg(test) instrumentation/private test
fixtures; the release planner/meter/rejection path is unchanged apart from an
equivalent callback result binding. No external rerun or current-binary identity
claim is inferred from that semantic equivalence. CPU/allocation/profile/task
qualification remains open.

Independent read-only review `ses_e7ec08466ffeOuLPgdHJYYzNQS` inspected actual
code and focused/isolation evidence and found no blocking defect within this
test-only scope. It confirmed real meter refusal and failed-operation cleanup
before the fresh refusal operation. It challenged OPAQUE versus genuine REUSE,
synthetic versus real Python, inherited-operation/stale-owner/admission/uncertain
cleanup/append-fault coverage, selected-table versus whole-database equality,
and RAII versus panic-unwind/cross-thread qualification; these limits remain.
No new production mechanism, profile or task approval was granted.
`target/lf-dx008-preparation-gate-evidence-v1/` binds source, immutable fixture
inputs, actual focused/workspace binaries and logs; the actual mixed cut is
`target/lf-dx008-preparation-gate-scope-v1.json`.

### Borrowed definition-reference authentication without a discarded object

Native completed-SOURCE history now derives eight borrowed string fields from
the independently authenticated start/construction/profile inputs and compares
them directly with the persisted reference. It no longer constructs an owned
expected reference solely for equality. The owned public reference still uses the
same key/UTF-8/nine-node one-copy reservation and is allocated only after that
reservation. Its schema, canonical bytes and terminal-body total copy cost remain
unchanged; no profile or coefficient is reduced to obtain PASS.

Common terminal-header validation now checks the eight non-reference fields,
exact ten-field map, exact decimal sequence text and unchanged earlier-child-cut
constraints, then borrows the required reference. Both callers must compare that
reference: public assembly compares its independently built owned value; native
history compares exactly eight native string fields. Missing/null/wrong-type/extra
fields refuse. `verify_join`, physical fact SHA/canonical authentication, native
workflow/task/reservation proofs, original-cut TIME resolution, owner/cut and
publication checks remain independent and unchanged.

Four controls pass against the immutable compile/run fixture:

- Cold and warm native history builds **zero** owned reference objects; public
  outcome assembly builds **one** and reproduces the retained golden value.
- Strict eight-field missing/null/type/value/extra-member controls, and bad-type
  inputs for all seven JSON-derived native strings (the profile ID is already a
  validated Rust string).
- **32 rehashed fact faults** across eight fields, compile/run and cold/warm
  contexts. Raw fact reads accept the rehashed bytes before semantic verification
  refuses; repair succeeds. Selected 14-table images and native SQL-change counts
  are preserved. Warm probes target history verification, not a memoized complete
  authorization result.
- The existing zero-weight `native_phase` brackets comparison. A targeted test
  first loads actual metadata, then proves zero debit, raw latched work refusal,
  raw post-comparison deadline refusal **before outer finish**, and fresh-operation
  recovery with no owned reference. This is synthetic post-phase expiry, not
  within-phase interruption or absent-operation enforcement.

Native parent-fence work falls **3,071 → 2,411 compile / 10,667 → 10,007 run**:
exactly the removed **660-unit** allocation reservation. This is not measured CPU
or allocator traffic. Terminal body/writer and other allocations still exist;
copy counters identify a constructor path, not total allocation behavior.

Independent read-only review `ses_e7eabfc75ffeqpVE4HO49xglyb` found no blocking
defect in the borrowed comparison. Its checkpoint caveat led to retaining explicit
zero-unit pre/post native-phase checks rather than silently removing the old copy
step's cooperative fence. Follow-up confirmed the raw expiry/failure test and all
seven input-string controls. The pre-checkpoint source/binaries and earlier test
logs remain under `target/lf-dx008-borrowed-definition-review-v1/`; they retain their
own source scope. No new operation, cache, serializer, public schema, writer or
native authority is introduced. Focused **4 PASS**, SOURCE **24 PASS / 2 ignored**,
formatting/Clippy pass. Final frozen-v2 native coverage is **474 PASS / 5 FAIL /
11 ignored**, with the same five native failure names. The affected external
campaign is **95 PASS / 5 FAIL across 100**, retaining the same failures and
unreached public preparation-refusal oracle as the preceding production cut.
Public result/contract controls are **9 PASS**.

The nine unchanged journey cases again yield **six diagnostic PASS / three FAIL**
with no evidence errors. At 100k, Python/YAML leave first SOURCE pending after six
successful/quiescent/released tasks and a completed workflow; reuse still refuses
request 3. At 150k/200k, the frontends retain twelve captures/materializations,
restatement and exact source-free replay, and reuse retains three REUSE/five
EXECUTE requests. Profiles remain unchanged/unqualified; coupled node bounds,
post-setup binary binding and initialization/toolchain/observer/cleanup limitations
retain their scope. No supported budget is selected.

Passive pending preparation remains **132,855 Python / 132,801 YAML** units at
injected 200k, with byte-identical hypothetical data at 42,558 / 42,555 bytes;
original 100k still refuses terminal-copy admission. Thus the native-parent
660-unit saving does not imply this pending first-SOURCE journey now fits 100k.
The original metadata/profile hashes remain unchanged, no inactive owner resumes
and no terminal is written by these probes. Full writer/finalization cost, CPU
calibration, allocation traffic and hard aggregate memory remain unqualified.
Final selected source, actual binaries, logs and retained input/output bindings
are under `target/lf-dx008-borrowed-definition-evidence-v2/`; the actual mixed cut
is `target/lf-dx008-borrowed-definition-scope-v2.json`. This remains a nonpassing
development contribution, not task/profile/release approval.

### Rejected-history validation without discarded presentation

Native rejected-history authentication now validates the already-read start and
terminal through shared `validate_rejected_terminal`, rather than calling public
`outcome_prepared` and rereading/admitting a discarded outcome. Public replay uses
the same native validator and still performs its logical response admission.
Rejection is never trusted merely because a projection/fact kind says REJECTED.

Selection rejection rederivation returns a small private proof containing the
authenticated construction, borrowed construction ID, native code and optional
stage. It retains run-SOURCE scope, committed construction, exact builder arguments,
owner/source/environment bindings, earlier construction cut, stopped-builder proof,
original-cut partition resolution and no prior workflow/admission checks. Comparison
requires the exact **13 fields**, or **14** with the appropriate stage, and canonical
sequence text. No temporary expected rejection body is built for validation.
The writer still constructs its actual terminal after this proof; writer rejection
copy/aggregate admission and remaining allocation gaps are not closed by this cut.

One exact four-field borrowed trusted-builder matcher replaces three command
templates that cloned the complete SOURCE arguments solely for comparison. It is
used only after authenticated inputs at the inspected callers and is not itself
an authentication capability. Existing `native_phase` pre/post checks retain
cooperative failure/deadline fences with no new numerical weight or operation.
Missing-target rederivation passes the original SOURCE command to the existing
selector, which reads only `arguments.targets`, rather than cloning a wrapper.
The default absence and explicit-null cases are not equated.

Builder-validation rejection still calls its existing validator/report checks:
diagnostic copy admission, canonical/query bounds, allowed codes/fields/spans,
source provenance, intended-construction linkage, normal stopped process proof,
ordering and no-admission guards. Intrinsic diagnostic policy is **not** removed
as presentation work. Preparation-limit history remains validated native boundary
testimony: its historical resource exhaustion is not independently re-executed.

Five focused controls pass: builder rejection cold/warm with zero expected bodies
and zero public admissions, exact public replay with one admission; fresh native
missing-target rejection with one writer body and strict field/stage checks;
trusted-builder exact shape/zero debit/raw post-phase expiry; **14 rehashed
selection-field faults** across cold/warm paths with repair and selected-table
preservation; and direct selector absence/null/unknown-target semantics against the
same authenticated Definition. The last control addresses independent review's
finding that the earlier altered-SOURCE control stops at builder argument mismatch
before selection. That earlier check is retained and explicitly scoped as such.

Independent read-only review `ses_e7e772dcdffedsN5LPCFPFSDUF` found no blocking
code defect, confirmed the shared native proof and retained public/intrinsic caps,
and accepted the isolated selector control by inspection. Rejected authorization
work falls **18,207 → 14,922** units; compile-only refusal remains **2,176**. This
measures existing operation debits, not CPU time or total allocator traffic.
SOURCE controls are **29 PASS / 2 ignored**; formatting/Clippy pass. Final native
coverage is **479 PASS / 5 FAIL / 11 ignored**, retaining the same five failure
names. External coverage is **95 PASS / 5 FAIL across 100**, with the same five
failures/phases, and public contracts are **9 PASS**. The native scoped preparation
limiter control still passes; the unchanged public long-name preparation-refusal
test still cannot reach its intended rejection oracle at 100k.

The nine unchanged public cases remain **six diagnostic PASS / three FAIL**, with
no evidence errors: 100k Python/YAML first SOURCE pending after six successful,
quiescent, released tasks and one completed workflow; 100k reuse refuses request 3;
150k/200k complete the unchanged twelve-capture/restatement/source-free replay and
eight-request reuse assertions. Original profiles stay unchanged and unqualified.
Passive preparation still costs **132,855 Python / 132,801 YAML**, with identical
hypothetical data and original 100k terminal-copy refusal. The 3,285-unit saving on
rejected authorization does not repair those full writer/availability gaps.

`target/lf-dx008-borrowed-rejection-evidence-v2/` binds actual selected source,
input/output/case artifacts, binary/log hashes and the earlier test-only selector
coverage refinement. `target/lf-dx008-borrowed-rejection-scope-v2.json` records the
actual mixed tree. Zero-phase checks do not interrupt phases; copy/admission
counters are not allocator profiling; selected 14-table checks are not filesystem
equivalence. The public archive binds post-setup execution, not independently
initialization/full toolchain/per-class binary closure. No task, profile,
performance or release approval is granted.

### Writer selection-rejection copy admission

The actual selection-rejection writer now reserves the complete generated body
before allocating its map/keys or cloning its command or any other field. Shared
six-value/six-string tables feed both borrowed validation and writer construction,
preserving the same 13-field record and optional fourteenth stage. Root/key/value
costs, generated decimal text and stage strings use the existing generic copy
policy (16 per JSON node, 24 per UTF-8 byte), not new coefficients. A shared signed
decimal-length helper preserves complete-terminal accounting for zero, negative
and extreme i64 values. Sequence formatting controls are not rights to append
negative/extreme native sequences.

The copy marker now occurs only after every reservation and before any body
allocation. Independent expected-object controls match generic `copy_value`
exactly, across three record layouts and six sequence widths, and prove exact /
one-short / zero work. Sequence-1 projections cost **27,116 missing-target /
27,828 preparation / 28,332 partition** units. Only the missing-target proof is
natively derived by this helper test; the other layouts project code/stage widths
without writing candidates or claiming preparation/partition permission. Caller
depth 5 passes and 4 refuses before cloning. Selected 14-table images and SQL
change counts remain unchanged for these helper calls.

Native rejection validation remains borrowed and performs no body-copy charge.
Writer proof rederivation, source/cut/owner/process/no-admission guards and exact
aggregate/event preflight remain. Proof/loading allocations precede the new guard;
whole-body byte/node admission is still after body construction. Builder-validation
rejection construction is a separate path with its prior guards, not a newly
qualified allocation boundary here. These controls do not prove actual writer
transaction rollback or physical commit-fault behavior at the new copy boundary.

Independent read-only review `ses_e7e5ffc86ffenE1tmVSn95UXJG` inspected the source
and found no blocking correctness defect within this scope. It confirmed complete
pre-copy reservation, exact field sets, signed lengths and borrowed lifetimes;
it challenged the helper-versus-transaction proof, projected layouts and later
aggregate admission. Two focused controls and SOURCE controls pass; formatting /
workspace Clippy pass. Native coverage completes **481 PASS / 5 FAIL / 11 ignored**
with the same five failing test names; SOURCE controls are **31 PASS / 2 ignored**.
Public contracts are **9 PASS**. External coverage is **95 PASS / 5 FAIL across
100**, with unchanged failure names but the earlier 100k predecessor refusal
described below. Counts alone do not imply unchanged reached-oracle coverage.
Original limits, public assertions and failed evidence remain; no budget is
selected and no profile/performance/task approval follows.

**Earlier original-budget refusal:** the unchanged nine-case sweep still has six
headroom passes and three 100k failures, with empty evidence-error lists, but the
100k predecessor failures now occur **before any workflow or task execution**.
Both frontends attempt the deliberate predecessor-state rejection (`bbbb…`) and
return `RESOURCE_LIMIT` instead of the expected `PREDECESSOR_STATE_SET_MISMATCH`:
SOURCE intended at sequence 10 remains pending, last facts count is 22, with zero
workflows/task completions/materializations and no `SOURCE_COMMAND_REJECTED` fact.
This is a further availability/reached-negative-oracle regression, not the earlier
first successful-workflow SOURCE-completion refusal. The 150k/200k frontends still
complete all original restatement/twelve-capture/source-free assertions; 100k reuse
still refuses request 3, and headroom reuse still passes. Larger budgets remain
unapproved and do not replace the unchanged failing controls.

The older retained six-task pending inputs still reconstruct at **132,855 Python /
132,801 YAML** under injected 200k and still refuse at original 100k. Those passive
inputs belong to the preceding public phase; they do not characterize the new
zero-task first rejection refusal. No failed owner is resumed or terminal written
by the read-only probes. Actual writer-transaction rollback/pre-DML-copy refusal
evidence remains a next step rather than an inferred consequence of helper PASS.
The final actual mixed cut is `target/lf-dx008-rejection-copy-scope-v1.json`, with
selected source/binary/input/output/log bindings under
`target/lf-dx008-rejection-copy-evidence-v1/`. Original HEAD/index/staged diff,
profiles, 50 package pins and 88 task rows remain preserved. This cut is explicitly
nonpassing/unvalidated; independent scoped review is not task/profile approval.

### Actual rejection-writer copy refusal and rollback

A new fresh-owned native fixture exercises `reject_source_selection` through its
real transaction, using synthetic process testimony, not a resumed retained owner
or an executed worker. A test-only entry observation reads the existing meter
immediately before body reservation; production behavior and weights are unchanged.
The preceding production-bound public evidence remains at its original cut.

The reached TEMP trigger intercepts `SOURCE_COMMAND_REJECTED` insertion, updates a
test-only TEMP probe observed by an update hook, then aborts. The full-budget call
reaches that fault after one body copy, returns `STORAGE_IO`, restores autocommit
and leaves the selected 14-table image unchanged. This proves reached statement
failure/transaction rollback, not physical COMMIT failure. SQLite cumulative change
counters may include rolled-back trigger writes, so their no-change assertions
apply only around the subsequent resource refusals.

Observed pre-copy work is **10,210** units and independently generic-measured body
copy work is **26,788** units for this fixture (it omits the earlier helper's
`reuse_eligible` field). An injected remaining budget of **36,997** reaches body
entry with exactly **26,787** units, proving reproducible cold pre-copy metering
across rollback and a one-short refusal at the intended copy boundary. Zero work
refuses before entry. Both return `RESOURCE_LIMIT`, make zero body copies, add no
trigger hits or cumulative SQL changes, retain all selected table images and the
pending SOURCE, and restore autocommit. After removing the test-owned fault, one
terminal is written successfully; repeated rejection and cold passive replay
preserve exact output and make no further writes.

Focused control and complete SOURCE controls (**32 PASS / 2 ignored**) pass;
workspace Clippy and formatting pass. Independent read-only review
`ses_e7e51ddb4ffeU2A8LPEQrzAVkP` found no blocking defect in the narrow control.
It distinguishes pre-INSERT trigger reach from an inserted terminal/post-update
rollback, and operation-cache coldness from a fresh process or cold SQLite/OS
caches. The SOURCE run measures **10,206 / 26,788 / 36,993** rather than the focused
run's **10,210 / 26,788 / 36,997**; these are per-run observations, not universal
thresholds. No-mutation claims cover the named tables and connection counters,
not filesystem/WAL bytes or the entire database. Full no-fail-fast native coverage
is **482 PASS / 5 FAIL / 11 ignored** (exit 101), with the same five failure names;
public contracts are **9 PASS**. Source snapshots, actual `Running` executable
paths/hashes and completed logs are bound in
`target/lf-dx008-rejection-writer-rollback-evidence-v1/manifest.json`; the matching
`target/lf-dx008-rejection-writer-rollback-scope-v1.json` binds the mixed source cut.
External/public journey results remain at the preceding production-bound cut;
removing only the new `cfg(test)` hook reproduces that production file exactly.
Final evidence review caught a probe overclaim: the `workflow_preparation_probe`
filter selected zero tests despite exit 0. That v1 log remains retained and is
classified as zero selected, not PASS. The exact
`preparation_probe_is_scoped_one_shot_and_cleared_on_drop` rerun in the v2 log
selects one test and passes; both outcomes are recorded separately.
Full writer /
commit work, allocator traffic, physical I/O, concurrent memory and public original-
budget availability remain unqualified. No charge removal, profile change, task
completion or release approval follows from this safety control.

### Successful rejection-writer command/history attribution

An additional ignored diagnostic measures the actual successful missing-target
rejection writer, including its transactional append and commit, rather than
only reconstructing a hypothetical terminal. It uses the original 100k profile,
fresh-owned synthetic process testimony and three command shapes: one short
missing target, one missing target with 256 extra path bytes, and eight short
missing targets. Each is crossed with 0/64/256 unrelated natively registered asset
records. Nine inactive input backups and nine exact output bodies per build are
retained, along with per-case errors and raw Linux process stat/I/O/status windows.
No old owner is resumed and no worker is executed.

Both debug and release runs have **nine successful writes and nine matching
passive Snapshot replays**, with no case/replay errors. Debug work spans
**39,239–49,791** units and release **39,243–49,791**; few-unit differences remain
per-run observations. Debug pre-copy work is **10,245–14,345**, generic body-copy
reservation **26,860–33,052**, and subtraction remainder **2,134–2,481**. That
remainder is arithmetic attribution, not an independently instrumented phase.
For the short single-target command, debug history 0→256 changes total work
**39,239→40,063**, including sequence-width effects (body 1,272→1,274 bytes).
It is not a pure history-lookup slope. Eight targets enlarge the command; the
first missing target does not prove eight independent rejection-proof traversals.

Debug writer calls sample **52.4–55.8 ms**, release **15.1–27.7 ms**. Wall call
timing includes commit and nested operation finish; outer timing additionally
includes begin/finish but excludes output destruction, assertions and replay.
Work is measured only through commit handoff (or refusal), since the existing
handoff intentionally disables later charging. No full commit-work claim follows.
Process counter windows include their sequential reads and instrumentation,
CPU ticks are coarse, and high-water memory carries earlier fixture/history costs.
These are not allocation traffic, physical storage I/O, hard memory limits, CPU
weight calibration or a timing distribution. Shared process, fixed order, one
sample per fixture, prior backup/table imaging and uncontrolled SQLite/OS warmth
preclude general scaling or cold-storage conclusions.

Independent read-only review `ses_e7e4aeb8bffeqw91Gnfwo58IxI` found no blocking
defect in this diagnostic's stated scope and verified the debug case outcomes and
input hashes. It challenged sequence-width confounding, observational error
handling, process-counter windows and the arithmetic remainder. The helper's
overall PASS never replaces inspection of per-case errors. Diagnostic debug and
release each select **1 PASS**; affected SOURCE controls are **32 PASS / 3 ignored**,
formatting and workspace Clippy pass. Full native **482/5/11** belongs to the
preceding safety-control cut; no full workspace rerun or public-journey rerun is
claimed for this ignored-test-only addition. Source/binary/log/input/output bindings
are under `target/lf-dx008-rejection-writer-dimensions-evidence-v1/` and matching
scope JSON. Profiles, weights, original failing controls and task/release status
remain unchanged. Next isolate call phases before choosing an optimization or
changing accounting; ordinary task/SDK code cannot explain native writer costs.

### Rejection writer phase isolation

An opt-in, thread-local test-only observer splits the existing writer into 14
intervals: owner; initial; prior outcome; runtime admissions; file outputs;
workflows; unfinished launches; write admission; transaction/stamp/sequence;
selection proof; body reservation/construction; append; SOURCE projection/handoff;
and commit. The guard preallocates sample capacity, cannot move across threads,
ignores unarmed/wrong-connection calls before accessing the meter, and clears on
drop. The focused test proves scope, no added charges, connection isolation and
drop/rearm cleanup. Current callers retain the same connection and outer operation
while armed; this address-keyed observer is not a lifetime-bound production API.
All inserted writer markers are `cfg(test)`; stripping them reproduces the
preceding production file. No new scheduler, writer, cache authority or budget is
introduced. Task/SDK code cannot attribute these native writer proof costs.

The final sequential v2 debug/release runs each retain nine successful native
writes and matching Snapshot replays at original100k. Every success asserts the
complete phase order and exact equality between summed phase charges and observed
total work. Commit records zero work because the unchanged handoff disables
subsequent charging. The earlier v1 debug/release pair ran concurrently and grouped
prior outcome/runtime admission: preserve its logs/raw artifacts as exploratory,
not final phase/timing evidence or fully source/executable-bound qualification.

Final release observations identify **runtime admissions 7.48–19.14 ms**, **commit
5.09–7.52 ms**, and **selection proof 1.90–2.00 ms** as the largest sampled wall
intervals. Body reservation/construction charges **26,860–33,052** work units while
sampling roughly **0.005–0.007 ms**. These unlike dimensions do not justify deleting
copy charges or assuming copy optimization repairs CPU cost. Intervals include
preceding marker overhead; no observer-overhead comparison or CPU attribution is
established. Wall/commit, raw process counters, memory high-water and actual
allocation traffic remain distinct. Fixed order/single samples, synthetic process
testimony and warm fixture/backup/table-image effects remain as above.

Inspection explains why runtime capacity cannot simply bypass its cost:
`runtime_admissions::ensure_free` checks active reservations and authenticates the
latest admitted task's complete terminal receipt through `task_completions::read`.
That rederives admission/process/output facts rather than trusting a mutable
TERMINAL projection. Next attribute this nested proof before selecting an
optimization; retain all original corruption, admission and resource controls.
No available prepared PATH profiler (`perf`, `valgrind`, `heaptrack`, `strace`,
`cargo-flamegraph`) was found; nothing was installed and no allocator/unsafe hook
was introduced.

Independent read-only review `ses_e7e43d69fffeGuDG7hl2AScuW0` found no blocking
defect in the narrow observer/diagnostic scope; it challenged marker overhead,
address lifetime, commit outside the meter and work-versus-wall interpretation.
Final focused probe **1 PASS**, SOURCE **33 PASS / 3 ignored**, diagnostic **1 PASS
per build**, formatting/workspace Clippy pass. Full native/public counts retain
preceding source cuts; no rerun or profile/task approval is inferred. Selected
source snapshots, actual v2 binaries/logs and all per-case artifacts are bound in
`target/lf-dx008-rejection-writer-phases-evidence-v2/` and matching scope JSON.

### Nested capacity proof and immutable record-catalog reuse

The same opt-in observer now records nested `capacity:` intervals only between
the writer's prior-outcome and runtime-admission markers. Completion/admission
byte/digest/parse, contract/copy comparison, binding/resources/credentials,
partition context, workflow scope, launch binding, record bytes, bundle rederivation,
output and process-exit intervals remain independently visible. Aggregation restores
the original 14 top-level intervals and sums to the same total charges. The
connection-local/drop control additionally proves nested markers are ignored
outside this narrow capacity window and add no work. All markers are test-only;
production proof ordering and checks are unchanged.

The pre-optimization release cut retains nine successful writes/replays at original
100k. The largest nested interval is binding/resources/credential authentication
(**3.49–12.22 ms**, including `credential_reports::derive` loading the construction),
followed by workflow scope (**1.77–2.90 ms**) and bundle rederivation
(**0.93–1.14 ms**). These intervals are not exclusive function CPU samples.
Inspection found a shared avoidable cost: each `definition::validate_shape` and
`validate_type` reparsed the full **199,401-byte** embedded records schema.
Ordinary task/resource/SDK code cannot remove repeated internal model parsing.

The chosen change uses standard `OnceLock<Result<Value, Error>>` for **only the
immutable embedded catalog**. No records, user values, validation results,
credentials, owner state or authorization are cached. Both dispatchers retain
the same schema selection, interpreter, traversal errors and a fresh
`limits.nodes` budget on every call; no numerical limit or store charge changes.
Initialization errors retain `UNSUPPORTED_SCHEMA`. The parsed tree persists for
process lifetime; its actual heap footprint exceeds wire size and is unmeasured.
Initialization remains synchronous and outside caller traversal accounting,
as was each preceding parse. This does not add a general schema engine or a
metadata-authentication cache.

Two model controls compare named shape/type dispatch against a separately parsed
catalog over valid attempts, missing/null/extra fields, primitives and node budgets
0/1/8/64/4096; candidates remain unchanged. Eight threads verify shared pointer
identity, one parse attempt and warm zero-budget refusal across both dispatchers.
They do not guarantee a simultaneous cold race (another test may initialize first)
or inject malformed embedded bytes. A first baseline test compilation omitted
`Limits::integer_digits`; the v1 failure log is retained, the fixture was corrected,
and the v2 baseline actually selects one passing diagnostic.

The separately invoked release model sample (100 iterations / 200 validations,
including initial catalog parsing) measures **91,876,831→1,336,467 ns**. Baseline
source and actual executable are archived in `target/lf-dx008-record-catalog-before-v2/`.
The matched-shape writer samples retain nine successful native writes and exact
Snapshot replays at original100k before and after. Capacity intervals sample
**7.52–18.97→1.71–7.43 ms**, full writer calls **14.72–29.04→6.39–17.52 ms**.
These ranges are not percentiles, controlled CPU measurements or general speedup
guarantees; fixed order, one sample, warmed setup, observer/process-counter overhead
and sequence/random-identity effects remain. Metered totals retain the original
roughly39k–50k range; few-unit per-run variation is not reduced copy accounting.
No allocation profiler or hard-memory/physical-I/O qualification is implied.
The actual pre-optimization nested writer executable/source/raw artifacts are
preserved under `target/lf-dx008-rejection-capacity-before-schema-v1/`.

Independent read-only review `ses_e7e39c165ffeEJ8Flt12Lyqt98` found no blocking
production defect, confirmed immutable initialization and fresh budgets, and
challenged process-lifetime heap, synchronous initialization and test coverage.
Focused model **2 PASS / 1 ignored**, SOURCE **33 PASS / 3 ignored**, release model
and writer diagnostics each **1 PASS**, formatting/workspace Clippy and public
contracts pass. Full no-fail-fast native is **485 PASS / 5 FAIL / 13 ignored**
(exit101), with the same five failure names. Nine unchanged public journey cases
remain **six headroom diagnostic PASS / three100k FAIL**, no evidence errors:
Python/YAML still refuse the initial intended mismatch before executing tasks,
and100k reuse still refuses request3. Headroom cases retain all original twelve-
capture/restatement/source-free replay assertions. Affected external coverage is
**95 PASS / 5 FAIL across100**, with the same five failure names. Faster dispatch
improves the observed native path but does not repair
the unchanged cumulative-budget availability failures.
Original failed controls, headroom-only evidence and profile/task/release status
remain unchanged; faster schema dispatch does not authorize a larger workload.
Final selected source, actual `Running` model/store/workspace executables, logs,
before/after artifacts and nine public cases are bound in
`target/lf-dx008-record-catalog-evidence-v1/manifest.json`; the matching
`target/lf-dx008-record-catalog-scope-v1.json` captures the mixed source cut.
Protected HEAD/index/staged diff, profiles,50 package pins and88 task rows remain
unchanged. Next measure cold/warm process footprint and broader full-path resource
dimensions; retained schema heap, allocation traffic and hard-memory bounds stay
open, not excused by faster sampled execution. No task/profile/release approval.

### Catalog process footprint, fresh children and memory-counter correction

The added ignored model diagnostic records a fresh-process parse counter **0→1**,
raw `/proc/self/status`, `smaps_rollup`, stat and I/O around initialization,
2,000 warm validations and1,600 validations on eight joined threads. Sample
`smaps_rollup` RSS is **3,484→5,196→5,268→5,532 KiB**, with private-dirty pages
**1,768→3,480→3,552→3,688 KiB**. The roughly1.7MiB initialization delta is process
resident/private memory—not isolated retained catalog heap. Sequential snapshot
reads, retained diagnostic buffers, code/page warming and allocator state affect
the differences. Status RSS readings differ slightly because the files are read
at different times. Warm validation does not parse again; these are not leak or
upper-bound tests across arbitrary input shapes.

The fixed immutable catalog contains **5,088 Value nodes**, **3,790 object
entries**, **1,297 array elements /1,904 array-capacity slots**, and **66,529 bytes
of text/key length and capacity**. These partial owned-buffer counts omit map
nodes, value/container/allocator overhead, fragmentation and stacks; they are
neither total allocation traffic nor a heap bound. Catalog contents cannot grow
with user requests, but a numerical retained-heap/profile bound remains open.
After the joined threads, sampled virtual size rises **73,436→614,140 KiB** while
RSS rises only264KiB from the warm snapshot. Virtual address space is not resident
memory, and the mapping cause is not established. Threads run after initialization,
so they do not test a simultaneous cold race or native worker concurrency.

Eight alternating before/after fresh-child pairs run the archived fixed200-
validation diagnostic. All16 children exit0; whole-child CPU medians sample
**92.689→2.633 ms** (before range90.530–100.528ms, after2.467–2.794ms), including
startup/test harness/initialization/cleanup, not just validation. The raw `wait4`
peak RSS is identically21,024KiB for both builds, so it is **not used as catalog
memory evidence**. An initial driver summary failed after all measurements were
saved (`round` loop variable shadowed the builtin); raw records/logs remain
unchanged and separate read-only summarization succeeded. A first model-log JSON
postprocessor likewise matched the test-name prefix rather than the exact marker;
corrected parsing leaves the native log intact. Neither helper failure is hidden
or counted as a failed/successful native measurement.

The writer's explicitly ignored diagnostic now accepts one of nine validated
case selectors, allowing each command/history shape in its own process. Unknown
selectors refuse before fixture creation (intentional child exit101, retained—not
native PASS); unfiltered execution still asserts all nine cases. Nine fresh native
writer scenarios each write and replay successfully at original100k, with the
same roughly39k–50k work and14 top-level/30 raw proof intervals. Whole-child CPU
samples **31.9–346.5ms** include fixture copy/open, 0/64/256 registrations,
preparation, backup, assertions and replay—not just the measured writer call
(**7.2–20.6ms**). Sample own-process RSS around writes is **14,520–16,776 KiB**,
unchanged before/after each call at this coarse resolution. This proves neither
zero allocation nor no transient memory growth on other workloads.

All nine child `wait4` peak values exactly equal the Python launcher's pre-spawn
HWM (**29,464KiB**), not their own reported RSS/HWM. This strongly supports a
launcher-floor confound but does not independently prove its precise kernel
mechanism. The existing public-journey observer's earlier blanket exclusion of
observer usage was therefore too broad for RSS. The current tool preserves raw
`ru_maxrss`, adds optional pre-fork observer RSS/HWM and an explicit **may include
inherited pre-exec launcher floor; not native heap or concurrent tree RSS** label.
Do **not** subtract observer memory to invent a native bound. Historical raw
measurements remain unchanged; this scope correction applies to their
interpretation too. Native CPU/waits, cleanup and writer behavior are unchanged;
the additional optional snapshot adds observer overhead.

New reached controls cover normal metadata and unavailable/missing/malformed
status values, retaining partial dictionaries or explicit errors/null rather than
zero and preserving the native child outcome. All **six observer controls PASS**.
The final-source two-case public Python rerun retains **100k mismatch-oracle
failure** (one measured call, zero tasks/workflows/materializations) and **150k
unchanged journey PASS** (nine measured calls,12 completions/materializations and
all capture/restatement/source-free assertions); no evidence errors or profile
changes. Full native **485/5/13**, external **95/5**, contracts **9 PASS** and the
nine-case sweep remain at the preceding production source cut, not rerun or
silently extended by this test/observer-only addition. Current focused model
**2 PASS /2 ignored**, SOURCE **33 PASS /3 ignored**, unfiltered writer diagnostic
**1 PASS** and formatting/workspace Clippy pass.

Independent read-only review `ses_e7e295d61ffemHSp0uPg6zbbBU` found no blocking
scoped defect, reproduced raw counts/CPU summaries, and challenged buffer/counter
overhead, virtual-memory interpretation and launcher-floor mechanism. Current
selected source, actual executable/log hashes, raw/derived records, observer
controls and two-case artifacts are bound in
`target/lf-dx008-record-footprint-evidence-v1/` and matching scope JSON. Protected
HEAD/index/staged diff, profiles,50 pins and88 task rows remain preserved. No
profiler installation, allocator/unsafe hook, charge/limit change, resumed old
owner, task/profile/release approval or hard-memory/physical-I/O claim follows.
Continue the full-path proof/loader copy audit before selecting optimizations or
resource profiles; pursue allocator-specific measurement only for a concrete
memory decision, not another core measurement framework.

### Owned decoded payloads in cold context envelopes

Cold context authentication previously fed its already-owned decoded payload
through `serde_json::json!` to add four envelope fields. The pinned macro converts
arbitrary expressions using `to_value(&$other)`, reconstructing the full payload
tree even though the original is private and no longer needed. Ordinary task/SDK
code cannot remove this internal native-loader copy. A private four-field `Map`
constructor now moves the payload; small metadata strings/keys still allocate.
No serializer/view framework, metadata authority or new cache is introduced.

The move follows the same byte digest, parse, canonical-byte and content-ID checks.
Kind validation, exact wire fields, cut/owner/birth-fact/intent/receipt provenance,
cache keys and public move-or-charged-copy boundary are unchanged. In particular,
the complete existing **4*payload_length+256** cold asset reservation remains, as
do envelope, byte/node/depth, cache and cumulative-work guards. This is not a
resource-limit deletion or replacement validation path.

A reached red control against the old macro observes different decoded/returned
array and string buffers, including array capacity4→2. The two failed red logs
remain retained; the v2 actual debug executable, pre-change source and before
release diagnostic are archived in `target/lf-dx008-context-owned-payload-before-v1/`.
The control now passes for both ordinary-first and view-first cold/warm orders,
retaining the sampled buffers and exact native output at **8,979 cold units /
2,246 wire bytes**. It asserts unchanged selected header state/connection changes,
not a whole-database/filesystem image. The opt-in test observation clears on
unwind. A second envelope-only control compares canonical bytes and exact four
fields over primitive/null/nested payloads and a spare-capacity array. Those
private helper cases do not confer registration permission or replace subsequent
kind checks.

Before/after real registration diagnostics retain **14 cases /448 samples each**.
Canonical payload files, record IDs, node counts, first/warm work and cache
row/wire-byte accounting match exactly. The ownership change avoids one complete
payload reconstruction on a cold content miss; it does not eliminate remaining
native/public allocations or authenticate a warm value differently.

**Retained-capacity tradeoff:** one-element returned paths retain **4 slots rather
than1**; eight/32-element paths remain **8/32 slots**. Moving preserves parser
spare capacity where serialization had made a tighter clone. Thus less copying
does not prove uniformly smaller retained memory, and unchanged cache wire-byte
accounting is not unchanged heap accounting. It still excludes allocator overhead,
array capacity and surviving-reader retention. Observed call timings are noisy
and support no general speedup or total-heap/peak-memory claim. Original profile
and hard-memory qualification gaps remain open.

Independent read-only review `ses_e7e14f49dffes1pEoowS5ePmfm` found no blocking
scoped defect, confirmed preserved validation and immutable `ReadValue` aliasing,
verified baseline source/binary/log bindings and all448 paired samples, and
challenged retained capacity, pointer-test coverage and cache-wire accounting.
Context controls **6 PASS /1 ignored**, formatting/workspace Clippy and public
contracts pass. Full no-fail-fast native is **487 PASS /5 FAIL /14 ignored** with
the same five failure names. The unchanged nine public cases remain six headroom
diagnostic PASS/three100k FAIL with no evidence errors: initial mismatch rejection
is still unreached for Python/YAML100k, reuse still refuses request3. Headroom
cases retain all12 captures/restatement/source-free assertions. Affected external
coverage is **97 PASS /5 FAIL across102**: two added observer-memory controls,
not repairs of the same five failing tests. Source/log/actual-executable and
before/after artifact bindings are in
`target/lf-dx008-context-owned-payload-evidence-v2/manifest.json` and matching
`target/lf-dx008-context-owned-payload-scope-v2.json`. Protected HEAD/index/staged
diff, profiles,50 pins and88 task rows remain preserved. Next audit context
birth-fact checkpoints and non-asset loader accounting; this ownership change
does not close those gaps or grant profile/task/release approval.

### Ordinary registration birth-fact native-phase fences

The ordinary context birth-fact branch now uses the same existing
`read_operation::native_phase` wrapper as `file_outputs::read_fact` around hash,
JSON parse and canonical re-encoding. Each wrapper checks the inherited operation
before/after its native phase with **zero numerical weight**. SQL body/scalar
bounds, owner/cut/fact identity, digest-before-parse, canonical equality and
independent intent/receipt authentication remain. Grouped construction and
publication birth branches are untouched. No new meter, operation, cache, deadline
policy, scheduler or writer is introduced; ordinary task/SDK code cannot put a
checkpoint inside native authentication.

A fresh-owned control first authenticates content/birth at its original cut,
then reuses that immutable content at a later cut under the same outer operation.
The cut-specific context key forces birth/receipt reauthentication rather than
borrowing earlier cut authority. Existing scoped phase-expiry injection reaches
real inherited deadline expiry after birth hash, parse or canonicalization:
observed prefixes are **[1,0,0] /[1,1,0] /[1,1,1]**, followed by the established
**ARTIFACT_DEADLINE** refusal before the next phase. Header/connection changes
remain unchanged around measured reads; each failed operation is dropped and a
fresh operation reauthenticates successfully. This is not same-operation recovery
or whole-database/filesystem immutability.

Three reached fault cases preserve refusal order: stale digest plus malformed JSON
never enters parsing; rehashed malformed JSON stops after parsing; rehashed
noncanonical JSON reaches canonicalization and refuses before receipt lookup.
Test-owned SQL damage/repair occurs outside the measured read windows; repaired
records reauthenticate. Opt-in counters clear on unwind and add no production
authority. Both controls pass.

The archived red control runs the old unfenced branch through all three stages
and returns normally without consuming the expiry hook. It demonstrates missing
checkpoint coverage, **not an expired public success**. Its actual source,
executable and failure log remain in
`target/lf-dx008-context-birth-phases-before-v1/`. The first post-change focused
run correctly returned `ARTIFACT_DEADLINE` where the test wrongly expected
`RESOURCE_LIMIT`; that failure remains retained. Only the test expectation was
corrected to the existing reader-deadline category.

All448 paired context dimension samples retain exact first/warm work, cache
wire/rows and returned capacities; zero checks do not reduce or add charges.
Context **8 PASS /1 ignored**, full no-fail-fast native **489 PASS /5 FAIL /14
ignored**, affected external **97 PASS /5 FAIL across102**, contracts **9 PASS**,
formatting/workspace Clippy/progress checks pass. Failure names remain unchanged.
The nine-case public sweep still has six headroom diagnostic passes and three100k
failures, no evidence errors: Python/YAML fail their initial intended mismatch
before tasks/workflows; reuse100k refuses request3; headroom retains all12
capture/restatement/source-free assertions. No budget/profile promotion follows.

Independent read-only review `ses_e7e03e8a3ffeJNiu8eL48sa4a3` found no blocking
scoped defect, confirmed cache/authority separation and helper/error semantics,
and challenged red-evidence interpretation, fresh-operation recovery and no-write
scope. Final selected source, actual executable/log hashes, red/failed/final
controls, paired diagnostic artifacts and public cases are bound in
`target/lf-dx008-context-birth-phases-evidence-v3/` and matching scope JSON.
Protected HEAD/index/staged diff, profiles,50 pins and88 task rows remain unchanged.
These fences do not interrupt a phase, add missing operations, provide non-asset
proportional work/allocation accounting or qualify hard memory/physical I/O.

**Audit at this cut (receipt-digest finding superseded below):** context payloads retain per-document/scalar limits;
only asset content has the explicit4*length+256 cold reservation. The new birth
checks are deadline/failure fences, not an analogous byte reservation. Registration
receipt lookup bounds body length and preserves namespace precedence, but its
`lookup_with_meta` paths visibly fetch `receipt_digest` into owned strings without
an independent scalar-length preflight (general metadata also exports other
strings). Receipt hash/parse/canonical operations remain outside these new birth
fences. Next inspect/admit those scalar exports against their actual contracts,
with reached refusal-priority controls, before proposing any new proportional
coefficient. This is a scoped live-source finding, not a claim that all caller
paths lack other guards or that prior raw evidence has been rewritten.

### Receipt digest byte admission before owned export

Both generic and registration-specialized receipt lookups now obtain
`length(CAST(receipt_digest AS BLOB))` in their existing metadata queries instead
of exporting an unchecked digest string. After their established namespace,
request and body-size gates, they admit exactly **71 bytes** before fetching the
digest/body. This is the fixed `sha256:` plus64-hex-digit representation produced
by `identity::blob_digest`, not a resource-profile ceiling. Digest decoding now
precedes body export in the final bounded fetch. Hash equality, canonical bytes,
exact fields, owner/generation/sequence and native construction checks remain
afterward; passing a width check supplies no authentication or publication right.
No additional query, operation, cache, numerical coefficient or schema change is
introduced. SDK/task code cannot enforce this persisted metadata boundary.

The native catalog already makes `intents.receipt_digest` **TEXT NOT NULL in a
STRICT table**. An initial test attempt to inject BLOB values failed at that
constraint, before lookup. The fixture failures remain retained; the unnecessary
type/fallback branch was removed rather than weakening the catalog or bypassing
constraints. A reached control now verifies BLOB/NULL rejection and subsequent
unchanged successful lookups. A separate source-capture orphan fixture initially
used the record entity rather than the intent entity and reached request collision;
its failed log remains, and the corrected fixture reaches the intended orphan
gate without changing the expected refusal.

The archived red control exports **65,537 digest bytes and271 body bytes** before
rejecting the bad digest. Actual pre-change source/executable/log are retained in
`target/lf-dx008-receipt-digest-before-v1/`. Six final controls cover both lookup
routes: bad lengths0/70/72/65,537;71 Unicode characters occupying142 bytes; exact
71-byte correct/incorrect hashes; exact/one-short body bounds; request/body and
construction/launch/source-capture namespace precedence; missing bindings before
request-admission errors; generic absence versus mandatory-receipt absence;
native context refusal/repair; public idempotent repeat; and STRICT constraints.
Opt-in counters show **zero digest/body exports** for refused widths, bounded
exports for admitted hashes, and no SQL row changes during measured reads.
Test-owned damage/repair is outside those windows. Counters observe successful
Rust-owned exports at these sites—not failed-decoding allocations, SQLite buffers,
all metadata strings, total allocator traffic or hard memory limits.

**Malformed encoding precedence is explicit:** for valid UTF-8 metadata, existing
namespace/request/body refusal order is retained. Invalid-length SQLite TEXT now
refuses `CORRUPT_STORE` before UTF-8 decoding, including malformed encoded TEXT.
At71 bytes, malformed UTF-8 returns the existing `STORAGE_IO` only if earlier
gates pass; generic request/body refusals can now supersede the old metadata
decoding error. This is not a blanket claim of identical error precedence for
corrupt encodings. No previously unauthenticated receipt becomes acceptable.

The preflight/fetch split relies on the existing native transaction/fencing and
receipt discipline, not atomic protection against arbitrary concurrent database
tampering. At this receipt-digest cut, general lookup still exported request/operation
strings (addressed in the successor below), and later
fact scalars and native receipt phase accounting remain separate audit items.
The byte-length SQL expression itself is not a proof of bounded SQLite internal
allocation or physical I/O.

All448 paired context samples retain identical logical wire/cache/capacity fields.
Each cold sample costs **+3 actual SQLite-progress units**; all224 warm second
calls retain their work. This is charged real metadata work, not a new weight,
an extra query, a universal overhead bound or an offset made to force100k PASS.
Six receipt controls, context **8 PASS /1 ignored**, SOURCE **33 PASS /3 ignored**,
full native **495 PASS /5 FAIL /14 ignored**, external **97 PASS /5 FAIL across102**,
contracts **9 PASS**, formatting/workspace Clippy/progress pass. Both five-failure
sets remain unchanged. The nine public cases still give six headroom diagnostic
passes and three100k failures with no evidence errors: initial mismatch remains
unreached for100k Python/YAML, reuse refuses request3, headroom retains all12
capture/restatement/source-free assertions.

Independent read-only review `ses_e7de293c7ffeQWXaJ6B5I7S4jO` found no blocking
scoped defect, confirmed STRICT/schema and fixed-format premises, verified the
red export and +3 work samples, and challenged malformed-error and allocation
claims. Selected source, actual executable/log hashes, failed/final controls,
paired dimensions and public cases are bound in
`target/lf-dx008-receipt-digest-evidence-v4/` and matching scope JSON. Protected
HEAD/index/staged diff, profiles,50 pins and88 task rows remain unchanged. Next
audit the remaining general request/operation scalar exports against actual
contracts; no task/profile/release approval or restored availability follows.

### Borrowed receipt request/operation metadata

Receipt metadata used owned request/operation strings only for equality and the
existing field-contract dispatch. The generic route now validates and compares
borrowed SQLite UTF-8 text inside row decoding. A private `ReceiptOperation`
classifies the same18 operation names into construction, static field contracts
or unknown; the old field lists are unchanged. The prepared route reuses its
existing request-match boolean and classifies caller text without cloning it.
Only booleans, integers and static classification escape the row. `ReceiptMeta`
and its operation tag are `Copy` and require no drop. SQL text borrows do not
escape their row lifetimes, and no caller request or operation result is cached.

This moves the existing closed dispatch, not execution/publication authority.
Unknown operations still defer refusal until after body/digest/JSON/canonical
checks; construction still rederives its complete native proof. Generic metadata
decoding retains request→lengths→operation→sequence order before mismatch refusal.
The borrowed decoder maps the same conversion failures to public `STORAGE_IO`;
malformed UTF-8 and specialized-route binding/refusal precedence remain. Digest
byte admission, body caps, field/owner/sequence checks and all existing charges
are retained. There is no new query, scalar-width ceiling, scheduler, writer or
provider mechanism. SDK/task changes cannot remove these native metadata copies.

The archived red completed metadata frame owns **65,558 text bytes**—a65,537-byte
request plus21-byte operation—before reporting collision. Actual pre-change
source/binary/log are retained in `target/lf-dx008-receipt-metadata-before-v1/`.
Reached large-request/operation/both tests now observe completed scalar/static
frames with no owned text; `Copy`/`needs_drop` and inspected field types establish
that property structurally. The zero counter is **not an independent allocator
measurement**. It excludes failed-decoding boxes, temporary allocations outside
the frame, caller strings, digest/body copies, UTF-8 scanning and SQLite buffers.

Four added controls cover all18 field-contract mappings, large scalar cases,
valid generic/prepared returns, route-specific malformed-UTF8 priorities and
unknown-operation deferral behind request/body/digest/hash/JSON/canonical gates.
The latter covers a prepared lookup whose65,537-byte caller operation explicitly
matches the row, not merely a missing-binding refusal. Several refusals share
`CORRUPT_STORE`; successful export counts and distinct parse/limit failures support
the controls, but source inspection supplies ordering distinctions those error
codes alone cannot prove. Cases which classify private operation/field contracts
do not confer native registration or execution permission. Read assertions cover
connection changes/selected header state, not whole-database immutability.

All448 paired real context samples preserve exact first/warm work, cache wire/rows
and returned path capacities. Removing metadata ownership does not change SQL or
introduce a numerical charge offset. Receipt controls **10 PASS**, context **8 PASS
/1 ignored**, SOURCE **33 PASS /3 ignored**, full no-fail-fast native **499 PASS /5
FAIL /14 ignored**, affected external **97 PASS /5 FAIL across102**, contracts
**9 PASS**, formatting/workspace Clippy/progress pass. Both five-failure sets remain
unchanged. The nine unchanged public cases still give six headroom diagnostic
passes and three100k failures, no evidence errors: initial mismatch remains
unreached for Python/YAML100k, reuse refuses request3, headroom retains all12
captures/restatement/source-free assertions. No availability or profile exit is
inferred from a cheaper metadata representation.

Independent read-only review `ses_e7dc10d3affeFYqC11aROAHGOE` found no blocking
scoped defect, verified all18 mappings/lifetimes/error order, and challenged the
structural counter, missing prepared coverage (subsequently added), and shared
error-code gate ambiguity. Final selected source, actual executable/log hashes,
red/final controls, paired dimensions and public cases are bound in
`target/lf-dx008-receipt-metadata-evidence-v2/` and matching scope JSON. Protected
HEAD/index/staged diff, profiles,50 pins and88 task rows remain unchanged. The
remaining fact-owner query still exports an incarnation string. Audit that scalar
and existing per-operation fact/receipt bindings before modifying it; no new
authentication defect is claimed by this inspection. SQLite materialization,
UTF-8 CPU, allocator/hard-memory limits and receipt-phase accounting remain open.
No total-allocation, general performance, resource-profile, task or release
qualification follows.

### Borrowed final receipt fact-owner comparison

The audit of `lookup_with_meta`'s final owner query found a discarded incarnation
`String`, used only for equality with the already-parsed receipt. The unchanged
query now validates borrowed SQLite UTF-8 inside the row callback and exports
only `(bool,i64)`: incarnation equality and owner generation. Decoding still runs
before generation and before final intent/owner/generation/sequence refusal, even
if the receipt incarnation is null or nontext. No query, width ceiling, charge,
format contract or per-operation proof was added or removed.

This shared lookup is not interchangeable with operation-specific authentication.
Ordinary context births authenticate fact bytes and compare the receipt; plan
requests and compile approvals independently bind their native facts/records;
publication journals wrap the receipt and validate historical acceptance. Genesis
uses an acceptance body at the receipt's sequence, not the initialization receipt
as that fact body. Admissions have compact copies with independent hydrated
verification. Construction exits through its existing full proof before this
owner query. Registration replay separately verifies the immutable payload still
exists. Thus a generic receipt=fact rule would reject valid representations, and
the audit does not establish a new authentication defect or authorize a shortcut.

The retained red source/binary/log in `target/lf-dx008-receipt-owner-before-v1/`
observes a completed owner tuple owning65,537 text bytes before corruption refusal.
The successor exports only scalar equality/generation. The test marker's zero
owned-text count is derived from that inspected tuple type, **not an independent
allocator measurement**; UTF-8 scans, SQLite materialization, transient errors,
receipt parsing, integer formatting and all other allocations remain outside it.

Three new controls exercise both routes: reached large-owner refusal followed by
repair/replay; malformed owner UTF-8 (including a competing receipt-intent fault),
null/numeric owner and wrong generation/sequence values/types; and malformed-owner
exclusion behind request, body bound, digest, hash, JSON, canonical, exact-field
and unknown-operation gates. Prepared unknown dispatch explicitly matches its
caller operation to the SQL row. Header/change assertions are scoped, not full
database immutability. The red failure stops on the generic route before testing
the prepared route; the green controls cover both.

Receipt cohort **13 PASS**, context **8 PASS /1 ignored**, SOURCE **33 PASS /3
ignored**, public contracts **9 PASS**; full native **502 PASS /5 FAIL /14 ignored**,
affected external **97 PASS /5 FAIL across102**. Both failure-name sets match the
preceding metadata cut. Formatting, workspace Clippy and progress checks pass.
All448 paired dimensions retain work/cache/wire/path-capacity fields. Timing is
raw diagnostic data, not an isolated performance comparison during concurrent
campaigns. Nine unchanged journeys retain six headroom passes and three100k
failures, no evidence errors. Initial Python/YAML100k refusal still precedes any
workflow/task/materialization or durable mismatch rejection; headroom retains all
12 captures/restatement/source-free assertions. Reuse still refuses request3 at
100k. The original profiles and required negative oracles remain unqualified.

Independent read-only source review `ses_e7da8e843ffeocttPtuPOkJoq0` found no
blocking defect, checked unconditional borrowed UTF-8 decoding and error priority,
and challenged the hardcoded structural marker: it would not independently catch
a future temporary allocation. SQL-side equality was rejected as a simpler
alternative because it would bypass existing UTF-8 conversion behavior. Source,
actual executable/log bindings, red archive, paired dimensions and journey inputs
are retained in `target/lf-dx008-receipt-owner-evidence-v1/` and matching scope JSON.
No CPU/allocation/hard-memory/profile/task approval is claimed. At this owner cut,
receipt native hash/parse/canonical phases still lacked the existing inherited-operation
fences; audit and reached expiry/recovery controls motivated the successor below, not new
weights, operations, within-phase interruption or a cure for outside-operation
accounting gaps.

The preceding metadata evidence received final independent reconciliation from
`ses_e7dc10d3affeFYqC11aROAHGOE`:13,762 inventory hashes, nine source snapshots,
14 logs/63 executable bindings, six archive references, baseline/red evidence,
448 paired samples/28 input backups,214 journey artifacts, profiles/50 pins/88
task rows and protected source digests matched before these successor edits.
This is retained-cut reconciliation, not a claim that its live hashes still match
after the owner change or that independent execution/toolchain closure was proven.

### Receipt native phase checkpoints

Source-free receipt replay and native context reads must stop before proceeding
to the next authentication phase when their inherited operation has expired.
The overall operation already checks its result; missing phase fences are not
evidence of expired public success. Ordinary task/SDK code cannot enforce this
in-process native boundary, and the existing `native_phase` helper is sufficient:
no new operation, scheduler, observer, cache or deadline mechanism is needed.

Receipt body hash, JSON parse and canonical encoding now use that helper's
zero-weight pre/post checks. The body/digest admission and SHA comparison stay in
the same order, with the same parse errors and later construction/field/owner
proofs. A failed hash still excludes parsing; a failed parse excludes encoding.
Outside an operation the helper imposes no new deadline, and its existing commit
handoff behavior is retained. It cannot interrupt a phase or supply absent
proportional charges, outside-operation accounting or calibrated CPU weights.

The red source/binary/log in `target/lf-dx008-receipt-phase-before-v1/` reaches
all three phases and returns success because the test expiry injection is only
activated inside `native_phase`, which was absent. This proves **missing
checkpoints**, not execution past an actual expired deadline. Green controls
reach expiry after each phase on generic/prepared routes with exact prefixes
**[1,0,0] / [1,1,0] / [1,1,1]**, yield `ARTIFACT_DEADLINE` through operation finish,
and reauthenticate in fresh operations. These controls do not separately assert
the raw lookup error before finish, which can override its input; especially at
phase3, inspected helper/source behavior supplies the immediate post-phase
guarantee. Injection is not a real-time receipt-path deadline measurement.
Additional controls retain hash/JSON/canonical fault ordering,
repair and no-operation positives. Three added controls bring the receipt cohort
to **16 PASS**. Context **8 PASS /1 ignored**, SOURCE **33 PASS /3 ignored**, public
contracts **9 PASS**, formatting/workspace Clippy/progress pass. Full native is
**505 PASS /5 FAIL /14 ignored**; affected external **97 PASS /5 FAIL across102**.
Both failure-name sets remain identical to the owner cut. All448 paired samples
retain exact work/cache/wire/path-capacity accounting. Nine unchanged journeys
remain six headroom passes /three100k failures without evidence errors. Native
and external original-budget/negative-oracle blockers remain; no capacity or
profile selection follows. Final source, actual executable/log bindings, red
archive, paired dimensions and journey artifacts are bound in
`target/lf-dx008-receipt-phase-evidence-v1/` and matching scope JSON.
Read-only source review `ses_e7da8e843ffeocttPtuPOkJoq0` found no blocking
defect and challenged the finish-versus-raw-result distinction above. Original
parse/encoding errors are retained unless the helper's inherited stop/deadline
takes precedence; the canonical negative tests noncanonical bytes, not an encoder
error branch. No allocator, timing, profile, availability or task qualification
is claimed from these checkpoints. Next audit complete cold-proof paths and
remaining nonasset proportional-work gaps before selecting further changes,
rather than tuning limits or treating phase fences as calibrated accounting.

The preceding owner cut received independent final reconciliation from
`ses_e7da8e843ffeocttPtuPOkJoq0`:13,768 inventory hashes,10 source snapshots,
63 executable bindings including59 workspace Running paths, baseline/red archive,
448 paired samples and nine journey artifact sets matched. Protected source
digests/profiles/50 pins/88 task rows matched with no then-current harness drift.
Six added files versus metadata were the owner test and five preserved failed
genuine-proof-pressure fixture files. This is retained-cut evidence, not a claim
that live hashes still match after phase edits or that execution/toolchain closure
was independently witnessed.

### Post-phase complete cold-proof audit — source inspection only

Final independent phase-cut reconciliation by `ses_e7da8e843ffeocttPtuPOkJoq0`
matched13,774 inventory hashes,11 selected sources,63 executable/archive bindings
(59 workspace Running paths), red evidence,14 cases/448 paired samples,57
artifacts per dimension cut, nine journey sets and protected source/profile/pin/
task-row bindings. The five native/five external failures remained unchanged.
These subsequent audit notes do not change production/tests or turn retained-cut
inventory hashes into a claim about the later live ledger/harness files.

Inspection identifies concrete next measurement targets rather than selecting
another scalar optimization or adding uncalibrated work weights:

- `environments.rs::resolve_environment` calls its owner-checked loader and
  selection validation without creating a read operation. If there is no inherited
  operation, `memo_prepared` directly executes its loader and `native_phase` has
  no operation to check. This does not remove document/schema/identity/provenance
  bounds or owner checks, but operation work/cache/deadline claims do not apply.
- `policies.rs::inspect` bounds, fetches, hashes, parses, canonicalizes and derives
  policy identity, then calls `context_records::read` for registered execution/
  capture policies. That path authenticates content again before independent
  birth/receipt proof. Public `Snapshot::inspect_policy` does not itself wrap the
  complete inspection in an operation; `summary` also applies document/integrity
  guards without creating one. Those guards do not establish an operation
  lifetime spanning the subsequent inspection. Genesis and
  other policy kinds retain different semantics; no generic shortcut is justified.
- `context_records.rs` reserves cold `4*payload_length+256` work only for asset
  kinds. Nonasset content still passes document/domain/digest/cut checks and
  native phases, then independent birth/receipt validation. Cached retention wire
  accounting is not a proportional pre-export reservation or an allocator bound.

The existing asset diagnostic measures native call intervals excluding operation
begin/finish/destruction, with uncontrolled SQLite/OS warmth. Its448 samples are
not heterogeneous public-path capacity evidence. Next measure complete public
policy/environment paths plus nonasset byte/node/history shapes, retaining actual
valid registrations and failures. Distinguish total call/destruction cost from
metered proof work and structural ownership from allocations/OS counters. SDK
changes cannot remove duplicate native proof work; reuse of existing native
operation/cache/read APIs should be considered before any new machinery. No
operation-scope, authentication, charge or profile change is authorized by this
source inspection alone, and no new authentication exploit is established.

### Heterogeneous nonasset complete-path diagnostic

The ignored native diagnostic `diagnose_nonasset_complete_authentication_paths`
uses actual registrations of four passive OPAQUE environment shapes plus execution
and capture policies, each at0/64 unrelated asset registrations. It uses the
original100k profile, no injected headroom. Fictional interpreter/dependency
observations are passive shape/selection fixtures; no worker, interpreter or
dependency file executes and no reuse/execution authority follows.

Five rotated modes separate public calls without a supplied outer operation,
diagnostic inherited public cold/twice calls and context-only cold/twice calls.
Operations use the correct Store or Snapshot connection, and each snapshot is
opened after the history writes. Public return assembly and selection/inspection
are not replaced by context cost. Call intervals exclude equality assertions and
return destruction; return-drop and operation begin/finish-and-drop intervals are
retained separately. Instrumented cycles include assertions/instrumentation but
exclude fixture writes and Store/Snapshot opening. An absent observed outer meter
is **null**, not zero work or a measurement that every internal operation is absent.

Release diagnostic **1 PASS** gives **12 cases /240 samples /336 calls**, including
48 public calls without a supplied outer operation. Payloads/12 coherent backup
images and raw process stat/status/io counters are retained with the output.
Environment payload shapes and deterministic work observations are:

| Dependencies / ABI padding | Payload bytes /nodes | Context cold /warm second | Public inherited cold /warm second |
|---|---|---|---|
| 0 /8 | 493 /12 | 358 /1 | 1,026 /669 |
| 0 /1024 | 1,509 /12 | 358 /1 | 2,042 /1,685 |
| 8 /8 | 1,804 /52 | 358 /1 | 2,337 /1,980 |
| 32 /8 | 5,762 /172 | 358 /1 | 6,295 /5,938 |

The capture/execution policies have349/568 payload bytes and10/21 nodes, each
context cold/warm **348/1**, public inherited cold/warm **556/209** units. All work
observations match at0/64 histories. This exposes the distinction between native
proof loading and public owned-return cost; it does not calibrate the missing
byte/node charges or justify substituting the cheaper context path. Policy
duplicate content authentication describes a **cold** context proof; an inherited
warm cache can reuse it. Timing varies substantially even within these short runs,
so no latency improvement, history scaling or CPU weight is inferred. Four
rotated repetitions are not tails, an exhaustive byte/node matrix or broad
workload capacity evidence. Cache wire/rows and raw process counters are neither
allocator traffic, retained/peak heap, concurrent-memory nor physical-I/O bounds.

No-mutation controls cover Store/Snapshot connection change counts and the Store
header, not all database bytes. These are positive-path diagnostics, not new
corruption/deadline/refusal oracles. Receipt controls **16 PASS**, context **8 PASS
/2 ignored**, native **505 PASS /5 FAIL /15 ignored** retain the same five failure
names; formatting/Clippy/progress pass. The additional ignored case is opt-in,
not an additional availability refusal or passing default-suite oracle. The previous external/
journey campaign retains its unchanged production cut: the only existing-source
change here is a `cfg(test)` module inclusion. Source review
`ses_e7da8e843ffeocttPtuPOkJoq0` found no blocking diagnostic defect and challenged
these measurement/control limits. Source/log/actual-executable bindings, payloads,
backups and240 samples are retained in `target/lf-dx008-nonasset-paths-evidence-v1/`
and matching scope JSON. Next add reached public operation-scope/refusal
controls before choosing an existing-helper correction. Do not introduce new
uncalibrated charges or select a resource profile from this diagnostic.

### Public nonasset operation boundaries

Complete-path measurement exposed that standalone environment resolution and
policy inspection could perform native proofs without an operation. Reached
controls now demonstrate the missing boundary: both real public reads succeed
with effective zero work before the fix, and an expired Snapshot still returns a
valid policy status. Red source/tests/binary/log are preserved in
`target/lf-dx008-nonasset-operation-before-v2/`. Inherited exact/short/expiry
controls already passed at that cut. Earlier red-v1 stopped before the zero-work
policy call; v2 explicitly executes and records both before its first assertion.

The correction uses existing native `Operation::begin/finish` around complete
`Store::resolve_environment` and `Snapshot::inspect_policy` calls. SDK code cannot
enforce this native in-process boundary; no new scheduler/cache/deadline mechanism
is needed. Environment starts from the writer call's current time. Standalone
policy inspection starts from the Snapshot's existing origin, after the original
ID and role validation. With an active parent, the existing helper inherits that
parent's budget/cache/deadline rather than resetting it or separately enforcing a
nested Snapshot clock. Original load/selection/owner/cut/provenance/status logic
remains unchanged, including `authorized:false`. No SQL, profile, charge or native
authentication shortcut was introduced.

This is deliberately a **public refusal-contract correction**, not merely
instrumentation: standalone budget/deadline refusals and inherited-stop precedence
over competing private errors can now occur. Existing policy syntax/role errors
retain their earlier priority. Wrapping may retain proof-cache ownership and
charge/copy a public owned return that an unmetered unique read previously moved;
no lower allocation, memory or wall-time claim is made. Fences and final checking
do not make phases or destructor cleanup interruptible.

Four controls pass: direct zero-work refusals and same-object recovery; inherited
environment/policy exact/one-short work and raw expiry refusal plus operation
finish/recovery; expired standalone Snapshot with early ID/role priorities and a
fresh Snapshot positive. Measured fixture exact/short work is **1,018/1,017** for
environment and **556/555** for policy, not selected weights or universal bounds.
Effective profile pointers are narrowed only inside the test, not authored as an
approved successor. Change/header assertions remain scoped. Review
`ses_e7da8e843ffeocttPtuPOkJoq0` found no blocking source defect and challenged
uncovered capture/genesis/other roles, competing owner/I/O corruption, profile
conflict and panic cleanup. Those are not newly covered by these four controls.

All240 paired heterogeneous samples retain observed outer work/cache accounting
and native return assertions. No-outer samples remain null observations of an
outer meter, not proof that internal operations are absent: these public calls
now create them. Nine unchanged journeys still produce six headroom passes and
three100k failures, no evidence errors. Full native is **509 PASS /5 FAIL /15
ignored**, affected external **97 PASS /5 FAIL across102**, with both failure-name
sets unchanged. Scope controls **4 PASS**, receipt **16 PASS**, context **12 PASS
/2 ignored**, public contracts **9 PASS**, release diagnostic **1 PASS**, formatting/
Clippy/progress pass. SOURCE's33 passing/3 ignored cases are included in the full
native run, not claimed as a separately rerun focused command. Original100k
availability and reached public preparation-refusal coverage remain unresolved.
Source, actual executable/log bindings, red evidence, paired nonasset dimensions
and nine public journeys are bound in `target/lf-dx008-nonasset-operation-evidence-v2/`
and matching scope JSON. The final manifest's explicit `source_snapshots` map
distinguishes final ledger/doc snapshots from preserved in-flight copies; the
partial manifest remains historical. The preceding diagnostic received independent reconciliation of13,780
inventory hashes,14 sources,62 executable/archive bindings,73 artifacts and
12 cases/240 samples/336 calls before these production edits. No allocation,
calibrated-weight, availability/profile/task approval follows. Next audit cold
policy proof-reuse alternatives while retaining independent provenance.

### Policy proof-reuse audit and default coverage

The cold policy path does authenticate content before registered-context proof,
but a generic cache seed/key normalization or dropping the first stage is not
justified by the observed meter difference. Inspection first discovers policy
kind, preserves genesis/other-role semantics and reports missing future-cut
policies; context reading has a different explicit cut refusal and operation-keyed
proof context. No new proof-cache authority, seeding helper or authentication
shortcut was added. In particular, the positive public role status remains
`authorized:false`, never a permit, and a warm context proof is not a cold cost.

Three new default tests strengthen the guarded native inspector without production
changes. Actual execution/capture/genesis registrations cover24 accepted-role
combinations and a missing policy. A genuine capture declaration is separately
corrupted at content digest, receipt digest and fact kind; fresh Snapshots reach
public refusal, repairs restore matched-but-unauthorized status in fresh readers.
Mutations use only the new live-owned fixture, retain constraints and failed
evidence, and resume no inactive owner. Assertions cover connection counters and
the Store header, not complete database immutability; source inspection supplies
the gate distinction where corruption cases share `CORRUPT_STORE`.

The third control passes an actual older cut to both native helpers while using
the same current database containing a later genuine capture registration:
inspection returns `POLICY_NOT_FOUND`, whereas context reading returns
`CONTEXT_NOT_AT_CUT`. This proves a private native-helper distinction, not a
reconstruction of a public Snapshot. All **7 scope controls PASS** (four previous,
three added); full native **512 PASS /5 FAIL /15 ignored**, same five failure names.
Context's15 passing/2 ignored, receipt's16 passing and SOURCE's33 passing/3 ignored
cases are included within that full run, not separate focused campaigns. Formatting,
Clippy and progress pass. Source review `ses_e7da8e843ffeocttPtuPOkJoq0` found no
blocking defect and qualified that the public missing-ID assertion checks status
only, not echoed fields or `authorized:false`; the private old-cut missing control
does assert false authority. No new external campaign is claimed for this test-only contribution. Compile-approval
policy branches, competing owner/I/O/profile errors and panic cleanup are not all
newly covered by this role/corruption matrix. Source snapshots, focused/full native
executables and logs are bound in `target/lf-dx008-policy-proof-evidence-v1/` and
matching scope JSON; external/journey evidence retains the preceding operation
production cut. No capacity/profile/task approval follows.

Source audit also found `Snapshot::summary` calls `sqlite::preflight` on each
report: it opens a fresh in-memory SQLite connection, observes version/source ID/
compile options and verifies the pinned build contract. That is a concrete next
attribution target, not proof of a timing bottleneck. Fresh observations on an
existing connection may be a simpler future alternative to caching validation
results, but require measurement and boundary review first. No build observation,
validation result, user data or authorization was cached, and no build/profile
pin or work charge was changed by this audit.

Final operation-cut reconciliation by `ses_e7da8e843ffeocttPtuPOkJoq0` matched all15
selected final sources,11 logs/63 executable archives, baseline-red bindings,
240 paired samples/336 calls and nine journey sets. Of13,786 inventoried live
files,13,784 still matched; only two mutable loop-harness files drifted, so the
captured unstaged digest was historical rather than a current-live match. HEAD,
index/staged digest, profiles/50 pins/88 task rows matched. Nonasset artifact
inventories were **73 before /49 after** (after lacked24 backup WAL/SHM sidecars),
not73 both; every listed artifact matched. Red-v1 has a retained log, not a separate
source/binary archive. These corrections do not change the native509/5/15 and
external97/5 blockers or confer profile/task approval.

### Fresh build reports on the native connection

Opt-in thread-local attribution around actual `sqlite::preflight` calls records
attempted reports, successful temporary connection opens, complete observations,
successful pin checks and elapsed spans including any owned connection drop.
Unarmed probes retain no state. Public call intervals exclude probe result
serialization, while instrumented lifecycle totals include measurement overhead.
This is not a complete connection observer, allocator or isolated CPU profiler.

The instrumented before cut retains source/tests/binaries/logs and336 calls in
`target/lf-dx008-build-report-before-v1/`. All64 sampled public-policy calls each
opened one temporary connection and freshly observed/verified the pinned build;
other environment/context calls made none in their observed intervals. Before
preflight intervals occupied sampled per-call medians around21–23%, not a general
cost or timing-tail bound. Snapshot/Store opening and fixture writes are outside
these intervals.

The correction factors the existing version/source-ID/compile-options queries and
unchanged `verify_build` call into one private observer. Public standalone
`sqlite::preflight` still opens its independent in-memory connection **before
operational WAL admission**. A crate-private borrowed-connection entry point runs
the same fresh observer; `Snapshot::summary` now uses it for the engine report.
No validation/build result, user data or authorization is cached. Build pins and
wire fields are unchanged; there is no new writer, SQL authority, FFI or unsafe
exception. Native connection hooks are trusted-controller state, not an
untrusted-SDK extension surface.

Across336 paired calls,64 fresh verified reports remain and64 temporary report
connections become0. Existing operation callbacks now see report SQL on the
metadata connection: inherited public policy calls charge **+115 actual SQL
units per call**, including warm calls; no offset, skipped check or profile lift
is used. Other observed environment/context work and retained-cache fields match.
Without an active operation, merely reusing a connection does not invent a meter
or deadline; standalone summary coverage remains a separate gap.

This is **not a demonstrated performance improvement**. The instrumented public
call medians in these noisy runs were execution-policy **142.56→154.51 µs** and
capture-policy **130.45→143.66 µs** (32 calls per type per cut). Build-report
medians were **31.43→27.80 µs** and **30.54→30.70 µs**, respectively. Meter callbacks,
probe overhead and uncontrolled OS/CPU warmth prevent isolated attribution or a
general regression/benefit claim. Removing temporary connections and charging
previously unobserved SQL must not be mislabeled as lower heap, calibrated CPU or
capacity qualification.

Two probe controls pass: opt-in lifetime/counting and repeated fresh borrowed
observation, actual query denial on that connection, cleanup and recovery with
unchanged pinned wire identity. Public policy query denial specifically targets
`sqlite_version` on the Snapshot connection, refuses raw `STORAGE_IO`, and restores
fresh verified matched/false-authority output on the same Snapshot. Scope cohort
**8 PASS**, exact linked-engine integration **2 PASS**. Existing initial preflight
and altered-build refusal gates remain. Query denial is not a borrowed-path pin
mismatch test; shared-verifier negatives provide complementary narrower coverage.
Source review `ses_e7da8e843ffeocttPtuPOkJoq0` found no blocking defect and retained
the trusted-native-controller and measurement qualifications above.

Full native **515 PASS /5 FAIL /15 ignored**, context **16 PASS /2 ignored**, receipt
**16 PASS**, engine contracts **2 PASS**, probe **2 PASS**, scope **8 PASS**, public
contracts **9 PASS**, release diagnostic **1 PASS**; formatting/Clippy/progress pass.
SOURCE's33 passing/3 ignored cases are included in full native, not a separately
rerun focused command. Affected external **97 PASS /5 FAIL across102** retains the
same failure-name set, as does native. The nine unchanged journeys remain six
headroom passes /three100k failures, no evidence errors, with original mismatch
and public preparation-refusal oracles still unreached. Source, baseline/final
executables/logs, paired nonasset dimensions and public journeys are bound in
`target/lf-dx008-build-report-evidence-v1/` and matching scope JSON. No new mutation,
profile, allocation or task approval is claimed. Next audit standalone summary
operation/logical-return coverage and the
complete-path metering overhead, retaining the new charges rather than tuning
them away.

The preceding policy-proof cut reconciled all15 selected sources,5 logs/60
executable/archive bindings and native512/5/15 with the same failures. Only two
mutable harness files drifted among13,791 inventoried paths; its captured unstaged
digest therefore remained historical, while HEAD/index/staged, profiles/50 pins/
88 task rows matched. This does not imply live source equality after report edits.

### Public summary admission versus authenticated native fields

Audit found that adding a public-summary cap blindly would constrain native
proofs using summary only for prerequisites. Independent read-only review classified
20 production calls across18 files as field-only consumers, including completeness
(which transfers only workspace/incarnation into its own output). Whole-summary
inspect wrappers, qualification examples and cross-crate public callers remain on
the public API; no public field-getter API was added merely to migrate them.

`Snapshot::summary_fields` is private and byte-equivalent to the previous summary
body after removing only engine presentation. Projection length/digest/shape,
header identity, counters, cut generation, accepted head and genesis checks all
remain fresh. It returns reader-owned authenticated fields, not permission or a
cached validation result. The20 callers keep their own existing proof and return
checks. This does not invent operations for previously unwrapped plan-context,
source-map or completion inspectors; those remain explicit follow-up gaps.

Public `summary` now uses existing begin/finish (Snapshot origin when standalone,
parent budget/deadline when nested), constructs a **fresh pinned** engine report
on the existing connection, and admits the complete logical data response under
metadata/document and query-byte bounds. Public policy inspection uses native
fields rather than a discarded full summary and admits its own actual small
reply, retaining early policy ID/role errors. This intentionally corrects public
work/deadline/response refusal contracts; it changes neither authoring profiles
nor native authorization/publication semantics. Actual public engine reports
still verify every time, and initial pre-WAL preflight is unchanged. No build or
validation result is cached.

Five new red controls failed on actual before source/binary, retained in
`target/lf-dx008-summary-boundary-before-v1/`: zero-work/expired standalone summary
and one-short query output returned success, while inherited one-short summary
returned raw `STORAGE_IO` rather than latched `RESOURCE_LIMIT`. Each red test stops
at its first assertion; later metadata/policy/latched-stop assertions are not
claimed reached at that cut. Green scope cohort **13 PASS** includes zero/exact/
short/recovery, shifted Snapshot deadline, raw inherited refusal/latched-stop,
actual report pin/error recovery and separation of a small policy reply from an
unreturnable full summary. Fixture summary data bytes are **1,880**, versus stored
view **408**: exact succeeds,1,879 refuses for both query and metadata output caps.
Measured fixture work **279/278** is exact/short testimony, not a selected weight
or universal ceiling. These are native data bounds, not a CLI-envelope or
pre-allocation bound. Response canonicalization/destruction is not interruptible.

The prior build-query denial/recovery control was moved from policy inspection
(which no longer constructs an engine report) to actual public summary, retaining
fresh engine pin/wire assertions. Store CLI's genesis/reopen case now explicitly
requires the three-field pinned engine object; its full suite **24 PASS**, with
command observations retained. This is strict coverage for that public case, not
an assertion that every observation-adapter call independently checks engine.

The release diagnostic now has a sixth, standalone public-summary mode: **12
cases /288 samples /384 calls**. The prior240 samples are matched by mode and
repetition, not rotated position. Policy inspection's64 discarded engine reports
become0; the48 added **actual public summary reports** each freshly observe and
verify the engine, without temporary report connections. Active policy calls omit
115 units of actual report SQL that no longer executes; there is no compensating
weight subtraction. Other observed work/cache fields and native return assertions
match. Public policy call medians in these noisy samples were execution
**154.51→97.42 µs**, capture **143.66→101.62 µs**; mode order changed and OS/CPU
warmth is uncontrolled, so these are not CPU/allocation/performance qualification.
Null observed outer work is not zero work or absence of an internal operation.

Independent source review `ses_e7da8e843ffeocttPtuPOkJoq0` verified all22 before
snapshots, the byte-equivalent field body and all20 migrations, finding no blocking
defect. It challenged untested per-caller cap separation beyond policy, projection
corruption, nested-clock and non-byte structural-return matrices. Full native
**520 PASS /5 FAIL /15 ignored**, scope **13 PASS**, context **21 PASS /2 ignored**,
receipt **16 PASS**, release diagnostic **1 PASS**, store CLI **24 PASS**, public
contracts **9 PASS**, formatting/Clippy/progress pass. SOURCE33/3 ignored, probe2
and engine contracts2 are also included in full native, not separately rerun
focused campaigns. Affected external **97 PASS /5 FAIL across102** and native
retain identical failure-name sets. Nine journeys still give six headroom passes /
three100k failures without evidence errors; original negative-oracle and profile
blockers remain. Source/binary/log/observation/dimension/journey bindings are in
`target/lf-dx008-summary-boundary-evidence-v1/` and matching scope JSON. No task,
profile, allocation or hard-memory approval follows; next audit the named remaining
outside-operation and non-byte return boundaries.

### Passive Snapshot reader scopes and non-byte output gates

The next audit distinguished full public scopes from inner proof scopes.
`inspect_plan_context` and `inspect_source_map` previously created no operation;
Snapshot completion already invoked an operation inside `task_completions::read`,
but left its prefix, cut checks/owned return and Snapshot-origin deadline outside
that inner scope. Missing completion returned before entering the inner proof.
Store completion similarly has an inner proof scope, not a complete prefix/return
scope; owner plan review also opens another Snapshot connection. Those latter
aggregate gaps are not changed by this correction.

Three public Snapshot methods now use existing begin/finish with Snapshot origin
or the inherited parent. Plan validation and completion-intent validation keep
their earlier priority. All extracted proof bodies remain unchanged; source-map
final response now honors both metadata and query bytes rather than overriding
metadata bytes with query bytes, and present completion values retain response
admission. Missing completion stays `None`, not a fabricated JSON null. Nested
source-map/completion operations inherit budget/cache/deadline rather than reset
them. More scoped cache retention may require charged owned copies; no allocation
or speed benefit is asserted. No new scheduler, authority, cross-connection meter
bridge, profile, pin, work weight or validation cache is introduced.

Controls reuse the existing hash-verified completed authorization-history fixture,
copy its seven files with private modes and use **Snapshots only**: no Store open,
inactive-owner activation, worker execution, writes, terminal append or publication.
Actual stored plan/environment/map/completion records supply the inputs. The
retained red-v2 source/binary/log in `target/lf-dx008-passive-readers-before-v2/`
shows plan/map zero-work success, all three expired Snapshot successes and raw
Plan one-short `STORAGE_IO`. Existing completed receipt already refuses zero via
its inner operation; a missing valid completion returns `Ok(None)` at zero before
the fix. Collected calls are recorded before assertions, but each red test still
stops at its first assertion. Earlier red-v1 remains retained.

Three green controls pass for raw zero/refusal/recovery, shifted origin plus early
syntax priorities, and inherited exact/short native work on all three readers.
Fixture exact/short measurements are **Plan4,162/4,161; Map3,340/3,339;
completion11,543/11,542**, not universal or approved profile bounds. Wide missing
completion still returns `None`; plan/source-map diagnostics retain false
authorization and completion equals the immutable stored receipt. Fourteen named
table images and connection change counts match; whole-database/filesystem byte
immutability is not claimed. Source review `ses_e7da8e843ffeocttPtuPOkJoq0` found no
blocking defect and verified the extracted bodies and unchanged fixture hashes.

A separate summary control computes actual logical shape **68 nodes/depth3**
versus stored view **10/depth1**, narrows only effective structural fields and
proves exact admission/one-short refusal after a fresh engine-verification marker.
Original100k work remains unchanged to isolate these output gates. This is not an
authored successor profile or pure-work capacity witness under coupled limits.
The structural control **1 PASS** does not supply general non-byte coverage for
every migrated/reader response. Dedicated source-map/completion response-size,
mid-call expiry, nested-clock conflict, warm-cache and projection-corruption
matrices are not newly established; canonicalization/destruction is not
interruptible or pre-allocation admission.

Full native **524 PASS /5 FAIL /15 ignored** retains the same five failure names;
SOURCE **36 PASS /3 ignored**, context **22 PASS /2 ignored**, reader controls
**3 PASS**, structural **1 PASS**, public contracts **9 PASS**, formatting/Clippy/
progress pass. Receipt16, probe2 and engine contracts2 also pass in full native;
those are not separately rerun focused commands here. The original affected
cohort remains **97 PASS /5 FAIL across102** with unchanged names; nine journeys
still give six headroom passes /three100k failures, no evidence errors.

The newly run plan/source/runtime/trusted-builder cohort is **154 PASS /2 FAIL
across156**. One declared-noncallable test fails during builder setup with
`SUPERVISOR_IO`, before its intended worker oracle. The malformed terminal-receipt
padding subcase expects `RESOURCE_LIMIT` but receives `CORRUPT_STORE`. Serial
focused repetition is **1 PASS /1 FAIL**: setup succeeds and reaches the
noncallable oracle, while padding mismatch reproduces. The broader failure is
retained; one repeat does not establish supervisor stability or a cause. Neither
newly observed failure is silently classified as pre-existing or introduced by
this cut without a source-bound comparison.

The reproducible padding path calls **Store** completion replay, not the corrected
Snapshot API. Store's public prefix/return boundary remains outside the private
completion proof scope; its source was not changed in this correction. Private
history authentication intentionally does not substitute public presentation
caps. Next triage that public size/error boundary before changing it, retaining
private proof checks, original limits and the cross-connection owner-review gap.
Native exact/short helper results do not replace either broader integration
failure. Logs, actual binaries, immutable fixture bindings, focused observations
and journey artifacts are bound in `target/lf-dx008-passive-readers-evidence-v1/`
and matching scope JSON. No task/profile or broader native qualification follows.
Prior summary-cut reconciliation matched all38 selected sources,13 logs/63
executable archives,22-source red evidence,20 migrations,288 samples/384 calls and
nine journey sets; only two mutable harness files drifted among13,803 inventoried
paths. Its native520/5/15, external97/5 and store24 passes retain that earlier cut,
not a new availability/profile/task approval.

### Store completion public scope and corrected attribution

The next fresh-owned controls compile and run against the retained Snapshot cut.
The before source, native executable, task-context executable and logs are copied
under `target/lf-dx008-store-completion-before-v1/`. Both red controls fail with
raw `STORAGE_IO` where an inherited budget requires `RESOURCE_LIMIT`; assertion
termination means these are not complete downstream-gate witnesses.

Store completion now wraps its existing owner/stamp validation, command validation,
history lookup, request-digest check and owned return in the existing operation.
No new metering machinery is introduced. A scalar SQL length query enforces the
public query-byte limit before exporting/authenticating the receipt, and existing
response admission checks logical bytes/nodes/depth before owned transfer. Missing
completion remains `None`; the private completion reader is unchanged and still
uses historical metadata limits rather than public query caps. Additional SQL is
actual charged work, not an offset or profile adjustment.

Three focused controls pass. Two read command shape through a Snapshot of a
hash-verified inactive history copy, drop that reader, and initialize a different
fresh empty owned workspace. They never activate the copied owner, execute workers
or use unresolved references as permission. Raw one-unit/zero/one-short refusal,
exact missing-query **49/48** work and recovery to `None` pass with fourteen table
images and connection changes unchanged after setup. This threshold is cut-specific.
The third uses a connection-local TEMP projection shadow with an unauthenticated
65,537-byte body: public query exact admission reaches `CORRUPT_STORE`, one-short
refuses `RESOURCE_LIMIT`, and private read still reaches corruption under the
short public query cap. This is gate-order evidence, not successful history proof,
real replay or whole-database immutability.

**Corrected attribution:** the unchanged real-worker padding oracle still fails
with `CORRUPT_STORE`, even after adding the public getter guard. The runtime example
opens Store before calling that getter. `Store::open` calls
`runtime_admissions::ensure_free`, which privately authenticates the latest task
completion before owner generation acquisition. An added unknown `padding` field
violates that private exact-field proof under the metadata budget; its 70,000 bytes
exceed the public query cap but not the metadata cap. Thus the earlier getter-only
explanation was incomplete. Do not weaken open-time capacity authentication or
impose public presentation caps on private history to force this oracle to pass.
The failed focused worker log/observations are retained. A later test-contract
reconciliation must distinguish private open-time corruption from already-open
public size admission, and add genuine authenticated public-boundary positives;
the TEMP shadow does not replace those positives.

Independent source review `ses_e7d14c441ffesYm3GwfyS1Z0oq` found no blocking getter
defect, verified private proof preservation and challenged the earlier worker
attribution. It notes that longer operation lifetime retains memoized receipts,
potentially requiring an existing charged full-body clone at owned return. Normal
response admission also creates a temporary canonical buffer; neither change is
an allocation-free or proportional native-work claim. Successful populated Store
replay, getter-specific deadlines and response-return budget effects need direct
controls. TEMP private corruption occurs at missing fact linkage, before body
authentication; it proves separation of the early public cap, not unchanged deep
authentication in that test.

Native, affected and broader integration are in flight. Nine journeys retain six
headroom passes /three original100k failures, with no evidence errors.
Formatting/Clippy/progress and public contracts9 pass at this edit cut; progress is only
structural verification. Earlier native524/5 and affected97/5 evidence retains its
source cut. No original100k availability, CPU/allocation/memory profile, full task
exit or release approval follows from these focused controls.

The initial native/affected/broader runs exceeded the accidentally supplied120s
command timeout; their v1 logs remain interrupted evidence, not complete suite
results. Longer600s v2 reruns use the same unchanged production/test cut. Focused
SOURCE is **39 PASS /3 ignored**. Four unchanged real-worker cases give **3 PASS /
1 FAIL**: scalar and terminal source/interpreter-free exact replay both succeed,
noncallable setup/worker succeeds on this repetition, and padding still fails.
These successful populated replays close neither direct response-return
exact/short/expiry controls nor supervisor stability. Their observations are
retained in `target/lf-dx008-store-completion-replay-observations-v1.json`.

`tools/tests/test_completion_boundaries.py` adds a separate unchanged-contract
paired test, composing rather than inheriting the existing fresh worker harness.
It does **not** change the earlier failing padding test. On one actual completed
receipt it proves positive Snapshot equality, then injects digest-consistent
70,000-character unknown padding whose total body exceeds query bytes but fits
metadata bytes. Snapshot inspection returns `RESOURCE_LIMIT`; Store reopen/replay
returns `CORRUPT_STORE` before the getter. Four logical tables (header, facts,
completions, admissions) and removed execution markers remain unchanged across
both refusals. Finally restoring the original receipt/fact permits exact replay
without interpreter import/task reexecution. This **1 PASS** observation records
the two distinct contracts and recovery, not public getter exact/short/expiry or
whole-database immutability. v1/v2 exploratory logs remain; v3 log/observation labels
identify the actual composed test. Independent follow-up review found no blocking
scoped defect and confirmed its limited gate/mutation/execution claims; subprocess
observations alone do not independently attest table/marker assertions.

Longer native v2 completes **527 PASS /5 FAIL /15 ignored** (three added controls),
and affected v2 **97 PASS /5 FAIL across102**; both retain exactly the preceding
failure names. The separate paired Python control adds one focused pass, not a
silent alteration of those cohorts. Broader v2 completes **154 PASS /2 FAIL
across156**: padding mismatch plus `SUPERVISOR_IO` during decorated-runtime builder
setup in `test_decorated_worker_owner_death_before_permission_never_imports_source`.
This differs from the preceding cut's noncallable setup failure; it is not the same
failure-name set or evidence of a known cause. Intended permission/owner-death
oracle is unreached in that broad case. Isolated repetition of these two cases is
**1 PASS /1 FAIL**: owner-death case reaches/passes its assertions once, padding
still mismatches. No stability or pre-existing/regression attribution follows.

Final selected sources, completed logs, executable archives, interrupted v1 logs,
real-worker observations, fixture hashes, nine journey artifacts and protected
mixed-tree scope are bound in `target/lf-dx008-store-completion-evidence-v1/` and
`target/lf-dx008-store-completion-scope-v1.json`. No pending command remains after
these completed campaigns. The five native/five affected failures and original
padding mismatch remain blockers, not replaced by the new paired PASS. Next add
authenticated populated Store-getter exact/short return and inherited-deadline
controls, keeping private open-time metadata proofs and actual copy charges.

Final independent reconciliation verified45 selected source/archive pairs,24 logs,
nine executable captures, six observation files, seven immutable fixture files
and214 journey artifacts. Only two mutable harness files drifted among13,821
inventory entries. It caught an evidence bug: a later rebuild at the red executable
path had been associated with that earlier run. The manifest now binds red to its
actual before-v1 archived binary (`9a43f585c492fc3486e524a28b4eaca75ffb31730af1ba630bc8fca3a2e610e0`).
The two-test controls-v1 runtime binary was not archived before adding test3;
its later same-path capture is explicitly not a runtime binding. No blanket claim
that all64 listed entries identify their runtime executable remains. Both archives
and all logs are preserved. Journey database rows were not independently
reinspected in this review; file/measurement bindings remain narrower evidence.

### Populated Store-getter controls — test-only validation

The existing fresh dependency fixture now has one explicit test-only branch after
its first authenticated task completion. All previous callers pass false and keep
their entire existing assertions, budgets and journeys. The new caller initializes
and owns a fresh workspace with native synthetic process/exit testimony, runs no
worker and opens no retained inactive owner. Its purpose is a populated getter,
not completing the whole multi-task fixture: remaining synthetic workflow/SOURCE
siblings are left inactive and never reopened. No new core machinery or copied
large setup is introduced.

The new child control measures actual immutable receipt/stored length **4,137
bytes**; effective query4137 admits exact receipt and4136 refuses at public scalar
preflight. It then measures the complete cold getter under original100k work at
**19,214 units** and proves raw zero/19,213 refusal, exact19,214 success, inherited
native-phase expiry and fresh-operation recovery. Test-only allowance consumption
uses existing charges, not a new profile or discount. Expiry occurs through the
existing nested native checkpoint hook, not a within-phase interruption guarantee.
Header/state equality and connection change counts remain unchanged; no all-table
or filesystem immutability claim is made. Byte-short evidence reaches preflight,
not a distinct late structural gate. The charged memoized owned return remains
inside the measured full call; this is not allocator/copy-traffic measurement.

Focused **1 PASS** source/log/executable was archived immediately before any later
native build in `target/lf-dx008-populated-completion-focused-v1/`. Independent review
`ses_e7d14c441ffesYm3GwfyS1Z0oq` found no blocking scoped defect and reconstructed
the exact prior fixture source by reversing only the stated additions: existing
assertions are unchanged (seven invocation expressions across six caller functions
keep false). It also verified correction of the preceding red association and
explicit controls-v1 runtime-binding limitation. Full native completes **528 PASS /
5 FAIL /15 ignored**, with exactly the same failure names; formatting/Clippy/
progress pass. Progress is structural validation only. Production is unchanged
from the preceding completed Store cut, so its102-case affected and156-case broader
results and nine journeys retain their explicit prior test/source scope rather
than being silently relabeled as newly rerun. Five native/five affected failures,
padding mismatch and variable setup SUPERVISOR_IO remain blockers. No profile,
complete-workflow, task or release approval follows from this new control.

Final selected-source, immediate focused binary/log, completed full-native
executable archives, protected inputs and mixed-tree scope are bound in
`target/lf-dx008-populated-completion-evidence-v1/` and its matching scope JSON.
Earlier corrected Store evidence remains linked, not overwritten or relabeled.

The next aggregate audit is owner plan review: it reads writer-prefix/postfix SQL
but opens a separate Snapshot connection for the substantive inspection. A simple
outer operation alone cannot supply shared remaining work/deadline/cache across
those connections. Copying remaining counters into a profile or charging the
parent afterward would not provide admission-before-work or continuous inherited
expiry. Before adding any cross-connection state bridge, investigate eliminating
the extra connection through existing authenticated borrowed readers while
preserving fresh header/schema/cut proofs, passive diagnostics and post-owner
rechecks. No such refactor or new machinery is implemented by these test controls.

### Borrowed owner plan-review scope — corrected validation cut

Two fresh-owned red controls confirm the aggregate gap. A one-unit writer parent
returns raw `STORAGE_IO`; a valid plan shape bound to a new empty workspace reaches
`DEFINITION_NOT_FOUND` despite only **9 prefix SQL units +1** remaining, because
the separate Snapshot inspection receives independent work. Copied inactive
history supplies only plan/environment shape through Snapshot, never owner
activation, worker execution or admission. Missing references confer no authority.
Red tests stop at their first failing assertion; actual source/log/binary were
archived immediately in `target/lf-dx008-owner-review-before-v1/`.

Owner review now uses the existing writer connection and one complete operation.
A private borrowed `ContextInspection` holds references to connection/root/profile/
authenticated header/cut; it does not open a connection, schedule, write or bridge
meter state. Snapshot summary/plan/map APIs delegate to the same existing proof
bodies. Public Snapshot origins and nested source-map operation checks remain;
their measured Plan4162/Map3340/completion11543 work thresholds are unchanged.

The owner path keeps root/filesystem/database-file checks, fresh profile-bound
header, fresh actual pinned-engine observation on the existing connection,
schema/header validation and captured cut. Store already holds its content/owner
guards and defensive connection; it does not reconfigure/open another connection.
Old Snapshot opening used a temporary cut-capture transaction then committed,
not a persistent transaction across inspection. Existing context/map/policy proof
bodies and post-owner/stamp/cut rechecks remain, and the report stays BLOCKED with
no execution permission. Fresh validation SQL is now real inherited work; no
discount or profile lift is introduced. Native phases/filesystem operations remain
cooperative, not preemptible or fully proportionally accounted.

Focused **3 PASS** reaches raw prefix refusal, bounded child work, full missing-
definition exact/short **3,238/3,237**, zero and already-expired-parent refusal with
fresh recovery. This is not a fully joined direct success or mid-call interruption
matrix. Fourteen table images/counters match, not complete database/WAL/filesystem
bytes. All **26 public plan-context tests** pass, including actual owner diagnostics;
Snapshot reader3 and summary controls pass separately. Immediate focused archive
`target/lf-dx008-owner-review-focused-v1/` retains actual executable binding before
later builds. Initial private-visibility compilation failure and Clippy redundant-
borrow failure remain in their logs; fixed Clippy-v2 passes.

Full native, affected102, broader156 and nine-journey campaigns plus independent
source review are in flight. Earlier populated-cut final reconciliation matched
47 sources/six logs/59 native executable archives and focused bindings; only two
mutable harness files drifted among13,827 entries. Its native528/5/15 and earlier
external/journey evidence retain their source cuts, not new availability/profile
approval. Original failures, padding mismatch and variable supervisor setup remain
open; no task/release completion follows.

Independent code review `ses_e7cfd1852ffezATBfowKMOvtEU` found no blocking scoped
defect under supported single-owner/content-guard discipline, and verified moved
proof bodies, retained schema/provenance/engine/cut checks and inherited nested
operations. **Opening equivalence is narrower than a fresh connection:** this
path does not repeat `Root::sqlite_path()` directory-identity reopening or SQLite
NOFOLLOW opening, and current directory-entry validation does not identify the
already-open database inode. Initial Store opening retains those checks. Do not
claim fresh connection-to-path/inode authentication or concurrent-replacement
qualification; explicitly revisit the cheap directory-identity check before
closing that aspect of the audit. Operation failure also intentionally overrides
earlier stale-owner/shape/storage errors when inherited work/deadline is exhausted.
Direct controls stop at missing definition, not populated review exact/short or
mid-call interruption. Empty trailing Snapshot impl is a nonblocking cleanup.

That path caveat was then tested rather than accepted as a proof-equivalence
claim: changing only the fresh workspace root mode0700→0755 made borrowed review
reach `DEFINITION_NOT_FOUND`, whereas fresh directory opening requires
`UNSAFE_WORKSPACE_PATH`. The mode is restored before the red assertion, and actual
source/log/executable are in `target/lf-dx008-owner-review-directory-before-v1/`.
The fix restores `Root::sqlite_path()` component reopening and held-root identity
comparison, plus explicit verification that the currently named content-guard file
is the held lock. It does not open/configure another SQLite connection or create
an independent allowance. The empty Snapshot impl is removed.

Focused-v5 **5 PASS** includes root-mode refusal/recovery and a separate deliberate
fresh-fixture retention-lock identity fault. The actual held lock is renamed and
preserved; only a newly created empty replacement is removed, and the held file
is restored before assertions. No retained user lock/workspace is changed. Query
**3,238/3,237**, parent work/expiry, fourteen-table images and change counters still
pass. `target/lf-dx008-owner-review-directory-focused-v1/` captures actual executable
immediately. No fresh SQLite VFS NOFOLLOW-open, connection-to-database-inode or
concurrent-replacement guarantee is newly established; initial Store opening
retains VFS NOFOLLOW.

Before this follow-up, completed native-v1 is **531 PASS /5 FAIL /15 ignored** and
affected-v1 **97 PASS /5 FAIL across102**, both same preceding failure names; their
pre-directory source scope is retained, not relabeled as validating the fix.
Native-v1 executables were captured immediately before subsequent builds under
`target/lf-dx008-owner-review-prepath-native-v1/`. Nine pre-path journeys retain six
headroom passes/three original100k failures without evidence errors. Post-fix
native-v2 and follow-up review are running; Clippy-v4 and format-v2 pass. Remaining
external campaigns will be rerun at the fixed cut after the earlier broader run
finishes, avoiding concurrent replacement of runtime binaries mid-campaign.

Follow-up review found no blocking scoped defect, confirmed the directory-mode
gate and otherwise-valid replacement guard reaching actual held/named identity
comparison, and verified every listed source/log/binary hash in both archives.
Guard verification is pre-inspection, not a new post-inspection guard check;
fault restoration is not panic-safe if setup/review unexpectedly panics. Earlier
broader-v1 completes **154 PASS /2 FAIL across156**, now padding plus
`test_source_waits_for_both_native_permission_and_compile_grant` failing to reach
paused readiness with `SUPERVISOR_IO`. This is another changed supervisor failure
location, not a resolved/setup-cause diagnosis. Its post-campaign binaries were
captured before corrected-cut external rebuilds in
`target/lf-dx008-owner-review-prepath-external-v1/` (not per-call attestation).
Post-fix v2 affected/broader/nine journeys are now running, along with native-v2.

Corrected-cut campaigns now complete: native-v2 **533 PASS /5 FAIL /15 ignored**,
same five failure names; SOURCE **44 PASS /3 ignored**, context **22 PASS /2
ignored**, public plan **26 PASS**, paired receipt **1 PASS**, public contracts
**9 PASS**, format/Clippy/progress pass. Affected-v2 **97 PASS /5 FAIL across102**
retains exactly its earlier names. Nine corrected-cut journeys remain six
headroom passes /three original100k failures without evidence errors. Their
unchanged capture/restatement/source-free assertions are not profile approval.

Broader-v2 is **154 PASS /2 FAIL across156**: original padding mismatch and
`test_log_backpressure_is_bounded_while_waiting_for_proposal` expecting
`RESOURCE_LIMIT` but receiving `SUPERVISOR_IO`. Unlike earlier supervisor cases,
this assertion is the intended bounded-backpressure error check, not a builder
setup assertion; it must not be mislabeled as the same setup failure. Isolated
repetition is **1 PASS /1 FAIL**: backpressure passes once, padding still fails.
No cause, stability, pre-existing or regression classification is established.
All broad/isolated failures and observations remain retained.

`target/lf-dx008-owner-review-evidence-v1/` and matching scope JSON bind selected
source, separate original/pre-path/directory-red/focused/full-native archives,
completed logs, post-campaign external captures, observations and nine corrected
journey artifacts. Earlier rebuilt-path logs lacking actual runtime archives are
explicitly unbound rather than associated with a later binary. No command remains
pending after these campaigns; final reconciliation is separate from task exit.
Next re-measure the complete fresh-owner original predecessor/SOURCE rejection
path and remove only demonstrated redundant work, not safety charges. Original
candidate limits are compatibility oracles here, not approved universal ceilings.

Final independent reconciliation found no blocking source/evidence discrepancy:
**all13,838 listed mixed files matched at inspection**, not the two harness drifts
seen at earlier cuts. It matched50 selected sources,36 logs, observations, seven
fixture hashes, bound profiles and both59-path native executable archives, plus
protected HEAD/index/staged inputs. Independent immutable read-only inspection of
all nine journey databases confirmed SOURCE/workflow rows, counts, rejections and
unchanged hashes; six headroom/three100k outcomes and3REUSE/5EXECUTE remain scoped
as above. Empty pending means no commands, not qualification.

The next measurement must use actual **partition** selection rejection:
`reject_source_partition_selection`, not substitute the older writer-dimension
diagnostic's `reject_source_selection` missing-target route. That earlier synthetic
command/history cost is useful attribution only; it does not measure the current
fresh six-task predecessor declaration's initial deterministic refusal.

### Fresh public initial partition-refusal measurements and retention repair

`tools/diagnose_predecessor_refusal.py` reuses the existing prepared predecessor
fixture, observer and retention helpers but measures only the first deliberate
public run refusal. It preserves the original expected mismatch and durable
rejection assertions; it does not call the remainder of the unchanged twelve-
capture/restatement/source-free journey or claim its PASS. Observation IDs and
result labels explicitly identify this first-stage scope. All workspaces are
initialized fresh; retained pending inputs are never opened as Store or resumed.
Builder Python really executes authoring; no task workflow/admission executes.

Each v1/v2/v3 run has Python/YAML ×100k/150k/200k, six independently initialized
cases. Both100k cases preserve assertion failure: `RESOURCE_LIMIT` instead of
`PREDECESSOR_STATE_SET_MISMATCH`, facts22 and SOURCE at intended sequence10 with
no terminal/rejection. Four headroom cases pass only initial refusal assertions:
facts23, construction22, SOURCE terminal23, compact rejection
`refusal_stage=ORIGINAL_SOURCE_PARTITION_SELECTION`, expected mismatch and
`execution=NOT_STARTED`; no workflows/admissions/completions/materializations.
Read-only immutable inspection corroborates these states, not a write repair.
All cases retain failed/passing artifacts and original candidate profile hashes.
The work variants remain unapproved and still couple derived JSON-node bounds.

The v2 single samples are **263.63–333.99ms observer wall**, **60–110ms native
CPU**, **70–80ms waited-child CPU**, with100Hz CPU tick quantization. They cover
the complete public run call (capture/preparation/builder/refusal), not setup
imports/class builds or isolated writer/proof/copy/commit intervals. Raw RSS is
30–32MiB but may inherit the launcher floor: it is not native heap or summed
concurrent memory. OS I/O counters are not verified media traffic. No allocator,
p95, calibrated weights, performance improvement or profile selection follows.
v1/v2 source snapshots were preserved before metadata/cleanup refinements; no
before/after timing win is asserted. This work changes only tools/tests, not the
native production cut whose533/5 and external97/5/154/2 results retain their scopes.

Independent diagnostic review confirmed truthful partial-stage labels and actual
states, but found a genuine reused-helper preservation defect: detaching a
TemporaryDirectory finalizer does not stop its explicitly registered cleanup
callback from removing the existing path. An actual-directory regression test
reproduced **0 PASS /1 ERROR** (`FileNotFoundError` for the only failed input) in
`target/lf-dx008-refusal-retention-red-v1.log`. The six predecessor cases were not
affected because that fixture uses mkdtemp without the deleting callback; earlier
general preservation claims were nevertheless too broad.

The helper now detaches and removes only registered TemporaryDirectory callbacks
whose directory contains the failed case root; other cleanup order/resources
remain intact. Real-directory controls verify copy-failure and metadata-save
failure leave original input/result intact through repeated outer cleanup;
unrelated temporary directories/resources are cleaned, and successful capture
still removes its source after copying. New driver controls retain Resource and
missing-terminal failures, validate finite arguments at the named gate, preserve
partial-setup evidence and record profile hashes even if class build fails.
Combined observer/retention/driver controls **13 PASS**, not native qualification.
Latest v3 cases bind the corrected helper source; full nine original journeys
have finished rerunning and await reconciliation. Follow-up code review pending.
Arbitrary custom deletion callbacks are not covered by this selective known-
TemporaryDirectory preservation rule. Complete imported/interpreter/toolchain
closure remains separate from driver/observer self-hashes and binary captures.

Follow-up review accepted the known-owned TemporaryDirectory repair but noted that
filesystem resolution errors inside callback selection could skip unrelated
cleanup. A second real-directory red injects exactly that failure; it errors
before cleanup. The helper now retains resolved component containment where
available and falls back to normalized absolute component containment on
OSError/RuntimeError for the known fixture paths. This is not alias, symlink or
concurrent-path identity authentication. New control confirms the fault is
actually reached, original result/input remain, and unrelated directory/resource
cleanup still runs. Combined controls **14 PASS**; normal capture cleanup remains
tested. Containing temporary directories may include siblings; arbitrary/wrapped
deletion callbacks, external context-manager exits and cleanup callback success
are not covered by this rule. RuntimeError fallback is implemented, not separately
reached by this OSError control. Review found no blocker for these known paths.

Latest v4 first-stage cases preserve two100k failures/four headroom partial passes
with no evidence errors; actual v1/v2/v3 driver/helper sources remain archived
under their output directories before later refinements. Full nine original
journeys rerun with the final helper retain six headroom passes/three100k failures,
no evidence errors, including all unchanged restatement/capture/source-free and
reuse assertions. Their PASS is separate from first-stage-only diagnostics.
Broader source/evidence reconciliation is pending.

Final helper review found no new blocker for known-owned absolute fixture paths.
The final source cut and actual latest initial-stage artifacts are bound in
`target/lf-dx008-fresh-partition-refusal-evidence-v1/` and matching scope JSON.
Selected binding now includes native/fixture/SDK/Python/tool/schema inputs and the
actual prepared interpreter binary; each latest native environment record's
interpreter digest matches it. This broadens traceability beyond two self-hashes,
but does not qualify a complete stdlib/shared-library/toolchain closure or attest
each dynamic import. Earlier tool/helper source snapshots and both retention reds
remain unchanged. The native production files match the preceding owner-review
cut; native533/5 and external97/5/154/2 retain that source/test scope, not new reruns
under added diagnostic tests. Next obtain internal partition-writer attribution
in a fresh owner, rather than deleting charges or fitting arbitrary candidate
values based on these public-call CPU samples.

### LF-DX008 exit focus: envelope recommendation and failure disposition

The owner refocused this work on the actual LF-DX008 exit, not exhaustive engine
accounting. The bounded obligation list at that cut was in the then-current
ledger. The 2026-10-28 pre-exit-focus handoff is retained verbatim as private provenance (SHA-256
`c04ffd169d68ad87c70471957e171746ad4213b7dd9fd26153145ae3368124e8`), not as a
dependency of this account.

**Recommended task-scoped candidate envelope:** 200,000 work units and the existing
coupled200,000 JSON-node bound, retaining64KiB transaction batches, one worker,
1MiB metadata documents,128 query rows,64KiB query replies and other current
prepared-profile limits. Preserve the original100k/64KiB profiles byte-for-byte.
The demonstrated scope is six tasks over three days ×two tenants, initial
deterministic refusal, twelve captures across execution/restatement, source-free
inspection/replay, and eight reuse requests (three REUSE/five EXECUTE). Both150k
and200k positive journeys pass;200k also covers retained complete-path diagnostics
at111,498/129,896/133,824 metered units. This is a finite operating recommendation,
not automatic operator support/performance approval or a universal graph capacity.
Actual public-call samples are small and tick-quantized; hard heap/concurrent
memory, broad history scaling and full profile/release acceptance stay with their
existing later-task owners unless a consequential defect is demonstrated here.

The fresh native writer measurement now reproduces the actual six-task partition
declaration shape at original SOURCE cut10/construction22, with a fresh owner and
synthetic builder testimony. Successful writes consume107,288 units:36,280 before
body assembly,67,040 reservation/construction,3,926 append and42 projection/handoff.
100k refuses with no clone/terminal;67,040 is the current conservative ownership
copy policy, not67,040 CPU operations. Wall measurements include actual commit
after handoff, whose zero metered units do not mean zero physical cost. Do not
discount charges to fit100k; removing an actual clone may be a later measured
optimization, not a new LF-DX008 prerequisite if a finite envelope is selected.

**Malformed-receipt precedence is now explicit:** Store reopening privately
authenticates terminal history before the public getter. A digest-valid unknown
padding field below metadata1MiB is CORRUPT_STORE, even if over public query64KiB.
Snapshot/already-open public getter size admission remains RESOURCE_LIMIT; data
over the private metadata bound can also refuse RESOURCE_LIMIT before parsing.
The existing original padding test expected the public cap at the wrong earlier
gate. Its expectation is corrected to CORRUPT_STORE with unchanged digest-valid
mutation/no-import/no-generation-change assertions. The separate paired real-
worker test already demonstrates both errors and repaired exact replay without
reexecution. All old failing logs remain; no private exact-field, digest, owner,
output or reservation-release authentication is weakened by this test correction.

SUPERVISOR_IO remains a consequential unknown until broad-run cause is established.
Opt-in debug-only stage/kind/errno diagnosis emits no paths, requests, worker logs
or messages and does not change public error codes. One hypothesis to test is
concurrent mutable development-executable replacement during verification; it is
not a conclusion, and neither an isolated pass nor an unexplained changed oracle
will close the failure. Required source-bound qualification and independent exit
review remain before any actual task outcome is recorded.

#### Explicit candidate selection and bounded failure disposition (2026-10-28)

The recommendation is now represented by separate, still
`CANDIDATE_UNQUALIFIED` files:
`profiles/candidates/prepared-python-linux-dx008.json`
(`profile:sha256:6f13337f2d2bc167b9f6ccf7d160be0f0f0f6f3292a3b854feffc0b4bb2e154d`)
and `profiles/candidates/builder-linux-dx008.json`
(`profile:sha256:33dbb7549d3600f42e7f474cc9f22cf26cba6f1e043da257972eec91136541c1`).
Each differs from its own baseline only in parser work and the resulting identity;
the prepared/builder source-byte limits remain 1MiB/4096 respectively. A dedicated
identity/diff control checks that no approval, other limit or feature changes.
Native profile parsing in the positive controls validates the actual candidate;
this is not outer-meter injection. Preliminary independent review
`ses_e7c8e2b71ffeLWG8cvoy5Z0IO1` supported the selection/approval distinction,
not task completion or final exit approval.

The five former native failures were positive workload setup/proof failures at
an incidental envelope, not assertions requiring 100k support:

* dependency impact cardinality, eligible reuse preparation and mapped provenance
  now explicitly select the builder task candidate; all original exact/short,
  zero, corruption, cut and provenance assertions remain;
* accepted partition completeness selects the prepared task candidate and keeps
  complete-operation exact/short and response controls;
* proof-pressure eviction/reload/first-invalid-after-cap selects the builder task
  candidate. Its historical injected diagnostics remain on the original profile.
  A separate original-profile refusal control requires the owning operation to
  translate its latched `RESOURCE_LIMIT`; SQLite's raw internal `STORAGE_IO`
  callback interruption is not silently declared a correct public error.

Four former affected failures similarly select positive candidates: Python/YAML
predecessor groups, changed-membership accepted completeness, and combined
coordinate/selection reuse history. Their semantic/capture/restatement/source-free
and reuse assertions are unchanged. A separate original-100k predecessor control
requires `RESOURCE_LIMIT`, a pending SOURCE, no terminal and no task-side work.

The fifth affected failure needs a different disposition: the former
`test_native_preparation_refusal_terminalizes_only_unstarted_source_and_preserves_use`
used long names to happen to exhaust a particular budget. Retained runs show
100k refuses finalization of the first SOURCE after its completed workflow, 150k leaves a later
SOURCE pending, and 200k validly executes the second request. Name length does
not contractually require late preparation failure. The ordinary test is renamed
`test_original_profile_refuses_source_finalization_without_losing_completed_workflow`
and explicitly checks the reached first-request refusal. Fresh inspection
(`target/lf-dx008-reuse-low-envelope-state-v1.log` and retained workspace/observations)
shows one workflow and two completed tasks: this is SOURCE-finalization refusal,
**not** predecessor's pre-task refusal. The control preserves completion IDs,
bodies/digests/sequences, requires SOURCE_COMMAND_INCOMPLETE inspection and
SOURCE_RECOVERY_REQUIRED retry without new admissions/results or a rejection
terminal. Both original-profile controls pass in
`target/lf-dx008-original-profile-refusal-controls-v2.log`. **It does not prove the
old late-gate assertions.** Those prior failed logs and their source captures
remain, and reached native preparation controls still independently assert
durable unstarted rejection, replay, intent collision and subsequent use.
A genuine real-worker late resource-refusal witness remains resource-policy /
profile coverage (LF-T014/LF-T043), not a new partition-semantic exit requirement.
This explicit test-contract disposition must be challenged at final exit review;
neither a renamed test nor the synthetic native testimony counts as that public
late-gate witness.

The existing `record_graph_progress.py --workflow-reuse` required-case set still
names the stronger old test. That scope remains incomplete; it is not silently
substituted with this weaker/different gate or claimed PASS for LF-DX008.

The full isolated runtime cohort passed **156/156** in359.709s with debug
stage/errno tracing enabled; a subsequent backpressure repetition passed **60/60**
in97.971s without concurrent builds. See
`target/lf-dx008-supervisor-stage-isolated-v1.log` and
`target/lf-dx008-supervisor-backpressure-repeat-v1.log`, each with a matching
observations JSON. No SUPERVISOR_IO trace was reached: this narrows reproduction
conditions but does **not** identify or fix the original broad-run failure.
Mutable executable replacement remains a hypothesis, not established causation.
Source-bound qualification must use private stable executable inputs and retain
any recurrence rather than counting an isolated green as resolution.

A controlled filesystem-input experiment now demonstrates one causal route:
after `Popen` has successfully executed a privately copied builder, removing its
selected path produces `RF_SUPERVISOR_IO stage=selected-executable-metadata
kind=NotFound errno=Some(2)` and SUPERVISOR_IO. Stable before/after controls return
the intended RESOURCE_LIMIT. The source inputs, observed workspaces, executable
copies/digests and three outputs are retained in
`target/lf-dx008-supervisor-path-disappearance-v1/` and its matching log. This is
**controlled fault attribution, not historical causation**: the original campaign
had no stage/errno trace, so concurrent Cargo path replacement is not proven.
Private source-bound executable paths remove that particular verification input
race without weakening the native running-image/selected-path identity check.

The first explicit-candidate native campaign reached182 passing store tests and
one PROFILE_CONFLICT against the historical coverage fixture. It correctly
refused relabeling that store. A fresh successor fixture was instead generated
through the actual accepted-membership journey with the DX008 candidate at
`tests/fixtures/store/workflow-members-one-dx008-completeness-meter`; the old
fixture/profile remain unchanged. Generator v1 failed because shared registry
setup clobbered the requested profile; v2 fixes selection before initialization
and succeeds. The v1 log is retained but its original temporary source was
cleaned by the prior helper—no claim that the log reconstructs that workspace.
The generator now reuses existing retention on journey/copy failures; setup
retention remains outside that narrower claim. Candidate response-limit probes
also must use the candidate identity; independent scoped review caught that
remaining mismatch before final verification.

The completed candidate integration now has **541 native all-target tests PASS,
0 FAIL,16 ignored**, and **108 affected Python tests PASS**. Private-target Clippy
also passes. Logs are `target/lf-dx008-explicit-candidate-workspace-v2.log` and
`target/lf-dx008-explicit-candidate-affected-v2.log`. The refined writer was rerun
directly from an immediately copied executable:1 PASS, unchanged107,288-unit
success/99,760 consumed at100k refusal. `target/lf-dx008-partition-writer-final-evidence-v2/`
binds that executable, selected native sources and log; it is diagnostic evidence,
not a complete qualification closure.

The complete additional partition cohort exposed **78 PASS/8 FAIL** at the
initial selection cut (`target/lf-dx008-explicit-candidate-partition-integration-v1.log`).
Seven more positive workloads still used original100k: membership-sensitive
reuse, multitransition TIME invocation, future-fold real workers, required-window
Python/YAML/SDK workers, mapped thin-SDK parity, observed cumulative impact and
joined registered-target pin/selection/cycle/history. These now explicitly select
the same prepared task candidate; their semantic/refusal/replay assertions are
unchanged. This is completion of the required task cohort, not a neighboring audit.
The eighth failure is a stale exact header comparison: invocation2 versus current
invocation3 already removed the known time/window amendments but omitted activated
`partition-predecessors:1` and `workflow-members:1`. The comparison now requires
exactly those absent-old/present-new versions before comparing all remaining
fields; physical-schema equality and crossed-reader refusals remain. No historical
header/store/reader or receipt was changed or resealed. Full cohort verification
is pending before qualification; green native/affected subsets are not task exit.

The full additional cohort subsequently passed **86/86** in106.634s
(`target/lf-dx008-explicit-candidate-partition-integration-v2.log`). Clean task
qualification is now running from isolated checkpoint
`80c3b67e9e484707b397bde8e850326dab48657c` under
`target/lf-dx008-qualification-20261028`, using the existing future-calendar
qualification recorder plus planned predecessor/runtime/changed-tool supplement.
The ordinary snapshot helper refused safe POSIX colon-named historical inputs
before copying. Instead, the existing `input_scopes.capture` validator bound the
full product/verification/control union:14,041 files,1,735,712,667 bytes, with no
historical input moved/deleted/excluded. Main HEAD/index/staged diff remain
unchanged. The copy report at `target/lf-dx008-qualification-snapshot-v1.json`
binds actual checkout bytes; Git's normal text attributes normalize a few CSV
blobs without changing those checkout bytes. Prepared tools/caches and historical
raw archives were privately reflinked; the initial target was empty and Git status
clean. This is a qualification candidate, not completed qualification or approval.

The clean recorder's default SDK inventory-v1 is stale for the already-existing
lock/features and fails its first command. The retained publication-v4 inventory
has the exact same42 external package records/features as current source. New
`qualification/candidates/sdk-bundle/workspace-inventory-dx008-v5.json` is a
lock-only successor with parent SHA, current metadata/lock hashes, unchanged
package/advisory observations and `advisory_clearance_renewed:false`. Existing
checker revalidates actual archives/extracted source/build scripts/licenses offline.
Both main and actual frozen-source/private-cache checks pass; the latter binds
inventory SHA `99eeecb72c1033bb54f7d4e1a7b500035561ade0b1e2e65a0ad444952fcb61a5`
in private `target/lf-dx008-task-supplement-v1/dependency-check.json`. No pin or
source package changed. Independent review accepts joining this separately bound
verification-input correction without pretending the primary helper passed.

That is not the only primary failure: row17 selection has15 PASS/2 FAIL. The
`plan-records-work` and `plan-resolution-controls` fixed-input probes received
`INVALID_RECORD` because their test callers passed `WORKFLOW_INTENDED.construction`,
now a compact reference, to a model API explicitly expecting the complete receipt.
Main fixture now loads the associated construction by intent ID, verifies body
digest and exact compact-reference/members association, then supplies the full
receipt. Production authentication/records/charges are unchanged; original
eight-sibling×four-input comparison charges, record equality, callback failure,
legacy-wire and exact-budget assertions remain. Focused2 PASS and complete
selection17 PASS are retained at `target/lf-dx008-plan-probe-fixture-controls-v1.log`
and `target/lf-dx008-plan-probe-selection-cohort-v1.log`. These are development
controls only: the frozen source's two failures remain, and the corrected test
requires clean source-bound supplemental verification. No inventory correction
waives another failure. Ignored native diagnostics also require an explicit final
census rather than treating the helper's INCOMPLETE_RUST_SUITE as inventory drift.

The primary completed at68 commands with64 exits0. Actual totals are541 native
all-target tests plus4 doc tests PASS,0 Rust failures,16 ignored diagnostics;
Python775 PASS/4 FAIL across779 cases, no Python skips. Nonzero rows are0
(inventory),17(two stale plan-probe callers),34/35(one positive graph case each).
The latter reuse/entry-control parity cases still selected original100k; only
those named positives now select the valid builder200k candidate, retaining4096
source bytes and every other limit/assertion. Complete changed graph cohort11
PASS is in `target/lf-dx008-graph-positive-envelope-cohort-v1.log`.

The complete primary packet and all31 binary archives were copied back by digest
to `qualification/progress/LF-T011/dx008-clean-partition-exit-v1/`; receipt SHA
`1f2482f636c509eed0a1370a9bc1bb4c655453719297614537a20013ce7fa612` remains
nonPASS. Its generic helper also rejects the16 explicitly ignored attribution/
scaling diagnostics as INCOMPLETE_RUST_SUITE. Those must be individually scoped,
not hidden or called dependency drift. Actual clean initial/final status and
unchanged source remain recorded; a nonPASS helper is not task exit.

Clean supplemental checkpoint `e5817198e1ddc08ef9e8e821faffe00afbb9466a`
now includes the three amended test modules, explicit V5 inventory and guidance
amendments. The14,182-file validated snapshot in
`target/lf-dx008-supplement-snapshot-v1.json` proves the **entire product input
closure is identical** to primary80c; only verification/control changed. The
separate prepared worktree uses private caches/raw archives and a fresh
nonincremental build target. Its running sequence covers corrected dependency
eligibility, complete selection/graph cohorts, affected and all predecessor/tool/
store cases, full156-case runtime cohort with safe diagnostic tracing, formatting,
lint and structure. Results go to private `target/lf-dx008-exit-supplement-v1/`,
launcher log `target/lf-dx008-clean-supplement-v1.log`. Independent final review
and actual LF-DX008 receipt remain pending; no old failure is rewritten.

The long-path supplement completed source-unchanged/Git-clean but nonPASS:
corrected dependency eligibility, all28 changed selection/graph cases and all
quality checks pass; the157-case affected/predecessor and156-case runtime cohorts
each have one **setup ERROR**, not a failing native assertion. Filesystem AF_UNIX
fixture paths exceed Linux's107-byte pathname payload at
`BuilderRejectionRecovery.test_missing_log_eof_keeps_builder_rejection_and_next_request_fenced`
and `TrustedBuilder.test_unobserved_log_quiescence_reports_unresolved_and_retains_reservation`.
Both fail at Python `server.bind` before their named log-quiescence gates. The
nonPASS receipt/logs/copied binaries remain in the original long worktree; this
does not prove those gates or constitute a native SUPERVISOR_IO recurrence.

The environment correction uses clean registered `target/q8` at the same e581
commit. **All three input scopes match exactly**, not just product source; no
code/profile/limit/assertion changes. The actual fixture path forms are94/79 bytes,
below107. Four CSV checkout byte forms were restored to their already-bound
bytes, with private Git index stat refresh and empty staged diff; no commit,
skip-worktree/assume flags or main-index change. Private prepared caches and raw
archives were reflinked and a fresh nonincremental target selected. Preparation
is bound in `target/lf-dx008-short-path-preparation-v1.json`. Both full157/156
cohorts are rerunning, not just their isolated cases; launcher log
`target/lf-dx008-short-path-qualification-v1.log`, retained private packet
`target/q8/target/short-path-qualification-v1/`. Qualification/review remain pending.

## Reached cache/cardinality oracles under explicit diagnostic headroom

### Recorded task exit — not profile or release approval

Independent actual-result review `ses_e7c6ff6e5ffeEN9a6SCA7nLWGv` approved
LF-DX008's full stated partition contract at E2 prepared-Linux/local SQLite
reference scope after both complete short-path cohorts passed:157 affected/
predecessor cases and156 runtime cases, no skips. Both log-quiescence gates are
reached and pass unchanged assertions. All three input scopes remain identical
to e581 before/after, Git clean, fresh nonincremental target; dependency/final
verify pass. All44 archived short packet files and30 built binary bindings were
independently verified. No supervisor-I/O stage trace recurred; the historical
cause remains UNKNOWN, not fixed.

The actual task receipt is
`qualification/tasks/LF-DX008/e5817198e1dd/prepared-linux-sparse-partitions/receipt.json`
(SHA `c23eadb004e6c733dd0ef13409ecc6b015ddf3bd00ddeaa55c745a5da9714097`).
The [final review](../../qualification/reviews/LF-DX008/actual-contract-exit-review.md)
approves only task exit through the explicit80c/e581 evidence join. Primary and
long-path helper campaigns remain immutable nonPASS; the16 ignored diagnostics
are not claimed executions. Original profiles/100k refusals, real-worker late-
preparation coverage, incomplete stronger workflow-reuse recorder scope, and
freshness/campaign/allocation/profile/performance/release obligations remain
with their recorded scopes/owners. LF-DX009 follows; no new remediation program
or task-completion stopping policy is introduced.

Only test helpers changed at this cut. The original pressure control still uses
100,000 units, 131 native asset-key registrations, the same names/inputs and all
original assertions. Its `None` path still fails at index 112 with raw
`STORAGE_IO`, latched `RESOURCE_LIMIT` and zero work. The original dependency
control still refuses at its eight-edge positive. Neither control was ignored,
shrunk or given a larger candidate profile to obtain PASS.

Two additional **ignored diagnostics** reuse those fixtures with an explicitly
injected 200k outer work meter. Native validation/registration still receives the
original profile; byte/node/depth/integer limits and cache rows stay unchanged.
The unchanged profile ID is an internal meter-injection convention, **not a valid
successor profile**. Passive impact scopes never span writer calls or commit
handoff. Ordinary `None` calls retain their original operation and continuation.
The new impact diagnostic explicitly stops after its cardinality checks, not an
unrelated reuse/builder scenario.

The pressure diagnostic reaches the original 128-entry cap assertions, confirms
original-record eviction, a fresh allocation on reload while the original reader
survives, and pre-birth/wrong-owner/incarnation refusals. A fresh phase loads 130
valid records, asserts the cap, then rejects the previously unread 131st record's
bad digest as corruption. Diagnostic repair restores its digest and a fresh
original-budget read succeeds. Measurements:

| Pressure phase | Work |
|---|---|
| Load 130 valid records | 118,166 |
| Evicted-record reload | 1,035 |
| First phase including cut/owner refusals | 119,371 |
| Fresh valid load plus first corruption after cap | 118,631 |

The nonpure 1,200-byte fixture reaches the original impact controls under headroom:
eight matched edges **100,619** units; ten edges **114,417**; eight examined
registered materializations **111,667**. Both negative calls assert their actual
`MATCHED_EDGES` / `REGISTERED_MATERIALIZATIONS` limiter markers and expected resource
refusals. The projection row cap remains **8** and the outer cache cap **128**.
Earlier snapshot cuts are logged. The retained final impact metadata backup is
not a backup of every earlier read cut or the whole workspace filesystem.

The existing builder diagnostic now traverses these read-only prefix scopes with
its existing 200k injection. Its pure 120-byte fixture has different prefix costs:
eight edges **95,503**, ten **107,141**, eight examined records **100,071**. Its
workflow-500 owned progress still runs at original 100k and completes at **82,211**
units; the actual builder target is reached again at **111,498** under headroom.
Release complete-path v1 is therefore **3 PASS**: mapped combined **129,896** and
coverage **133,824** keep their exploratory scope. This does not retroactively
make the preceding unreached-target runs successful.

Focused ignored pressure/impact logs are **1 PASS each**; both original controls
are rerun and remain **FAIL**. Clippy v1 passes. Final native v1 is **461 PASS /
5 FAIL / 10 ignored**: the extra ignored diagnostics do not repair original-budget
availability or default-suite reached-gate coverage. The 100-case external cohort
was not rerun for test-only changes; preceding production-identical admission
evidence remains **96 PASS / 4 FAIL**. Logs share prefix
`target/lf-dx008-reached-oracles-`.

Read-only review `ses_e7f19c9abffeWd3x0kt93gJFBk` inspected actual helpers and retained
inputs/outputs, found no blocking diagnostic defect and confirmed the simpler
existing-meter route, unchanged `None` behavior, passive-only scoping and actual
named limiter assertions. It grants no availability, capacity, policy/profile or
task approval. SQL change counts/header checks cover the read phases only; cache
wire bookkeeping plus one surviving handle does not qualify native heap traffic,
hard concurrent memory, timing tails or physical I/O. Backups restore inactive.

`target/lf-dx008-reached-oracles-evidence-v1/` binds selected sources, actual focused/
workspace/release executables, final logs, both backups and measurement outputs.
Mixed scope is `target/lf-dx008-reached-oracles-source-scope-v1.json`.
The cut remains nonpassing/unvalidated; next work must reconcile current full
journey capacity and accounting without treating the unapproved 100k candidate
as a universal ceiling or weakening necessary charges/assertions.

## Mode-independent cold asset admission — cut not validated

The diagnostic established that ordinary asset authentication performed the same
native load while skipping the reservation required by asset-view consumers.
Task/SDK code cannot repair that native cache-order distinction. The reader now
has one implementation: `read_asset_view` is only an asset-domain convenience
wrapper over ordinary `read`; the mode boolean and its alternate loader plumbing
are removed. Every **asset** content-cache miss reserves the existing checked
`4 * payload_length + 256` after metadata/cut bounds and before body export,
hashing or parsing. No new coefficient or profile limit was selected. Nonasset
contexts are unchanged; this is not a universal or calibrated authentication meter.

Warm content remains shared across callers/cuts. Context keys, lifetime, semantic
validation and fresh owner/birth/fact/receipt proofs are unchanged. Existing owned
preparation, closure-worklist and response-copy reservations remain distinct and
were **not removed** to offset the new ordinary-reader charge. Upstream process
receipt reservation stays. Outside an active operation, existing meter calls are
still no-ops; birth-fact checkpoint and allocator/concurrency gaps remain open.

Two direct controls use genuine asset-key/partition-space registrations and
read-only snapshots. Both mode orders have identical cold work (**779 / 1,047**
on these fixtures), with **428 / 684** reserved after a **22-unit** preflight.
Cold full-read exact/short/zero controls retain their outcomes. Separate reached
reservation controls leave charge-minus-one or zero after the metadata preflight,
prove the named reservation is reached and prove **zero Rust body exports**.
Opposite-mode warm reads cost one unit and perform no new reservation/export,
including a surviving first reader. Birth→latest content reuse retains fresh
provenance, avoids a second cold charge and still refuses a pre-birth cut.
Counters are test-only; admission probing is disabled unless explicitly armed.
No-SQL-change/header checks are not whole-database/filesystem equivalence.

The repeated 448-sample dimension diagnostic now reports **identical cold costs
for ordinary and view reads**, equal to the preceding view-only costs; every
second read still costs one unit. This closes the measured mode-order reservation
gap. It does not calibrate CPU, memory or per-domain validator costs.

**Functional availability regressions remain; do not call this cut passing or
validated.** Final native v3 is **461 PASS / 5 FAIL / 8 ignored**, versus the
preceding 461/3/8 before the two new passing controls. In addition to existing
mapped-input/completeness failures, two previously passing controls now stop:

- `genuine_dependency_reader...` refuses at `dependency_tests.rs:2367`, before
  checking the eight-consumer positive cardinality result.
- `genuine_registered_proofs_survive_pressure...` refuses during record loading,
  before its cache-cap/reload/post-cap-corruption assertions. The first native
  log's raw error was **`STORAGE_IO`**, not established budget exhaustion. A later
  observational reproduction and final native run record index **112**, raw
  **`STORAGE_IO`**, latched **`RESOURCE_LIMIT`**, remaining work **0**. This proves
  budget exhaustion for those reproductions, not retroactively for the first log,
  and does **not** restore the missing reached-gate coverage. The original budget,
  inputs and assertions remain unchanged; failure-only logging deducts no work.

The eligible-reuse/builder case also stops earlier at expanded impact
(`dependency_tests.rs:2382`), not its later builder target. Release complete-path
v3 is therefore **2 PASS / 1 FAIL**, with **no current complete-builder or owned
workflow-500 progress cost**. Earlier 111,498/82,211 retain their preceding cuts.
Mapped combined replay/dependencies completes at **129,896** units under existing
200k diagnostic headroom; coverage completes at **133,824** under 150k/200k, while
100k refuses. These are exploratory metered totals, not qualification or CPU work.
No profiles were raised, fixtures shrunk, assertions weakened or necessary charges
deleted to force PASS. Actual allocation/cost calibration remains unresolved.

Final affected v1 is **96 PASS / 4 FAIL** across 100, retaining the same public
reuse, completeness and Python/YAML restatement failures. Only the test-only
failure logger was added after that campaign; production logic remained frozen.
Context controls v2 **4 PASS / 1 ignored** (two new plus existing owner/cut/fact/
receipt controls); SOURCE v2 **12 PASS / 1 ignored**; public-contract v2 **9 PASS**;
Clippy v3 passes; original-budget configured reconstruction stays **30,547 units**.
Logs share prefix `target/lf-dx008-context-admission-`; diagnostic dimensions v3
and configured v3 pass. A final rustfmt-only logger layout change is covered by
native/release v3; earlier test source/binaries and the failed first formatting
check are retained separately. Original and newly exposed failures remain retained.

Read-only review `ses_e7f3b1bd3ffehwpWS93mXQcaWB` found no authentication/publication
bypass or duplicate cold reservation, confirmed the simpler common reader and
distinct ownership costs, and challenged the expanded reservation's calibration.
It identified the pressure error-attribution uncertainty; new observed latched
state resolves that uncertainty only for the reproductions. It explicitly treats
functional regressions and lost reached-gate controls as blockers to a passing-cut
claim. No policy/profile/task approval. Next work must attribute these refused
full paths and restore independently reached diagnostics without rewriting the
original candidate-budget assertions or concealing availability regressions.

`target/lf-dx008-context-admission-evidence-v1/` binds selected source/binary/log
snapshots, diagnostic registration inputs/outputs, configured inputs and refusal
attribution. Final evidence review found the full-workspace and focused store
test executables differ; both are now preserved separately, with the actual
native-v3 executable path/hash taken from its log. This binding correction does
not resolve the five failures or imply validation. Actual mixed scope is
`target/lf-dx008-context-admission-source-scope-v1.json`.

## Registered context byte/node/history accounting dimensions

The next measurement uses real native asset-key registration rather than rehashed
loader-only shapes. The only source addition is the ignored
`context_authentication_diagnostics.rs` test and its test-only module inclusion;
production logic, pins, profiles and charges are unchanged. Seven native registered
payload shapes are read with zero and 64 unrelated native registrations. Each
stage retains a coherent SQLite backup; all payload bytes and their identities
are retained. Original `parser_work=100000` applies throughout, without injection.

`target/lf-dx008-context-dimensions-release-v2.log` is **1 PASS** and records 448
samples: eight samples for each of four cold/warm mode sequences across 14 cases.
The earlier five-shape v1 run and its 320 samples remain retained at their cut.
Each mode owns a fresh outer operation; within a two-read mode, the first value
survives the second read. Mode order rotates, but shape/history order, writer
connection and OS/SQLite warmth are uncontrolled. Cold means **proof cache cold**,
not physical storage cold. Calls return the actual natively registered record.

| Payload value nodes | Payload bytes | Ordinary cold work | Asset-view cold work |
|---|---|---|---|
| 4 | 51 | 351 | 811 |
| 4 | 163 | 351 | 1,259 |
| 4 | 299 | 351 | 1,803 |
| 4 | 547 | 351 | 2,795 |
| 4 | 1,067 | 351 | 4,875 |
| 11 | 163 | 351 | 1,259 |
| 35 | 547 | 351 | 2,795 |

Every count is identical at zero and 64 unrelated registrations on these fixtures.
Matched-byte pairs independently vary input value-node count: 163 bytes with
4/11 nodes and 547 bytes with 4/35 nodes retain the same respective work counts.
This addresses input byte/node confounding for these narrow shapes, not per-node
CPU or allocation calibration.
View cold work differs by exactly the existing **`4 * payload_bytes + 256`**
reservation. A second read costs **one unit in either order**. Thus ordinary→view
does not subsequently reserve that selected charge: the shared context cache key
omits `admit_asset_content`, and a context hit skips the loader entirely. This
demonstrates charging coverage dependent on access order, **not** an authentication
bypass or proof that normal callers lack other charges. Simply invalidating the
cache or charging after work already ran would not establish sound pre-admission.
Evaluate common cold authentication admission using the existing meter and keep
warm immutable proof reuse separate. No replacement weight or policy was selected.

This also exposes a remaining checkpoint-coverage boundary: ordinary registration
birth facts in `context_records::read_uncached` still perform their own hash,
parse and canonical comparison without `native_phase`. The preceding checkpoint
work covers the context payload, not this entire provenance tail. Do not silently
claim universal native phase/caller coverage from the existing four-phase tests.

No allocation profiler was found on the prepared PATH (`heaptrack`, `valgrind`,
`perf` and external `time` absent). No installation, FFI, custom allocator or Rust
unsafe-code exception was introduced. Allocation traffic and peak/hard concurrent
memory remain unqualified. Retained cache wire bytes and process I/O/status are
observations, not heap accounting or per-call physical I/O. Call timing excludes
operation setup/finish and destruction, and does not calibrate CPU/charging weights.
The matched inputs do not qualify broader shapes; 64 unrelated records do not
qualify general history scaling, workflow histories or publication workloads.
Read SQL change counts and selected header equality are unchanged, not whole-DB
or filesystem equivalence. Backups restore inactive.

Independent read-only review `ses_e7f4808abffe09rBjcY25uZsKS` verified the 14 backup
and seven payload hashes, native registration authority, unchanged budgets and all
charging observations. It confirmed the cache-key/loader behavior and unwrapped
birth-fact tail, challenged broader allocation/history/timing claims and found no
blocking diagnostic defect. No policy/profile/task approval; no finding requires
repeating all 100 external cases solely for this ignored diagnostic.
Focused context controls v2 are **2 PASS / 1 ignored**, Clippy v2 passes; final
native v2 is **461 PASS / 3 FAIL / 8 ignored**, retaining the same original-budget
eligible-reuse, mapped-input and completeness failures. Earlier native v1 has
the same totals at the five-shape diagnostic cut. Prior canonical-content native/affected
campaigns retain their own production-identical cut. Inputs and outputs live in
`target/context-authentication-dimensions-command:r128:68b7f98bb2fefa8e8b98b1294ea914cc/`;
selected source/binary/log/input hashes are bound under
`target/lf-dx008-context-dimensions-evidence-v2/`. Mixed scope is
`target/lf-dx008-context-dimensions-source-scope-v2.json`.

## Context canonical encoding reused for content identity

Native context authentication previously encoded a parsed payload for byte
equality, then `identity::content_id` encoded it again before hashing. This is
orchestrator metadata work during source-free history/inspection, not something
ordinary task/SDK code can remove. The simpler safe path keeps identity framing
in the model rather than copying a raw-byte hash implementation into storage.

`identity::CanonicalValue` now owns one immutable canonical encoding produced by
the existing bounded encoder. Its only constructor takes a Value and explicit
limits; there is no arbitrary-byte constructor or mutable escape. Borrowed bytes
support canonical equality, and `content_id(domain)` uses the same private framed
digest implementation as existing free `content_id`. This is an encoding snapshot,
not domain-schema validity, owner/provenance proof or cache authority. Free
`content_id` retains unknown-domain-before-encoding error precedence.

`context_records::read_uncached` creates this encoding at its existing canonical
phase, compares its bytes and derives the identity in the existing fourth phase.
It explicitly drops the encoding before building the record envelope/cache entry.
SHA-before-parse, canonical-before-ID rejection, all four inherited checkpoints,
metadata limits, asset/caller reservations and contextual provenance remain.
No new identity domain, wire revision, scheduler, cache or charge was introduced.
The upstream process-receipt reservation stays. This removes a repeated encoding
call; it does not qualify native allocation traffic, peak memory or a calibrated
CPU improvement, and the proportional accounting gap remains.

Retained identity vectors verify both canonical bytes and exact IDs through the
new type. A direct model unit counter proves one initial encoding and zero extra
encodings while deriving IDs for all allowed domains. Store reuse is established
by actual callsite inspection, **not** an independent store-wide encoding counter
or allocator measurement. Public model controls cover inclusive exact/short byte,
node and depth bounds, unknown domains, invalid structural floats/integers, domain
separation and stable owned bytes after the original Value changes. A combined
unknown-domain/invalid-payload/invalid-limit case pins existing error precedence.

Native real-fixture context controls cover cold/warm success, cold exact/short/zero
work and independent stale-digest, valid-shaped noncanonical and rehashed
wrong-identity faults. Fixture oracles establish successful SHA/parse and which
canonical/identity comparison must differ before invoking the reader. Refusals
leave SQL change counts unchanged; savepoint repair restores selected body/digest/
header state and fresh-operation reads succeed. Existing actual context expiry
controls still reach each of the same four phases. These are not whole-database
or filesystem-equivalence assertions.

Independent read-only review `ses_e7f522f38ffetT0oYbVAZUbBUb` found no blocking defect,
confirmed the typed bounded boundary, unchanged digest framing and release before
record/cache construction. Its combined-invalid witness gap was closed; the
store-wide measurement limitation remains explicit. No policy/profile/task
approval. Initial store compilation failed because a local variable shadowed the
`canonical` helper; the fixed name is `encoded`. Clippy v1 found the test module
before a production item; moving that test-only module to file end fixes v2.
Both failed logs remain retained, not relabeled.

Final identity v3 **8 PASS**; model-filter v3 has **1 unit + 1 integration PASS**;
loader v3 **8 PASS / 1 ignored**, including the new native context control;
SOURCE v2 **12 PASS / 1 ignored**; public-contract v1 **9 PASS**; Clippy v2 passes.
Logs share prefix `target/lf-dx008-canonical-content-`. Final native v2 is
**461 PASS / 3 FAIL / 7 ignored**, retaining the same original-budget eligible-reuse,
mapped-input and completeness failures. Affected v1 is **96 PASS / 4 FAIL** across
100, retaining public reuse, completeness and both predecessor-restatement failures.
After broad campaign launch, only the test-only
module placement and combined-invalid regression changed; production logic is
unchanged. This provenance distinction is not clean task-exit qualification.

Release complete-path v2 remains **3 PASS** with the same metered totals:
owned progress **82,211**, builder **111,498**, mapped combined **114,932**, complete
coverage **104,472** under explicitly exploratory headroom. Configured pending
reconstruction v2 also passes. These unchanged units are expected: this removes
duplicate native work that the meter did not proportionally charge, rather than
deleting a necessary charge. Concurrent/uncontrolled timing observations do not
establish a speedup or replacement weights. Selected source snapshots, binaries,
logs and configured measurement inputs/outputs are retained under
`target/lf-dx008-canonical-content-evidence-v1/`; all campaigns for this cut are
reconciled, without qualification or approval. Mixed scope is
`target/lf-dx008-canonical-content-source-scope-v1.json`.

## Native authentication phase checkpoints

Passive inspection/replay must stop expired native authentication without relying
on task/SDK code. The shared-reader audit led to a narrow existing-meter change,
not a new admission policy: `read_operation::native_phase` checks `step(c, 0)`
before and after one native phase. It creates no operation, cache, reservation or
deadline and deducts no units. Outside an active operation it preserves the
closure result. Within one, latched resource refusal/deadline takes precedence
over either phase success or error, matching outer `Operation::finish`.
Commit handoff retains its existing exemption so a late check cannot turn a
durable writer result into a deadline refusal.

Launch current/historical readers wrap SHA, parsing and combined semantic/
canonical validation. Generic fact reading now authenticates SHA **before**
parsing, with separate hash/parse/canonical checkpoints. Context loading wraps
SHA, parse, canonical comparison and content-ID authentication; existing asset
reservations and repeated identity canonicalization remain. Length/scalar/cut/
owner guards, SQL/VM metering, canonical equality and all semantic checks remain.
This does **not** provide proportional byte/work accounting, pre-export memory
admission beyond existing document bounds, within-phase interruption or hard
physical I/O/memory bounds. It can change error precedence when a phase expires.

Four helper controls cover no-operation behavior, zero-unit/borrowed-value
preservation, latched resource refusal over both success and corruption, real
deadline refusal over both outcomes, blocking subsequent closures, cleanup and
post-handoff success/error preservation after expiry. Real native fixture controls
cover launch and fact expiry after hash/parse/validation and context expiry after
hash/parse/canonical/content-ID phases. The reader itself refuses, not merely its
outer finish. Markers prove the fact parser is skipped after hash-boundary expiry,
and launch canonical validation is skipped after hash/parse expiry. Fresh outer
operations retry the same reader successfully, with unchanged SQL change counts.
Fact hash-order controls separately cover valid data, malformed stale-digest data
(zero parse attempts), malformed rehashed data and valid-shaped rehashed pretty
JSON (both reach parse and refuse).

Expiry injection is test-only, disabled by default and armed after operation
creation. It waits through the real inherited deadline at a selected post-phase
boundary; it does not measure actual phase duration or prove interruption within
a phase. The hook is connection-keyed and cleared on matching outer-operation
drop, including an unreached target. Its overhead is not production timing
evidence. No-SQL-change claims do not establish whole-filesystem equivalence.

Read-only review `ses_e7f5ec46bffeeRMUHYnUKNDLZn` found no blocking defect, challenged
the helper premise and checked error priority, handoff and unchanged authentication.
Its actual-reader expiry, resource-error precedence, handoff and hook-scope
witness gaps were addressed and confirmed. No policy/profile/task approval.
Final focused v3 logs are **5 PASS** for the `native_phase` filter (four helper
controls plus the context control) and **7 PASS / 1 ignored** for loader controls;
the context test overlaps, so these totals must not be added as unique controls.
Clippy v1 and separate public-contract v1 (**9 PASS**) pass. Complete-path release
v2 is **3 PASS** under existing exploratory headroom: owned progress remains
**82,211**, builder **111,498**, mapped replay/dependencies **114,932**, coverage
**104,472** units. Original-budget builder/combined/completeness failures remain.
Scaling v2 still observes **115 units** across 820–33,516-byte bodies, confirming
that zero-unit checkpoints do not close the proportional accounting gap. Logs
use prefix `target/lf-dx008-native-phase-`. Final native v2 is **458 PASS / 3 FAIL /
7 ignored**; its three original-budget eligible-reuse, mapped-input and
completeness failures reach the same named test boundaries as the preceding cut.
SOURCE controls v1 are **12 PASS / 1 ignored**. Final affected v2 is **96 PASS /
4 FAIL** across 100, retaining the same public reuse, completeness and Python/YAML
predecessor-restatement failures as earlier v1. Source/binary snapshots and
completed evidence are retained under
`target/lf-dx008-native-phase-evidence-v1/`; no campaign is pending for this cut.
Mixed scope is
`target/lf-dx008-native-phase-source-scope-v1.json`.

The upstream receipt reservation remains at
`builder_rejections::reject_source_builder` before construction loading and the
write transaction. It follows full free-workflow verification and still reserves
the process/command ownership-copy policy before native rejection validation.
Context asset-view admission enters through `assets::registered_view`; ordinary context
reads and selected partition-space admission retain different charging paths.
Replacing these charges requires tracing actual cold/warm callers and accounting
for both ownership and authentication, not subtracting an isolated loader cost.

Caller inspection also confirms these checkpoints must not be advertised as
universal operation coverage: `Store::launch_receipt` and
`CommittedPermit::authorizes` call the loader without locally creating a read
operation. The latter separately checks the invocation deadline before loading.
An enclosing operation may supply checkpoint authority, but the helper does not
manufacture it when absent. This preserves existing contracts while leaving
direct caller coverage and deadline policy as explicit follow-up work; no new
reader lifetime may silently renew an invocation deadline.

The runtime gate remains a separate authority: `supervisor::release_inner` calls
`permit.authorizes`, then checks `permit.deadline()` again, derives the effective
deadline after canonicalizing its request and checks remaining time before each
release write. Therefore the missing local read operation is an accounting/phase
coverage gap, not evidence that the inspected gate silently renews or omits its
invocation deadline. The inspected external `launch_receipt` caller is the
`gated_command` example. This source inspection does not independently qualify
all callers or supervisor timing tails.

## Launch authentication: semantic ordering and shared-reader accounting audit

The latest production change only reorders `launch_record::validate_body`:
existing header/process/exit checks precede final canonical equality. Malformed
nested metadata therefore refuses before allocating its canonical encoding.
Digest authentication, bounded parsing, all semantic checks and complete canonical
equality remain; valid-shaped noncanonical data still refuses. This does not avoid
the initial export/hash/parse allocations, provide mid-phase cancellation, or
guarantee identical deadline-sensitive error precedence.

Test-only canonical-check markers establish the reached boundary. The current
receipt reaches one check; the existing 16-fault matrix retains its refusals,
with rehashed malformed process/exit bodies rejected before re-encoding and
valid-shaped pretty JSON reaching canonical rejection. A real historical
REGISTERED fact reaches two checks (latest terminal plus selected history).
Rehashed historical process corruption passes generic fact authentication then
reaches only the latest check; pretty historical JSON reaches both and refuses.
Rollback restores selected header/body state and native rereading succeeds.
These are selected-state/no-SQL-row-change witnesses, not whole-database or
filesystem equivalence.

Final release size diagnostic `target/lf-dx008-launch-authentication-scaling-v7.log`
retains eight samples each at **820 / 1,772 / 8,940 / 33,516 canonical bytes**.
All observe **115 metered units** and 23 parsed value nodes. Native parsed
value-string capacities are **480 / 1,432 / 8,600 / 33,176 bytes**; object-key
capacity is 209 bytes. Separately encoded canonical Vec capacities are
**1,280 / 2,872 / 17,208 / 66,360 bytes**. These observations are neither total
allocation traffic nor native peak/hard concurrent memory bounds. Isolated SHA
median times are approximately **1.884 / 2.631 / 4.119 / 12.094 microseconds**;
fixed increasing-size order, shared connection and uncontrolled warmth prevent
calibration or throughput claims. Native-load timing excludes operation finish
and destruction. Isolated hash/parse/canonical/validation phases repeat work and
must not be summed. Process I/O/status snapshots include diagnostic overhead,
not per-call physical-media I/O.

Padding changes `process.boot_id` and its matching observed-exit copy under a
test-only savepoint, updating both authoritative and projected bodies/digests.
These are loader-accepted synthetic shapes, not real kernel identities,
lifecycle authenticity, prospective-write support or supported workloads. The
retained coherent input backup, synthetic bodies and full measurements live in
`target/launch-authentication-scaling-command:r128:cda6fe8e304c94034de78e66fa89ad65/`.
No replacement weights were selected; the upstream reservation remains.

Read-only review `ses_e7f7be09affevREJyBKyGsINmp` inspected actual source and retained
artifacts, found no blocking defect, and confirmed the historical corruption
witness. It granted no charge-policy/profile/task approval. Final focused v6 is
**4 PASS / 1 ignored**; native v2 **451 PASS / 3 FAIL / 7 ignored**; affected v1
**96 PASS / 4 FAIL** across 100; release scaling v7 and Clippy v1 pass. Logs use
prefix `target/lf-dx008-launch-authentication-`. The separate public-contract
cohort was not rerun here; preceding parent-fence cut retains its 9 PASS.
`target/lf-dx008-launch-authentication-evidence-v1/manifest.json` binds selected
source snapshots, archived binaries, final logs, backup, raw bodies and outputs.
Mixed source scope is `target/lf-dx008-launch-authentication-source-scope-v1.json`.
The preceding complete-path costs retain their own cut, not new timing evidence.

### Shared-reader audit: no common proportional authentication boundary yet

| Reader | Existing admission | Native work remaining outside explicit proportional charging |
|---|---|---|
| `launch_record::load` | Both body lengths and scalar bounds before joined comparison/export; SQLite VM work | BLOB equality, one export, SHA, parse, semantic traversal and canonical encoding; historical `at_cut` also authenticates latest first |
| `file_outputs::read_fact` | Body/digest lengths before export; owner/header join; SQLite VM work | Export, parse (currently before SHA), SHA, canonical equality and header-value comparisons |
| `context_records::read_uncached` | Length/cut/scalar checks before export; content memo; selected asset admission | Export, SHA, parse, canonical equality, then `content_id` canonicalizes the payload a second time and hashes it |

Context asset-view admission currently reserves `4 * length + 256` on a content
cache miss; partition-space content reserves it even through ordinary `read`.
Other ordinary context reads do not uniformly take this reservation. All routes
also retain envelope/cache and contextual provenance costs. This existing charge
is not evidence that every native phase or caller is covered. Conversely,
blanket addition without tracing caller reservations/cache hits would risk double
charging. `copy_value`'s 16-per-node/24-per-text-byte policy is an ownership-copy
reservation, not a calibrated hash/parse/encoding weight.

The existing connection-scoped `step` can reserve work and check the inherited
deadline before allocation, but is a no-op without an active operation and does
not interrupt a long Rust hash/parse/encode call. SQLite's VM handler is not a
byte-proportional meter for a single BLOB operation. Thus a shared boundary needs
caller/operation coverage and cold/warm/exact/short/zero/deadline witnesses before
it can replace the upstream reservation. Prefer the existing meter and bounded
reader paths, not a second meter/cache or a loader-only calibrated multiplier.
Next implementation decision is the common authentication admission contract,
including existing asset/caller reservations and phase-level deadline gaps.

## Independent-workflow parent fence: native completion, not discarded SOURCE report

Test-only stage attribution localized the original-budget workflow-500 refusal
inside the actual same-owner `workflow_progress` call. Pre-fix release evidence
`target/lf-dx008-workflow-progress-attribution-v1.log` shows entry 100,000 remaining,
verification 7,609 remaining, then initial-ownership refusal without deduction:
native verification completed, but the logical initial copy could not fit.
The optional probe records work stages only when explicitly armed by the ignored
diagnostic; ordinary tests and production have no enabled tracing. Its allocations
are not production timing/memory evidence. The failed run remains retained.

The audit found the independent-invocation branch of `verify_workflow_parent`
still called public SOURCE `outcome` only to establish completion, discarding its
expanded task-contract/report/command result. It now uses the existing
`verified_terminal_history`, preserving complete native initial/construction/
workflow/task/terminal authentication. Incomplete stays `SOURCE_RECOVERY_REQUIRED`;
authenticated rejection stays `SOURCE_SELECTION_REJECTED`; completed history
continues. The earlier rejection-validation path is unchanged. No new cache,
scheduler, permission or weakened metadata guard was introduced. Actual public
SOURCE/progress consumers still assemble and admit their owned results.

Original-budget owned progress now completes at **82,211 units**: verification
**68,570**, initial ownership **13,639**, two unique task transfers **1 each**.
No progress budget was raised. The builder diagnostic again reaches its actual
target and completes at **111,498 units under existing explicit 200k headroom**,
still above the original 100k candidate. Historical 129,100 and the intervening
unreached-target failures retain their own cuts; no current original-budget
builder success or timing speedup is claimed.

Two direct parent controls cover genuine compile/run completions, cold exact/
one-short/zero work, warm success and zero SOURCE task-contract construction at
the native fence. Costs on that fixture are **3,731 compile / 11,327 run** units.
Six independently rehashed terminal-reference faults pass raw fact reads then
fail semantic verification; repair succeeds in a fresh operation. Authentic
rejection refuses, and a fresh same-owner pending compile refuses until actual
SOURCE completion. A separate compile-only logical-bound injection (one byte,
original metadata profile unchanged) admits the native completion proof while
actual SOURCE presentation still refuses `RESOURCE_LIMIT`. No-mutation claims
cover connection changes and 14 named table images, not the entire database.
New direct parent calls use `creating_owner=None`; owner/link/cut fault and warm
exact-budget coverage must retain earlier independent scopes, not be invented.
Compile completion permits an independent workflow, **not publication**: the
trusted `run_source` and terminal-at-cut publication rules remain separate.

Read-only review `ses_e7f9b0501ffev2jQOdl1MA02PH` found no blocking defect and
confirmed status mappings, native authentication, publication distinction,
operation-scoped memo semantics and preserved actual presentation guards. Its
presentation-separation witness was added and confirmed; no broader fault/owner
claims or task/profile approval were granted. Existing verifier reuse is simpler
than constructing a response that is not consumed.

Final SOURCE v6 **12 PASS / 1 ignored**; serial native v2 **450 PASS / 3 FAIL / 6
ignored** (store 99/3/6); expanded affected v1 **96 PASS / 4 FAIL** across 100;
separate public-contract/command-result v1 **9 PASS**. Logs share prefix
`target/lf-dx008-workflow-parent-native-fence-`. Clippy v1 and formatting pass.
Native eligible-reuse failure now reaches the actual builder-rejection boundary
(`dependency_tests.rs:3027`), not the earlier owned-progress boundary. Original
public predecessor/reuse/completeness failures remain; configured-call success
is retained. Release complete-path v3 is **3 PASS**, scoped to exploratory work
injection: builder **111,498**, mapped replay/dependencies **114,932**, coverage
**104,472**. Configured pending reconstruction remains **30,547 units** at original
100k; serialization and memory limitations remain unchanged.

`target/lf-dx008-workflow-parent-native-fence-evidence-v1/` binds final selected
sources, debug/release executables, logs, before/after phase attribution, measured
workspaces and configured input/output hashes. Actual mixed scope is
`target/lf-dx008-workflow-parent-native-fence-source-scope-v1.json`. Profiles,
package pins, protected HEAD/index and all 88 task rows remain unchanged. Remaining
receipt-loader proportional work (upstream reservation retained), native report/
wrapper/CLI accounting, memory/deadline/fault/support and actual LF-DX008 exits
remain open.

## SOURCE task-contract copy reservations at the preceding cut

`joined_prepared` now builds each task-contract map entry through private
`task_contract_entry`. Borrowed path, dependency mode and effect kind are type-
checked first. The task-map key, generated object keys, all string values and the
object itself reserve through the existing copy policy **before** owned strings/
row construction. `copy_text_bytes` and `copy_string` factor the existing
24-per-UTF-8-byte / 16-per-value rules out of `copy_value`; generic existing
charges are unchanged. No weight, profile, reuse policy or authority changed.

The genuine fixture-derived opaque `unit` task entry measures **2,296 units**,
exactly equal to generic JSON copying of the expected row plus its map key.
Exact/one-short/zero work controls use a pre-construction marker; only exact
admission reaches owned construction. Null path/dependency/effect fields refuse
before the marker. SQL change counts and 14 named table images remain unchanged.
A model-valid rehashed DECLARED_TRUSTED/PURE candidate additionally preserves
`NOT_EVALUATED`; that candidate is not committed or real-execution evidence.
The native opaque case retains `NONCACHEABLE`. First SOURCE admission controls
now measure **8,256 compile / 23,389 run** units at this cut, with unchanged return
bytes and exact/short/zero/fault/replay behavior.

Read-only review `ses_e7fb644baffervR0iVnXV9WJKf` found no blocking defect and
confirmed pre-copy ordering and unchanged weight rules. Its second-branch coverage
suggestion was added and confirmed. Unknown string enums are still rejected by
native construction graph/schema validation, not duplicated in this private
projection helper. This does not establish whole-wrapper/structural pre-admission,
report/CLI work accounting, memory capacity or calibrated weights. No task/profile
approval.

Final SOURCE controls v3 **10 PASS / 1 ignored**. Serial native v2 **448 PASS /
3 FAIL / 6 ignored** (store 97/3/6); expanded affected v1 **96 PASS / 4 FAIL** across
100; separate public-contract/command-result v1 **9 PASS**. Logs share prefix
`target/lf-dx008-task-contract-copy-`. Clippy v1 and formatting pass. Original
public predecessor/reuse/completeness failures remain; configured-call success
is retained. The pending configured reconstruction now costs **30,547 units**
at original 100k (previously 25,763), correctly including task-row reservations.
Its logical/hypothetical-envelope bytes remain 19,944/20,227; no timing improvement
or writer/commit-cost claim.

Release complete-path v1 is **2 PASS / 1 FAIL**, not a successful campaign. The
builder-rejection diagnostic now stops at `dependency_tests.rs:2636` in owned
`workflow_progress` for reused workflow 500 with `RESOURCE_LIMIT`, before reaching
the builder-rejection measurement. This is also the current location of the
native eligible-reuse failure. **No current complete builder-rejection cost is
available**; prior 129,100 retains its historical cut. No additional work budget
was inserted around the earlier query to bypass the refusal. Mapped combined
replay/dependencies still complete under exploratory headroom at **114,932 units**
(previously 108,044); coverage remains **104,472**. These are heterogeneous meter
costs, not calibrated CPU or profile qualification.

The failed diagnostic log is retained. A unique directory matching its time window
and workflow-500 state (terminal absent, last sequence 77) is preserved with a
coherent inactive backup at
`target/lf-dx008-task-contract-copy-progress-refusal-v1/`. Its manifest explicitly
labels time-window/shape association, **not complete source provenance, resumable
ownership or replay proof**. Review confirmed that this cannot support a current
builder-rejection measurement. Next localize workflow-500 verification versus
owned projection under the unchanged budget before returning to that probe.

`target/lf-dx008-task-contract-copy-evidence-v1/` binds final selected sources,
debug/release binaries, logs, partial diagnostic measurements, configured input/
output hashes and the scoped refusal-candidate manifest. Actual mixed scope is
`target/lf-dx008-task-contract-copy-source-scope-v1.json`. Profiles, package pins,
protected HEAD/index and all 88 task rows remain unchanged. Remaining report/native
work, wrapper/structural/CLI allocation, loader/memory/deadline/fault/support and
actual LF-DX008 exits remain open.

## Contract-report query-byte preflight at the preceding cut

The subsequent audit extends report preflight to existing query-byte and metadata-
byte bounds. Private borrowed `DetailRow`/`Producer` views hold validated strings,
optional strings and static labels. A bounded counting writer streams the small
empty-bindings header and rows, adding inter-row commas without retaining an
encoded buffer. If the whole report cannot fit, **all** optional details are
omitted before owned row Values are constructed. Prefix borrowed views still
allocate and are bounded by the existing 4,096-row cap and admitted serialized
prefix. Full native graph/binding/identity validation remains first.

Escaping and explicit nulls use the existing serde encoder, not a manual estimator.
Core now directly references the existing pinned workspace serde package for
private borrowed serialization. Cargo.lock adds that dependency edge only; all
**50 package/version/source/checksum records are unchanged**. No new package,
profile, public wire field, trust rule or engine mechanism was added.

After byte admission, rows render in the same order. Defensive full canonical
admission still checks actual metadata structure and query-byte length; its
encoded length replaces the former redundant `to_vec` used solely for sizing.
Final canonical result/summary admission remains. Structural node/depth checks
still follow rendering; graph/hash/indexing and `binding::parse` canonical buffers
still allocate. This is not proportional native work, total allocator/CPU capacity
or CLI-envelope admission. As before, an essential omission summary can exceed a
deliberately tiny optional-detail query quota; no new response-limit semantics.

Seven focused controls pass. Borrowed row values and exact/short/zero byte counts
match independently assembled JSON with Unicode, quotes, backslashes, newlines,
producer schema null/string and explicit absent-producer/literal nulls. Full-report
byte tests cover zero bindings, literal/context rows and a valid linked producer.
Exact output is unchanged; short/zero omit all owned rows with complete counts/
dimensions. Existing aggregate 4,096/4,097, sorting, producer, identity and exact
graph-error controls also pass. Counters are owned row-construction entries, not
all allocations.

Read-only review `ses_e7fc75444ffeXaiUpekKxfqFBG` found no blocking defect and
confirmed byte/bracket/comma composition, nulls, validation, actual post-render
guards and unchanged pins. Suggested zero-header/producer whole-report controls
were added and confirmed. Borrowed serialization was preferred over duplicating
escaping rules or owning rows before admission. No task/profile approval or
uncontrolled timing-improvement claim.

Final `target/lf-dx008-report-byte-preflight-controls-v3.log`: **7 PASS**. Serial
native v2: **447 PASS / 3 FAIL / 6 ignored** (store 96/3/6); expanded affected v1:
**96 PASS / 4 FAIL** across 100; separate public-contract/command-result v1:
**9 PASS**. Logs share prefix `target/lf-dx008-report-byte-preflight-`. Original
predecessor/reuse/completeness and native resource failures remain; configured-call
success is retained. Clippy v1 and formatting pass. Core tests, selected sources/
manifest/lock/logs and CLI digest are bound in
`target/lf-dx008-report-byte-preflight-evidence-v1/`; mixed source scope is
`target/lf-dx008-report-byte-preflight-source-scope-v1.json`. Profiles, protected
HEAD/index and all 88 task rows remain unchanged. Task-contract copy reservations,
report/native work, structural pre-allocation, CLI serialization, loader/memory/
fault/support and actual LF-DX008 exits remain open.

## Contract-report row-cap preflight at the preceding cut

The wrapper/report audit found `flow_core::contract_report::report` built all
binding detail rows before applying its existing **4,096-row** detail cap. It now
counts bindings, output schemas and validator references across all tasks first,
then constructs optional detail rows only if the aggregate binding count fits.
Native Definition/binding/link validation and content identity still precede this
decision; sorted traversal, complete counts, UNCHECKED/NOT_RUN dimensions,
omission cause and existing canonical/query-byte guards remain unchanged. No new
API, cache, profile limit, scheduler or authority mechanism was added.

Five focused core controls pass. At 4,096 bindings, exact details remain AVAILABLE;
at 4,097, details are omitted with full counts and **zero optional row-construction
entries**. The test-only counter is not total allocations, memory or validation
work. A reversed two-task fixture (2,048 per task, then one extra binding) proves
aggregate counting, sorted task/input order and exact DATA-producer codec/version/
schema details. Over-cap invalid identity still returns `IDENTITY_MISMATCH`; a
rehashed invalid output binding still reaches exact `MISSING_DATA_EDGE`. The
in-memory report query cap is enlarged only for boundary fixtures so the existing
row cap, not an unrelated query-byte gate, controls the positive; no profile is
promoted or edited.

Read-only review `ses_e7fd9ae0cffeX06NLn2jmjqHlM` found no blocking defect and
confirmed count-before-render as the simpler fix, without bypassing native binding
or graph checks. Its initial exact-error and multi-task/order witness gaps were
addressed and confirmed. No task/profile approval. This does not meter total
report validation/hash/traversal work, pre-admit whole wrappers, or avoid detail
construction before **query-byte** omission when the row count itself fits.
No uncontrolled timing improvement or hard memory bound is claimed.

Final focused `target/lf-dx008-contract-report-row-cap-controls-v3.log`: **5 PASS**.
Serial native v2: **445 PASS / 3 FAIL / 6 ignored** (store remains 96/3/6).
Expanded affected v1: **96 PASS / 4 FAIL** across 100; separate public contract/
command-result cohort v1: **9 PASS**. Logs share prefix
`target/lf-dx008-contract-report-row-cap-`. The original native resource and
predecessor/reuse/completeness failures remain; configured-call success is retained.
Clippy v1 and core/store/runtime formatting pass. The core test executable,
selected sources/logs and public CLI digest are bound in
`target/lf-dx008-contract-report-row-cap-evidence-v1/manifest.json`; actual mixed
source scope is `target/lf-dx008-contract-report-row-cap-source-scope-v1.json`.
Original profiles, protected HEAD/index and all 88 task rows remain unchanged.
Continue proportional wrapper/report-copy and CLI-envelope accounting; actual
LF-DX008/profile exits remain open.

## Configuration-proof ownership transfer at the preceding cut

`ReadValue::into_construction_configuration` now extracts only the retained
configuration proofs of an already verified COMMITTED construction. It rejects
workflow physical views and invalid state/proof shapes, derives and charges the
construction cache key, and uses existing exact-key/allocation release rules.
`Arc::try_unwrap` is the definitive unique-ownership check. A unique value moves
its unchanged proof member; surviving readers receive a proof-only clone after
the unchanged proportional reservation. The entire surviving construction is not
cloned. `joined_prepared` consumes the construction only after reference/report/
failure consumers finish. Native CFG verification, SOURCE agreement, profiles,
permissions and receipt reservations are unchanged. This is not a generic raw
JSON projection or a new authority/cache mechanism.

Native proof controls measure **295 units unique / 29,287 shared** for the
1,718-byte proof (the latter includes the same **28,992** copy reservation).
Measure/exact/one-short/zero cases prove pointer-preserving move versus independent
copy, surviving-reader equality, and no SQL changes across the 14 named tables.
A native reread proves unique extraction evicted/re-authenticated the construction,
while shared extraction kept the exact cached proof. Separate synthetic ownership
controls reject null/state/intent/proof/workflow-view faults and preserve a
same-key/different-allocation cache replacement. These are mechanical guard tests,
not native authentication of the synthetic inputs.

The first full-path diagnostic exposed a real performance regression from moving
an **empty** proof map: cache eviction forced later construction authentication
and a progress query refused before the builder-rejection measurement. That v1
failure remains retained. Empty maps now take the existing fixed 16-unit charged
copy without key allocation or cache eviction—there is no proportional tree to
move. Direct 16/15/0 work controls and a panic-on-reload/pointer test establish
the empty proof's cache retention. This structural exception has no tunable size
threshold or removed charge; the corrected complete-path v3 campaign passes its
three exploratory diagnostics.

Read-only review `ses_e7ff2e4c4ffeTjRYbj7ZVqJcEi` found no blocking production
defect and confirmed verified-member extraction, exact release, definitive Arc
ownership, and charged shared fallback. Requested malformed/replacement controls
were added and reviewed; the empty-map correction was also reviewed as the
simpler alternative to pointless eviction or broad cache policy. The final empty
16/15/0 witness addresses its last nonblocking control suggestion. No task/profile
approval or whole-wrapper/allocator/concurrent-memory guarantee.

The same retained pending real configured SOURCE now reconstructs under the
unchanged **100k** budget at **25,763 units**, versus **120,257** before ownership
transfer. Both original and injected-headroom attempts produce the same
19,944-byte logical value / 20,227-byte hypothetical envelope. No charge weight
was reduced: the uniquely owned proof is not cloned. This remains passive
reconstruction, not writer/commit measurement. Timings are uncontrolled and do not
establish CPU improvement; prior isolated-copy timing/weight caveats remain.

Real configuration/default integration is now **37 PASS**, including the previous
repeated-configured-call refusal. Retained real CLI evidence at
`target/lf-dx008-configuration-transfer-real-replay-v1/` independently completes
that run, removes its source, then inspects and replays exactly with an unchanged
task marker. It retains executable, observations, workspace copy and coherent
inactive backup. The old failure/earlier-cut-positive evidence is unchanged.

Final serial native v3: **443 PASS / 3 FAIL / 6 ignored** (store 96/3/6); SOURCE
controls v7 **9 PASS / 1 ignored**; ownership guards v6 **1 PASS**. Expanded
affected v2: **96 PASS / 4 FAIL** across 100—the four original predecessor/reuse/
completeness failures remain; the configured-call regression is resolved at this
source, not relabeled historically. Clippy v1 and formatting pass. Logs share
prefix `target/lf-dx008-configuration-transfer-`. Release pending measurement v3
passes, and complete-path v3 passes with exploratory budgets: builder rejection
**129,100**, mapped replay/dependencies **108,044**, coverage **104,472** units.
`target/lf-dx008-configuration-transfer-evidence-v1/` binds final selected sources,
debug/release executables, logs, native/real replay measurements and input/output
hashes; `target/lf-dx008-configuration-transfer-source-scope-v1.json` inventories
the actual preserved mixed tree. Profiles, protected HEAD/index and all 88 task
rows remain unchanged. Remaining wrapper/contract-report/envelope work accounting,
loader, memory, deadline/fault/support and actual LF-DX008 exits remain open.

## Configured pending-SOURCE measurements at the preceding copy-only cut

This subsequent iteration adds only an ignored diagnostic and test-only ownership
instrumentation; production copy reservations and semantics are unchanged.
`diagnose_pending_configured_source_assembly_and_serialization` reads the retained
current repeated-configured-call failure through a passive Snapshot. It requires
exactly one pending SOURCE, archives a coherent SQLite input backup and digest,
and measures `initial → joined_prepared → assemble_outcome → into_owned` under
original and exploratory injected outer work. It does **not** measure writer
admission, transaction/prepared append, commit or actual SOURCE finalization; its
next sequence is hypothetical. Both attempts preserve the 14 named table images
and zero connection changes, not whole-database/filesystem immutability.

Final release evidence `target/lf-dx008-configured-source-measurement-v5.log`:

- Original 100k refuses during reservation before the configuration clone marker,
  after **99,878 successfully deducted units**. That is not the exact minimum
  budget or total attempted work; reservation itself was attempted.
- Injected 200k completes reconstruction at **120,257 units / ~11.64 ms** sampled
  native wall time. Retained configuration proofs are **5,743 bytes**; isolated
  reservation + clone + destruction costs **94,848 units / ~53.85 µs**. These
  heterogeneous counts and fixed-order/warmed single samples do not calibrate
  charge weights or justify removing the reservation.
- Logical SOURCE data is **19,944 bytes**. After retiring the native meter, the
  normal successful-run envelope constructor/serializer produces **20,227 bytes /
  ~100.6 µs**, below the sample's 65,536-byte query cap. Success metadata is
  hypothetical: this is not an actual CLI success, enforced envelope guard,
  charged serialization, total allocation or hard-memory witness.
- The raw construction allocation has **two strong owners** at the copy boundary.
  This counts neither owner identities nor all retained member state. It is an
  ownership-optimization lead only: exact cache key/allocation matching and
  surviving-reader semantics must be proved before transfer. No ownership or
  weight optimization was implemented in this iteration.

Review `ses_e7ffed46dffeG90FjqTVs6bc84` found no blocking defect and requested
stronger diagnostic completion/input binding and clearer metric labels. Those
were corrected and confirmed: PASS now requires both original-budget refusal and
actual headroom reconstruction, not two errors. Input uniqueness/backup digest
and clone-boundary/deducted-work/copy-and-drop labels are explicit. The earlier
v1/v2 measurements retain their weaker scope; v4 backup-API compile failure is
retained. No task/profile approval. Actual failed CLI workspaces and earlier-cut
positive remain the previous iteration's distinct evidence.

Final native `target/lf-dx008-configured-measurement-native-v2.log`: **442 PASS /
3 FAIL / 6 ignored** (store 95/3/6); focused SOURCE v6 **9 PASS / 1 ignored**;
explicit release diagnostic v5 **1 PASS**; Clippy v1 and formatting pass. Expanded
affected remains the prior production-identical **95 PASS / 5 FAIL** across 100;
it was not rerun for these test-only diagnostics. Final binaries, selected source/
log hashes, input/output file hashes and retained diagnostic directory are bound
by `target/lf-dx008-configured-measurement-evidence-v1/manifest.json`; the actual
mixed-tree inventory is `target/lf-dx008-configured-measurement-source-scope-v1.json`.
Next investigate exact-cache configuration-proof ownership transfer using existing
primitives, without copying an entire surviving construction or deleting charges.
Profiles, protected HEAD/index and 88 task rows remain unchanged; all other task,
memory, wrapper/report/envelope, loader and release obligations remain open.

## SOURCE configuration-proof copy reservation and preceding refusal

The wrapper audit found a concrete unreserved clone in `joined_prepared`:
optional `configuration_resolutions` was copied into the SOURCE return without
proportional copy reservation. It now calls private
`copy_configuration_resolutions`, which uses the existing
`read_operation::copy_value` before cloning. No weights, profile, schema, trust or
permission rules changed. This closes that copy-reservation gap, not aggregate
wrapper pre-allocation admission, contract-report construction, or CLI-envelope
accounting.

The new native store control creates a fresh configured compile construction
under the live owner. Existing CFG-1 lowering produces a six-layer proof with
Unicode/escaped text; its Definition ID is recomputed and native construction
commit verifies the retained proof and effective configuration. The checked native
construction supplies the copy input. A test-only marker proves exact copy work
reaches the clone, while one-short/zero fail before it. The measured **1,718-byte
proof costs 28,992 current cooperative units**; this heterogeneous meter count is
not calibrated CPU/allocator traffic. Actual SOURCE completion retains the proof,
and passive inspection/replay are equal. This control uses synthetic process
testimony and covers configured **compile**, not real configured task execution.
The initial malformed layer-order fixture failure remains retained.

Read-only review `ses_e800c1e33ffeJrMoKLUdJp7kqF` found no blocking defect in the
reservation/helper control and confirmed existing native APIs suffice. Exact
negatives are helper-boundary witnesses, not aggregate `joined_prepared` refusal
ordering. No task/profile approval. Real config/default integration was then run,
not inferred from the helper: **36 PASS / 1 FAIL** across 37 cases. The repeated
configured-task-call run now refuses with `RESOURCE_LIMIT` at the unchanged
candidate. This is a live blocker, not a reason to delete the charge or raise a
limit to force PASS.

`target/lf-dx008-configuration-copy-repeated-comparison-v1/` retains a reproducible
current failure, earlier-cut CLI positive, both executables/digests, workspace
copies and coherent inactive SQLite backups. In each case two task completions
and the workflow terminal (sequence 36) exist; current SOURCE has no terminal,
whereas the archived earlier-cut SOURCE terminal is sequence 37. The archive is
`target/lf-dx008-authorization-fixture-v1/flow`, so this is **not single-change
isolation**. The earlier config-suite failure's automatic temporary workspace was
not retained; the later explicit reproduction is the retained workspace evidence.
No first-suite workspace preservation is claimed.

Final focused SOURCE v3: **9 PASS**. Serial native v1: **442 PASS / 3 FAIL / 5
ignored** (store 95/3/5). Expanded affected v1 includes the former 63 cases plus
37 real configuration/default cases: **95 PASS / 5 FAIL** across 100. Its five
failures are both unchanged predecessor restatements, reuse request 5,
completeness, and the configured repeated-task-call SOURCE refusal. Logs share
prefix `target/lf-dx008-configuration-copy-`. Clippy v1 and formatting pass.
Release complete-path diagnostics v1 pass only under exploratory injected work:
builder rejection **129,100 units** (16 more for its empty proof object), mapped
replay/dependencies **108,044**, coverage **104,472**. No profile qualification or
timing improvement is claimed.

`target/lf-dx008-configuration-copy-evidence-v1/` archives debug/release tests,
selected input/log hashes, measurements and retained diagnostic workspace paths.
`target/lf-dx008-configuration-copy-source-scope-v1.json` inventories the actual
protected-HEAD-plus-mixed-tree cut. Protected index, original profiles and all 88
task rows remain unchanged. Next: measure complete configured SOURCE clone and
serialization cost and assess ownership alternatives/defensible profile capacity
without deleting reservations. Other wrapper/report/envelope, loader, memory,
deadline/fault/support and actual task-exit obligations remain open.

## SOURCE ownership audit: preceding deferred-workflow cut

The audit separated native SOURCE composition from the CLI's command envelope.
`flow-cli/src/main.rs` builds and serializes `command::envelope` after command
execution returns; `commands/source.rs` hands back native data/outcomes after
runtime finalization or passive replay. This later serialization is outside the
native read-operation meter. No CLI-envelope or `query_bytes` contract change was
made. Existing historical references to “whole-envelope pre-copy” must not be
silently treated as proof that this separate outer boundary is closed.

A concrete native ownership-order issue was addressed using the existing
`ReadValue`, not another cache/proof mechanism. `JoinedSource` now retains its
authenticated workflow separately, with a null slot in its wrapper. Failure
diagnostics borrow the same workflow; terminal body and terminal authentication
still take its actual committed sequence. SOURCE composes complete wrapper,
workflow and command byte/node/depth admission **before** calling
`into_owned_releasing` for the workflow. That unchanged helper releases only the
exact uniquely transferable cache allocation; surviving readers retain it and
require the same precharged clone. Workflow cache-key construction remains
charged. Command transfer and all native authority checks remain intact.

The byte-bound control now also retains a surviving workflow reader in a third
case. Compile, unique-workflow run and surviving-workflow run all refuse one byte
short during SOURCE assembly with zero SOURCE workflow-transfer attempts; exact
admission returns the unchanged full result, preserves the reader and supports
passive replay. A test-only counter covers entry to this transfer, **not allocator
traffic**. Initial workflow verification/materialization, wrapper construction,
contract reports, failure projections and their allocations are not eliminated
or proven pre-admitted by this reorder. Expected content still shares native
assembly; canonical sizing independently measures bytes.

Read-only review `ses_e8015a5b3ffexg4qA1WdVMryVh` found no blocking production
defect and confirmed unchanged failure extraction, actual terminal sequence,
combined admission ordering, charge/key construction and helper semantics. Its
limits remain explicit: SOURCE controls do not independently measure clone
charges or cache eviction; those follow unchanged helpers and separate controls.
No task/profile approval. The v1 compiler failure from an optional borrowed
failure field and v2 unit-fixture missing workflow child ID are retained. The
existing synthetic logical-shape fixture now supplies the child ID and deferred
`ReadValue`; null/nested workflows, Unicode/escaping and surviving command readers
still match full-tree canonical length/node/depth.

Final focused `target/lf-dx008-source-deferred-workflow-controls-v3.log`: **8 PASS**.
Serial native v1: **441 PASS / 3 FAIL / 5 ignored** (store 94/3/5); affected v1:
**59 PASS / 4 FAIL**. Logs share prefix `target/lf-dx008-source-deferred-workflow-`.
Original native resource and Python/YAML restatement/reuse/completeness failures
remain. Clippy v1 and formatting pass. Release complete-path diagnostics v1 pass
only with their exploratory injected budgets: builder rejection **129,084 units**,
mapped replay/dependencies **108,044**, coverage **104,472**—unchanged work counts,
not an original-budget solution or timing/allocator improvement claim. Final
debug/release executables, selected sources/log hashes, diagnostic measurements
and retained workspace paths are in
`target/lf-dx008-source-deferred-workflow-evidence-v1/`; the mixed-tree source cut
is inventoried in `target/lf-dx008-source-deferred-workflow-source-scope-v1.json`.
Profiles, protected HEAD/index and all 88 task rows remain unchanged. Remaining
wrapper-wide pre-copy accounting, CLI envelope/serialization, loader accounting,
surviving-handle memory, deadline/fault/support reconciliation and actual LF-DX008
exit/review remain open.

## First SOURCE logical-return byte admission (preceding test-only cut)

`first_source_finalization_admits_exact_return_bytes_before_writing` creates
fresh same-owner compile and run cases using the existing explicitly synthetic
store fixture. A separate normal-bound operation assembles the expected SOURCE
value without a terminal write; canonical serialization establishes its exact
byte length. Expected content uses the **same** native join/assembly implementation,
so this is an admission witness, not an independent semantic-result oracle.

Each bounded attempt starts a fresh outer operation/cache. Only the inherited
logical `limits.bytes` is injected; the store's original historical metadata and
prospective-write profile is unchanged. At one byte short, both cases return
`RESOURCE_LIMIT` with unchanged connection `total_changes()` and ordered typed
images of the 14 named persistent tables. Two `cfg(test)` markers around return
assembly/ownership transfer establish that the complete native join passed and
the refusal occurred during return assembly, not at an earlier proof gate or
terminal replay. With the exact bound, actual first finalization returns the
complete expected value; passive inspection/replay remains identical afterwards.
Measured logical return sizes are **2,178 compile / 9,274 run bytes** at this cut.

Read-only review `ses_e801fecf6ffeHJCrecKt5xhSGP` found no blocking defect and
confirmed named-gate reach and fresh operation-local caches. Existing native
assembly/transaction paths suffice; the only source-path additions are test-only
markers, not production semantics. No task/profile approval. These controls do
not establish `query_bytes`, CLI envelope, node/depth, total allocation or valid
supported-profile bounds. No-SQL-row-change evidence is not whole-database,
filesystem/WAL, crash or physical-commit atomicity evidence.

Final focused `target/lf-dx008-return-bound-authorization-v2.log`: **6 PASS**.
Serial `target/lf-dx008-return-bound-native-v1.log`: **441 PASS / 3 FAIL / 5
ignored** (store 94/3/5). Affected
`target/lf-dx008-return-bound-affected-v1.log`: **59 PASS / 4 FAIL**. Original
native resource failures and unchanged predecessor/reuse/completeness failures
remain. Clippy v1 and formatting pass. Selected source/input/log hashes and the
archived final test binary are in `target/lf-dx008-return-bound-evidence-v1/`;
actual preserved mixed-tree inventory is
`target/lf-dx008-return-bound-source-scope-v1.json`. Profiles, protected HEAD/index
and all 88 task rows remain unchanged. Whole-envelope/loader accounting,
surviving-handle memory, remaining deadline/fault controls, support reconciliation
and actual source-bound task exit/review remain open.

## First run-workflow SOURCE finalization (preceding test-only cut)

The finalization fixture now shares `prepare_live_source` and a common control
between compile and run. The run counterpart uses native `begin_workflow`, task
admission with the immutable environment's interpreter/ABI/bootstrap identities,
admitted launch/process registration, committed execution permission and
`authorize`, worker-envelope/output validation through `commit_task_completion`,
and `finish_workflow`. The protocol-shaped completion declares integer **9**;
the completed workflow independently asserts that output. SOURCE is still
unterminated when its first finalization controls start. All process identities,
spawn paths and completion testimony remain explicitly synthetic store-boundary
inputs, not real Python execution or executable measurement.

Compile and run each reach all five previously named TEMP-trigger write faults,
restore the 14 named table images, and pass cold exact/one-short/zero pre-handoff
admission controls. Measured admission is **5,960 units compile / 21,093 run**;
post-handoff DML/commit work remains unmeasured. The entire returned run workflow
equals the independently earlier `finish_workflow` result, not just its scalar.
Same-owner repeat, a single SOURCE terminal, and passive inspection/replay pass.
Both controls warm authenticated joins, then expire the unchanged inherited
reader lifetime and refuse without SQL changes. Review confirmed that refusal
occurs at operation entry: this does **not** establish cache-hit rejection inside
a proof, mid-proof expiry or owner expiry.

Read-only review `ses_e802887eeffeSuXbQtD5722q4y` found no blocking defect and
confirmed native permission and worker-envelope/output validation are exercised;
existing APIs suffice without new core machinery. Its limits remain controlling:
no real-worker execution, warm-cache rollback safety, physical COMMIT/I/O/crash
failure, whole-database equivalence, or exact/short public response-size refusal.
No task/profile approval. Initial v1 used a nonexistent records column; v2 used
the raw current bootstrap-file digest instead of the immutable environment's
declared bootstrap identity and correctly failed spawn admission. Those failures
are retained. The corrected synthetic fixture reads `canonical_body` and uses
the environment's expected bootstrap identity; it does not claim to execute that
bootstrap. The v4 broad-name focused filter also ran one unrelated proof test;
only its two named finalization controls are counted as such.

Final module evidence `target/lf-dx008-run-finalization-authorization-v5.log` is
**5 PASS**. Serial `target/lf-dx008-run-finalization-native-v1.log` is **440 PASS /
3 FAIL / 5 ignored** (store 93/3/5). Affected
`target/lf-dx008-run-finalization-affected-v1.log` remains **59 PASS / 4 FAIL**,
retaining all original-candidate failures. Clippy v1 and formatting pass. The
unchanged reviewed test-source digest is
`a6d6731de6f404d722adfeeefc90d8c8897e4391fdf474b5f6dd08ba93c0871f`;
`target/lf-dx008-run-finalization-evidence-v1/` binds final selected sources,
fixture manifest, logs and archived test binary. The full preserved mixed-tree
inventory is `target/lf-dx008-run-finalization-source-scope-v1.json`. Original
profiles, protected index/HEAD and all 88 task rows remain unchanged. No production
code changed. Return-bound refusal and deadline/fault gaps, whole-envelope/loader
accounting, surviving-handle memory, support reconciliation and actual task exit
remain open.

## First compile-only SOURCE finalization: earlier reached statement-fault cut

The later test-only cut adds
`first_compile_finalization_rolls_back_reached_write_faults_and_replays_once`
in `source_authorization_tests.rs`. The older historical-owner refusal and live
repeat tests cannot substitute for the first terminal write: this control creates
a fresh SOURCE, approval, construction and launch through native store APIs under
one live owner, and first asserts its terminal sequence is absent. Definition and
source-map inputs come from the hash-checked authorization fixture. Process
identity/exit are explicitly **synthetic native controller testimony**; this is a
store-boundary fixture, not evidence that its synthetic builder path executed or
that a real worker repeated this journey. Real worker fixtures remain separate.

Five connection-local TEMP triggers abort actual finalization writes: terminal
fact insertion, workspace-header sequence update, SOURCE projection insertion,
workspace projection insertion, and source-command terminal update. A TEMP marker
insert plus SQLite update-hook counter proves that each named trigger ran, even
though its marker row is rolled back. Every call returns `STORAGE_IO`; ordered
typed images of the same 14 named persistent tables return to their initial
state. Earlier writes inside the transaction therefore do not survive the later
faults. This is not zero `total_changes()` on rollback, whole-database/filesystem
equality, persistent-trigger execution, or physical-media/COMMIT-I/O fault evidence.
No production security setting or SQL trigger policy changed.

Each fault uses a fresh outer read operation. All five measure **5,960 units of
cold pre-handoff admission**. `commit_handoff` stops cooperative charging before
the DML tail, so these are deliberately not total finalization/write/commit costs.
One-short and zero refuse with unchanged persistent table images **and** unchanged
connection change counts. With exactly the measured admission work, first
finalization succeeds through outer finish and equals the writer's authenticated
public outcome. Same-owner repeat produces the same result, one terminal fact
exists, and an independently reopened passive reader reconstructs identical SOURCE
inspection/replay with unchanged named table images. Warm successful-proof rollback
safety and first finalization of a `run_source` workflow are not demonstrated.

Independent read-only review `ses_e8034b5e5ffe9IlScgce15c9aY` confirmed all five
named DML gates and the simpler native-store/TEMP-trigger approach, while finding
unchecked fallible hook registration/removal and insufficient final evidence/source
binding. Both hook results now unwrap; a retained final evidence manifest binds
selected source, fixture manifest, logs and archived test binary. The reviewer
confirmed those corrections and the explicit pre-handoff accounting label. No
task/profile approval. Earlier v1–v4 logs, including unused-result warnings and
pre-format source layouts, remain retained rather than relabeled as final evidence.

Final evidence: `target/lf-dx008-first-finalization-evidence-v1/manifest.json` and
its archived `native-tests`; focused
`target/lf-dx008-first-finalization-authorization-v5.log` **4 PASS**; serial
`target/lf-dx008-first-finalization-native-v2.log` **439 PASS / 3 FAIL / 5 ignored**
(store 92/3/5); affected
`target/lf-dx008-first-finalization-affected-v1.log` **59 PASS / 4 FAIL**. The
original native resource failures and Python/YAML predecessor restatement, reuse
request 5 and completeness failures remain. Clippy v1 and formatting pass. No
production code, profile or permission change was needed. Source is protected
HEAD plus preserved mixed staged/unstaged/untracked work, inventoried in
`target/lf-dx008-first-finalization-source-scope-v1.json`; this is not isolated
qualification. Remaining work includes the run-workflow counterpart, broader
fault/deadline/return-bound witnesses, whole-envelope/loader accounting, memory
and supported-profile reconciliation before an actual source-bound LF-DX008 exit.

## Direct source authorization controls (preceding test-only cut)

`tools/prepare_authorization_fixture.py` created the new immutable
`tests/fixtures/store/source-authorization-controls-v1/` fixture through real
compile-only, rejected run and successful run commands. Compile/rejection did
not execute a task; only the successful run created the marker. All three
source files were removed before native inspection replay. Execution and replay
exit codes are 0/2/0; exactly one workflow and task completion exist. The fixture
uses SQLite's backup API for a coherent inactive metadata copy, excluding WAL/SHM,
and retains file hashes, public envelopes, native terminal facts, executed-binary
digest and selected input hashes. This is limited provenance, not a complete
qualification closure or a general backup/restore witness. Native execution,
archived CLI, observations and backup remain in
`target/lf-dx008-authorization-fixture-v1/`.

`source_authorization_tests.rs` adds three direct controls, without changing
production authorization logic (only a `cfg(test)` module inclusion):

- Compile-only success and authentic run rejection both refuse publication
  authorization cold and warm. Public inspection authenticates each result;
  compile inspection explicitly distinguishes a present null workflow from a
  missing field. A successful run supplies the independent authorization positive.
  Exact/one-short/zero current cooperative-work probes pass: compile refusal
  costs 3,496 units and rejected-run refusal 18,207 at this source. These are not
  calibrated proportional authentication costs.
- Seven independently rehashed rejected-terminal mutations run cold and warm
  (14 probes): diagnostic validation, construction disposition/request binding,
  rejection origin, shutdown, diagnostic-code disagreement and an authentic but
  wrong-builder receipt. That receipt independently passes native terminal
  verification. Raw fact reads admit every altered canonical body before the
  authorization verifier returns `CORRUPT_STORE`. Savepoint repair in the same
  operation restores the ordinary authorization refusal: neither failed proof nor
  rejection refusal is treated as a cached capability.
- Four fresh-operation compile-terminal mutations challenge a well-typed wrong
  construction sequence, authentic wrong-construction definition reference, and
  one-sided workflow ID/sequence substitutions. They pass raw fact authentication
  and fail native history agreement before compile-only operation-kind refusal.
  Each repair is reauthenticated in a fresh operation. These controls do not
  claim arbitrary successful-proof cache invalidation under database mutation.

No-mutation evidence is ordered typed images of 14 explicitly named relevant
tables plus connection `total_changes()`, not whole-database/filesystem equality.
The initial v1 controls incorrectly assumed compact completed terminals contained
`command`; that failed log is retained. Completed terminals instead carry compact
references; command checks now use verified public output. Independent review
`ses_e8040c787ffeGYm7ra5vY5cse6` found no blocking production defect and confirmed
the existing native verifier is the simpler appropriate path. Its sequence-type
finding was corrected from a malformed numeric value to a well-typed incorrect
decimal string; the reviewer confirmed the correction. No task/profile approval.

Final focused evidence `target/lf-dx008-direct-authorization-controls-v4.log`:
**3 PASS**. Final serial workspace campaign
`target/lf-dx008-authorization-native-v2.log`: **438 PASS / 3 FAIL / 5 ignored**
(store 91/3/5). Affected integration
`target/lf-dx008-authorization-affected-v1.log`: **59 PASS / 4 FAIL**, preserving
original-candidate completeness, reuse-request-5 and both predecessor restatement
failures. This integration predates only the reviewed test-only sequence-type
correction; final native/focused tests and Clippy include it. Clippy v1 and Rust
formatting pass. Source is protected HEAD plus the preserved mixed staged,
unstaged and untracked tree; the final authorization source-scope manifest records
that actual cut without modifying the index. Original profiles and all 88 task
rows remain unchanged. First-finalization/write-fault controls, whole-envelope
and loader accounting, surviving-handle memory and actual task exit remain open.

### Current Store fixture selection

The current SOURCE authorization controls and the current mixed-version task-log
control copy `tests/fixtures/store/source-authorization-controls-v2/` into scratch
workspaces. Its eight pinned files were captured on `cfa2fedbae048b859b19a6ef55b22356f5be4c2d`
through the same native compile, reject, run and passive inspect sequence, using
the unchanged candidate profile. The recorded paths are synthetic capture inputs,
not replay prerequisites. The manifest's legacy `source_scope` wording is inherited
from the generator; the capture was verified against that exact source tree.

The ten v1 files, including the SQLite WAL and SHM sidecars, remain in the
recorded source history and private archive. Recorded-cut replays must use
their own pinned inputs. In particular, the ignored task-log compatibility case
still requires its explicitly provisioned predecessor reader and separate v1
workspace; it does not use this authorization fixture.

For a future capture, use the development Python test dependencies and run
`tools/prepare_authorization_fixture.py` with an absolute `--flow` and its
`--flow-sha256`, an absolute `--interpreter` admitted by the profile, and
separate fresh `--out` and `--fixture-out` directories directly under `target/`.
The recipe does not replace checked-in fixtures. Review a new capture and its
provenance separately before selection; generation is not an approval or a
byte-for-byte reproduction procedure.

## Launch receipt loader audit: one exported body, unchanged reservations

The loader audit found a concrete redundant allocation, not justification for
removing the upstream reservation. `launch_record.rs::load` previously fetched
the launch projection body and matching authoritative fact body into two Rust
`Vec<u8>` buffers, then compared them. It now compares the two bounded BLOBs in
their joined SQLite row and exports only the matching projection body. Boolean
inequality returns corruption before export. Metadata authority agreement is
checked before payload export; SHA verification, parsing, canonical encoding,
state/process/exit validation and body/metadata agreement remain unchanged.

Both columns are `STRICT NOT NULL BLOB`, so this is byte equality, not text
collation or a digest-string shortcut. One-sided digest disagreement is refused
at metadata agreement; matching digest strings with unequal BLOBs still refuse.
Matching BLOBs with forged digests still reach and fail SHA authentication.
No table, schema, profile, native permission or success authority changes.

The old comment saying the preflight “charged” bodies was corrected: it admits
document/scalar lengths before allocation, **not proportional cooperative work**.
The existing caller reservation stays intact. BLOB comparison, copying, SHA,
JSON parse and canonical validation are still not fully charged proportionally at
the loader boundary. This iteration deliberately does not invent replacement
weights or claim that absence of an input clone removes authentication work.

Three direct controls in `launch_record_tests.rs` pass in
`target/lf-dx008-launch-joined-body-controls-v6.log`:

- The real hash-checked scalar fixture reconstructs exactly, verifies its terminal
  receipt and retains historical INTENT selection. On its 820-byte receipt,
  current load costs 115 cooperative units and exports **820 explicit body bytes
  instead of 1,640**. The test-only counter covers this one Rust-owned exported
  buffer, not SQLite buffers, scalar strings, parsed JSON, canonical buffers,
  allocation count, total traffic or peak RSS.
- Sixteen independent faults cover unequal projection/fact bodies, kind/entity/
  owner/request disagreement, one-sided and paired digest changes, body-length
  mismatch and oversized scalar admission. Independently rehashed matching bodies
  additionally challenge noncanonical encoding, root shape, process shape and
  invalid exit status. Process copies are changed consistently so an unrelated
  process-equality failure cannot substitute for the process-schema gate. These
  are mixed pre-export and post-decode checks, not all “before decode.”
- Exact/one-short/zero **document-byte and current cooperative-work** bounds stay
  enforced, with pre-export refusal on document admission. A warmed finite outer
  operation expires under the unchanged reader lifetime and refuses through
  outer finish. These are not exhaustive structural-limit, mid-proof-expiry or
  proportional CPU/allocation-accounting witnesses.

Fault calls make no SQL changes; savepoint rollback restores header state and
the original body. Independently rehashed malformed-body probes reach native
structural/canonical checks rather than failing only the byte/digest joins. The
first control compilation failed on `usize: FromSql`; its failed v1 log is
retained, and the final control uses checked conversion from the SQL integer.

Read-only review `ses_e80613394ffeNAABD8CV8mthK6` found no concrete defect in the
scoped optimization; its targeted digest/structural-control gaps were addressed.
No task/profile approval was granted. Existing metadata preflight, metadata joins
and payload fetch remain multiple statements: the payload equality is within one
joined row, **not a new cross-statement snapshot/concurrency guarantee**. Native
operations install a meter, not a database read transaction; this audit does not
solve the older preflight/fetch race.

`target/lf-dx008-launch-one-body-complete-paths-v7.log` records three ignored
complete-path diagnostics passing under their explicitly injected work headroom;
the matching directory retains the executable, selected native-source/input
hashes, measurements and final workspace paths. At this source, complete builder
rejection costs **129,084 units / ~34.8 ms** sampled call time, combined mapped
replay/dependencies **108,044 / ~23.9 ms**, and complete coverage **104,472** units.
The BLOB comparison adds three VM units per load, so the first two complete-path
counts rise by 84 versus the preceding one-body-free source, despite removing
the extra exported body. This illustrates why the heterogeneous work meter is
not CPU or allocator traffic. No timing improvement, calibrated replacement
weight or supported budget is claimed from uncontrolled samples.

Final campaigns: `target/lf-dx008-launch-one-body-native-v5.log` is **435 PASS /
3 FAIL / 5 ignored** (store 88/3/5); that campaign predates only renaming the mixed
corruption test, with unchanged assertions. The renamed focused controls v6,
Clippy v6 and formatting pass. `target/lf-dx008-launch-one-body-affected-v6.log`
is **59 PASS / 4 FAIL** across 63 cases, explicitly retaining the original-100k
Python/YAML restatement, reuse request 5 and completeness failures. The original
three native resource failures also remain. Existing profiles, exact-bound
regressions, historical evidence and protected source/index state remain intact.
