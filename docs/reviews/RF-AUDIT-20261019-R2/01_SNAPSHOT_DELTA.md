# What changed, and what the handoff must change
## Scope and evidence
Compared the supplied old `RustFlow.tar(1).gz` with new `RustFlow.tar(2).gz`, and reconciled the reattached audit with `session-ses_eacf(1).md`. The new archive SHA-256 is `771c6b59f2d4fc726074fea7bdf103c9ea9f9f216a1b3ce333fcbdae479a37a3`. Full input hashes are in `evidence/inputs.json`.

The safe extraction inspected 5,679 old and 5,690 new regular project files after omitting Git internals, virtual environments, disposable build directories and non-regular archive members. There are **11 added, 38 changed and no removed files** in that extraction. This is a defined extraction comparison, not a claim that only 49 repository entries of all types changed. Baseline and qualification regular-file contents are unchanged. Native caches, historical executables and the live harness configuration are not recreated.

The new transcript is a continuation segment of the same session, not an independently complete history. Its header reports an update at **19 October 2026, 14:56:45 Pacific**. Later live edits are unknown. Paths in evidence refer to the supplied snapshot; the initial prompt requires a live reread.

## Corrections that should be preserved
**Provider dispatch:** `task_worker.rs::bind_sdk` now selects the separate provider executor; ordinary and provider field contracts are separated. Four fresh first-field-gate probes match the intended split. The transcript reports 20 driver workflow tests and a Rust workspace run with 149 passing tests summed across 39 summaries (including documentation tests), before subsequent edits. This supersedes RF-A13's old unwired-selector diagnosis. Do not reapply its old fix. [N05; gate probe; transcript 3473–3952]

**Provider layering and identities:** Physical HTTP/text artifacts and URI policy live in runtime; model/core/store no longer contain the two providers' names or scripts under the delivered source-text guards. Two guards pass here. `provider_operation` is now an explicit implementation variant with semantic and implementation identity separation. The correct handoff is “preserve the optional seam, fix its unfinished boundary, stop registry expansion as the default product direction”—not “remove every provider abstraction.” [N07/N15/N17]

**Logical resource interface:** `--resources` and `--allow-resource` replace the earlier HTTP-specific six-tuple CLI. Descriptions and permissions are separate. Existing docs still mention the old interface, and need targeted correction. [N12/N16]

**Storage identity:** New `lf/2` development code uses a physical catalogue-token digest, explicit record-contract manifest, and raw SQL provenance. It does not reinterpret `lf/1`. The old audit's advice to evaluate a future successor is stale: now finish/review the in-flight successor or deliberately quarantine it, preserving all old readers/stores. Do not write another compatibility layer or silently revert the new header. [N08–N11/N18]

**Provider claims:** The completion wrapper distinguishes a provider PASS from executed native checks and actual publication. This is a useful boundary, not a completed native check/publication system. [transcript 3379–3434]

## Still present in fresh observations
The SDK remains compact; its source is **20,377 bytes**, and `task` still has `(function=None, **options)`. A rejected task declaration still leaves a dangling edge and consumes its occurrence counter. A task from an imported module is rejected. An ordinary credential-bearing task returning the harmless scalar 42 is rejected. Construction stops at 1,024 calls. These are SDK probes, not native launch tests. [N03/N19; `evidence/sdk_probe_new.json`]

The larger maintenance premise has not been adopted. Root AGENTS and todo are byte-identical across this delta; the former still contains historical starting-point and license wording, and the latter still points to superseded provider/schema targets. The initial handoff therefore adopts direction before further feature expansion. [N01/N02; delta]

All shipped provider artifacts still enter the builder environment. Contract-ID separation does not imply independent whole-workflow environment identities. [N04]

## New immediate readiness concerns
**R2-N01 / P1: finish binder rejection and atomicity.** The transcript's later independent review identifies possible panics from unchecked mutation of primitive candidate tasks. A retained red test actually fails first because null input becomes `{"tasks": null}` before rejection. The supplied source now clones, checks object fields and commits at the end; later edits pass profile limits into the binder. There is no subsequent green native run in the supplied transcript. This is a patch requiring fresh verification, not a proven current panic or a proved fix. Test each malformed input independently and through the real builder/native cleanup path. [N06/N14; transcript 4447–4523, 4703–5010]

**R2-N02 / P1: validate descriptor grammar before sealing/admission.** The review finds incomplete report/input/credential shape validation. The last edits add semantic_revision, mandatory fields, credential restrictions and report grammar checks. These changes are newer than the broad passing runs. Test malformed report declarations, reserved/cross-set names, scalar/null constructor inputs, supported capability/grammar limits, and semantic-ID behavior. `seal_descriptor` still starts with dynamic mutable indexing: do not infer all public constructors are non-panicking from the binder patch. No CLI exploit is established here. [N07; transcript 4477–4495, 4770–5010]

**R2-N03 / P1: reconcile active authority with actual formats.** Root todo still says old guards remain active; the source now writes lf/2. Active provider docs still describe a magic Python implementation and removed CLI. Update effective documentation and task lookup before autonomous continuation. [N01/N02/N12/N18]

## What is not established
No new or modified qualification/ file appears in the comparison. Older failed integration evidence remains failed. The new transcript includes useful successful native runs, but also later code changes and a later failing test. Neither this package nor those earlier passes certify the final native build. No Rust toolchain is available in the review environment. The executing agent must run fresh affected native tests on its prepared machine.

No claim is made that a new session, a context file, or an added tool guarantees permanent alignment. The corrective mechanism combines explicit scope, discoverable local instructions, positive user journeys, bounded negative tests and premise-aware review.
