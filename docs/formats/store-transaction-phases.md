> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Critical store transaction phases — RF-A03 review map

The local source phase annotations and this map identify the first effect,
rollback boundary, durable commit, retained residue and cleanup owner. They do
not create another writer, generic transaction framework or recovery policy.
N09/N10 are historical header/SQLite locators; current entry points below are the
live boundary. Existing owned capabilities and chronological preparation suffice;
splitting them into unrelated helpers would obscure rather than clarify review.

## Source entry map

| Journey / local source | Validation and preparation | First effects / commit | Error residue, cleanup and acknowledgement |
|---|---|---|---|
|`workspace::Initializer::{prepare,commit,finish}`|Validate profile/engine/intent; owner; bootstrap identity/replay; complete genesis fee before SQL inserts|Prepare persists bootstrap request/creates/configures DB; commit atomically publishes SQL genesis; finish separately installs/syncs format descriptor|SQL genesis may exist without usable descriptor/ACK. Same intent recovers same lineage. Explicit SQLite close precedes receipt; error-drop order closes connection before guards/owner. No live WAL/SHM deletion|
|`sqlite::connect`, `workspace::admit_write`|Actual linked-engine preflight and defensive configuration; filesystem/WAL capacity|Writer initialization can enable WAL; write admission may checkpoint existing WAL|These helpers are not pure validation. Neither grants command acceptance or execution; read connections do not enable WAL|
|`source_capture::{prepare_source_capture,PreparedSourceCapture::install,commit}`|Owner, UTF-8/capture budget/identity/intent equality|Prepare commits SOURCE_CAPTURE_INTENDED; install retains/syncs exact bytes; commit delegates terminal context registration|Interrupted/different source staging remains/refuses. Installed bytes can outlive failed metadata registration. Capability drop closes ownership, not source data; same-intent valid retry reuses bytes|
|`workspace::register_context_record_with_reply`|Domain, retained source/reference closure, immutable identity/replay; transaction owner recheck and complete reply/counter/byte fee|Record insertion is first command SQL mutation; fact/receipt/projections/counters share immediate transaction and commit handoff|Late errors before commit roll back metadata, not already installed source. Post-commit path validation may fail after durable receipt; resolve original intent|
|`constructions::commit_construction`|Owner, exact proposal/replay, source/map/graph/CIDs; full logical+compact representation and aggregate fee|Immediate transaction inserts/deduplicates members, then rollback-protected provenance/output validation and fact/receipt/index/projections|Not all validation precedes writes: late verification still rolls back the transaction. SQLcommit precedes final path check. No worker execution spans this transaction; unresolved construction is not permission to reimport|
|`artifacts::{begin_bound_stage,register_artifact_stage,install_blob_inner}`|Owner/root/inode, registered stage and durable successful quiescence; native validator and hash share stability interval|Create/sync stage before registration; each registration is its own durable transaction. Install uses NOREPLACE rename or verifies equal object before owned-stage unlink, then directory sync|Multi-stage registration can retain a legitimate prefix. Rename/unlink errors may leave an object without returning InstalledBlob. Only after directory/final-entry proof is a DURABLE_UNREFERENCED capability issued, never a Result. Drop closes FDs, not orphan bytes|
|`task_completions::commit_task_completion_inner`|Authority/proposal/privacy/replay, complete managed slots and installed/retained capability proofs; transaction rechecks local exit/admission and prepares all sequences/fees|First output SQL write is output_slots::write; every output prefix, terminal receipt, counter and admission release commits together|Previously installed blobs survive SQL refusal as unreferenced orphans. Rollback leaves ADMITTED/null terminal reservation. SQLcommit is before path-check/ACK; an error there does not imply rollback or authorize task rerun|
|`publication::{prepare_publication_inner,accept_publication,commit}`|Prepared typed mutation, owner/parent/proof checks; exact deduplicated insertions, final counters, reply and fee before inserts|Records/fact/intent/candidate-or-acceptance/head/projection update share one transaction; commit_handoff transfers cooperative budget responsibility before commit|Precommit fault rolls back every record/head/receipt. Postcommit lost ACK resolves the original intent, even after later accepted heads. No filesystem output install or provider validation is implied|
|`stage_quarantine::{prepare_stage_quarantine,PreparedStageQuarantine::retain,RetainedStageQuarantine::commit}`|Explicit retained-stage request, native registration/process/guard proof; typed prepare/retain/commit capability transitions|Durable retention intent, owned rename/sync, then terminal retained metadata|Retained bytes are not Results or reservation release. Failure can retain pending intent/renamed bytes; same-intent recovery revalidates. Cleanup never deletes arbitrary Python-selected paths|

Alias/external declaration helpers prepare four ordinary registrations; the
context-registration row above applies to each. They are not atomic groups:
existing reviewed partial-prefix/replay/birth rules remain. Scalar/file task
outputs and native acceptance likewise retain their distinct authority meanings.

## Named reached-stage fault matrix

| Stage / fault | Actual oracle and named evidence |
|---|---|
|Admission before storage/producer effects|`test_store_cli.test_actual_unreviewed_linked_sqlite_rejects_before_workspace_creation`; managed-output exclusive stage ENOSPC proves no producer release/registration|
|Durable intent, precommit death|`test_store_cli.test_owner_death_before_commit_and_after_commit_recovers_same_genesis`; `test_source_capture.test_durable_intent_rejects_changed_request_after_owner_death` retains identity/fencing|
|Format file sync after SQL genesis|`test_initialization_seal_phases.test_format_file_sync_error_after_sql_commit_has_no_ack_and_recovers`: selected syscall cancelled/ENOSYS observed/EIO delivered, SQL genesis intact, no ACK, descriptor absent, same-intent recovery|
|Format directory sync after rename|Sibling directory-sync test reaches successful format rename then EIO; descriptor may be visible, no ACK, original single genesis recovers. FD observation checks SQLite descriptors closed before both lock releases|
|Source installed, terminal registration fails|Native `source_registration_late_sql_failure_preserves_installed_bytes_and_intent`: TEMP trigger aborts after record/fact/receipt work at header update; no terminal reference/counter prefix, bytes and one capture intent retained, valid same-intent retry succeeds|
|Final file validation/hash before install|`test_managed_blob` final writer mutation, validation mutation, live writer and path replacement controls: no Result or installed capability from unstable/wrong bytes|
|Installer file sync / rename / directory sync / equal-object unlink|`test_managed_output` reached syscall controls and successful-order neighbours. They prove shared installer ordering/residue, not by themselves task-admission rollback or device/power-loss behavior|
|All file blobs installed, completion WAL denied|`test_file_output_sets.test_post_install_wal_denial_retains_distinct_orphans_and_runtime_reservation`: two different verified blob payloads and omitted retained stage, SIGXFSZ, unchanged logical completion state/no Results/slots/completion/head change, ADMITTED reservation, retry fenced, one actual producer execution|
|Output and completion SQL prefix then late abort|Native `genuine_file_completion_late_sql_abort_retains_unreferenced_blob_and_reservation`: guarded TEMP trigger at TERMINAL admission update requires output-slot and completion rows already present. Rollback removes every prefix/Result, retains installed blob/ADMITTED reservation; separate valid neighbour proves same capabilities can complete without injected abort. Process observations here are controller-synthetic, not actual Python evidence|
|Construction members and indexes written then late abort|Native construction fixture's final construction-row-update trigger rolls back members/facts/projections/receipt/counters before valid exact-budget neighbour; exact/one-short fee and source-free lost-ACK controls retained|
|Acceptance insertion fault / deadline after insertion|`test_publication_journey.test_publication_transaction_fault_rolls_back_records_head_and_receipt` faults at accepted-event insertion; native `publication_deadline_after_accepted_event_insert_rolls_back_every_write` observes insertion then expires. Both preserve old head/receipt/counters|
|Durable commit, caller loses ACK|Source-capture, trusted-builder, file-output and publication lost-ACK tests replay original receipts without reexecuting source/tasks or inventing effect reconciliation|
|Private cleanup first stage fails|`test_trusted_python_results.test_private_cleanup_attempts_later_stages_after_first_stage_failure`: later owned stopped stage still clears; SENSITIVE_STAGE_CLEANUP_FAILED retains admission. Truncation is logical cleanup, not physical erasure or metadata acceptance|
|Retention cleanup syscall failure/death|Managed-output quarantine sync/rename/dir-sync/commit controls retain bytes/pending intent and original process receipt; recover same intent without turning retention into output success|

## Outcome distinctions

Uncommitted transaction drop rolls back metadata. Capability drop closes file
owners. Durable or potentially installed objects and retained stages remain for
inspection; they are not silently deleted or promoted to Results. Private-stage
truncation is explicit, ownership/quiescence checked, and may itself fail.
At an uncertain commit/ACK boundary, use the original durable intent; do not
interpret an error as proof of no mutation. Process-death/syscall-error fixtures
are not power-loss, device-full, full-profile or release qualification.
