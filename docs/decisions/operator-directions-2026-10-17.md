# Operator directions recorded from Decisions.md

**Status:** User-supplied engineering direction and targets recorded; detailed
protocol/profile registration and actual qualification remain task work.

**Source:** The former root `Decisions.md`, [preserved byte-for-byte](history/operator-input-2026-10-17.md), explicitly brought to the
agent's attention by the user on 2026-10-17. Reviewed Git blob identity:
`b3e5df5e62aa8af6294f1978293099a3d03c1b21` (file bytes, not a commit).
The user-authored file is preserved as supplied. This record joins it to live
implementation tracking; it does not edit or reseal the frozen baseline.

## B01 — Performance

Retain the release/stretch budgets in Decisions.md:

| Metric | Release | Stretch |
|---|---|---|
| Warm native help/version p95 | 50 ms | 25 ms |
| Unchanged 10,000-node / 20,000-edge plan p95 | 250 ms | 100 ms |
| 100-node coordinator peak RSS | 50 MiB | 32 MiB |
| Coordinator RSS delta, 1 MiB vs 5 GiB artifact | 16 MiB | 8 MiB |
| Million-map coordinator peak RSS | 512 MiB | 256 MiB |
| Compressed native + SDK distribution | 40 MiB | 25 MiB |
| Distribution including optional web assets | 80 MiB | 50 MiB |

Record the additional predefined 100-task, 80%-legitimately-reusable comparison
with a target of at least 3× lower end-to-end execution time than forced full
recomputation under the same engine and durability settings. It is a specific
prospective workload target, not a universal speedup or an observed result.

LF-T044 must bind the exact machine, workload, reuse-legitimacy oracle, cold/warm
regimes, paired randomization, process-tree accounting, p95 estimators, uncertainty
and stopping rules before qualification. LF-T046/LF-T047 retain actual samples,
negative controls and independent confirmation. Stretch targets are non-gating.
Existing fresh-worker/durability/failure-evidence obligations remain mandatory.

Affected: B01; LF-T044/LF-T046/LF-T047/LF-T048; D17/D19/D23;
LF-PER-001–007/013/014, LF-VER-010; AT-X18, PB-22, Q33/Q34 and their existing joins.

## B02 — Target qualification program

- Tier 1 target families: Linux x86-64/glibc and ARM64/glibc, macOS Apple Silicon
  and Intel, Windows x86-64.
- Tier 2 initially: Windows ARM64 and Linux musl/Alpine.
- Additional BSD/architectures: best-effort source-build direction.
- Python compatibility program: CPython 3.11–3.15, qualified per exact version.
  The release-date statement in the source is not compatibility evidence.
- Distribution direction: prebuilt native binaries and Python wheels where
  qualified, no compiler required for installation, no mandatory Node runtime,
  and native archive inspection independent of Python.
- Explicit local filesystem qualification starts with ext4/APFS/NTFS, then expands
  to Btrfs/XFS/others. Current Btrfs exploratory evidence is retained; its existence
  does not establish equivalent support for the prioritized filesystems.
- One shared Rust semantic engine; small platform-specific process/persistence/
  lock/resource implementations, without divergent platform schedulers.

LF-T043 still needs exact patches/ABIs, finite operational profiles and real
target/store/process qualification. LF-T042 needs actual install/wheel/archive
evidence. The current Linux/CPython 3.13.15 candidate is not promoted by this file.

Affected: B02; LF-T006/LF-T036/LF-T042/LF-T043/LF-T048; D02/D08/D17/D19/D20;
LF-OPS-001/010/012 and LF-VER-010; AT-X17, Q33, VT-INT-009 and existing platform joins.

## B03 — Historical licensing direction and public identity

This section records the historical clarification, not current licensing
authority. [NOTICE.md](../../NOTICE.md) states the later owner-selected
`AGPL-3.0-or-later` terms for original RustFlow code. Release and redistribution
clearance remain open.

The file expresses a copyleft direction compatible with proprietary workflows.
After the file was recorded, the user explicitly clarified: **“AGPL2 was the
choice.”** This later operator instruction supersedes the earlier MPL-2.0 license
direction. Record the selected label literally as **AGPL2**. It is not interpreted
as an implicit selection of AGPL-3.0 or GPL-2.0, and the AGPL-3.0 comparison row in
the file does not override the user's correction.

Exact license text/version and machine-readable identifier binding remain to be
identified before writing product license declarations or claiming incorporation/
redistribution compatibility under that choice. The working name Rustflow remains
the recorded public identity direction. No clearance is inferred from selection.

LF-T045 retains source ownership, dependency obligations, notices, namespace
clearance and actual distributable permission checks, now against the operator's
AGPL2 choice once its exact text is bound. LF-T002's historical scoped internal
incorporation evidence remains source-bound and does not establish redistribution
clearance under a changed product license. Frozen MPL-2.0 references remain
historical baseline text rather than the live operator selection.

Affected: B03; LF-T002/LF-T045/LF-T048; D02/D20;
LF-SEC-014, LF-ENG-003/009 and LF-VER-010; Q31 and existing license/install joins.

## Gate and evidence disposition

B01–B03 remain OPEN for their recorded qualification/clearance exits. Their table
references point here and to the preserved operator input; the general directional questions
need not be repeated. No baseline requirement or acceptance procedure is waived.

Decisions.md appeared during the LF-T006 task-context verification run. All checks
in `qualification/progress/LF-T006/construction-task-context/observations.json`
passed (including 176 developer/native and 83 reference tests), but the source
stability check reported `SOURCE_CHANGED_DURING_CHECKS`. Its receipt correctly
retains `checks_passed:false`; a subsequent stable-source run is required for the
current source binding. Older receipts are historical and establish no performance,
platform or license clearance for these directions.

The successor `qualification/progress/LF-T006/construction-task-context-stable/receipt.json`
records a stable fresh-build snapshot including Decisions.md and this license
clarification, with checks_passed:true and slice_complete:false. It leaves the
earlier source-change result intact and does not close B01–B03 or LF-T006.
