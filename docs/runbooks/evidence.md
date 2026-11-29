> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native qualification-record checker/writer — development slice

LF-T040 adds `xtask evidence check|write|coverage|claims`. It embeds the unchanged source
`docs/baseline/authority/trs/validation/qualification-record_FINAL.schema.json`
and mandatory requirement registry. No alternate PASS-record schema, user-supplied
schema, project import, remote resolver or receipt-command execution is introduced.

After the reviewed locked dependency preparation:

```sh
CARGO_HOME="$PWD/.cargo-home" cargo build --locked --offline -p xtask
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_evidence_cli.py -v
```

The tests execute the actual native binary with Python absent from PATH. Their
inputs are explicitly synthetic E0 controls or deliberately forged hostile data;
the checker implementation's behavior is distinct E1 evidence. Neither kind of
input becomes product qualification by being passed to the native checker.

## Commands and unchanged record contract

For an explicitly selected, trusted local evidence snapshot:

```sh
target/debug/xtask evidence check --record "$RECORD" --evidence-root "$SNAPSHOT" --expectation "$EXPECTED"
target/debug/xtask evidence write --record "$RECORD" --evidence-root "$SNAPSHOT" --expectation "$EXPECTED" --out-dir "$EXISTING_OUTPUT_DIRECTORY"
```

`--document-fixture` is required for E0 synthetic input and means exactly that:
evidence_level E0, synthetic true, DOCUMENT_FIXTURE observation kind. It cannot
turn a fixture into product evidence. Normal checks reject E0/synthetic data and
document/model fixture kinds even when someone changes their level/boolean flags.

Record fields, version `1.1-final`, verdicts, raw roles and pass constraints remain
those of the supplied schema. Native structural parsing additionally uses the
existing bounded JSON representation: duplicate keys, floating structural numbers,
trailing JSON and invalid UTF-8 reject. Byte sizes use integer JSON values.
The finite compiled schema evaluator supports only the source schema's known
keywords/patterns; unknown versions/constructs fail rather than fetching a resolver.
Calendar dates, time fractions and explicit RFC3339 timezone forms are checked.

The checker matches requirement/case/method/expected criterion to the compiled
mandatory registry and explicit expected identities. Empty PASS, null pass IDs,
unknown/retired requirements, wrong joins, absent roles, duplicate paths, ambiguous
identity manifests, missing files, wrong lengths/digests and skipped/failed required
case results reject. FAIL/BLOCKED/NOT_RUN/INCONCLUSIVE retain their class rather
than becoming acceptance. Receipt-level NOT_APPLICABLE is currently refused;
candidate coverage exclusions are separately derived below. A reason alone is
no waiver and a candidate scope declaration is not approved release applicability.

## Selected expectation and shared raw manifest semantics

The trusted invocation's expectation object has exact fields:

`schema_version:2`, `requirement_id`, `verification_case`, `build_identity`,
`source_sha256`, `fixture_identity`, `profile`, `selected_store`, `target`,
`features`, `tool_identity`, `observation_kind`, `evidence_schema_sha256`,
`command`, `executed_at`, `reviewer`.

It selects what is being checked, not an approval or signature. It must not be
derived blindly from an untrusted receipt and used to assert current-release truth.
Command, timestamp and reviewer declarations must match the selected expectation
exactly, as well as the raw observations. This detects substitutions, not whether
the named reviewer actually reviewed the evidence or is independent of its author.
Expectation V1 is refused; it did not bind these declarations. Historical V1
records remain unchanged and source-bound to their earlier checker. Rechecking
requires a separately selected V2 expectation and corresponding raw reviewer
declaration; copying fields from an old record is not current-source qualification.

The four roles retain their source-schema names. Their V1 semantic joins are:

| Role | Checked fields |
|---|---|
| build_manifest | build/source identity, selected store, target, feature set/order, tool identity and exact source schema SHA256 |
| fixture_manifest | fixture identity and observation kind |
| profile_manifest | selected profile, store, target and features |
| observations | requirement/case/command/timestamp/reviewer/observation summaries and the selected case's explicit verdict |

All four explicitly carry the receipt's synthetic boolean. These are constrained
manifest joins inside the original schema's raw artifacts, not a second top-level
qualification-record format. Exactly one build/fixture/profile manifest is required
for PASS, with at least one unambiguous matching observations artifact. Additional
binary/raw output is retained as supplement, not treated as executable content.
Wrong engine/platform/features/tool bytes cannot be hidden by merely rehashing a
modified manifest while the trusted selected expectation remains unchanged.

## Bounded reads, retention and quarantine

The initial checker supports local regular files through descriptor-relative,
component-wise no-follow opens. Traversal, URI/drive syntax, symlinks, linked files,
directories and FIFOs reject. Each JSON document is at most 1 MiB, each supplement
8 MiB and total referenced raw bytes 32 MiB; depth/nodes/schema work are finite.
This is a trusted quiescent local-snapshot contract, not full hostile concurrent
filesystem, remote retrieval or hard RSS/CPU qualification.

`check` is read-only. `write` requires an existing explicitly selected output
directory and first validates all input. It retains role-addressed raw objects as
`<sha256>.<role>.json` (or supplement `.raw`), then a canonical
`<sha256>.receipt.json`. File sync and no-replace rename precede directory sync.
Identical content is verified/reused; conflicts never overwrite or silently repair
existing bytes. Equal bytes in different required roles keep distinct paths, while
identical same-role references deduplicate safely. No verdict, actor, command,
timestamp, level or approval is invented by the writer.

Invalid writer input whose bounded original bytes were obtained is retained
unchanged under `quarantine/` with a typed invalid input report and nonzero exit.
Oversized or unreadable inputs cannot be retained byte-for-byte; the result reports
`quarantined:false` and the original read/limit error. No normal receipt is created.
`input_valid` reports whether initial validation succeeded (null if output opening
prevented validation); `failure_phase` distinguishes OUTPUT_OPEN, INPUT_VALIDATION,
QUARANTINE and RETENTION failures. A valid input hitting an output collision remains
`input_valid:true`, fails in RETENTION and is not mislabeled as invalid evidence or
quarantined. The writer still rechecks content while retaining it. Interrupted
or failed writes may leave a reserved pending file for inspection; no old pending
file is truncated or automatically treated as valid evidence. These sync operations
are not sudden-power-loss qualification for product storage.

## Conservative active-requirement coverage

```sh
target/debug/xtask evidence coverage --index "$INDEX" --evidence-root "$SNAPSHOT"
```

The trusted local index has exact fields `schema_version:1`,
`scope:"ALL_ACTIVE_MANDATORY"`, `selection` and `receipts`. Selection has exactly
`build_identity`, `source_sha256`, `profile`, `selected_store`, `target`, `features`,
`tool_identity`, `evidence_schema_sha256`; every receipt expectation must match
these common fields. Receipts is an array of objects with exactly `record` and
`expectation`, both safe snapshot-relative paths. Each expectation is V2 and the
record still uses the unchanged qualification-record schema. This V1 index remains
the conservative default; explicit candidate applicability uses V2 below.

The required set comes from the embedded frozen mandatory registry, not the input
receipt list. This conservative inventory includes **all 228 active mandatory
requirements**, including the three conditional rows. It makes no applicability
decision and accepts no exclusions. Proposed/retired requirements cannot count.
Reports list missing requirement/case pairs, duplicate requirement IDs even across
distinct files, invalid evidence and the original non-PASS verdicts. Invalid
records do not fill a missing slot. A complete set requires one validated PASS
per active requirement with matching common selection and no extra invalid input.

There are at most 512 entries, 1 MiB per index/JSON, and a shared 32 MiB read-work
budget for all record, expectation and raw bytes across the inventory. Repeated
references count against the budget; this deliberately bounds work rather than
claiming a unique-storage-size limit. Path/no-follow and per-file checks match
the single-record command. Inventory reads are passive and do not quarantine or
execute anything. Future larger bundles need an explicit bounded contract change.

Exit zero means `coverage_complete:true` for these necessary declared joins only.
With `--document-fixture`, even a complete 228-case synthetic E0 corpus is labeled
`DOCUMENT_FIXTURE_ONLY`; normal mode rejects every synthetic input. All reports
keep `product_qualification_proven:false` and `release_accepted:false`. Full Q/AT,
profile applicability, source authenticity, independent review and other release
gates cannot be inferred from this inventory.

### Explicit candidate applicability and provenance

The same command also accepts a V2 index with
`scope:"SELECTED_ACTIVE_MANDATORY"` and an additional `applicability` field.
That field has exactly `path`, `sha256`, `size_bytes` and references a bounded,
digest-verified snapshot-relative declaration file. Reads use the same no-follow
rules and shared work budget. The declaration has exactly:

- `schema_version:1`, `declaration_kind:"CANDIDATE_SELECTION_ONLY"`;
- `registry_sha256`: exact embedded registry bytes;
- `selection`: exactly the index's common selection object;
- nonblank `declared_by` and valid RFC3339 `declared_at`;
- `shipped_extensions`: exactly the boolean keys `reusable_workers` and
  `legacy_blueprint_importer`, each matching membership of its same-named feature
  in the common selection. Absence of an extension is explicitly declared, not
  inferred from an absent receipt.

This is a scope declaration, not another qualification receipt or an approval
record. It cannot claim approved-profile status. Its digest, path, size, actor and
time are reported as `applicability_provenance`; no actor authenticity is inferred.
The finite activation rules come from the unchanged requirement scopes and D18/D19:

| Source requirement | Required when |
|---|---|
| Every MANDATORY R1 row (225) | Always |
| LF-SEC-015 / VT-SEC-015 | selected_store is SQLITE_WAL |
| LF-RUN-008 / VT-RUN-008 | reusable_workers is declared shipped |
| LF-BPT-008 / VT-BPT-008 | legacy_blueprint_importer is declared shipped |

Unknown source conditionality fails explicitly. No user-supplied exclusion list,
reason, optional-UI switch or scope override is accepted. The report lists each
derived exclusion with its source scope and condition, using disposition
`EXCLUDED_BY_DECLARED_SELECTION`. Receipts for a declared-inactive requirement
reject as `INACTIVE_REQUIREMENT`; a NOT_APPLICABLE receipt is not needed or accepted.
V1 reports still require all 228 and never consume these declarations.

V2 coverage checks preserve `selection_approval_proven:false`,
`product_qualification_proven:false`, `release_accepted:false`. Actual shipped
capabilities still need independent inspection of source/distribution, approved
profiles and the LF-T041/048 gate; these declaration joins cannot establish them.
Q35/Q36 activation is documented here but Q/AT receipt coverage is not implemented.

## Public claim mappings and explicitly selected source

```sh
target/debug/xtask evidence claims --claims docs/claims.json --selection "$CURRENT_SELECTION" --evidence-root "$SNAPSHOT"
```

The selection file contains exactly the eight common identity fields used by the
coverage index: build/source/profile/store/target/features/tool/schema. The selected
source digest must be exactly 64 lowercase hexadecimal characters, including for
an unqualified claim with no receipt references. It must be
selected independently of the receipts. Deriving it blindly from historical or
untrusted evidence does not establish current-source identity. This command does
not scan a working tree, reproduce a build or authenticate source/reviewer claims;
every report explicitly keeps `source_authenticity_proven:false`.

The claims document has exactly `schema_version:1`, `release_qualified:false`,
and a nonempty `claims` array. Each claim has the existing fields `claim_id`,
`status`, `description`, `requirement_ids`, `verification_cases`, `selected_profiles`,
`qualification_receipts`, `limitations`. Text must be nonblank, arrays of IDs,
profiles and limitations nonempty and duplicate-free, and claim IDs unique.
Requirement IDs must be active mandatory registry rows and the verification case
set must match them exactly. The current bounded command selects exactly one
profile per claim/invocation; a different or multi-profile assertion rejects.

Receipt references have exactly `record` and `expectation`, using safe
snapshot-relative paths. Each V2 expectation must match all eight independently
selected fields, then the normal unchanged-schema, raw-digest and semantic joins
run in product-input mode. E0/synthetic references always reject; there is no
document-fixture override on the claims command. References must belong to the
claim's requirement mapping and cannot duplicate a requirement. All references
share the 32 MiB read-work budget; at most 256 claims and 512 references are read.
The claims and selection JSON files also retain the 1 MiB individual limit.

`IMPLEMENTED_NOT_QUALIFIED` is preserved, including with no qualification receipts.
Referenced FAIL/BLOCKED/NOT_RUN/INCONCLUSIVE outcomes retain their classifications
and never become approval. A `QUALIFIED` assertion with missing/non-PASS evidence
rejects as `CLAIM_EVIDENCE_INCOMPLETE`; even a complete structurally valid PASS set
rejects as `CLAIM_APPROVAL_NOT_IMPLEMENTED`. That explicit boundary requires the
future independent review and real release/profile gates; a fixture suite or this
checker cannot approve it. `release_qualified:true` rejects as `RELEASE_GATE_REQUIRED`.
Unknown claim statuses and unsupported fields fail rather than silently downgrading.

Exit zero establishes these necessary mapping/identity checks only. Every report
preserves `product_qualification_proven:false`, `release_accepted:false`, and each
accepted claim has `qualification_approved:false`. Prose truth and completeness of
the exposed capability inventory still require substantive independent inspection.

## Interpretation and recorded checks

Exit zero means schema/joins/digests or explicit retention succeeded, not a test of
the receipt's command. Every result says `product_qualification_proven:false`.
Human substantive review, complete applicability/coverage, approved profiles,
source/locks/build authenticity and the LF-T041/048 release conjunction remain
separate obligations. Existing progress JSON is not silently converted into
per-requirement PASS records.

Forty-four native test cases cover hostile/valid receipts, rehashed scope mismatches,
classification preservation, source-reference parity, strict filesystem handling,
bounded inputs, writer replay/conflict/quarantine and identical-byte role retention.
The last control reproduced an initial writer bug: equal bytes from distinct roles
collapsed to a duplicate path. Role-addressed retention now preserves all four.
The invocation control also reproduced acceptance of substituted command,
timestamp and reviewer declarations when receipt and raw bytes changed together.
V2 expectation joins now reject all three, including rehashed raw-only reviewer
changes; the writer quarantines the invalid input without retaining a valid receipt.
Coverage controls include the empty required set, full frozen-registry E0 corpus,
product-mode refusal, duplicates, preserved non-PASS classes, unapproved exclusions,
wrong common identities, unsafe paths and the aggregate read-work limit.
Candidate applicability controls cover all 12 combinations of three store choices
and two independent extension booleans, a complete selected E0 corpus, omitted
active cases, unwanted inactive receipts, rehashed wrong declarations and attempted
R1 exclusions. The first selected-applicability control failed before the new join.
Claims controls include the actual unqualified claims document, stale selected
source/build/tool/platform, wrong/duplicate mappings, unsafe/missing references,
E0 qualification attempts and a deliberately forged non-fixture PASS set that
still cannot approve itself. Forged inputs are negative controls, not real product
records. The initial fixture-backed-claim boundary failed before native dispatch
and joins were implemented.
An exit audit additionally reproduced acceptance of malformed source digests for
unqualified claims without receipts; the shared selection parser now rejects them.
The slice audit reproduced and fixed quarantine of valid input after an output
collision. Added controls also verify unreadable oversized writer input is not
claimed as retained, and compare a canonical JSON schema-boundary corpus to the
supplied reference. In the current prepared Python environment, the optional
date-time format checker is absent; that limitation is recorded while native
calendar validation independently rejects impossible dates. This is not a claim
of universal JSON-Schema or optional-validator parity.

`tools/record_evidence_progress.py --out <new qualification/progress/LF-T040 directory>`
is historical and returns `4/BLOCKED` on the maintained checkout. At the recorded
cut it records fresh checker tests, shared raw manifests and a source-schema E1
INCONCLUSIVE requirement record. The whole requirement is not declared PASS by a
bounded component exercise. Real released claims stay in `docs/claims.json` and
cannot be self-approved by the checker or fixture suite.
Exact stdout/stderr from individual native controls are retained as deduplicated
digest-addressed supplements; the observations manifest references those bytes
instead of embedding repeated full coverage reports. This preserves raw results
while keeping the shared JSON manifest below the existing 1 MiB bound.
The recorder also retains exact `docs/claims.json` bytes, their snapshot-matched
digest, the fresh common selection and an actual native claims-command result.
These are shared supplements under the unchanged qualification-record schema;
the component requirement verdict remains INCONCLUSIVE.
The [candidate slice self-review](../../qualification/reviews/LF-T040/candidate-slice-review.md)
is retained by digest with the reviewed snapshot; it does not supply independent
review, a clean source checkpoint or a task-exit approval.
