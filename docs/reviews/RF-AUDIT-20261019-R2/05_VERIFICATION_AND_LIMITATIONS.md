# Verification and limits of this follow-up
## Executed in this review environment
**102 Python reference/developer tests passed:** 83 reference tests, 13 input-scope tests, 4 schema-importer tests and 2 provider architecture guards. Project `check-progress` and structural `verify` also passed. All commands, output and durations are retained under `evidence/`. These are not native Rust product qualification.

The SDK probe freshly reproduces the failed-declaration state mutation, 1,024-call limit, imported-task refusal and useful credential-result refusal; it also reports the public decorator signature. It runs real SDK Python with synthetic inputs, not native permission/launch/publication. Its exit code 0 means observations completed, not that the product passed. Read `finding_reproduced`.

Four real Python worker **first field gates** match the intended ordinary/provider split. Execution is intentionally stopped before SDK loading or task work. Native selector code was separately inspected. This does not certify provider execution or credential handling.

The two new architecture guards were also tested against the older snapshot: one correctly rejects the old model's embedded HTTP source, while both pass against the new snapshot. This establishes discrimination for that narrow literal boundary only.

All maintained files under `python/` were parsed using Python AST syntax checks without generating bytecode. Exact results are in `evidence/python_syntax.json`. No Python formatter/type checker or Rust compiler was available here.

## Source integrity and comparison
Input hashes and the 49-file extracted regular-file delta are retained. Extraction omitted Git internals, virtual environments, caches of code execution and non-regular entries; it did not follow archive symlinks. No uploaded or extracted product source was patched. Source hashes are checked again after probes, with results in `evidence/source_preservation.json`.

The historical audit is included byte-for-byte as `reference/PRIOR_AUDIT_REFERENCE_ONLY.zip`. The package verifier checks its hash along with the rest of the delivery. Its former initial prompt is historical and superseded, not copied into live instructions.

## Transcript-derived evidence, not fresh runs here
The updated session reports a passing Rust workspace run (149 tests summed from 39 test-result summaries, including documentation tests), 20 credential-driver workflow tests, 5 storage-layer tests, 24 store CLI tests, 3 candidate-transition tests and 2 architecture tests at their then-current cuts. Later source edits and a binder red test follow. The transcript's binder failure first establishes mutation-before-rejection for null input; it does not independently execute every later malformed case after that assertion aborts.

The supplied newer code includes patches for binder atomicity and descriptor grammar. No subsequent complete passing native run in the supplied continuation covers those final edits. No added/changed qualification file appears in the extracted archive comparison. Earlier failed integration remains failed; recent direct native passes are useful historical evidence, not final-source approval.

## Not done or claimed
No native cargo build/fmt/Clippy/test, process containment, remote provider, paid service, performance benchmark or platform qualification was rerun here. The owner's pinned Rust/Cargo environment and matched historical executables are not available in this container. No live repository, running agent, global instructions, excluded .opencode configuration, credentials or external services were accessed or changed.

This is a verified **review/handoff artifact package**, not a source patch release. The agent must adopt and implement the new requirements, then collect G1/G2 evidence. All original findings are addressed by disposition and owning work; they are not all remediated in code. There is no guarantee that instructions or tools prevent every future architecture error.

The package verifier's PASS checks file integrity, expected IDs and handoff coverage. It is not an architecture oracle, authenticity signature, product test or permission to resume development. G1 lives in the project's actual source-bound recovery evidence.
