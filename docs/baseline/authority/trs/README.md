# LocalFlow — finalized requirements package

**Revision 1.1-final · 2026-10-14 · READY_WITH_SCOPED_BLOCKERS**

This package contains the corrected technical requirements, their audit trail and document-validation tools. It does not contain a LocalFlow implementation or product qualification results.

## Start here

[Architecture handoff](TRS_HANDOFF_FINAL.md) gives the bounded reading order, scope and open decisions. [TRS_FINAL.md](TRS_FINAL.md) is the authoritative identified specification; [requirements_FINAL.csv](requirements_FINAL.csv) is its exact machine projection. See [decisions and assumptions](decisions-and-assumptions_FINAL.md), [source register](references_FINAL.md), [review report](TRS_REVIEW_REPORT.md) and [validation report](VALIDATION_REPORT_FINAL.md).

The [complete system diagram](diagrams/01-complete-system.svg) and [diagram index](diagrams/README.md) provide seven logical views in scalable SVG, PNG preview and editable DOT source. Diagrams are informative, not executable architecture.

## Package contents

The seven requested final deliverables are at the root. Supporting verification cases, profile mappings, source observations, change ledger, complete fieldwise registry diff, evidence schema, regression tests and checks are in `validation/`. Unchanged source inputs are in `inputs/`. The original candidate ZIP is preserved byte-for-byte in `candidate/`, not overwritten or silently adopted as an active baseline.

There are 228 active obligations, six pending numeric proposals and two retired/merged records. B01–B04 bound performance/platform/public-release and missing-authority decisions. The additional operator brief mentioned during review was not exposed as a readable attachment; no invented substitute was incorporated.

## Recheck the document package

From this extracted directory, with Python 3.11 or newer:

```sh
python validation/validate_package.py --verify-manifest
```

The package checker uses the Python standard library and does not fetch network resources. For the evidence-schema and package-checker regression tests, use an isolated audit environment:

```sh
python -m venv ../localflow-audit-venv
../localflow-audit-venv/bin/python -m pip install -r validation/requirements.txt
../localflow-audit-venv/bin/python -m unittest discover -s validation -p 'test_*.py' -v
```

The example creates the virtual environment outside the extracted package so it does not add unmanifested files. The actual audit environment was Python 3.13.5 with jsonschema 4.26.0. This pin is audit tooling only, not a LocalFlow dependency decision. Windows uses the virtual environment's `Scripts/python.exe` path.

Synthetic evidence fixtures are E0 and cannot qualify the product. The evidence checker validates shape, identity joins and local raw-file digests, not the truth of observations. Run checks on a trusted local snapshot, not an adversarial concurrently writable directory. Results are not a security certification or formal contradiction proof.

## Integrity boundary

[artifact-manifest.json](artifact-manifest.json) records payload paths, sizes and SHA-256 digests; it excludes both manifests. [MANIFEST.sha256](MANIFEST.sha256) binds those payloads plus artifact-manifest.json and excludes itself. The delivered ZIP has a separate SHA-256 sidecar. Hashes detect changes relative to this package, not publisher authenticity. Transient Python `__pycache__` files are ignored by directory validation and excluded from the archive.

Do not overwrite sealed reports with a new validation run. The checker prints to standard output by default; direct any optional `--output` path outside the extracted package.
