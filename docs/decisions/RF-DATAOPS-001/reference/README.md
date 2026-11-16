# Rustflow full-release DataOps architecture report

Start with `Rustflow_Full_Release_DataOps_Architecture_Report.md`.

The report contains the full-release workload matrix, architectural decisions,
record and policy semantics, publication protocol, provider contracts, authoring
examples, performance strategy, optional portable deployment recommendation,
24 proposed normative changes, module/schema changes, qualification plan, and
primary-source reference register.

`reference_models.py` and `reference_results.json` are independent bounded
semantic probes. They are **not Rustflow product tests, durable storage crash
tests, provider qualification, or benchmarks**. The source can be rerun with:

```sh
python reference_models.py --output reference_results.json
```

Python 3.10+ and IANA timezone data for America/Los_Angeles are required.
The report's Python/YAML/CLI authoring examples are proposed APIs, not an
implemented SDK or currently registered schema.

`baseline_audit.json` records hashes of inspected baseline inputs.
`package_manifest.json` identifies the delivered files by SHA-256.
The original uploaded project archive was not modified. This package is a
research/design deliverable, not a replacement project archive or product patch.
