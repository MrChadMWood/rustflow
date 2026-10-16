# Reconciliation development record

The first full package check recorded seven passing groups and three failing groups (four diagnostics); see `reconciliation-initial.json`. These were document/tool-development findings, not product tests.

The active-case registry intentionally contains 228 active cases, not the six unapproved proposals or two retired duplicates. The first checker incorrectly expected 236 cases. Its join was corrected to exactly the active registry, preserving nonactive case definitions in historical/proposed requirement rows.

B02 genuinely omitted LF-VER-010 in its reverse listing, while the requirement already named B02 and prohibited release with unresolved platform decisions. The reverse listing, decision copy and human summaries were corrected; no requirement acceptance meaning changed. This is recorded within change C069.

README links to final manifests were temporarily unresolved because sealing had not occurred. Actual manifests were then generated; no fake placeholder file was used to silence the link check.

The initial regression run recorded two failures and one error: the baseline and active-only-case tests exposed the above conditions; a mutation test attempted to remove the still-missing B02 entry and raised ValueError. The baseline entry was repaired and the test then exercised its intended missing-entry corruption. Full final regression outcomes are in `regression-tests.log`. The development log is preserved as `package-tests-before-reconciliation.log` rather than erased.
