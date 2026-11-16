# Modified third-party qualification source

Variant: **saphyr-parser-0.2.2+rustflow-scalar-range-1**.

This is not an unmodified upstream release or Rustflow-owned parser code. The
copy under vendor/saphyr-parser originates from the exact registry archive named
in provenance.json. Its original LICENSE and packaged license texts are retained
unchanged. Copyright/ownership and upstream repository metadata remain upstream.

The one local scanner correction preserves the header's start marker for block
scalar source ranges by removing a later shadowing binding. The exact diff,
original/corrected per-file digests, review binding and retained upstream advisory
observation are explicit. No cached registry file is altered, and no new advisory
clearance or product/distribution permission is inferred for the local variant.

The strict registry-source checker still validates the original sixteen-package
candidate. tools/verify_yaml_range_correction.py additionally checks this exact
copy/delta, excludes it from owned workspace members and compares every original
dependency/version/feature/edge plus the one approved local substitution. A path
dependency is not automatically owned or silently omitted from inventory.

This workspace is for internal qualification only. Full lexical, scalar/schema,
Definition/required-validator, egress/allocation, Q08/Q09 and support evidence
remain required before product selection/incorporation.
