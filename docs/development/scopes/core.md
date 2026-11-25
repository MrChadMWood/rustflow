# Core boundary
Use with the [development workflow](../WORKFLOW.md) and [native acceptance decision](../../adr/native-acceptance.md).

Core owns normalization, planning, eligibility, partition relations and policy, with no I/O authority. Tasks and assets share this engine. Provider-specific routing, Python schedulers and duplicate mutable asset truth do not belong here.

Bring native asset/check/repair value forward. Maintain exact version dependencies and explicit uncertainty. Use validated domain state; preserve a simple independent oracle when adding compact adjacency/worklists, sparse partitions or incremental indexes. Measure the actual public authoring-to-plan path and bounded parallel executor, not only an internal fixture.

Do not require all native data semantics to wait for a credential-provider integration. A provider-reported check or successful task does not imply the native validation/acceptance policy passed. Document the dependency actually required for a local versus remote journey; do not manufacture broad dependencies for convenience.
