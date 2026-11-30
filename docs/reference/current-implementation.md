# Current implementation and target gaps

**Local ordinary-task preview:** The [installed preview guide](../runbooks/local-preview.md)
defines the supported public Python/CLI journey and its limits. It is distinct
from both the retained candidate executable and the full initial release.

**Background source assessment: the supplied 26 November 2026 source archive.** Its 1,777-file
tree matches the source assessed by the adopted r3.2 review. The outer handoff
reports `af0912f4d59b445aa6a0223d4054995847515783`; the archive has no Git metadata,
so that report does not independently establish the live checkout's HEAD.
No product build, runtime test, database fault test or benchmark is claimed by
this documentation correction.

| Subsystem | Source evidence and implication | Current work |
| --- | --- | --- |
| Native store | `SqliteTaskStore` and `PostgresTasks` implement per-task claims for prebound invocations; the existing candidate CLI path still uses workspace ownership | M1 backend, result and eligibility integration; M2 public execution wiring |
| Environment/profile | `crates/flow-runtime` and `profiles/candidates` encode exact candidate host/interpreter admission | M2 ordinary environments |
| Execution policy | `crates/flow-model/src/execution_policy.rs` rejects nonzero fresh retry counts | M2 durable retry |
| Public operations | CLI/SDK have useful candidate execution and inspection, but not the complete proposed worker/resume/recovery journey | M1–M3 |
| Data semantics | Native assets, partitions, mappings, checks and composition are substantial; bindings still share task-level coordinate constraints | M4 per-binding semantics |
| Observation/lineage | Existing local replay does not implement the required standard RunEvent/JobEvent/DatasetEvent contract | M5 OpenLineage |
| History/UI | Native archives, a loopback inspector and static archive report exist; a coherent searchable asset/run catalog remains work | M5 history/catalog |
| Contributor control | Old LF release contracts and hard-coded compatibility joins have been replaced by current R32 contracts | Documentation/tooling change only |

The detailed current-source findings are retained in the supplied review's
`SOURCE-EVIDENCE.md` and the alignment audit. Entry points are navigation aids,
not claims of complete behavior or test coverage. Existing schemas, pins,
candidate profiles and tests are source-level inputs until changed; they do not
define initial-release requirements.

## How to interpret retained material

Candidate guides explain the earlier executable paths and can help reproduce a
specific old test. They are excluded from current public navigation. A retained
exact-build pin may still be necessary to run an old fixture; that is not a reason
to retain the same restriction in the product. Preserve the fixture as history or
adapt the test to the new contract with the feature change.

Old worktree holds and worker result summaries are preserved as historical
workspace evidence. Reconcile actual live workers, branches, dirty files and
uncommitted results once before new assignments. Do not import an old feature or
restart an old capacity campaign simply because it was previously selected.

See [scope](../architecture/initial-release.md) for authority and
[acceptance overview](acceptance-overview.md) for what constitutes new completion.
