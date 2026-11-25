# RustFlow product instructions

Read [CONTRIBUTING.md](CONTRIBUTING.md), then the relevant parts of the
[development workflow](docs/development/WORKFLOW.md). Commit on an assigned,
isolated checkout. If the coordinator supplies an explicit state file, use it;
an independent clone need not find or create any external state.

Keep one native scheduler and fenced writer. Native validation and explicit
acceptance are separate from executor success. Preserve immutable results,
conservative reuse, inactive restore and honest unknown external effects. Keep
credentials out of stored provenance. Preserve original resource and deadline
ownership, pre-growth admission, wire meanings, and compatibility guarantees.

| Change | Read first |
| --- | --- |
| Model, schemas, records | [Model](docs/development/scopes/model.md) |
| Core planning and selection | [Core](docs/development/scopes/core.md) |
| Storage, publication, recovery | [Store](docs/development/scopes/store.md) |
| Runtime, execution, platform admission | [Runtime](docs/development/scopes/runtime.md) |
| Python, SDK, worker, frontend | [Python](docs/development/scopes/python.md) |
| Tests, tooling, and verification | [Verification](docs/development/scopes/verification.md) |

Before integrating, follow the workflow's [documentation and verification checks](docs/development/WORKFLOW.md#verify-and-retain-results).

Do not discard user work, weaken a retained guarantee, or infer activation from
review. Local integration does not authorize remote publication or charges.
