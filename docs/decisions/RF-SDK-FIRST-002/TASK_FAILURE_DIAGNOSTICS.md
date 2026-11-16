# RF-A08 bounded runtime failure testimony

Under existing LF-T011/LF-DX026 ownership, ordinary task completion may include an
optional `failure` tagged map, only with outcome FAILED. Existing success and
absent-field completion preimages remain unchanged. This is not a new diagnostic
record domain, result, scheduler, writer or recovery mechanism.

The map has exactly four tagged fields:

- `kind`: text USER_EXCEPTION, TASK_CONTRACT_FAILURE or PRIVATE_EXCEPTION_SUPPRESSED.
- `exception_type`: a fixed builtin exception label or USER_EXCEPTION fallback,
  only for USER_EXCEPTION; otherwise tagged null. Custom names are never retained.
- `captured_source_id`: the admitted source_snapshot ID for USER_EXCEPTION,
  otherwise tagged null.
- `source_line`: positive bounded u32 tagged integer for USER_EXCEPTION, otherwise
  tagged null. This is the callable module's line, not a synthesized traceback.

No exception message/string/repr, notes, causes, locals, traceback text or arbitrary
exception-class name is copied into diagnostics or worker logs. Unchanged captured
source can itself contain literal error text; this is a diagnostic extraction
boundary, not a claim that all stored bytes are text-free. The ordinary worker explicitly marks the
invocation phase and identifies an actual executing callable frame. Post-return
output validation is distinguished as TASK_CONTRACT_FAILURE. Earlier setup/origin
failures retain existing refusal/absent-diagnostic behavior. Genuine malformed
IPC/EOF/deadline failures retain native protocol and quiescence authority.

Credential-bearing context requires exactly PRIVATE_EXCEPTION_SUPPRESSED with all
three detail fields null, under both restrictive and trusted result policies.
Runtime and store independently validate this before proposal canonicalization/
digest construction. Provider proposals may not use the new field. No text
sanitizer or general information-flow guarantee is introduced.

The native SOURCE projection derives optional `task_failures` from verified
workflow completions. Task path and module come from native declarations. Source
coordinates are WORKER_REPORTED: captured single-module source ID plus module-local
line, or captured prepared-project provenance plus declared module and its local
line. They are not physical-read/check/publication evidence or a full helper-frame
traceback. Suppressed metadata carries no exception-derived source/line/type
details; declared native task/module identity remains visible.

`COMPLETION_PROPOSED.optional_field_types.failure=map` amends the existing message
catalogue through the existing importer/provenance path. Native typed validation
enforces the full finite grammar/context correlation. Required workspace semantic
contract `task-completion:3` prevents old readers from interpreting the successor
grammar. Physical lf/2 layout/SQL and frozen baseline remain unchanged; no implicit
migration or reinterpretation of old workspaces is authorized.
