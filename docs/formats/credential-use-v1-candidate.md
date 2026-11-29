> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Credential-use/report admission candidate — LF-DX005

**Historical model increment:** its evidence retains its original partial scope.
The [native reporting successor](credentialed-driver-v1-candidate.md) now wires
the closed driver through task permission and the fenced writer. General Python
secret tasks retain restrictive null/failure authority. Whole task/provider/
release qualification still requires its own evidence.

## Authority and ordering

`flow-model::credential_use` introduces `CredentialUseContract`,
`DeclaredResultReporting` and a metadata-only `AuthorizedCredentialUse` result.
The contract binds schema version, exact driver ID/build digest, requested
operation, account/resource scope, credential-reference bindings, private delivery
mode and the full report policy. Unknown fields, unsupported delivery/report
modes and duplicate report ports/metrics refuse admission.

`DriverInvocation` contains facts independently selected by a native dispatcher.
It is a public pure record, **not a trust capability**. Comparing two copies of
author-supplied metadata establishes no authority. No runtime/store consumer
currently accepts these types as permission to resolve credentials or execute
work. Production integration must derive facts from a shipped driver/build
registry and bind them to the existing owner/process/attempt/channel capability
before resolving credentials. The fenced writer must independently rederive
that authority and validate the complete report before creating Result identity.

`SUPERVISED_PRIVATE_FRAME_V1` is the only admitted delivery label. Accepting that
label is not physical delivery evidence; the real existing private-frame mechanism
remains governed by runtime permissions. Raw credentials and connection strings
are not contract fields. The model performs no credential lookup, I/O, result
hashing, persistence or publication.

## Declared reporting subset

`reporting` has exact fields `mode` and `outputs`; mode is
`DECLARED_DRIVER_METADATA_V1`. Each output declares `name`, `kind`, `subject_id`
and `metric_names`. There must be at least one output. A complete report is an
object with exactly those names, each carrying the corresponding fixed shape:

| Kind | Exact report fields |
|---|---|
| `DATA_VERSION` | declared `subject_id`, bounded `version_id`, unsigned `byte_count` |
| `CHECK` | declared `subject_id`, bounded `version_id`, `status` PASS/FAIL/ERROR |
| `METRICS` | declared `subject_id`, `values` containing exactly the declared metrics |

Metric values and byte counts are canonical unsigned u64 decimal strings. A
metric output has a nonempty, unique metric-name set; other kinds have none.
Every output is required in this metadata subset. Missing ports are not inferred
successful omissions. Freeform errors, connection parameters, paths, log labels,
unknown subject fields and managed-file capabilities are not report fields.

Tokens in this candidate are nonempty 1–256-byte ASCII alphanumeric/`._:-`
strings. They are opaque logical names, not userinfo/URI connection strings.
Driver build digests use exact lowercase SHA-256 syntax. Caller-selected finite
canonical byte/node/depth limits apply independently to the whole contract and
whole report before semantic traversal. The token bound is candidate syntax, not
a measured provider limit or qualified released default.

These are metadata-shape and exact-scope checks. An allowed token or numeric
value can still encode a literal/transformed secret. The validator neither proves
nonsecrecy nor detects malicious exfiltration. Correct output discipline belongs
to the trusted, source-bound driver; bounded literal minimization/redaction and
physical credential handling still require integration evidence.

A reported CHECK status is not affirmative acceptance evidence. Different version
tokens in DATA_VERSION and CHECK entries are not cross-validated here. Native
version/subject/check evidence and publication must bind actual candidate versions
under LF-DX011/LF-DX013. No new external-reference identity is invented by this
shape-only model.

## Verification and retained limits

Nine native tests cover independent selected-driver facts; driver/build/operation/
account/resource/delivery/reference/report-policy substitution; duplicate and
unknown fields; complete-report coverage; late subject/field forgery; unsigned
counter boundaries and token/byte/node/depth bounds. The test driver identity is
explicitly `fixture.sql.snapshot`, not a claimed shipped SQL implementation. The
initial compilation failed on the absent API before implementation.

Independent read-only review `ses_eaa94547effebcGRKQL0ly9nff` found no blocking
defect in this partial model. It identified test gaps for independent native facts
and non-byte bounds; independent static selection fixtures, exact binding-error
controls and inclusive structural/token/counter cases now address those gaps.

The real restrictive-worker attack now mutates COMPLETION_PROPOSED at the wire
boundary instead of replacing an SDK output-formatting helper. Both successful
and failed outcome attacks inject credential bytes plus an invalid message ID;
native SECRET_OUTPUT_REFUSED must precede envelope validation and no sensitive
value/hash, Result, slot or completion may persist. Transport access still uses
the worker's stack-local channel, so innocent channel refactors can require an
explicit fixture repair; they cannot silently turn this control into a pass.

No stored context/schema or released SDK reporting API changes in this increment.
Before production wiring, register the persistent contract/context compatibility
consequences, actual driver registry/build selection, private delivery, whole-set
writer enforcement, observed cleanup and a real credentialed data operation.
LF-DX005 remains IN_PROGRESS; no task-exit or provider qualification is claimed.

The successor [HTTP component/native authority contract](http-version-component-v1-candidate.md)
adds a closed source-bound registry, separately provided operator resources and
`EnvironmentGrants` metadata review. Its private review token still grants no
task execution or credential resolution; actual authenticated I/O is currently
an isolated component witness. Production worker/writer and persistent-context
integration remain required.
