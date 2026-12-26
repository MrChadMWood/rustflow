> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Trusted ordinary Python results — recovery candidate

RF-SDK-FIRST-002 / LF-DX005; implementation is under recovery review. This is
not a G1 READY receipt, full prepared-project support or release qualification.

`rflow run ... --trust-project --trusted-python-results` selects
`TRUSTED_PYTHON_V1`. `--secret-env REFERENCE SCOPE ENV_NAME` independently grants
private credential delivery. Without the result-policy flag, `RESTRICTIVE_V1`
retains the existing null-only credential-result rule and tests. Author Python
cannot opt in by changing a return value or a provider selector. The command
binds the policy; immutable construction/admission/permit and passive completion
checks independently rederive it. Changing it under an existing intent collides.
The thin SDK client accepts the equivalent boolean `trusted_python_results` in
its `run` request and forwards a literal argv flag; it adds no scheduler.

The ordinary worker may return declared scalar and managed-file output sets.
Private values are resolved only after the process-bound native permit, sent on
the existing private frame, omitted from provenance, and best-effort cleared.
Secret-bearing stdout/stderr remain dropped before negotiation. Normal native
output shape/size checks, observed quiescence and one fenced atomic output-set
writer remain required. Provider-reported PASS supplies neither exact-version
native validation nor publication acceptance; those remain separately visible.

Before scalar envelope hashing, the trusted controller screens bounded parsed
string/key nodes for raw credentials and the existing known hex/base64/SHA256
forms. File raw-literal screening runs on the existing owned stage handle inside
the store's stability interval, after durable quiescence and before installation.
It does not reopen worker-selected pathnames. Raw-literal refusal truncates only
that owned managed stage and syncs it; failed cleanup is explicit. This is logical
clearing, not physical erasure. An unresolved admission/reservation is not a
successful output, retry permission or automatic resource release.

For ordinary trusted screening, reserve 512 bytes and half of the remaining
`redaction_state_bytes` for resolved UTF-8 credentials; the other half bounds the
file-matching ring. Existing IPC/memory/deadline/file-size limits also apply.
The file scan checks raw literals, not arbitrary encoded transformations. Known
pattern checks are safeguards, not proof of secret-free data. Trusted code can
write arbitrary files or exfiltrate; this policy is not a hostile-Python sandbox,
general information-flow system or confidentiality against the trusted native
controller. No credential-derived fingerprint is persisted.

The lf/2 semantic manifest now requires task-context revision 3 because the
authoritative context includes result reporting. DDL layout and raw source
provenance remain separate. Previous lf/2 semantic cuts refuse without migration;
lf/1 matched readers and record transport remain unchanged. Do not rewrite old
manifests, reseal evidence or reset historical stores.

Current positive/negative witnesses are in
`tools/tests/test_trusted_python_results.py`; they include harmless 42, mixed
scalar/file, missing/wrong grants, restrictive regression, raw scalar/file
refusals, FIFO stage substitution, intent collision and resealed policy refusal.
Prepared retained second modules and declared dependency execution (CG-03) remain
required before G1. The broader platform/native-extension/install witnesses
remain LF-T008/011 and LF-DX026 work.
