> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Credentialed HTTP version-read candidate

Use the shipped `http_version` declaration and operator grants described in
[the integration contract](../formats/credentialed-driver-v1-candidate.md).
The service response must be exactly a version/count/check metadata object;
no connection string or credential belongs in source/configuration/reports.
The current native build automatically selects the driver artifact. An endpoint
approved under one account/resource/subject is not a broad network permission.

For the prepared development repository, these verification commands have run:

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_credential_driver_workflow.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_http_version_driver.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_secret_worker.py -v
```

They own local authenticated fixture services; no real provider/warehouse or
remote account is qualified by those tests. The source example at
`tests/fixtures/authoring/credentialed_http_version.py` expects a configured service,
not a bundled resident server. This optional provider seam is separate from
[trusted ordinary Python results](../formats/trusted-python-results-candidate.md).
Restrictive ordinary tasks remain null/failure-only by default; the explicit
operator result-policy flag does not widen the provider metadata grammar.

Read `RESOURCE_LIMIT` as a refused bound, not success. The candidate's redaction
budget reserves scanner workspace before accepting a secret; do not bypass it
with raw values in source, URLs or command arguments. Native protocol/privacy
refusal, timeout or interrupted acceptance is not permission to reexecute an
unresolved task. Preserve stored intent/process evidence and follow the existing
recovery gates. Exact accepted replay needs neither the source nor a live secret.

The predecessor schema remains inspectable using its matched reader and original
profile under the [candidate-store procedure](output-set-candidate-stores.md).
The current reader refuses older contexts before mutation; do not rewrite schema
digests or reset user stores. Full imports/upgrades remain LF-DX025/LF-T034 work.
