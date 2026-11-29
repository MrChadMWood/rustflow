# Proposed result bundles (R32-M1-03 slice)

`flow_model::result_bundle::ResultBundle` prepares a bounded, immutable
proposal for one terminal native attempt. It is not a receipt, a task fence,
or proof of a materialization, check, or external effect.

## Meaning and exact encoding

- `result-bundle-v1` binds a workspace ID and the native terminal status.
  `FAILED` carries no publishable results or raw exception payload. Earlier
  provisional yields are not native success evidence. External effects, if
  any, need separately attributed history and reconciliation.
- `SUCCEEDED` carries an optional ordinary return, output evidence, and check
  proposals separately. Missing return evidence, explicit null, and false
  are distinct and do not change task success. Other ordinary values may use
  a managed artifact; the admitted output contract supplies its interpretation.
- A coordinate has at most one output entry in the bundle. Its exact output
  binding and coordinate are content IDs. An omitted coordinate makes no
  coverage claim; `completed_empty` asserts explicit empty coverage and
  carries no artifact; `materialized` proposes an exact managed artifact
  (including potentially zero bytes). None of these proves a logical data
  change. Whether completed-empty satisfies required coverage is policy, not
  decided by the encoder.
- A check proposal names its contract, one exact existing materialization and
  result pair, and a verdict. A check-only task can succeed even when its check
  fails. A verdict does not establish that the check ran or that it meets a
  gate. Same-bundle targets, multi-subject evidence, and richer provenance are
  outside this slice.

Admission caps wire bytes at 128 KiB and the combined output/check count at
256. It refuses unknown or duplicate fields, unsupported statuses, and
ambiguous output or check slots. It sorts outputs by coordinate and checks by
contract then materialization ID; input order does not affect the identity.
The `sha256:` outcome digest hashes the canonical version-tagged JSON bytes,
including the full [artifact references](artifact-references.md), exact
check subjects, and verdicts. The wire has no arbitrary inline strings for
values, credentials, raw errors, paths, or signed URLs. No authentication
material belongs in artifacts or identity fields either; shape checks are
not secret screening. Proposals are not accepted by serializing or hashing them.

## Atomic acceptance seam (not yet wired)

`status()` and `outcome_digest()` match the existing [native command
boundary](native-task-commands.md). Before a future acceptance, bind the
bundle to the admitted invocation and workspace, resolve every reference
from `artifacts()` against pinned durable bytes, and protect those bytes from
collection while acceptance is pending. Keep this artifact I/O outside SQL.
Check exact subjects against retained native records; do not trust a producer
assertion as independent evidence. In the short transaction, check status
and digest against the same prepared bundle, use the full command identity
for replay/conflict, and validate the current fence, reserved resource
generations, output permissions, required-versus-subset policy and the
applicable verification/retention evidence. Publish the terminal outcome,
references, accepted facts and outgoing events together, or none of that
accepted bundle. A failed or ambiguous metadata commit is not a successful
materialization; resolve a lost response by receipt lookup.

This is a model and test increment only. It installs no S3 adapter, storage
transaction, output policy, resource fence, or worker path, and does not
demonstrate the R32-M1-03 exit.
