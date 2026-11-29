> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Joined task/asset authoring example — LF-DX007

**Task exit accepted:** [Independent actual-contract review](../../qualification/reviews/LF-DX007/current-producer-graph-task-exit-review.md)
and [task receipt](../../qualification/tasks/LF-DX007/5a0ae60e346a/prepared-linux-native-producer-graph/receipt.json)
record the clean prepared-Linux local native authoring exit at5a0ae60e…. Historical
development packets retain their own narrower scope and pending-at-that-time notes.

The matching [Python](../../tests/fixtures/authoring/joined_asset_graph.py) and
[YAML](../../tests/fixtures/yaml/joined_asset_graph.yaml) examples combine an ordinary
entry gate, a graph-backed shared computation with two managed outputs, an opaque
VIEW depending on one local export and one exact metadata pin, and a report.
They use the existing native scheduler, writer and explicit CONTROL semantics.

## Prepare and run through public commands

Use the prepared development toolchain and a workspace initialized under
`profiles/candidates/prepared-python-linux.json`. Paths below are operator-owned
copies outside the repository fixtures. Initialize a new workspace if needed:

```sh
FLOW=target/release/flow
PROFILE=profiles/candidates/prepared-python-linux.json
WS=/absolute/path/to/owned-workspace
"$FLOW" init --workspace "$WS" --profile "$PROFILE" --candidate-profile \
  --intent command:r128:00000000000000000000000000000001 --json
```

Obtain a real exact binding from the public registry. For example, an external
declaration request `external.json` can contain:

```json
{
  "key": {"namespace": "demo", "path": ["outside"]},
  "scope": {"name": ["local"], "account_scope": "local", "resource_scope": "local"},
  "partition": null,
  "reference": {
    "namespace": "sdk", "account_scope": "local", "resource_scope": "local",
    "locator": "not-fetched-by-this-example", "read_binding": "LOCATION_ONLY",
    "version_id": null, "native_result_id": null, "schema_id": null,
    "observed_at_ms": "1", "expires_at_ms": null, "integrity_digest": null,
    "observation_ids": [], "read_contract_id": null
  }
}
```

```sh
"$FLOW" asset external external.json --workspace "$WS" --profile "$PROFILE" \
  --candidate-profile --intent command:r128:00000000000000000000000000000002 \
  --json > external-reply.json
```

Take `data.record.record_id` from that JSON response, retaining its full
`asset_binding:sha256:…` value. Replace `__EXTERNAL_BINDING__` in both owned example
copies with that identical value; retain the independent expected key `demo/outside`.
Use the Python copy as `ops.py` and an `entry.py` containing
`from ops import workflow`. Prepare with the public SDK:

```sh
PYTHONPATH=python .venv-dev/bin/python -m flow_sdk.prepare \
  --entry entry.py --module ops ops.py --out joined.rfpy
"$FLOW" run joined.rfpy --prepared-project --interpreter .venv-dev/bin/python \
  --trust-project --workspace "$WS" --profile "$PROFILE" --candidate-profile \
  --select-output report result \
  --intent command:r128:00000000000000000000000000000003 --json
```

For YAML, use an owned `ops.py` containing the same callables/declarations but omit
the final `with DAG("joined")` block: the manifest supplies the physical task graph.
Prepare the owned `joined.yaml` with:

```sh
PYTHONPATH=python .venv-dev/bin/python -m flow_sdk.prepare \
  --yaml joined.yaml --module ops ops.py --native-executable "$FLOW" \
  --profile "$PROFILE" --candidate-profile --out joined-yaml.rfpy
```

Run it with the same options and a fresh intent. The report returns2. The selected
report requires gate, product/seed and product/finish. The shared terminal physically
produces **both score42 and audit121**; selection does not hide its sibling output,
resource reservation or OPAQUE effect contract. Its marker records one finish per
successful run. The VIEW and pin create no task, Result or materialization.

`flow asset graph SOURCE_ID --workspace … --profile … --candidate-profile --json`
shows complete Definition outputs/resources/effect contracts and the pin's metadata
verification at the reported cut. This is static footprint inspection, not physical
availability or a selected materialization. Use `asset capture` separately for keys
`demo/value` and `demo/audit` with the exact source-command ID; their actual records
share a producer binding and retain different output Result IDs. Registry IDs come
from public responses throughout; no metadata SQL is required.

## Refusal, correction and retained inspection

- Change gate to raise: native execution fails, all three downstream tasks remain
  blocked and finish writes no marker. Correct it and run a **fresh intent**.
- Change the VIEW dependency `demo/value` to its own consumer output `demo/report`:
  native combined-cycle validation rejects before runtime admission. Restore it and
  use a fresh intent. The old rejected intent retains its failure.
- Inspect the original source command, or replay its exact original request after
  removing original entry/module/manifest/prepared files. Results remain native and
  source-free; replay neither imports source nor repeats finish.

Prepared Python SDK task **calls** now retain precise ranges when their executed
CPython instruction matches a real Call in an explicitly captured module (including
package initializers). Direct-Python call-site provenance remains supported. The
root fallback still covers the exact prepared bytes. Asset-workflow YAML prepared
with the explicit `--source-locations` option retains precise **task-key anchors**
in the original YAML for `producers`:
these locate declarations, not whole mapping bodies or Python calls. Dynamic/opaque
calls, old prepared YAML without the new annotation, passive `steps`, and other
declarations remain coarse. Inspect the committed SOURCE intent:

```text
flow inspect --workspace DIR --intent COMMAND_ID --profile PROFILE --candidate-profile --source-locations --json
```

The native passive response includes the source map, exact retained module text,
digest/snapshot IDs and captured-source labels from the root manifest,
even after entry/module/prepared files are removed, without Python or a usable PATH.
Offsets are half-open UTF-8 byte ranges; line/column coordinates are 1-based Unicode
scalar coordinates over original CR/LF/CRLF bytes. The prepared root remains retained;
when it supplies only membership/fallback its encoded manifest is not echoed as module text.
Entry-wrapper task calls expose exact wrapper bytes instead of fabricated entry-file offsets. Source-map validity is not
semantic-equivalence attestation, nor proof against trusted code spoofing a filename.
The compatibility field `module_paths` also labels the known YAML input as
`rustflow-source/workflow.yaml`; this is an explicit prepared-input label, not the
original caller-local filename. Its snapshot language is `yaml`. See the
[prepared YAML provenance contract](../formats/prepared-yaml-provenance-candidate.md).
Prepared duplicate and native-cycle diagnostics support bounded retained origins.
Legacy, unknown, ambiguous or explicitly omitted mappings can remain unavailable;
this does not close the complete LF-T011 diagnostic oracle, branches, Q07 or task qualification.

This is the bounded local unpartitioned authoring journey. Profile/release and
clean current-source task qualification retain their actual gates.

The matrix places cycle refusal before four executed Source variants and captures.
An earlier ordering returned RESOURCE_LIMIT on the later cycle compilation under
the unchanged profile; the failure envelope did not attribute the resource subgate.
This matrix does not qualify that late-history compilation envelope. Original
[iteration observations](../../qualification/progress/LF-DX007/joined-asset-graph-v1/feedback.json)
remain retained as failures, separately from final-source passing evidence.

The [final affected integration packet](../../qualification/progress/LF-T011/joined-asset-graph-development-v1/receipt.json)
and [independent acceptance](../../qualification/reviews/LF-DX007/joined-asset-graph-development-review.md)
bind the delivered development matrix. The subsequent clean qualification and task-exit
decision are linked above; this development packet itself remains unchanged.
