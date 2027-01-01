# YAML DAG

Every field of a YAML DAG file, the values each field takes, and the
limits. A YAML DAG names plain functions of one Python file; pass both to
the commands that take `--yaml`:

```sh
rflow plan tasks.py --yaml dag.yaml --json
rflow run tasks.py --yaml dag.yaml --db run.sqlite
```

[Author a DAG in YAML](../guides/author/yaml.md) shows how to use them.
Each producer field has the meaning of the `@task` parameter of the same
name; the [`task` reference](sdk/tasks.md#task) describes it in full.
Planning reads both files without importing `tasks.py`.

## The file

```yaml
schema_version: 1
dag_id: example
infer_inputs: false
assets:
  sales:daily: {partitions: daily}
producers:
  extract: {callable: tasks.extract}
  load:
    callable: tasks.load
    inputs:
      rows: {task: extract, output: result}
```

| Field | Required | Value |
| --- | --- | --- |
| `schema_version` | yes | `1` |
| `dag_id` | yes | A name of printable ASCII characters, without `/` or `\`. |
| `producers` | yes, unless `fragments` is given | A mapping of task name to [producer](#producers). |
| `fragments` | no | A list of 1 to 64 mappings, each with `producers` and optionally `assets`, merged into the file's. |
| `infer_inputs` | no | `true` or `false`: bind each parameter to the task of the same name. A producer's own `infer_inputs` overrides it. |
| `assets` | no | A mapping of asset key to [asset declaration](#assets). |

Any other field is refused with `YAML_UNKNOWN_FIELD`. A task name that
appears twice, in the file or across fragments, is refused with
`YAML_DUPLICATE_KEY`, naming both places.

## Producers

A producer's name is the task's name: a Python identifier of at most 64
characters that is not a keyword.

| Field | Value | `@task` parameter |
| --- | --- | --- |
| `callable` | `tasks.FUNCTION`, a function of the Python file. Several producers may name one function. Required. | - |
| `inputs` | A mapping of parameter name to [input binding](#inputs), at most 64. | `inputs` |
| `after` | A list of task names to wait for without taking a value. | `after` |
| `trigger_rule` | `all_success` (default), `all_done`, `on_success` or `on_failure`. The last three need a nonempty `after` and no `inputs` or `retry`. | `trigger_rule` |
| `retry` | A [retry policy](#retry). | `retry` |
| `loss_policy` | `retry_safe`. Not with `deadline_at_ms`. | `loss_policy` |
| `deadline_at_ms` | A positive Unix time in milliseconds. | `deadline_at_ms` |
| `output_codec` | A [codec](#codecs) for the task's result. Not with `outputs`. | `output_codec` |
| `outputs` | A mapping of 1 to 64 output names to `{codec: CODEC}`. An output may not be named `result`. | `outputs` |
| `deferral` | `checkpoint_v1`. The function needs a keyword-only `checkpoint` parameter. | `deferral` |
| `infer_inputs` | `true` or `false`. | `infer_inputs` |
| `once` | A [once scope](#once), or a list of 1 to 8. Not with `loss_policy`, `deadline_at_ms`, `trigger_rule`, `output_codec` or `deferral`. | `once` |
| `assets` | A list of 1 to 16 distinct asset keys the task records. | `assets`, `record_assets=True` |
| `subsettable` | `true`. Needs `assets`. | `subsettable` |
| `checks` | A mapping of 1 to 16 check names to an asset key of `assets`, or to `{asset: KEY, severity: error\|warn}`. Needs `assets`. | `checks` |
| `bind` | A mapping of parameter name to an asset key, or to `{asset: KEY, uses: {CLAUSE: ROLES}}`. | `bind` |
| `order` | The value `@task(order=...)` takes. | `order` |
| `gate` | The value `@task(gate=...)` takes. | `gate` |

An asset key is `NAMESPACE:PATH`, where the namespace and each `/` part
of the path are identifiers of at most 64 characters, and the key is at
most 128 characters. The `bind` clauses are `filter`, `group`, `match`,
`order`, `requires` and `write`; [Declare asset roles](../guides/data/asset-roles.md)
explains them.

## Inputs

Each entry of `inputs` is one of these forms.

| Form | Passes |
| --- | --- |
| `{task: NAME, output: result}` | The task's result. `output` names another output when the task declares `outputs`. |
| `{asset: KEY}` | The asset's data. Optional `mapping`, `missing` and `from` take the values of [`PortMapping`](sdk/sources.md#portmapping) and the SDK's input ports. |
| `{asset: KEY, unconsumed: true}` | A consumer port: the versions not consumed yet. Optional `limit`, `versions`, `order`, `start`, `name` and `allow_empty` take the values of `ASSET.unconsumed(...)`. |
| `{source: NAME}` | The source the task captures from, as `source("NAME")` does. At most one per task; `NAME` is 1 to 128 letters, digits and `_ - . :`. |

`task` with `output` and `asset` cannot be combined
(`YAML_INVALID_INPUT_PORT`). A parameter name follows the rules of a
task name.

## Retry

```yaml
retry: {delay_ms: 1000, max_retries: 3, backoff: exponential, max_delay_ms: 60000, jitter: 0.1, "on": [TimeoutError]}
```

| Field | Required | Value | Refused with |
| --- | --- | --- | --- |
| `delay_ms` | yes | 1 to 2,592,000,000 (30 days) | `RETRY_DELAY_RANGE` |
| `max_retries` | no, default 1 | 1 to 10,000 | `RETRY_MAX_RETRIES_RANGE` |
| `backoff` | no, default `fixed` | `fixed` or `exponential` | `YAML_INVALID_RETRY_POLICY` |
| `max_delay_ms` | no | 1 to 2,592,000,000 | `RETRY_MAX_DELAY_RANGE` |
| `jitter` | no, default 0 | 0 to 1, in steps of 0.001 | `RETRY_JITTER_RANGE` |
| `on` | no | 1 to 32 exception names, such as `ValueError` or `mypkg.errors.Busy` | `RETRY_ON_NAME` |

Quote `"on"`: unquoted, it is refused with `YAML_AMBIGUOUS_SCALAR`.

## Once

```yaml
once: [{asset: warehouse:orders, partition: "2026-11-29"}, {asset: warehouse:refunds}]
```

Each scope has an `asset` key and an optional `partition` key. Scopes may
not overlap: the whole asset and one of its partitions cannot both be
listed. An invalid scope is refused with `YAML_INVALID_ONCE`.

## Codecs

| Value | Codec |
| --- | --- |
| `json` | JSON |
| `pickle` | Python pickle; needs `--trust-codecs` to run |
| `{id: json\|pickle}` | the same |
| `{id: custom, module: MODULE, version: N}` | a custom codec in `MODULE`; `version` 1 or more, default 1; needs `--trust-codecs` |

Any form may add `max_bytes`, 1 to 67,108,864 (64 MiB); the default is
16,777,216 (16 MiB). An invalid codec is refused with
`YAML_INVALID_OUTPUT_CODEC`.

## Assets

The root `assets` mapping describes assets; producers record them with
their own `assets` list.

| Field | Value |
| --- | --- |
| `roles` | A mapping of up to 32 role names to a column name or a list of up to 16. |
| `description`, `owners`, `tags`, `dataset` | What the asset holds, who owns it, its tags and its physical dataset; see [Declare asset roles](../guides/data/asset-roles.md#describe-an-asset). |
| `partitions` | A partition domain, written as in [Partition assets](../guides/data/partitions.md#declare-an-assets-partitions). |
| `start`, `end`, `exclude`, `include-open` | The asset's extent in its domain. |
| `order` | The ordering every producer of the asset uses. |

A file declares at most 64 assets. A key declared twice, in the file or
across fragments, is refused with `DUPLICATE_ASSET_STRUCTURE`.

## Limits

| Limit | Value | Refused with |
| --- | --- | --- |
| File size | 64 KiB | `YAML_TOO_LARGE`, naming the file and its size |
| Nesting depth | 16 | `RESOURCE_LIMIT` |
| Producers | 64 | `RESOURCE_LIMIT` |
| Inputs per producer | 64 | `RESOURCE_LIMIT` |
| Fragments | 64 | `RESOURCE_LIMIT` |
| Assets in `assets` | 64 | `RESOURCE_LIMIT` |

`rflow limits native` prints the first four as `yaml_source_bytes`,
`yaml_nesting_depth`, `yaml_producers` and `yaml_producer_inputs`; see
[Limits](limits.md). A Python file has the larger plan limits listed there.

## Refused combinations in one file

Some fields are refused when another producer of the same file uses a
certain field:

| A producer with | Is refused when the file also has | Code |
| --- | --- | --- |
| `once` | `all_done` or a hook, `loss_policy`, `deadline_at_ms`, `deferral` or `output_codec` on any producer | `YAML_INVALID_ONCE` |
| `deadline_at_ms` | `all_done` or a hook on any producer | `YAML_ALL_DONE_WITH_DEADLINE` |

Errors name the line and column of the field, for example
`rflow: YAML line 4, column 26: YAML_UNKNOWN_FIELD`. The
[diagnostics reference](diagnostics.md) lists the other refusals.

## Related

- [Author a DAG in YAML](../guides/author/yaml.md)
- [`task` in the Python SDK reference](sdk/tasks.md#task)
- [Project file](project-file.md)
