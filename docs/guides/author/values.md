# Pass values and choose a codec
<!-- generated: status values -->
<!-- end generated: status values -->

A task's return value goes to the tasks that take it as an input. RustFlow
encodes it once when the task returns and decodes it for each consumer, so
you serialize nothing yourself. This guide shows which values pass as they
are, how to give a task several outputs, and when to choose another codec.

You need a directory for a new flow. Values larger than 16 KiB also need
an artifact store: see [Store large values](../deploy/storage.md).

## Example

Save this as `orders.py`:

```python title="orders.py"
--8<-- "examples/guides/values/orders.py"
```

```sh
rflow run orders.py --db orders.sqlite
```

```json title="Output"
{
  "state": "succeeded",
  "tasks": {
    "read_orders": {"state": "succeeded"},
    "summarize": {"state": "succeeded"},
    "report": {"state": "succeeded", "value": "2 orders, 16.50 EUR"}
  }
}
```

`summarize` receives `Order` instances with `Decimal` amounts, exactly as
`read_orders` returned them. It returns two named outputs, and `report`
takes one of them.

## Return a Python value

Without a codec, a task can return any of these, nested as deeply as you
like:

- `None`, booleans, integers of any size, floats (including infinities, NaN
  and `-0.0`), complex numbers, strings and `bytes`;
- lists, tuples, dictionaries with any supported keys, sets and frozensets;
- `datetime`, `date`, `time` and `timedelta`, with fixed offsets, UTC or an
  IANA zone and its `fold`;
- `Decimal`, `UUID`, enum and flag members;
- dataclasses whose fields are supported values;
- NumPy arrays, except arrays with `dtype=object`;
- PyArrow tables and record batches, pandas `DataFrame` and `Series`, and
  polars `DataFrame`, when those packages are installed.

The consumer gets back the same types: a set stays a set, a tuple a tuple,
and a dataclass an instance of its class. A dataclass is rebuilt field by
field without calling `__init__`, so decoding never runs your code. An enum
or dataclass must be defined at the top level of a module the worker can
import.

## Return several outputs

Name the outputs and their codecs in `outputs`, and return a dictionary
with exactly those keys. A consumer names the output it takes with
`{"task": ..., "output": ...}`. Each output is encoded and stored on its
own, and all of a task's outputs are accepted together. A task can have up
to 64 outputs, and one consumer can take several of them; the producer
still counts as one upstream task for the
[trigger rule](order.md).

## Choose a codec

Set `output_codec` on a task, or a codec per name in `outputs`:

| Codec | Use it for |
| --- | --- |
| the default | the values listed above |
| `"json"` | standard JSON: tuples come back as lists and only string keys are allowed |
| `"pickle"` | any picklable value from code you trust; decoding a pickle can run code |
| `{"id": "custom", "module": "project.codec", "version": 1}` | your installed module with `encode(value, file, version)` and `decode(file, version)` |

A declared codec's value can be up to 16 MiB unless you set `max_bytes`,
for example `{"id": "json", "version": 1, "max_bytes": 65536}`, and never
more than 64 MiB.

`pickle` and custom codecs run only when you trust them for the run: pass
`--trust-codecs` to `rflow run`, `rflow resume` and `rflow rerun`, or
`trust_codecs=True` to `run` and `resume`.

## See what was stored

`rflow inspect` lists each task's `outputs`: for each output its codec
contract, whether it is stored `inline` in the database or `external` in
an artifact store, its size and its digest:

```sh
rflow inspect --db orders.sqlite
```

```json title="Output"
{"tasks": {"summarize": {"outputs": {
  "ids": {"codec_contract": "sha256:…", "digest": "sha256:…", "representation": "inline", "size": 5},
  "summary": {"codec_contract": "sha256:…", "digest": "sha256:…", "representation": "inline", "size": 27}
}}}}
```

A task's single return value that is plain JSON, of the default or the
`json` codec and stored inline, is also shown as `value`, as `report`'s
is. Other values are not
decoded by `inspect`.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| the attempt fails with `output_codec` | the value is not supported by its codec: a subclass of a built-in type, a `bytearray`, a class defined inside a function or in `__main__`, or a dictionary without exactly the declared output names | return a supported value, or choose `pickle` or a custom codec |
| the attempt fails with `output_too_large` | the value is larger than 16 KiB and no artifact store is named | [name an artifact store](../deploy/storage.md) |
| `TRUST_POLICY_FORBIDS_CODEC`, exit `2` | a `pickle` or custom codec without `--trust-codecs` | pass `--trust-codecs` if you trust the code |

## Related

- [Store large values](../deploy/storage.md) on disk or in S3.
- [`rflow inspect`](../../reference/cli/inspect.md) and the
  [`task` reference](../../reference/sdk/tasks.md#task).
- [How a run executes](../../concepts/execution.md).
