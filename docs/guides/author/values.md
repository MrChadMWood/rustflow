# Pass values and store them
<!-- generated: status values storage -->
<!-- end generated: status values storage -->

A task's return value goes to the tasks that take it as an input, and RustFlow
encodes it once when the task returns, so you serialize nothing yourself. Small
values are stored with the task's result and large ones go to an artifact store
that you configure. Consumers receive the decoded value.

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

```python
import dataclasses
import datetime

from rflow.local import task


@dataclasses.dataclass(frozen=True)
class Reading:
    sensor: str
    at: datetime.datetime
    values: tuple


@task
def read():
    at = datetime.datetime(2026, 12, 21, 9, 30, tzinfo=datetime.timezone.utc)
    return [Reading("north", at, (1.5, 2.25))]


@task(inputs={"readings": "read"})
def summarize(readings):
    assert type(readings[0]) is Reading
    return {r.sensor: max(r.values) for r in readings}
```

The consumer gets back the same types. A set stays a set, a tuple stays a
tuple and a dataclass is an instance of its class. An enum or a dataclass must
be defined at the top level of a module that the worker can import. A class
defined inside a function, or in a script run as `__main__`, is refused when
the task returns. A dataclass is rebuilt field by field without calling
`__init__`, so rebuilding one never runs your code.

A subclass of a built-in type, a `bytearray` and other objects are refused:
the attempt fails with `output_codec`. Use a `pickle` or custom codec for
those.

Module-level constants, helper functions and classes are allowed in the task
file. The worker imports the module to run a task.

The fidelity table in `tools/tests/test_value_codecs.py` lists every case:
each row is a value and what the consumer receives. The test fails if a row
stops holding.

## Choose a codec for a slot

Set `output_codec` to choose another codec for a task's return value:

| Codec | Use it for |
| --- | --- |
| `"json"` | Standard JSON. Tuples come back as lists and only string keys are allowed. |
| `"pickle"` | Any picklable value from code you trust. Decoding a pickle can run code. |
| `{"id": "custom", "module": "project.codec", "version": 1}` | Your installed codec module with `encode(value, file, version)` and `decode(file, version)`. |

A declared codec's value can be up to 16 MiB unless you set `max_bytes`, for
example `{"id": "json", "version": 1, "max_bytes": 65536}`. A value can never
be larger than 64 MiB.

`pickle` and custom codecs run only when you trust them for the run. Pass
`--trust-codecs` to `rflow run`, `rflow resume` and `rflow rerun`, or
`trust_codecs=True` to `run` and `resume`. Without it, the command is refused
with `TRUST_POLICY_FORBIDS_CODEC` before anything is written.

## Return several outputs

Name the outputs and their codecs in `outputs`, and return a dictionary with
exactly those keys. Each output is encoded and stored on its own, and the
outputs are accepted together:

```python
@task(outputs={"rows": "json", "model": "pickle"})
def train():
    return {"rows": [1, 2, 3], "model": fit()}


@task(inputs={"rows": {"task": "train", "output": "rows"},
              "model": {"task": "train", "output": "model"}})
def score(rows, model):
    return model.score(rows)
```

A task can have up to 64 outputs. One task can take several parameters from
the same producer, from the same output or from different outputs. The
producer still counts as one upstream task for the trigger rule.

## Store large values

A value of up to 16 KiB is stored with the task's result in the database. A
larger value needs an artifact store. Without one, the attempt fails with
`output_too_large`.

Name a local directory with `--artifact-root`, an S3-compatible bucket with
`--object-store`, or both. Both take absolute paths:

```sh
mkdir -m 700 values
rflow run dag.py --db run.sqlite --artifact-root "$PWD/values"
rflow run dag.py --postgres --object-store "$PWD/s3.json"
```

The object store file is JSON. Keep it readable only by you (`chmod 0600`):
RustFlow does not lock it down, and reads a file that other users can read
after one `FILE_NOT_PRIVATE` warning naming the file and its mode.

```json
{"endpoint": "http://127.0.0.1:9000", "bucket": "flow-values",
 "access_key_id": "...", "secret_access_key": "...", "region": "us-east-1"}
```

Either store works with SQLite and with PostgreSQL. If you name both, values
are written to the bucket, which other hosts can read, and the directory stays
readable. A directory or configuration file that cannot be opened is refused
with `ARTIFACTS_UNREACHABLE` before the run starts. If the bucket refuses a
write, the attempt fails with `artifact_store`. Give the same store options to
every later `resume` and `rerun` of the run.

On a project target, declare the store once on the target and every
worker of it uses it: `rflow run --target T`, `rflow worker --target T`,
`rflow backfills wait --target T`, `rflow maintenance run --target T`,
`rflow rerun --parent RUN --target T` and `rflow restore validate|activate
--target T`. An explicit `--artifact-root` or `--object-store` replaces it:

```yaml title="rflow_project.yml"
targets:
  dev:
    backend: {sqlite: .rflow/dev.db}
    artifacts: {local: .rflow/artifacts}     # relative to the project root
  prod:
    backend: {postgres: {url: "postgresql://rf@db.internal/rflow", schema: sales}}
    artifacts:
      s3: {bucket: acme-rflow, prefix: sales, credentials: {env: [AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY]}}
```

An `s3` store names its credentials by reference (`{env: [ID_VAR,
SECRET_VAR]}`, the default, or `{file: PATH}` to a private JSON file with
`access_key_id` and `secret_access_key`); each worker resolves them itself
and no secret is written for it. `endpoint` defaults from `region`
(`https://s3.REGION.amazonaws.com`, region `us-east-1`).

Values are addressed by content and verified when they are read. If a stored
value is missing or damaged, the consumer waits and `rflow inspect` reports the
missing input. It does not run on bad bytes. The rest of the run goes on;
when nothing else can run, the run's `state` is `blocked` and `rflow run` or
`rflow resume` exits with status 1. The waiting task stays `ready` and lists
each value it waits for in `input_unavailable`: the producer's `commit`, the
output `slot` and the `fault` found, `missing` or `corrupt`.

To continue, put an exact copy of the stored object back with
`rflow artifact-restore`, then run `rflow resume` with the same store options.
It verifies the bytes again and runs the consumer:

```sh
rflow artifact-restore producer /private/backup/object.bin --db run.sqlite \
  --artifact-root "$PWD/values" --slot right --run-id nightly
rflow resume dag.py --db run.sqlite --artifact-root "$PWD/values" --run-id nightly
```

The copy is the stored object itself: the encoded value the store holds
under `sha256/`, the first two hex digits of the output's digest, a slash
and the remaining 62 (in a bucket, the same key under the bucket's prefix).
`artifact-restore` needs neither the source nor the database's write access.
It opens the copy without following a link and compares its length and
digest with the accepted output before it touches the store, then writes a
missing object, atomically replaces one that no longer verifies, or leaves
an intact one alone. Its JSON reply names the `run`, `task`, `slot`, the
output's recorded metadata and what it `found`: `missing`, `corrupt` or
`intact`. Name the slot with `--slot` when the task has several outputs
(the default is its return value), the run with `--run-id` when the
deployment holds several, and the store with `--artifact-root` or
`--object-store`; use `--postgres` in place of `--db` for a PostgreSQL
deployment. A copy with other contents, an inline value, a task without an
accepted success and a directory that is not an initialized store are
refused with an `ENGINE_ARTIFACT_RESTORE_*` code, and nothing is written.
`rflow.local.restore_artifact` is the Python form.

If no copy exists and running the producer again is safe, recompute it with
a linked rerun that selects the producer and its consumers, as
[Rerun selected tasks](../run/rerun.md#runs-that-keep-values-in-an-artifact-store)
shows.

## Read what was stored

`rflow inspect` lists each task's `outputs`. For each output it shows the codec
contract, `inline` or `external`, the size, the digest and, for an external
value, the store. A small plain-JSON return value, of the default codec or of
`output_codec="json"`, stored inline (at most 16 KiB), is also shown as
`value`. Other values are not decoded by `inspect`. The `rflow run` and
`rflow resume` reports show the same task fields.
