# Store large values on disk or in S3
<!-- generated: status storage -->
<!-- end generated: status storage -->

A value of up to 16 KiB is stored with the task's result in the database. A
larger one goes to an *artifact store*: a private local directory, or an
S3-compatible bucket that workers on several machines share. This guide
shows both, and how to put a lost value back.

You need a flow whose task returns more than 16 KiB. For the S3 part you
also need a PostgreSQL database and a bucket; the examples use
`postgresql://postgres@127.0.0.1:5432/postgres` and the bucket `shop-values`
at `http://127.0.0.1:9000`.

## Example

`export` returns about 22 KiB of CSV text, and `count` reads it:

```python title="orders.py"
--8<-- "examples/guides/storage/orders.py"
```

Without a store, `export` fails with `output_too_large`, `count` is
`upstream_failed`, and the run exits `1`:

```sh
rflow run orders.py --db nostore.sqlite
```

```json title="Output, exit status 1"
{"state": "failed", "tasks": {
  "export": {"state": "failed", "failure": "output_too_large"},
  "count": {"state": "upstream_failed"}}}
```

## Keep values in a local directory

Name a private directory with `--artifact-root`, as an absolute path:

```sh
mkdir -m 700 values
rflow run orders.py --db orders.sqlite --artifact-root "$PWD/values"
```

```json title="Output"
{"state": "succeeded", "tasks": {
  "export": {"state": "succeeded", "outputs": {"return": {
    "representation": "external", "size": 22696,
    "digest": "sha256:8469d724ea56a027245eb1f1436dc557fa555c33e65d9b2bdeb66cc6383f83d7",
    "store": "local-…"}}},
  "count": {"state": "succeeded", "value": 2000}}}
```

`representation` is `external`: the value is a file in the directory, named
by its digest. Give the same `--artifact-root` to every later `resume` and
`rerun` of the run. A directory that cannot be opened is refused with
`ARTIFACTS_UNREACHABLE` before the run starts. The directory works with a
SQLite and with a PostgreSQL database.

## Put a lost value back

Values are verified when they are read. A consumer of a missing or damaged
value does not run on bad bytes: it waits, and the run is `blocked`. Make
a copy of the store, run only `export`, and lose its value:

```sh
rflow run orders.py --db lost.sqlite --artifact-root "$PWD/values" --max-attempts 1 > /dev/null || true
cp -R values backup
rm values/sha256/84/69d724ea56a027245eb1f1436dc557fa555c33e65d9b2bdeb66cc6383f83d7
rflow resume orders.py --db lost.sqlite --artifact-root "$PWD/values"
```

```json title="Output, exit status 1"
{"state": "blocked", "tasks": {"count": {"state": "ready", "failure_class": "input_unavailable",
  "input_unavailable": [{"commit": "sha256:…", "slot": "return", "fault": "missing"}]}}}
```

`rflow artifact-restore` puts an exact copy back. It compares the copy's
length and digest with the accepted output before it writes anything, and
refuses a copy with other contents. Then resume:

```sh
rflow artifact-restore export backup/sha256/84/69d724ea56a027245eb1f1436dc557fa555c33e65d9b2bdeb66cc6383f83d7 \
  --db lost.sqlite --artifact-root "$PWD/values"
rflow resume orders.py --db lost.sqlite --artifact-root "$PWD/values" > /dev/null
```

```json title="Output"
{"found": "missing", "task": "export", "slot": "return", "run": "…"}
```

`found` is `missing`, `corrupt` (replaced) or `intact` (left alone). Name
the output with `--slot` when the task has several, and the run with
`--run-id` when the database holds several. If no copy exists and running
the producer again is safe, recompute it with a
[linked rerun](../run/rerun.md).

<!-- lane: s3 -->

## Share values between machines through S3

Workers on several machines need one store they can all read. On a project
target, declare an S3 bucket once, beside the PostgreSQL database, and every
command on that target uses it. Put the flow in `flows/`:

```python title="flows/orders.py"
--8<-- "examples/guides/storage/shared/flows/orders.py"
```

```yaml title="rflow_project.yml"
--8<-- "examples/guides/storage/shared/rflow_project.yml"
```

```json title="s3-credentials.json"
--8<-- "examples/guides/storage/shared/s3-credentials.json"
```

`credentials` names the key by reference: `{file: PATH}`, a private JSON
file (relative to the project), or `{env: [ID_VAR, SECRET_VAR]}`, the
default, two environment variables. Each worker reads them itself and no
secret is stored in the database. Keep the file readable only by you:

```sh
chmod 600 s3-credentials.json
```

The first machine creates the deployment's tables, applies the project and
runs only `export`. A second
machine, with the same project files and no local store, runs `count`,
which reads the value from the bucket:

```sh
rflow deploy init --target prod > /dev/null
rflow run --target prod orders --apply --max-items 1 --run-id shared-1 > /dev/null
rflow run --target prod > /dev/null
rflow deploy inspect --run-id shared-1 --target prod
```

```json title="Output"
{"run": "shared-1", "state": "succeeded", "tasks": {
  "export": {"state": "succeeded", "outputs": {"return": {"representation": "external", "store": "s3-…"}}},
  "count": {"state": "succeeded", "value": 2000}}}
```

The value went to the bucket under the prefix `orders/`, and `count` read
it back and verified it.

Without `endpoint`, the endpoint is `https://s3.REGION.amazonaws.com`
(`region` defaults to `us-east-1`). An `--artifact-root` or
`--object-store FILE` on the command line replaces the target's store. If
the bucket refuses a write, the attempt fails with `artifact_store`.

## What can go wrong

| What you see | Cause | What to do |
| --- | --- | --- |
| `output_too_large` | a value over 16 KiB and no store | name a store |
| `ARTIFACTS_UNREACHABLE`, exit `2` | the directory or store file cannot be opened | check the path and its permissions |
| `FILE_NOT_PRIVATE` warning | other users can read the credentials file | `chmod 600` it |
| `blocked`, `input_unavailable` | a stored value is missing or damaged | restore a copy with `rflow artifact-restore`, or rerun the producer |
| `ENGINE_ARTIFACT_RESTORE_*`, exit `2` | the copy differs, or the output is inline | find the right copy; an inline value needs no restore |

## Related

- [Pass values and choose a codec](../author/values.md).
- [Keep and remove old runs, values and artifacts](retention.md).
- [`rflow artifact-restore`](../../reference/cli/artifact-restore.md) and the
  [project file](../../reference/project-file.md).
- [SQLite and PostgreSQL](../../concepts/stores.md).
