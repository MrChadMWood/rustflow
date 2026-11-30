# Static plan CLI

```sh
flow plan SOURCE
```

`SOURCE` is a regular UTF-8 file containing a local Python DAG. `flow plan`
validates its declarations and dependency graph without importing the source,
running task bodies, launching the native engine, or opening a database. It
does not accept backend or worker options and needs no backend configuration.

On success, the command exits `0` and writes one JSON object followed by a
newline to stdout. The SDK equivalent, `flow_sdk.local.plan(source)`, returns
the same object as a Python dictionary.

```json
{"version":1,"tasks":[{"name":"join","inputs":{"value":"produce"},"after":["verify"],"retry":{"delay_ms":250}},{"name":"produce","inputs":{}},{"name":"verify","inputs":{}}]}
```

`tasks` is an array sorted by task name, not execution order. Each entry
has a function `name` and an `inputs` object mapping parameter names to upstream
task names; a task with no parameters has `"inputs":{}`. Optional `after` lists
required-success control dependencies: `join` waits for `verify` to succeed,
but receives only `produce`'s result as `value`. Optional `retry` describes the
declared fixed retry delay in milliseconds. Undeclared options are omitted.

Unlike `flow inspect`, this output contains no stored results or task statuses.
If arguments or source are invalid, the command exits `2`, reports a diagnostic
on stderr, and writes no plan to stdout. A valid static plan does not prove
that imports will succeed at runtime, that bodies will succeed, or that the
source is safe to run.
