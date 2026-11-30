# Local Python DAG preview

The Linux preview runs one static Python DAG through the bundled native engine
using either SQLite or local PostgreSQL. Save this example as `example.py`:

```python
from flow_sdk.local import task

@task
def flag():
    return False

@task
def absent():
    return None

@task(inputs={"flag": "flag", "absent": "absent"})
def join(flag, *, absent):
    if flag is not False or absent is not None:
        raise ValueError("unexpected input")
    return 42
```

```sh
flow run example.py --db example.sqlite --workers 2
flow inspect --db example.sqlite
```

For SQLite, use a new database path for `run`. The default is one worker; two
workers can make independent progress. Every binding names a task whose persisted
return is required for the dependent task to run. The source declarations can
appear in any order. `None`, booleans and signed 64-bit integers are successful
returns; `False` does not mean failure. An ordinary exception or an unsupported
return type fails the attempt and blocks work that requires its success.

Both commands report JSON on stdout with `version: 1` and a `tasks` object
keyed by function name. A task has `status` (`succeeded`, `failed`, `blocked`,
`pending`, or `held`), a `value` on success (including JSON `null`), and worker
identity where available. `run` exits `0` for all-success, `1` for a reported
incomplete run, and `2` for usage or runtime errors. Runtime errors can occur
after execution started; absent or incomplete output is not proof that no task
ran. Inspect the database instead of assuming a retry is safe. `inspect` exits
`0` for a readable report even if the run did not succeed. It does not need the
source or a running worker, and it does not resume tasks.

The SDK accepts paths and returns the decoded report:

```python
from flow_sdk.local import LocalRunIncomplete, inspect, run

try:
    report = run("example.py", "example.sqlite", workers=2)
except LocalRunIncomplete as exc:
    report = exc.report  # CLI-equivalent exit status 1; not a successful run

stored = inspect("example.sqlite")
```

A refused declaration or invalid backend selection raises `ValueError`. A native
command that cannot provide a usable result raises `LocalCommandError`. Neither
case causes an automatic retry.

## Local PostgreSQL 16

Start PostgreSQL 16 on the same Linux host and precreate a fresh, dedicated
database for this one run. Use a trusted local server, socket directory, role,
and database; the role must be able to create RustFlow's tables in that database.
`run` does not create the database itself. It refuses a database with an existing
run and does not adopt, replace, or resume that run. Use `inspect` to read the
existing report, or precreate another dedicated database for a new run.

Supply `RUSTFLOW_POSTGRES_DSN` in the trusted process environment. The native
engine checks that the connection uses a single local Unix socket, specified by
an absolute socket directory. TCP is not supported, including loopback. For
example, with a local role that does not require a password:

```sh
export RUSTFLOW_POSTGRES_DSN='host=/run/postgresql dbname=rustflow_preview user=flow_preview'
flow run example.py --postgres --workers 2
flow inspect --postgres
```

`--postgres` takes no value. On both commands, choose exactly one of `--db PATH`
and `--postgres`. Do not pass the DSN as a command argument, put it in source,
or print it in logs; connection failures are reported without the DSN. If your
DSN contains a credential, provide it through a trusted environment setup, not
by typing it into shell history.

In the SDK, use `run("example.py", workers=2, postgres=True)` and
`inspect(postgres=True)` without `db`. Setting the environment variable does not
select PostgreSQL. Planning, task values, report format, and exit semantics are
the same as for SQLite. Two workers use separate database sessions; inspection
needs the database server, but not the source or an active RustFlow process.

## Static source rules

- The input is a regular UTF-8 file of at most 64 KiB. The planner validates
  syntax, declarations, bindings and the whole graph without importing source,
  executing it, or opening the database. The worker receives the exact decoded
  source text, including original line endings, not a path to reopen.
- Module scope allows one leading docstring, absolute imports rooted in the
  standard library, the exact `from flow_sdk.local import task` import, and
  synchronous function definitions. No relative or wildcard imports, module
  assignments, classes, dynamic declarations, duplicate bindings, or aliasing
  the `task` decorator. Imports execute in the worker, not the planner; the
  planner does not test that a particular standard library import is available.
- The only supported decorators are `@task`, `@task()`, and `@task(inputs={...})`
  on module-level functions, after the `task` import. `inputs` is a literal
  dictionary of parameter names to upstream function names. Each task parameter
  has exactly one binding. Tasks cannot have positional-only or variadic
  parameters or be generators. Module-level functions (including undecorated
  helpers) cannot have defaults, annotations or type parameters. Nested
  decorators are unsupported. Use bindings, not direct calls, to depend on
  another task.
- Source declares 1–64 tasks and at most 64 bindings per task. Module bindings
  and function parameters use ASCII identifiers of at most 64 characters. The
  local JSON request limit is 512 KiB.

## Trust and exclusions

Run only **trusted source in a trusted installation and working directory**.
Static planning is not a sandbox. A function body executes with the invoking
user's permissions and can use the filesystem, network, or start subprocesses.
Use a trusted directory for the database as well. Task stdout and stderr are
discarded, including inherited stdout and stderr in subprocesses. Task exception
details are not returned. An interrupted worker or missing result is not an
ordinary failure and does not establish that external effects stopped. Do not
place secrets in source or returned values.

This preview excludes protected operations, retries, resume and continuation,
selection and reprocessing, task groups, assets and artifact publication,
partitions, checks, scheduling and automation, cross-host PostgreSQL, TLS, remote
workers, and non-Linux operation. It is not the full r3.2 Python API.
