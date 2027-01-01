# Choose what to install

RustFlow comes as two distributions of one version:

| Install | What you get |
| --- | --- |
| `rflow` | The `rflow` command, the `rflow` Python package and the native engine: tasks, DAGs, assets, schedules, workers, SQLite, PostgreSQL, S3 and OpenLineage. |
| `rflow[ui]` | `rflow` and the `rflow-ui` distribution: the static web app and single-run reader that catalog exports serve. |
| `rflow[all]` | The same as `rflow[ui]` today: every optional distribution. |

A scheduled job or a worker needs only `rflow`. Install `rflow[ui]` where
you export a catalog to browse.

Both extras pin `rflow-ui` to exactly the version of `rflow`, and `rflow-ui`
requires that exact `rflow`. A catalog export checks this before it writes
anything: after a partial upgrade it stops and names both versions, for
example

```text
rflow: rflow-ui 0.2.0 does not match rflow 0.3.0; install the same version of both, for example: pip install "rflow[ui]==0.3.0" (or pip uninstall rflow-ui)
```

Other commands, including workers, never read the browser files and run as
usual.

The `rflow-ui` files carry a SHA-256 manifest. The engine checks every file
against it before an export writes it, and refuses a changed, missing or
linked file.

## Without the web UI

With `rflow` alone, every command works the same. A catalog export
(`rflow catalog export-workspace` and the other `catalog export-*` commands)
writes its data, but no browser files, and prints on stderr:

```text
rflow: the web UI is not installed, so only the catalog data was written; to add the browser files run: pip install "rflow[ui]"
```

Install `rflow[ui]` and export again to get a catalog you can open in a
browser.

## When a native capability gets its own distribution

The web UI is static files in one pure-Python wheel that serves every
platform; it is kept out of `rflow` so a scheduled worker installs no browser
files. Native capabilities follow a different rule: there is one engine
executable per platform, and a capability gets its own distribution only
when it

1. adds a third-party Python dependency;
2. listens on a network socket;
3. needs a dynamic library outside glibc; or
4. alone adds more than about 15% to the engine or 2 MB to the download,
   and a scheduled worker never needs it.

Nothing meets the rule today: OpenLineage, PostgreSQL, S3 and the worker are
part of `rflow`, and there is one engine build per platform. When a
capability does meet it, it ships as a separate executable in its own
platform distribution of the same version, which `rflow` starts through a
fixed module name and which shares state with the engine only through the
store. The names `rflow-live` and `rflow-openlineage` are reserved for such
distributions; neither exists.
