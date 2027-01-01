# 11. See what happened

In this last step you look back: list runs, read one in detail, and export a
catalog that you can browse.

## Before you start

You need the project from [step 9](backfill.md). Step 10 is not required.

## List runs

```sh
rflow runs list --target local --state succeeded --newest --limit 3
```

```json title="Output"
{
  "runs": [
    {"run": "december:2026-12-03", "flow": "orders", "state": "succeeded"},
    {"run": "december:2026-12-02", "flow": "orders", "state": "succeeded"},
    {"run": "…", "flow": "orders", "state": "succeeded"}
  ],
  "next": "…"
}
```

`--state` also takes `failed`, `blocked`, `active` and `cancelled`, and
`--flow NAME` keeps one flow. `next` is the place to continue from: pass it
as `--after` for the following page.

## Read one run

```sh
rflow deploy inspect --run-id december:2026-12-03 --target local
```

```json title="Output"
{
  "run": "december:2026-12-03",
  "state": "succeeded",
  "context": {"kind": "backfill", "key": "2026-12-03"},
  "tasks": {
    "paid_total": {
      "state": "succeeded",
      "attempts": 1,
      "materializations": {
        "orders:daily_total": {
          "partitions": {"2026-12-03": {"coverage": "value"}}
        }
      }
    }
  }
}
```

Add `--attempts` to `rflow inspect --target local --run-id RUN` to see when
each attempt started and ended and which worker ran it.

## Ask what needs attention

These three commands answer "is anything stuck?":

```sh
rflow recovery list --target local
```

```json title="Output"
{"holds": []}
```

```sh
rflow runs list --target local --state blocked
rflow schedules list --target local
```

```json title="Output"
{"runs": []}
{"schedules": [{"name": "nightly", "state": "active", "last_result": "…",
                "flow_runs": {"unfinished": 0, "open_holds": 0}}]}
```

## Export a catalog

The catalog is a set of static files: runs, tasks, assets with their
partitions, checks and owners, and the lineage between them.

```sh
mkdir -m 700 catalog
rflow catalog export-engine "$PWD/catalog" --target local
```

```json title="Output"
{"schema": "rustflow.read/2", "sources": 1, "unchanged": false}
```

Serve the directory with any static web server and open
`http://127.0.0.1:8000/`:

<!-- lane: skip a web server that runs until the reader stops it -->
```sh
python -m http.server --bind 127.0.0.1 --directory catalog 8000
```

![The catalog's list of runs, with their flows and states](../../screenshots/catalog-run-discovery.png)

The catalog is read-only and needs no running RustFlow service: it is the
files. Export it again to refresh it. The browser pages come with
`rflow[all]`; see [Choose what to install](../choose-what-to-install.md).

## What you built

In eleven steps, one Python file became a project that:

- runs tasks in order and passes Python objects between them;
- stores every result, and finishes a stopped run without repeating work;
- reruns only what failed, and holds what it cannot be sure of;
- records each day of an asset, with a check;
- runs on a schedule from one command, and backfills past days;
- runs on one SQLite file or on PostgreSQL with several workers.

## Where to go next

- [Worked examples](../examples/world-bank-etl.md): a complete ETL against
  a public API.
- [Guides](../../guides/author/tasks.md): one task at a time, such as
  retries, sensors, limits and retention.
- [Concepts](../../concepts/index.md): how RustFlow works and what it
  guarantees.
- [Trade-offs](../../concepts/trade-offs.md): what RustFlow does not do.
