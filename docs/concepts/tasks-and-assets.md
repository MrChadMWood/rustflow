# Tasks, assets and partitions

A **task** is what runs: one Python function, called once per attempt in
a fresh process. An **asset** is what a task leaves behind: a named piece
of data, such as a table or a file, that RustFlow records when the task
that produces it succeeds. A **partition** is one slice of an asset, such
as one day of it. You declare all three before anything runs, and RustFlow
reads the declarations without running your code.

```mermaid
flowchart LR
    subgraph plan["Declared"]
        t1["task extract"] -->|input| t2["task load"]
        t2 -. produces .-> a["asset sales:daily"]
        a -. split by .-> d["domain daily"]
    end
    subgraph store["Recorded"]
        m1["materialization<br>sales:daily 2024-03-01"]
        m2["materialization<br>sales:daily 2024-03-02"]
    end
    t2 == "accepted success" ==> m1
    t2 == "accepted success" ==> m2
```

## Why tasks and assets are separate

A task answers "what runs, with which inputs, and what happens when it
fails". An asset answers "what data exists now, and where did it come
from". Keeping them apart lets one task produce several assets (up to
sixteen), lets a task run without producing any, and lets a consumer ask
about the data without knowing which function wrote it.

An asset is recorded only with its producer's accepted success. A failed,
cancelled or held attempt records nothing, so a materialization always
points to one accepted result. `rflow materialize` runs the producers of
the assets you select and the tasks they need, and skips the rest.

## Why inputs are declared, not discovered

A task names the results it needs (`inputs={"value": "extract"}`), or
orders itself after another task without taking a value (`after`). These
declarations are the graph. Because RustFlow reads them from your source
without running it, `rflow plan` shows the whole graph, and a refused
combination of features is reported before the first task starts.

The price is that the graph cannot change while it runs. A task cannot
add tasks to its own run. Work that depends on data, such as one load per
new customer, is expressed as partitions (below) or as another run.

## What a partition is

A partition domain is the set of keys an asset is split by: hours, days,
weeks, months, a fixed list, a list you add to at run time, or a
combination of these. The domain is declared once on the asset. A run
names the partitions it covers, and every task that records the asset
works on those keys.

Two assets in the same domain map to each other key by key, so a daily
report can read the same day of a daily table. The asset's extent
(`start`, `end`, `exclude`) says which keys of the domain it has; a key
outside it is not a partition of that asset.

A key is a plain string, such as `2024-03-01` or `2024-03-01|us`, and
names the same slice of data on every worker and in every run.

## What a consumer adds

A *consumer port* reads an asset's versions that the task has not loaded
yet. The deployment keeps that progress: a version confirmed by a
successful load is not delivered again, and a version of a failed load
is. This is how a load into another system sees every batch once, without
keeping its own bookkeeping.

## What roles add

An asset can carry *roles*: names such as `key` or `valid_from` that map
to column names. A task asks for a role instead of repeating a column
name, and RustFlow checks the roles before anything runs. Roles describe
the data; they do not change how the task runs.

## Related

- [Write tasks](../guides/author/tasks.md), [Partition assets](../guides/data/partitions.md),
  [Load each new version once](../guides/data/consumers.md) and
  [Declare asset roles](../guides/data/asset-roles.md) are the matching guides.
- [Python SDK reference](../reference/sdk/index.md) lists `task`, `asset`
  and the partition domains.
- [Plans, revisions and runs](plans-and-runs.md) explains what happens to
  these declarations next.
