# Local preview: required-success control dependencies (v1)

In the [native runner protocol](local-preview-native.md), each task in a version
1 `run` or `resume` plan can include an optional `after` array of upstream task
names. These dependencies require success but do not pass values. For example:

```json
{
  "version": 1,
  "source": "...",
  "tasks": [
    {"name": "extract", "inputs": {}},
    {"name": "prepare", "inputs": {}},
    {"name": "join", "inputs": {"value": "extract"}, "after": ["prepare"]}
  ]
}
```

`after` must be a JSON array of at most 64 distinct strings matching
`[A-Za-z_][A-Za-z0-9_]{0,63}`. `null` and duplicate names are invalid. The native
runner validates the union of `after` and the producers named in `inputs`:
missing producers, self-dependencies, and cycles (including mixed data/control
cycles) are rejected. A name may appear in both `after` and `inputs`; it counts
as one required-success predecessor.

On SQLite and PostgreSQL, `join` can run only after both `extract` and `prepare`
have succeeded. A failed predecessor does not satisfy either kind of edge; there
are no tolerant joins. The worker request is unchanged: only `inputs` supplies
keyword arguments, so `join` receives `value` from `extract`, not a result from
`prepare`.

The native plan digest includes nonempty `after` arrays in lexicographic order.
Reordering a list does not change the plan identity; adding or removing an
explicit control edge does, even when that producer already provides a data
input. Omitted and empty arrays normalize to the same bytes, preserving the
digest of plans without control edges. Resume requires the same normalized plan.
