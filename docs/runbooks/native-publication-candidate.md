> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Public local publication journey — development candidate

This path uses ordinary Python tasks, the native scheduler and one fenced writer.
It currently publishes **immutable native JSON Result references**. It does not
make arbitrary Python/provider effects atomic or claim file/provider publication.
The local Linux candidate can capture a retained native JSON Result, check its
exact version and explicitly request acceptance. These are separate operations;
successful execution or a successful check alone does not publish. This path is
not whole-product, scale, GC, profile or release qualification. For workspace
setup and prerequisites, use the [local candidate quickstart](local-candidate-quickstart.md).

## Developer path

Use the prepared profile/interpreter and a local workspace. A task needs no custom
publication runner:

```python
from rflow import DAG, task

@task
def produce():
    return 1

with DAG("ordinary") as workflow:
    produce()
```

```sh
rflow run producer.py --workspace WORKSPACE --profile PROFILE --candidate-profile --interpreter PYTHON --trust-project --intent command:r128:00000000000000000000000000000010 --json
rflow asset capture capture.json --workspace WORKSPACE --profile PROFILE --candidate-profile --intent command:r128:00000000000000000000000000000011 --json
```

`capture.json` identifies the public source command and output—not SQL rows or
hand-authored execution provenance:

```json
{
  "source_command_id": "command:r128:00000000000000000000000000000010",
  "task_path": "produce",
  "output_name": "result",
  "key": {"namespace": "demo", "path": ["answer"]},
  "scope": {"name": ["production"], "account_scope": "local", "resource_scope": "demo"},
  "producer_name": "main",
  "metadata": {"tag": "map", "entries": {}}
}
```

Capture derives Definition/environment, the complete output/effect footprint,
producer command/attempt, inputs and Result through the native source-run chain.
Its `data.record.record_id` is the materialization ID. Capture composes immutable
registration commits followed by materialization; a later refusal may retain
declarations. Same-intent retry/collision remains native, not whole-command rollback.

Write this contract to `check-contract.json`. It compares the Result in the
exact `data` role with a typed integer, rather than comparing provider status:

```json
{
  "kind": "NATIVE_CHECK_CONTRACT_V1",
  "revision": "1",
  "subjects": ["data"],
  "predicate": {
    "kind": "VALUE_EQUALS",
    "subject": "data",
    "expected": {"tag": "int", "decimal": "2"}
  }
}
```

Seal it, extract the sealed record from the command envelope, and register it.
`sealed-check.json` contains the contract's `record_id`:

```sh
rflow check seal check-contract.json --profile PROFILE --candidate-profile --json > sealed-check-result.json
PYTHON -c 'import json,sys; print(json.dumps(json.load(sys.stdin)["data"]))' < sealed-check-result.json > sealed-check.json
rflow check register sealed-check.json --workspace WORKSPACE --profile PROFILE --candidate-profile --intent command:r128:00000000000000000000000000000016 --json
```

Run the check for the captured Result:

```sh
rflow check run check.json --workspace WORKSPACE --profile PROFILE --candidate-profile --intent command:r128:00000000000000000000000000000012 --json
```

`check.json` supplies the exact registered contract and materialization:
`{"contract_id":"CONTRACT_ID","subjects":{"data":"MATERIALIZATION_ID"}}`.
For this example use VALUE_EQUALS on typed integer 2: the first output records
FAIL. Evaluation success is distinct from its PASS/FAIL verdict.

## One-time operator policy activation

Read `rflow asset published ... --json` for `data.head_acceptance`. The common
single-role check needs no manual coordinate hashing:

```json
{
  "expected_parent": "ACCEPTANCE_EVENT_ID",
  "materialization": "MATERIALIZATION_ID",
  "check_contract": "CONTRACT_ID"
}
```

```sh
rflow asset activate-policy activation.json --workspace WORKSPACE --profile PROFILE --candidate-profile --intent command:r128:00000000000000000000000000000013 --json
```

The operator explicitly authorizes trusted native source runs in this workspace/
incarnation for the coordinate and mandatory check. Activation changes effective
policy through the same acceptance chain; it is not data publication or a quality
PASS. Multi-subject checks require the full policy's explicit role-coordinate map.

The ordinary AUTHORIZED_NATIVE_SOURCE_RUNS rule permits routine code and prepared
environment updates after their existing source/execution permission. It does not
pin incidental Definition/environment IDs. Every execution/materialization still
retains those exact IDs; candidate checks and parent fencing remain exact.

This is **workspace-scoped authority**, not authenticated project isolation within
a shared workspace. An author-supplied producer/DAG name grants nothing. The native
source-command/construction/permission/completion chain must verify. Operators may
instead select EXACT_PRODUCER_BINDINGS with explicit definition/binding pairs when
they want manual promotion restrictions. Candidates cannot select a weaker policy.

## Prepare, reject, accept and inspect

```json
{
  "expected_parent": "ACTIVATION_OR_CURRENT_ACCEPTANCE_EVENT_ID",
  "materializations": ["MATERIALIZATION_ID"],
  "removals": []
}
```

```sh
rflow asset prepare-publication proposal.json --workspace WORKSPACE --profile PROFILE --candidate-profile --intent command:r128:00000000000000000000000000000014 --json
rflow asset accept CANDIDATE_ID --workspace WORKSPACE --profile PROFILE --candidate-profile --intent command:r128:00000000000000000000000000000015 --json
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --json
```

Preparation validates the complete proposed snapshot/membership and freshly runs
all required checks at one native captured context. It retains FAIL/ERROR evidence
without moving the accepted head. Accepting the failed candidate refuses.

Change the Python result to 2 and execute/capture/check under new invocation
intents. The ordinary effective policy stays unchanged. Prepare and accept the
new exact version: only successful explicit acceptance changes the head. A stale
parent remains stale even for disjoint writes; there is no silent merge/rebase.

`published` is passive and reports the pinned root/bindings and read cut. It needs
no author source or Python execution. Current health is explicitly NOT_EVALUATED,
not a perpetual freshness claim. Identical acceptance-intent replay verifies its
historical journal/outcome, returns the original receipt and does not rewind a
later head. Preserve matched readers for refused predecessor workspace formats.

### Return to a retained version

Republish the retained materialization with a **new** acceptance event; do not
replay an old accept command to move the head. Identify the exact earlier
materialization from a historical publication read, and use the current
`head_acceptance` as `expected_parent` in a new `prepare-publication` request.
The native reader and writer must still be able to authenticate the retained
materialization and Result, and the current policy must allow them. Preparation
runs the required checks again; the earlier passing receipt does not satisfy
today's candidate.

If current policy rejects the earlier version, leave the current data in place.
If the operator explicitly approves a different policy, activate that policy
against the current head, then prepare against the new policy event. Activation
does not replace the data. Only accepting a freshly passing candidate with a
fresh intent makes the earlier binding visible again. Even when the resulting
root matches the historical root exactly, the new acceptance event is different.
This path reuses retained native data without rerunning the producer; it does not
roll back external effects or restore unavailable bytes.

## Finite history and qualification envelope

### Exact accepted-coordinate lookup

```sh
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --coordinate ASSET_COORDINATE_ID --json
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --coordinate ASSET_COORDINATE_ID --head ACCEPTANCE_EVENT_ID --json
```

Use the native `asset_coordinate:sha256:...` content ID (for example a page's
`next_after`), not an asset-key ID or author source filename. The response keeps
`head_acceptance`, `policy_id`, `root`, `read_cut` and `current_health`, and adds
`coordinate_id`, `found` and `binding`. A hit has `found: true` and the exact
accepted binding object; absence has `found: false` and `binding: null`, including
empty genesis. Absence is not a missing field, unknown cursor, or null result value.
This read does not publish, evaluate checks, or claim current health: health stays
`NOT_EVALUATED`.

`--coordinate` cannot combine with `--limit` or `--after`. An optional `--head`
pins the complete acceptance event, including policy-only successors with the
same root; stale pins return `STALE_CURSOR` for hits and misses alike. A head alone
still does not enable unpaged pinning. Selectors validate before snapshot access.
Lookup is source/interpreter-free and works while the native writer is held.
Every request still verifies the entire accepted chain and map at one finite
snapshot cut, refusing corruption outside the selected coordinate. This is a
bounded single-binding response, **not** a sublinear read or larger-history claim.

### Historical accepted-coordinate lookup

```sh
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --coordinate ASSET_COORDINATE_ID --at ACCEPTANCE_EVENT_ID --json
```

`--at` selects the original native acceptance, including genesis and policy-only
events. For exact lookup it requires `--coordinate` and cannot combine with
`--head`, `--limit` or `--after` (historical pages are described below).
It is not a current-head pin: later republication, removal or policy
changes do not change the historical binding. `--head` retains its existing stale
pin behavior. Selectors validate before profile loading or snapshot acquisition.

Only historical exact-lookup responses add `lookup_mode: "HISTORICAL"` and `publication_cut`
(the original acceptance sequence). `head_acceptance`, `root` and `policy_id`
identify that selected acceptance; `read_cut` still identifies the reader's finite
snapshot. The exact binding or explicit false/null absence is returned, including
empty genesis. No current head/root identity or current-map health is asserted.

This authenticates the selected event's native record/fact/journal/index and
strictly older chain through genesis, then verifies/exports the **entire** selected
map using original-cut birth guards. Unrelated selected-map corruption refuses a
hit or miss. Later-only map damage is outside this historical assertion; damage
shared by the historical map still refuses. Unknown accepted-event IDs return
`PUBLICATION_ACCEPTANCE_NOT_FOUND`; orphaned native evidence is corruption, not
ordinary absence. Retained data must remain available; no reconstruction from the
current root occurs. Reads need no author source, Python, execution or writer and
do not move the head, evaluate current health or grant publication authority.
The page reader's pre-growth output admission also bounds the selected binding;
its fixed metadata allowance covers the bounded selector, `found` and `binding`
keys. Existing traversal/work/deadline and parser limits remain unchanged. Native
coordinate serialization/hash work uses the same bounded helper as page cursors;
the work proxies are not an exact CPU accounting or aggregate-memory guarantee.

### Bounded accepted-binding pages

Omitting selectors preserves the original whole-map response. To request a page:

```sh
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --limit 10 --json
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --limit 10 --after ASSET_COORDINATE_ID --head ACCEPTANCE_EVENT_ID --json
```

Use the previous response's `next_after` and `head_acceptance` literally. `--head`
may also pin the first page. A continuation requires both `--limit` and `--head`;
head movement returns `STALE_CURSOR` (conflict), even if only policy changed and
the root stayed identical. Restart at the first page after that refusal. The
acceptance event pins both root and policy. `root` and logical `read_cut` are
explicit in every page; the latter is not a cross-workspace portability promise.

`complete` is true at the end, including empty genesis and a cursor at the last
binding; `next_after` is null then. Otherwise it names the last returned binding's
coordinate ID. Cursors are exclusive positions in the existing native map export
order, **not** lexically sorted coordinate hashes. A well-formed cursor absent
from the verified map returns `PUBLICATION_CURSOR_NOT_FOUND`, never a misleading
empty complete page. Limits must be canonical positive decimals, at most the
profile's `map_keys` and `query_rows`; malformed/duplicate/incomplete selectors refuse as
`INVALID_ARGUMENTS` or `PUBLICATION_SELECTOR` without acquiring a writer.

Pages need no author source, interpreter, provider access or writer ownership.
The full accepted chain and entire map (including nodes outside the page) are
still verified under one ordinary finite read operation. Pagination bounds
retained response bindings, **not** traversal cost or supported history size.
Before retaining each binding, conservative wire/tree/backing/conversion bounds
must fit the existing query/document/parser byte caps; otherwise the operation
returns `RESOURCE_LIMIT`, without a partial page. This does not qualify aggregate
runtime memory, publication scale, GC or the whole LF-DX012 task.

### Enumerate a historical accepted map

No prior coordinate IDs are needed:

```sh
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --at ACCEPTANCE_EVENT_ID --limit 10 --json
rflow asset published --workspace WORKSPACE --profile PROFILE --candidate-profile --at ACCEPTANCE_EVENT_ID --limit 10 --after PREVIOUS_NEXT_AFTER --json
```

Keep the **same** `--at` event for every page and use each response's `next_after`.
Unlike current pages, the immutable historical event itself pins continuation;
do not add `--head`. Later head/policy changes or member removals do not change
the selected map or invalidate that continuation. Concatenated bindings reproduce
the selected map's native export order. Limits, exclusive cursors, exact-end and
empty-genesis `complete: true` / `next_after: null` semantics match current pages.
A cursor absent from the selected map refuses even if it exists in today's map.

Historical pages add `page_mode: "HISTORICAL"` and `publication_cut` (the original
acceptance sequence). `head_acceptance`, `root` and `policy_id` describe the selected
event, including policy-only events; `read_cut` remains the current finite snapshot
cut. `current_health` remains `NOT_EVALUATED`, not an assertion about today's map.
`--at` without `--limit` or `--coordinate`, mixed selectors, malformed IDs and
duplicates refuse before profile loading or snapshot acquisition.

The existing Store API exposes `PublicationPage::at_acceptance(limit, after, event)`.
It reuses native original-cut chain authentication and full map verify/export,
including nodes outside a page or at/after its end. Unknown valid events return
`PUBLICATION_ACCEPTANCE_NOT_FOUND`; orphaned evidence, broken ancestry and corrupt
selected-map content refuse rather than falling back to current data. Later-only
map damage does not invalidate intact old pages; shared old damage does. Existing
pre-growth output admission and fixed budgets are unchanged. These are bounded
responses, not sublinear traversal, larger-history, aggregate-memory, scale or GC
qualification. No Python, author source or writer ownership is needed.

Inspection verifies the accepted chain through genesis; historical replay verifies
its original chain and map at the retained cut. Missing internal records and
future-born parents are store corruption, not permission to reconstruct or skip
history. Current work/deadline limits still apply to those operations. Rejected
preparation/acceptance preserves publication state; acquiring a writer can leave
legitimate owner bookkeeping. Retrying a committed intent returns its original
receipt without moving a later head.

The local development measurement uses one-entry maps, no-change and one-member
updates, with public prepare/accept/inspect and actual retained native provenance.
It completed 58 publications before preparation exhausted the unchanged work
budget; sampled successful public paths include 32 publications. This is an
observed local envelope, not a universal 58-publication guarantee, a full-scale
profile or performance approval. Larger maps/history and stricter budgets can
refuse earlier. No automatic budget increase, history deletion or persistent
"verified" flag is used to avoid refusal. The default profile, larger histories,
full-scale performance and general release support are not established by this
development measurement.

Required membership is explicit. Removing a required leaf alone refuses; the
operator must independently activate the intended contracted policy, then prepare
the complete successor with explicit removals and fresh checks. Touched release
groups require their complete declared write footprint. A policy activation is
authority selection, not a data PASS or implicit publication of a new snapshot.
