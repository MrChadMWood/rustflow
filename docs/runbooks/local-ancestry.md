# Trace inputs and ancestry

Trace the supplied inputs of accepted tasks and publish exact ancestry. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Trace supplied inputs of an accepted task

After the run, select the exact accepted attempt ID for the task: `flow
inspect --run-id RUN --attempts` lists each task's accepted `attempt`, and
the run detail in a stock SQLite catalog lists it as
`accepted success (task TASK)`.

```sh
rflow catalog upstream "$DB" "$TASK" "$ATTEMPT"
# Dedicated PostgreSQL preview, using the usual Unix-socket RUSTFLOW_POSTGRES_DSN:
rflow catalog upstream --postgres "$TASK" "$ATTEMPT"
```

### Runs on the execution engine

For an execution-engine deployment the command reads the engine's accepted
outcomes, DATA edges and linked-run bindings in one read-only snapshot,
without the source, the value store or a worker, also from a deactivated
deployment or a `rflow restore copy`. The reply has `"route": "engine"`.
From the selected attempt it follows every DATA edge from a succeeded
predecessor in the same run: nodes (sorted by task) give each task's
`attempt`, `commit`, `outcome` and `control_only` predecessors, and each
edge (sorted by consumer and input) names the consumer's parameter in
`input` and the producer's output slot in `upstream_slot`. A task that a
[linked rerun](../guides/run/rerun.md) reused instead of running names its accepted
attempt in the parent and `bound_from`, the run it is bound from. An attempt
that is not an accepted success of the named task is refused with
`ORDINARY_ANCESTRY_UNAVAILABLE`. So is a deployment whose retained rows no
longer are the admitted run: a task's invocation or edges that differ from
the run's stored plan, a missing acceptance, or a binding that names
another task's or another run's acceptance. No partial graph is returned.

### Runs on older routes

The command reads the existing database in one read-only snapshot, without
the plan, task source, artifact store, or worker. Both stores retain the
named input maps at submission and check them against the original
invocation digests and predecessor sets. Each DATA edge follows one required
predecessor to its unique accepted attempt in the same native run and
revision. The output gives each task's attempt, commit and outcome digest.
`control_only` lists required predecessors that supplied no named input;
the query does not traverse their ancestry. Separate named inputs can point
to the same upstream task.

For the [stock named-output graph](local-python-tasks-details.md#pass-one-slot-from-two-named-outputs-on-sqlite)
authored in Python or YAML, select the **consumer's exact successful attempt**
on the original deployment. This covers SQLite pair/fanout and the dedicated
PostgreSQL JSON pair. The graph contains the original consumer and
producer attempt, commit, and outcome identifiers. Its one edge names the
consumer parameter in `input` and the producer slot in `upstream_slot`.
With two consumers, each query follows only the selected consumer's receipt:

```json
{"consumer":"consumer","input":"payload","upstream":"producer","upstream_slot":"values"}
```

The reader checks the sealed slot binding and the consumer's admitted
predecessor against the original accepted producer receipt. It works after
exact resume or slot repair with both authoring files and the CAS offline.
The same proof is available in a
[selected static SQLite export](#publish-one-exact-sqlite-named-output-consumers-ancestry)
or [selected PostgreSQL export](local-catalogs.md#publish-one-exact-postgresql-data-ancestry-root).

This route covers accepted first attempts in unlinked
SQLite and dedicated local PostgreSQL runs, including scalar, local byte,
and managed JSON results. A failed or superseded attempt cannot select the accepted result. Worker processes are unnecessary. A run
that predates input-map sealing for its route cannot supply ancestry; replacing
its workers does not reconstruct that evidence. Unconfigured retries and
loss-recovery epochs are outside this reader. Supplied DATA ancestry confers
no retry authority and establishes no external finality.

The command also supports
[selected SQLite linked reruns and dedicated PostgreSQL linked JSON with sealed input proof](rerun-details.md#trace-a-linked-targets-supplied-inputs).
The PostgreSQL preview marker must include the
input-pin columns and immutability guard. It refuses
crossed attempt IDs, missing or contradictory evidence and out-of-scope
execution, without returning a partial graph. The limits are 64 tasks and 512
DATA edges. The graph records supplied inputs; it does not
prove a task read the value or establish asset or OpenLineage relationships.

### Publish exact ancestry from a SQLite capture-linked DAG

After [`rflow capture run-linked`](local-capture-freshness.md#supply-an-accepted-landing-to-a-dag)
and any `rflow resume-linked` have accepted the downstream result you want to
inspect, obtain the exact target revision, task and accepted attempt:

```sh
rflow catalog upstream "$TARGET_DB" "$TASK" "$ATTEMPT"
rflow catalog export-sqlite "$TARGET_DB" "$SNAPSHOT" local-preview-v1 \
  --ancestry "$REVISION" "$TASK" "$ATTEMPT"
```

Use the original active SQLite target database and an existing dedicated
static directory. The root must reach the retained capture through supplied
DATA inputs. Each traversed target result is matched to its immutable accepted
attempt in the same read-only cut. Control-only predecessors are labeled
separately, and unrelated accepted tasks are outside this selection. Crossed,
unknown, or inconsistent evidence refuses before switching the serving head.

The capture alias in the target DAG points to the original, namespaced capture
receipt and accepted landing, including the source cursor revision, window and
schema digests, binding, coordinate, and exact materialization and artifact
identifiers. The original graph revision is separate from the capture's native
invocation revision. Downstream results are identified by their own
accepted commits and outcome digests.

The original source workspace, authoring files and CAS are unnecessary for
export. After export, take the target database offline and serve only the
static tree. Open the run's **Supplied DATA ancestry** to trace each selected
input back to its supplying receipt. This view describes supplied values,
without proving actual reads, declared asset relationships, confirmed
consumption or scheduling authority.

### Follow a supplied input into an exact retained publication

On the capture-linked SQLite route, publish an upstream task's accepted
ancestry first. Retain a private `{path, sha256, size}` JSON pin for its
exact `generations/GENERATION/root.json` in the same catalog directory.
Use the SHA-256 of the exact root bytes, prefixed with `sha256:`, and the
byte count. For the downstream accepted attempt, add:

```sh
rflow catalog export-sqlite "$TARGET_DB" "$SNAPSHOT" local-preview-v1 \
  --ancestry "$REVISION" "$TASK" "$ATTEMPT" \
  --retained-upstream "$INPUT_PARAMETER" "$ROOT_PIN"
```

The pinned root must publish the exact same namespaced receipt supplying
that parameter, with the same original capture pin and graph revision.
The exporter reads one root, one run index page and one run detail page.
It refuses a crossed parameter, a control-only predecessor, or unavailable
evidence before switching the head. The same option can be used at each
downstream publication to build a chain of exact links.

In the stopped browser, **Follow retained publication** opens the linked
cut on demand. The browser verifies the retained root and index pages
and matches the original supplied receipt. It does not reload the serving
head, substitute a newer publication, or search all generations. Keep the
linked pages available. Declared control-only task predecessors are shown
separately. They establish neither supplied data nor declared asset
lineage. This route does not join external transform declarations to
task receipts.

### Publish one exact SQLite named-output consumer's ancestry

From the original stock SQLite named pair or fanout, use
`rflow catalog upstream` to obtain the selected consumer's
`ancestry.root.revision`, `ancestry.root.task` and `ancestry.nodes[0].attempt`.
Pass all three pins with the exact run:

```sh
rflow catalog export-sqlite "$DB" "$SNAPSHOT" local-preview-v1 \
  --ancestry "$REVISION" "$TASK" "$ATTEMPT"
```

Use an existing dedicated static directory. The exporter checks the accepted
run, the exact consumer's slot binding and both original receipts in one
read-only SQLite transaction. Source and CAS access are unnecessary. A wrong
pin, a failed or missing attempt, or unavailable retained proof refuses before
changing the serving head. Select one consumer per export; asset, archive,
observation and other exact selectors cannot be combined with this selection.
This selector covers the stock named-output pair and fanout on the original
active SQLite deployment, and the exact stock JSON named-consumer
[selected rerun](rerun-details.md#recover-one-failed-named-slot-consumer). For the rerun,
use the **target** database and the **target** revision, task and accepted
attempt from `upstream`. The retained link authenticates the original
producer and the original `input_read` failure with the parent offline.

After export exits, serve only the static tree. With the database, CAS,
authoring files and all RustFlow processes offline, open the run page.
**Supplied DATA ancestry** shows the producer slot, consumer parameter and the
two exact accepted receipts. The general attempt list may include the sibling
consumer; its binding and receipt are outside the selected ancestry.

On the linked target page, the attempt list contains only the fresh target
attempt. The ancestry section separately shows the target result, the retained
parent producer and slot, and the original failed attempt under the parent
identity. This is supplied-input evidence; it does not prove an actual read or
authorize a retry.

To publish from a [validated inactive linked SQLite copy](recovery.md#passive-copy-of-a-settled-sqlite-linked-named-consumer),
point `DB` at the copy and append `--inactive-linked-incarnation "$INCARNATION"`
to the same selection. Pin the original target incarnation and use the same
target revision, task and attempt. Only the settled named link is supported.
Export rechecks retained metadata without source or CAS access; it cannot
distinguish an inactive original from its same-incarnation copy or attest to
prior backup validation.
