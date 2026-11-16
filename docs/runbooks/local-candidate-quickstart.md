# Run and inspect a local workflow

This is the prepared **Linux development candidate** route, using public commands
and ordinary workspace initialization. It is not an approved default/support
profile or an advanced generation/recovery capability-injection recipe. Root
[todo](../../todo.md) owns current results and blockers.

## Prerequisites

Use the repository's prepared Rust toolchain/local Cargo cache and
`.venv-dev/bin/python` (prepared CPython3.13.15 on the development host). See
[development inputs](../dependencies/development.md) if those are absent; these
commands do not download or install dependencies. Run the following from the
repository root in the same shell. An existing compiled `flow` may be selected
explicitly, but its build/source binding remains its own.

```sh
export CARGO_HOME="$PWD/.cargo-home"
cargo build --locked --offline -p flow-cli --bin flow
FLOW="$PWD/${CARGO_TARGET_DIR:-target}/debug/flow"
# If CARGO_TARGET_DIR is absolute, use that absolute directory instead:
case "${CARGO_TARGET_DIR:-target}" in /*) FLOW="$CARGO_TARGET_DIR/debug/flow" ;; esac
PYTHON="$PWD/.venv-dev/bin/python"
PROFILE="$PWD/profiles/candidates/builder-linux.json"
mkdir -p "$PWD/target"
DEMO=$(mktemp -d "$PWD/target/local-quickstart-XXXXXXXX")
```

The fresh directory keeps this experiment separate from existing workspaces and
failed evidence. Keep it for inspection; no cleanup command is required.

## Create and run two ordinary tasks

```sh
cat > "$DEMO/workflow.py" <<'PY'
from flow_sdk import DAG, task

@task
def produce():
    return 7

@task
def consume(value):
    return value + 1

with DAG("quickstart") as workflow:
    consume(produce())
PY

"$FLOW" init --workspace "$DEMO/workspace" \
  --profile "$PROFILE" --candidate-profile \
  --intent command:r128:00000000000000000000000000000001 --json

"$FLOW" run "$DEMO/workflow.py" --workspace "$DEMO/workspace" \
  --profile "$PROFILE" --candidate-profile --interpreter "$PYTHON" \
  --trust-project --intent command:r128:00000000000000000000000000000002 \
  --json > "$DEMO/run.json"
```

`--trust-project` permits the supplied Python project's construction code to run;
it is not a sandbox declaration. The native engine owns worker execution and
publication. No SDK installation in the selected interpreter is needed for this
embedded-SDK example.

On success, the command's execution outcome is `SUCCEEDED`; the named `consume`
result is the tagged integer `8`:

```sh
"$PYTHON" - "$DEMO/run.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as stream:
    result = json.load(stream)
assert result["outcomes"]["execution"] == "SUCCEEDED"
value = result["data"]["workflow"]["tasks"]["consume"]["outputs"]["result"]["result"]["payload"]["value"]
assert value == {"tag": "int", "decimal": "8"}
print(value)
PY
```

The fixed intent IDs are for this fresh demonstration workspace. In your own
workspace, give each **new logical request** a fresh `command:r128:` ID with32
lowercase hexadecimal digits. Reusing an intent is receipt replay, not a fresh run;
changing its material arguments is a collision.

## Inspect without executing Python or reading the author source

```sh
PATH=/nonexistent "$FLOW" inspect --workspace "$DEMO/workspace" \
  --profile "$PROFILE" --candidate-profile \
  --intent command:r128:00000000000000000000000000000002 \
  --json > "$DEMO/inspect.json"
```

Inspection returns the retained native outcome; it needs neither `--interpreter`
nor `--trust-project`. Repeating the exact completed `run` request returns its
original receipt instead of executing the tasks again. This is distinct from
`--reuse-eligible`, which evaluates reuse for a **new** logical request.

## Continue with useful data operations

- [Capture, check and explicitly publish native JSON](native-publication-candidate.md).
  Execution success alone is not check PASS or publication acceptance.
- [Prepared modules and dependencies](../formats/prepared-python-project-v1-candidate.md).
  Preparation is explicit/offline; execution does not install packages.
- [Eligible whole-group reuse](workflow-reuse-candidate.md), with its declared purity
  and supported-input restrictions.
- [Completed-task diagnostic retention](../formats/optional-task-logs-v2.md), with
  explicit loss/coverage; this is not a live log stream.

The current public surface also includes asset declarations, sparse partition
queries, exact checks, historical publication lookup/pages and source-location
inspection. Their individual contracts and selected source/profile evidence apply.
Advanced dependent-generation repeat use remains held at the shared writer's work
failure; internal capability-injected tests do not enable it here. General repair,
automation, GC/backup, remote lifecycle and browser inspection are not delivered
by this quickstart. See the [effort/value assessment](../development/implementation-priorities.md)
for the planned high-value completion order, and root todo for live state.
