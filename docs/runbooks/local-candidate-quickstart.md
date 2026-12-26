> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Run and inspect a local workflow

This is the prepared **Linux development candidate** route. On the prepared Linux
development host, ordinary workspace initialization, the two-task run, and
passive inspection pass with the explicit builder candidate profile and prepared
CPython 3.13.15. This is not an approved default or platform-support promise.

## Prerequisites

Use a Linux x86-64 GNU host, the Rust toolchain pinned in `rust-toolchain.toml`,
and a Cargo registry already populated for `Cargo.lock`. Set `PYTHON` to the
absolute path of the reviewed CPython 3.13.15 image. The candidate also accepts
that exact image in an operator-controlled relocated tree when its library tree
matches the built-in pin. A different build with the same version string does
not qualify. Nothing here installs Python or establishes a new trusted image.

The relocated tree contains only `bin/python3.13` and the reviewed `lib` tree.
For this particular prepared input, omit `lib/pkgconfig`, the
`lib/libpython3.13.so` symlink, `lib/python3.13/site-packages`, and all
`__pycache__` directories when copying it. These are preparation rules, not
exclusions from runtime verification. Keep the tree outside the project and
stable for the whole invocation. Use a short absolute root: the selected paths
must fit the builder's bounded handshake. No uv process is needed for this
example.

Run the setup from the repository root. To use an existing release-mode
candidate binary, set `FLOW` to its absolute path; the result remains bound to
that binary's actual source cut.

```sh
if [ -z "${FLOW:-}" ]; then
  cargo build --release --locked --offline -p flow-cli --bin rflow
  case "${CARGO_TARGET_DIR:-target}" in
    /*) FLOW="$CARGO_TARGET_DIR/release/rflow" ;;
    *)  FLOW="$PWD/${CARGO_TARGET_DIR:-target}/release/rflow" ;;
  esac
fi
: "${PYTHON:?Set PYTHON to the absolute path of the admitted CPython executable}"
PROFILE="$PWD/profiles/candidates/builder-linux.json"
DEMO_ROOT="${DEMO_ROOT:-$PWD/target}"
mkdir -p "$DEMO_ROOT"
DEMO=$(mktemp -d "$DEMO_ROOT/local-quickstart-XXXXXXXX")
```

The fresh directory keeps this experiment separate from existing workspaces and
failed evidence. Keep it for inspection; no cleanup command is required.

## Create and run two ordinary tasks

```sh
cat > "$DEMO/workflow.py" <<'PY'
from rflow import DAG, task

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
"$PYTHON" -B - "$DEMO/run.json" <<'PY'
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

The `-B` flag keeps this verification step from adding bytecode caches to the
reviewed interpreter tree.

The fixed intent IDs are for this fresh demonstration workspace. In your own
workspace, give each **new logical request** a fresh `command:r128:` ID with 32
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
- For optional diagnostics, add `--retain-task-logs` to a new run and use
  `rflow inspect ... --intent COMMAND_ID --task-logs --json`. This reads only
  retained completed-task diagnostic segments. Limits can drop segments;
  absence is not proof of no output, and this is not a live log stream.

This example does not establish support for advanced dependent-generation repeat
use: its shared writer path can exhaust the work budget, and internal tests with
injected capabilities do not enable it on this route. General repair, automation,
GC/backup, remote lifecycle and browser inspection are outside this quickstart.
