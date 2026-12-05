"""Trusted source-side setup for the private native Definition provenance fixture."""

import sys
from pathlib import Path
from venv import EnvBuilder

FIXTURES = Path(__file__).resolve().parent
ROOT = FIXTURES.parents[1]
sys.path[:0] = [str(FIXTURES), str(ROOT), str(ROOT / "python")]

from flow_sdk import local  # noqa: E402
from ordinary_definition_handoff import preflight  # noqa: E402
from tools.build_local_preview import PREVIEW_INIT  # noqa: E402
from tools.tests.native_task_launch_fixture import (  # noqa: E402
    DECODER_MODULES,
    decoder_identity,
    read_decoder_file,
)

def approved(name):
    return PREVIEW_INIT if name == "__init__.py" else read_decoder_file(ROOT / "python/flow_sdk" / name)


def site(root):
    return root / "worker/lib/python3.14/site-packages"


def stage(root):
    definition, source, alternatives = preflight()
    (root / "definition.json").write_bytes(definition)
    for name, payload in zip(("original", "config", "implementation", "unmarked"),
                             (source, *alternatives), strict=True):
        worker_source = payload.decode("utf-8")
        _, tasks = local._plan(worker_source, allow_assets=False)
        (root / f"{name}.plan").write_bytes(local._encode({
            "version": 1, "source": worker_source, "tasks": local._task_entries(tasks), "artifacts": True,
        }))

    # This is deployment-owned scratch, not a wheel build. Do not include the
    # authoring SDK or caller-controlled packages/hooks in the worker venv.
    EnvBuilder(with_pip=False, symlinks=True).create(root / "worker")
    package = site(root) / "flow_sdk"
    package.mkdir()
    for name in DECODER_MODULES:
        (package / name).write_bytes(approved(name))


def measure(root):
    packages = site(root)
    package = packages / "flow_sdk"
    if ({p.name for p in packages.iterdir()} != {"flow_sdk"}
            or {p.name for p in package.iterdir()} != set(DECODER_MODULES)):
        raise ValueError("unexpected SDK files, caches or site hooks")
    return decoder_identity(root / "worker/bin/python", [approved(name) for name in DECODER_MODULES])


if __name__ == "__main__":
    kind, directory = sys.argv[1:]
    if kind == "stage":
        stage(Path(directory))
    elif kind == "measure":
        print(measure(Path(directory)))
    else:
        raise ValueError("unknown provenance fixture operation")
