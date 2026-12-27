"""Small process driver for the installed, public local SDK."""

import json
import sys
from pathlib import Path

import rflow.local as local
from rflow.local import (
    LocalCommandError,
    LocalRunIncomplete,
    inspect_materialization,
    materialize,
)

# The SDK reports a sanitized error and keeps the engine's own stderr. Keep the
# last refused materialization's engine stderr beside this driver so that a
# journey can show why the engine stopped; nothing here changes the SDK's
# result. A refused inspection keeps nothing: journeys check that inspection
# leaves the operator directory unchanged.
ENGINE_STDERR = Path(__file__).with_name("engine-stderr.log")
ENGINE_STDERR.unlink(missing_ok=True)
engine_stderr = []
native = local._native


def recording_native(*args, **kwargs):
    result = native(*args, **kwargs)
    if getattr(result, "stderr", None):
        engine_stderr.append(result.stderr)
    return result


local._native = recording_native

verb, *args = sys.argv[1:]
try:
    if verb == "materialize":
        source, db, root = args
        if db == "--postgres":
            report = materialize(source, postgres=True, artifact_root=root)
        else:
            report = materialize(source, db, artifact_root=root)
    else:
        assert verb == "inspect-materialization"
        asset, db = args
        if db == "--postgres":
            report = inspect_materialization(asset, postgres=True)
        else:
            report = inspect_materialization(asset, db)
except LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
except (ValueError, LocalCommandError) as exc:
    if engine_stderr and verb == "materialize":
        ENGINE_STDERR.write_bytes(engine_stderr[-1])
    print(exc, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
