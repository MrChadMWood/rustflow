"""Small process driver for the installed, public local SDK."""

import json
import sys

from flow_sdk.local import (
    LocalCommandError,
    LocalRunIncomplete,
    inspect_materialization,
    materialize,
)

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
    print(exc, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
