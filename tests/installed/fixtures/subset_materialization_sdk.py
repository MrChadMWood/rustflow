"""Call the public installed SDK in an isolated interpreter."""

import json
import sys

from flow_sdk import local

verb, *args = sys.argv[1:]
try:
    if verb == "preview":
        source, asset = args
        report = local.preview_materialization(source, asset=asset)
    elif verb == "materialize":
        source, backend, root, *assets = args
        assert len(assets) <= 1
        db = {"postgres": True} if backend == "--postgres" else {"db": backend}
        selection = {"asset": assets[0]} if assets else {}
        report = local.materialize(source, artifact_root=root, **db, **selection)
    else:
        assert verb == "inspect-materialization"
        asset, backend = args
        db = {"postgres": True} if backend == "--postgres" else {"db": backend}
        report = local.inspect_materialization(asset, **db)
except local.LocalRunIncomplete as exc:
    print(json.dumps(exc.report))
    sys.exit(1)
except (ValueError, local.LocalCommandError) as exc:
    print(exc, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
