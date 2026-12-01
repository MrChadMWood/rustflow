"""Call the public installed SDK in an isolated interpreter."""

import json
import sys

from flow_sdk import local

verb, *args = sys.argv[1:]


def selection(assets):
    if not assets:
        return {}
    if len(assets) == 1:
        return {"asset": assets[0]}
    return {"assets": assets}


try:
    if verb == "preview":
        source, *assets = args
        report = local.preview_materialization(source, **selection(assets))
    elif verb == "materialize":
        source, backend, root, *assets = args
        db = {"postgres": True} if backend == "--postgres" else {"db": backend}
        report = local.materialize(
            source, artifact_root=root, **db, **selection(assets)
        )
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
