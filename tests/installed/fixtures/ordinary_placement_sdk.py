"""Run the installed SDK in the same isolated environment as the CLI."""

import json
import sys
from pathlib import Path

from flow_sdk.local import explain, inspect, resume, run


action, source, config, store, manifest, *selector = sys.argv[1:]
placement = json.loads(Path(config).read_bytes())
if action == "explain":
    direction, name = selector
    report = explain(source, placement=placement, yaml=manifest or None, **{direction: name})
else:
    backend = {"postgres": True} if store == "--postgres" else {"db": store}
    report = {"run": run, "resume": resume}[action](
        source, placement=placement, yaml=manifest or None, **backend
    )
    if report != inspect(**backend):
        raise AssertionError("SDK inspect did not reopen the accepted placement report")
print(json.dumps(report))
