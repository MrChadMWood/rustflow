"""Run the installed SDK in the same isolated environment as the CLI."""

import json
import sys
from pathlib import Path

from flow_sdk.local import (
    LocalRunIncomplete, discover_placement, explain, inspect, inspect_placement, resume, run,
)


action, source, config, store, manifest, *selector = sys.argv[1:]
backend = {"postgres": True} if store == "--postgres" else {"db": store}
code = 0
if action in ("discover", "discover_pending"):
    [task] = selector
    found = discover_placement(task, **backend)
    if action == "discover_pending":
        report = found
    else:
        [attempt] = found["attempts"]
        report = [found, inspect_placement(
            **found["invocation"], worker_incarnation=attempt["worker_incarnation"],
            attempt_epoch=attempt["attempt_epoch"], **backend,
        )]
else:
    placement = json.loads(Path(config).read_bytes())
    if action == "explain":
        direction, name = selector
        report = explain(source, placement=placement, yaml=manifest or None, **{direction: name})
    else:
        try:
            report = {"run": run, "resume": resume}[action](
                source, placement=placement, yaml=manifest or None, **backend
            )
        except LocalRunIncomplete as incomplete:
            report = incomplete.report
            code = 1
        if report != inspect(**backend):
            raise AssertionError("SDK inspect did not reopen the accepted placement report")
print(json.dumps(report))
raise SystemExit(code)
