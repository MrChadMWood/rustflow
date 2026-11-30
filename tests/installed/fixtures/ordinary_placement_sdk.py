"""Run the installed SDK in the same isolated environment as the CLI."""

import json
import sys
from pathlib import Path

from flow_sdk.local import inspect, resume, run


action, source, config, store = sys.argv[1:]
backend = {"postgres": True} if store == "--postgres" else {"db": store}
report = {"run": run, "resume": resume}[action](
    source, placement=json.loads(Path(config).read_bytes()), **backend
)
if report != inspect(**backend):
    raise AssertionError("SDK inspect did not reopen the accepted placement report")
print(json.dumps(report))
