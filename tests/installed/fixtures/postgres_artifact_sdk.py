"""Run public SDK calls from the isolated, installed interpreter."""

import json
import sys

from flow_sdk.local import inspect, rerun, restore_artifact

verb, *args = sys.argv[1:]
if verb == "inspect":
    report = inspect(postgres=True)
elif verb == "restore":
    file, root = args
    report = restore_artifact("producer", file, postgres=True, artifact_root=root)
elif verb == "dry-run":
    source, root, *tasks = args
    report = rerun(source, tasks=tasks, postgres=True, artifact_root=root, dry_run=True)
else:
    raise AssertionError(f"unknown fixture verb: {verb}")
print(json.dumps(report))
