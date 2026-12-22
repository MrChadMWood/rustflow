"""Run public SDK calls from the isolated, installed interpreter."""

import json
import sys

from flow_sdk.local import inspect_run, rerun, restore_artifact

verb, *args = sys.argv[1:]
if verb == "inspect":
    [run] = args
    report = inspect_run(run, postgres=True)
elif verb == "restore":
    file, root, run = args
    report = restore_artifact("producer", file, postgres=True, artifact_root=root, run_id=run)
elif verb == "dry-run":
    source, root, parent, *tasks = args
    report = rerun(source, tasks=tasks, postgres=True, parent=parent, artifact_root=root,
                   dry_run=True)
else:
    raise AssertionError(f"unknown fixture verb: {verb}")
print(json.dumps(report))
