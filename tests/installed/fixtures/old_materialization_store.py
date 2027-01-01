"""Write a frozen PreviewStore local materialization store for its readers' tests.

`rflow materialize` runs on the execution engine. The PreviewStore route's readers
(`rflow catalog export-sqlite ... local-materialization-v1`, its PostgreSQL
reader and the catalog browser over them) still read stores the frozen
native `materialize` command writes, so their tests drive that command
directly through the installed package's internal frame:

    python -I -B old_materialization_store.py SOURCE (--db PATH | --postgres) CAS

It prints the native report as JSON and exits with the native exit code.
"""

import json
import sys

from rflow import local


def main():
    source, *backend, root = sys.argv[1:]
    plan = local._execution_plan(source, allow_semantic_yield=True)
    local._materialization_graph(plan["tasks"])
    plan["artifacts"] = True
    args = local._execution_args("materialize", [*backend, "--artifact-root", root], 1)
    result = local._native((args, local._encode(plan)), capture=True, diagnostic=True)
    sys.stderr.buffer.write(result.stderr)
    if result.returncode in (0, 1):
        print(json.dumps(local._decode(result.stdout)))
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
