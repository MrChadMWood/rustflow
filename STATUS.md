# Current implementation status

Read [todo.md](todo.md). It is the sole live status/next-action ledger and is explicitly agent-write-authorized.

For the current task contract, use `python3 -B tools/project.py task TASK_ID --tests`, replacing `TASK_ID` with the ID in that ledger. Start with [AGENTS.md](AGENTS.md) for instructions.

`docs/baseline/STATUS_FINAL.md` records the frozen review's status, not subsequent implementation progress. This pointer avoids a second mutable status record that could become stale.
