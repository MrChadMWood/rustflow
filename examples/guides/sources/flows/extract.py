import json
from pathlib import Path

from rflow.local import source, task

INBOX = Path("inbox.jsonl")
SCHEMA = {"id": "int64", "cents": "int64"}


@task(assets=["raw:orders"], record_assets=True)
def capture(src=source("orders")):
    after = int(src.cursor or 0)
    rows = [json.loads(line) for line in INBOX.read_text().splitlines()]
    new = [row for row in rows if row["id"] > after]
    if not new:
        return src.empty(range={"after": after}, schema=SCHEMA)
    last = new[-1]["id"]
    return src.batch(new, cursor=str(last), range={"after": after, "to": last}, schema=SCHEMA)


@task(after=["capture"], gate={"task": "capture", "is": "materialized", "otherwise": "skip"})
def announce():
    return "new orders"
