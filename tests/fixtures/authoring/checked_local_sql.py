"""Read one operator-pinned, quiescent local SQLite fixture."""

from flow_sdk import Output, task


@task(outputs={"total": Output(codec="json")})
def snapshot_total(snapshot_path, sha256):
    from contextlib import closing
    from hashlib import sha256 as digest
    from pathlib import Path
    import sqlite3

    snapshot = Path(snapshot_path)
    if digest(snapshot.read_bytes()).hexdigest() != sha256:
        raise ValueError("SQLite fixture digest mismatch")
    # Only the private, closed, single-file copy is promised immutable.
    uri = snapshot.as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        total = db.execute("SELECT sum(amount) FROM sales").fetchone()[0]
    return {"total": total}
