# Run only the private installed native process under GDB (Linux x86_64).
# Stop synchronously *before* opening the exact committed CAS object, never
# during artifact installation/acceptance and never in the producer worker.
set pagination off
set disable-randomization off
set auto-load off
set follow-fork-mode parent
catch syscall openat openat2
commands
  silent
  python fault_before_open()
  continue
end
python
import hashlib
import json
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path

data = bytes(range(256)) * 8
name = "blob-" + hashlib.sha256(data).hexdigest()
marker = Path("fault-fired")


def accepted_return():
    reader = Path("postgres-reader.json")
    if reader.exists():
        result = subprocess.run(
            [
                *json.loads(reader.read_bytes()),
                "-c",
                "SELECT convert_from(a.bundle, 'UTF8')::json -> 'returned' "
                "FROM flow_native_v1.acceptance a "
                "JOIN flow_native_v1.outcome_outbox o USING (commit_id) "
                "WHERE a.task = 'z_prepare' AND a.succeeded AND o.pending",
            ],
            capture_output=True,
            check=True,
            timeout=5,
        )
        return json.loads(result.stdout) if result.stdout.strip() else None
    with closing(sqlite3.connect("file:run.sqlite?mode=ro", uri=True)) as db:
        row = db.execute(
            "SELECT a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id) "
            "WHERE a.task = 'z_prepare' AND a.succeeded = 1 AND o.pending = 1"
        ).fetchone()
    return json.loads(row[0])["returned"] if row else None


def fault_before_open():
    # Linux x86_64 represents syscall entry with -ENOSYS in rax.
    if int(gdb.parse_and_eval("(long)$rax")) != -38 or marker.exists():
        return
    arg = gdb.parse_and_eval("(char *)$rsi").string(errors="replace")
    if arg != name:
        return
    returned = accepted_return()
    if returned is None:
        return  # The open is still part of installing/accepting the artifact.
    ref = returned["artifact"]
    assert ref["blob_digest"] == "sha256:" + name.removeprefix("blob-")
    assert not Path("producer.effect").exists()
    blob = Path("cas") / ref["workspace_id"] / name
    assert blob.read_bytes() == data
    blob.unlink()
    if Path("fault-kind").read_text() == "corrupt":
        blob.write_bytes(bytes([data[0] ^ 1]) + data[1:])
        blob.chmod(0o400)  # Exact length and admissible mode, wrong digest.
    marker.write_text(json.dumps(ref))
gdb.execute("run " + gdb.parameter("args") + " < fault-request > fault-stdout")
end
