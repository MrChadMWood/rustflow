"""Stock SQLite keyed seal SIGKILL oracle; requires Linux x86-64 and Python-enabled GDB.

Kill after the seal INSERT returns SQLITE_DONE, or after that transaction's
COMMIT returns SQLITE_DONE. These are process-loss cuts, not power-loss tests.

The installed engine is fully stripped. GDB runs those exact installed bytes
and loads their symbols from the wheel's separate debug file, found by GNU
build ID; GDB refuses a debug file whose build ID differs.
"""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from zipfile import ZipFile

from local_preview import command
from ordinary_keyed_children import history, prepare, row


NATIVE = "rflow/_bin/flow-local"
SEAL_INSERT = "INSERT INTO keyed_child_seal VALUES (1, ?1, ?2, ?3)"
MARKER = "rustflow keyed seal cut:"
REQUEST = """
import json
import sys
from pathlib import Path
from rflow import local

assert sys.prefix != sys.base_prefix
args, frame = local._run_request(
    "source.py", "run.sqlite", 1, command="resume", artifact_root="cas", keyed_child="leaf",
)
Path("resume.frame").write_bytes(frame)
print(json.dumps(args))
"""


def statement_breakpoint(sql, db_guard="1"):
    # At the first instruction of sqlite3_prepare_v3, Linux x86-64 SysV
    # passes SQL and its length in rsi/edx and sqlite3_stmt ** in r8. Rusqlite
    # passes a length-delimited string, so do not read it as NUL-terminated.
    # No inferior helper is called and all product code executes as shipped.
    return f"""
break *sqlite3_prepare_v3
commands
  silent
  if ({db_guard}) && (int) $edx == {len(sql)} && $_memeq((void *) $rsi, "{sql}", {len(sql)})
    set $connection = $rdi
    set $statement_out = (void **) $r8
  else
    continue
  end
end
"""


STEP = """
delete breakpoints
finish
if (int) $eax != 0
  quit 2
end
set $statement = *$statement_out
if $statement == 0
  quit 2
end
break *sqlite3_step if (void *) $rdi == $statement
continue
delete breakpoints
finish
if (int) $eax != 101
  quit 2
end
"""


def kill_at_seal(gdb, python, engine, symbols, directory, env, *, cut):
    # The installed SDK constructs the ordinary exact resume wire frame. Run
    # the identical installed binary and arguments under GDB so the launcher
    # cannot accidentally mask or signal the wrong process.
    frame = directory / "resume.frame"
    args = json.loads(subprocess.check_output(
        [python, "-I", "-B", "-c", REQUEST], cwd=directory, env=env, timeout=15,
    ))
    # The separate debug objfile GDB loaded for the engine (by build ID).
    script = """python
for objfile in gdb.objfiles():
    if objfile.owner is not None:
        print("rustflow debug objfile", objfile.owner.filename, objfile.filename)
end
"""
    script += statement_breakpoint(SEAL_INSERT)
    script += f"run {shlex.join(args)} < {shlex.quote(str(frame))}\n"
    script += STEP
    if cut == "after-commit":
        script += statement_breakpoint("COMMIT", "$rdi == $connection")
        script += "continue\n" + STEP
    script += f"""
printf "{MARKER} {cut}\\n"
signal SIGKILL
if $_exitsignal != 9
  quit 2
end
printf "rustflow inferior exited by SIGKILL\\n"
"""
    debugger = directory / "seal.gdb"
    debugger.write_text(script, encoding="utf-8")
    root, debug = symbols
    trace = command(
        f"kill at {cut}", [gdb, "-nx", "-nh", "-batch",
                          "-iex", "set debuginfod enabled off", "-iex", "set auto-load off",
                          "-iex", f"set debug-file-directory {root}",
                          "-ex", "set confirm off", "-x", debugger, engine],
        directory, {**env, "LC_ALL": "C"},
    )
    loaded = [line.split()[3:] for line in trace.splitlines() if line.startswith("rustflow debug objfile ")]
    assert [[Path(name).resolve() for name in pair] for pair in loaded] == [
        [Path(engine).resolve(), Path(debug).resolve()]], trace
    assert trace.count(f"{MARKER} {cut}") == 1, trace
    assert "terminated with signal SIGKILL" in trace, trace
    assert trace.count("rustflow inferior exited by SIGKILL") == 1, trace
    assert '"keyed_children":' not in trace, trace


def sql_cut(directory, *, ids, commit, child_state):
    path = (directory / "run.sqlite").as_uri()
    sealed = child_state is not None
    with closing(sqlite3.connect(f"{path}?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        bindings = dict(db.execute("SELECT key, task FROM keyed_child_binding"))
        invocations = dict(db.execute("SELECT task, state FROM invocation"))
        seals = db.execute("SELECT commit_id, child_count FROM keyed_child_seal").fetchall()
        assert bindings == (ids if sealed else {})
        assert invocations == {
            "discover": "accepted",
            **(dict.fromkeys(ids.values(), child_state) if sealed else {}),
        }, invocations
        assert seals == ([(commit, len(ids))] if sealed else [])


def journey(gdb, flow, python, engine, symbols, root, env):
    def execute(directory, operation, *options, code=0):
        args = [flow, operation]
        if operation != "inspect":
            args += ["source.py", "--artifact-root", "cas", "--keyed-child", "leaf"]
        return json.loads(command(operation, [*args, "--db", "run.sqlite", *options],
                                  directory, env, code=code))

    decomposed = row("e\u0301", "positive", "q" * 550000)
    other = row("plain", "negative")
    reference = prepare(root, "reference", [other, {**decomposed, "key": "é"}])
    expected = execute(reference, "run")["keyed_children"]
    ids = expected["children"]
    id_prefix = b"rustflow/native/keyed-child/v1\0" + expected["template_digest"].encode("ascii")
    assert ids == {
        key: "map-v1:sha256:" + hashlib.sha256(id_prefix + key.encode("utf-8")).hexdigest()
        for key in ("é", "plain")
    }
    assert len(set(ids.values())) == 2
    print(f"template {expected['template_digest']}; canonical IDs {json.dumps(ids, sort_keys=True)}")

    for cut in ("before-commit", "after-commit"):
        directory = prepare(root, cut, [decomposed, other])
        stopped = execute(directory, "run", "--max-attempts", "1", code=1)
        initial = stopped["keyed_children"]
        receipt = initial["producer_receipt"]
        commit = receipt["completion"]["commit"]
        assert initial["children"] is None and initial["template_digest"] == expected["template_digest"]
        # Neither crash nor recovery may rediscover children from live inputs.
        (directory / "rows.json").unlink()
        kill_at_seal(gdb, python, engine, symbols, directory, env, cut=cut)

        sealed = cut == "after-commit"
        sql_cut(directory, ids=ids, commit=commit, child_state="ready" if sealed else None)
        assert history(directory) == ({"discover": commit}, {"discover": 1})
        crashed = execute(directory, "inspect")
        assert crashed["keyed_children"] == {**initial, "children": ids if sealed else None}
        assert crashed["tasks"] == {
            **stopped["tasks"],
            **({task: {"status": "pending"} for task in ids.values()} if sealed else {}),
        }
        assert not (directory / "leaves.log").exists()
        if sealed:
            # Demonstrate that an acknowledged SQLite commit is not required by
            # the runner to reuse the admitted bindings: its process died before
            # returning from the store, and recovery cannot reopen the blob.
            artifact = stopped["tasks"]["discover"]["object"]["artifact"]
            digest = artifact["blob_digest"].removeprefix("sha256:")
            blob = directory / "cas" / artifact["workspace_id"] / f"blob-{digest}"
            blob.rename(directory / "removed-producer-blob")

        complete = execute(directory, "resume")
        assert complete["keyed_children"] == {**initial, "children": ids}
        assert complete["tasks"][ids["é"]]["value"] is False
        assert complete["tasks"][ids["plain"]]["value"] is None
        accepted, attempts = history(directory)
        assert accepted["discover"] == commit and accepted.keys() == {"discover", *ids.values()}
        assert attempts == dict.fromkeys(accepted, 1)
        assert (directory / "discovery.log").read_text().splitlines() == ["discover"]
        assert sorted((directory / "leaves.log").read_text().splitlines()) == ["negative", "positive"]
        assert execute(directory, "resume") == complete
        assert history(directory) == (accepted, attempts)
        sql_cut(directory, ids=ids, commit=commit, child_state="accepted")
        state = "sealed" if sealed else "unsealed"
        print(f"{cut}: SIGKILL, exact {state} cut; resumed original producer receipt {commit}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("--wheel-sha256", required=True)
    parser.add_argument("--native-debug", type=lambda value: Path(value).resolve(strict=True),
                        help="the engine's debug file (default: flow-local.debug next to the wheel)")
    options = parser.parse_args()
    debug = options.native_debug or options.wheel.with_name("flow-local.debug").resolve(strict=True)
    gdb = shutil.which("gdb")
    if sys.platform != "linux" or os.uname().machine != "x86_64" or gdb is None:
        parser.error("requires Linux x86-64 and Python-enabled GDB")
    with options.wheel.open("rb") as file:
        assert hashlib.file_digest(file, "sha256").hexdigest() == options.wheel_sha256
    with ZipFile(options.wheel) as wheel:
        metadata, = (name for name in wheel.namelist() if name.endswith("/local-preview-source.json"))
        pin = json.loads(wheel.read(metadata))
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    with tempfile.TemporaryDirectory(prefix="rustflow-installed-seal-loss-") as directory:
        root = Path(directory)
        venv = root / "venv"
        command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
        python = venv / "bin/python"
        command("install wheel", [python, "-I", "-m", "pip", "--isolated", "install",
                                  "--no-index", "--find-links", Path(options.wheel).parent, f"{options.wheel}[all]"], root, env)
        engine = Path(command(
            "locate native engine", [python, "-I", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"],
            root, env,
        ).strip()).resolve(strict=True)
        assert engine.is_relative_to(venv) and engine.name == "flow-local"
        with engine.open("rb") as file:
            assert hashlib.file_digest(file, "sha256").hexdigest() == pin["native_sha256"]
        # The build-ID lookup GDB applies to the stripped engine. Use a copy
        # so the checked bytes cannot change under the debugger.
        build_id = pin["native_debug"]["build_id"]
        symbols = root / "debug" / ".build-id" / build_id[:2] / f"{build_id[2:]}.debug"
        symbols.parent.mkdir(parents=True)
        shutil.copyfile(debug, symbols)
        with symbols.open("rb") as file:
            assert hashlib.file_digest(file, "sha256").hexdigest() == pin["native_debug"]["sha256"], debug
        print(f"wheel source {pin['commit']}, native SHA-256 {pin['native_sha256']}, "
              f"debug SHA-256 {pin['native_debug']['sha256']}, build ID {build_id}", flush=True)
        journey(gdb, venv / "bin/rflow", python, engine, (root / "debug", symbols), root, env)


if __name__ == "__main__":
    main()
