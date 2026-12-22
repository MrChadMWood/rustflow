"""Focused stock-wheel SQLite keyed child run, interruption, resume and inspect."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import os
import sqlite3
import sys
import tempfile

from local_preview import command


SOURCE = r'''
import json
from pathlib import Path
from flow_sdk.local import task

@task(output_codec={"id": "json", "max_bytes": 1048576})
def discover():
    with Path("discovery.log").open("a") as log:
        log.write("discover\n")
    return json.loads(Path("rows.json").read_text(encoding="utf-8"))

def leaf(text, *, tag, payload):
    assert payload == ("q" * 550000 if tag == "positive" else "")
    assert text == "e\u0301"
    with Path("leaves.log").open("a") as log:
        log.write(tag + "\n")
    return False if tag == "positive" else None

def replacement(text, *, tag, payload):
    raise AssertionError("replacement must not run")
'''

YAML_MANIFEST = """\
schema_version: 1
dag_id: keyed
producers:
  discover:
    callable: tasks.discover
    output_codec: {id: json, max_bytes: 1048576}
"""

SDK = """
from flow_sdk import local
import json, sys
mode, *options = sys.argv[1:]
assert "/site-packages/" in local.__file__
if mode == "inspect":
    report = local.inspect("run.sqlite")
else:
    try:
        report = getattr(local, mode)(
            "source.py", "run.sqlite", artifact_root="cas", keyed_child="leaf",
            max_attempts=1 if options else None,
        )
    except local.LocalRunIncomplete as exc:
        print(json.dumps(exc.report))
        sys.exit(1)
    except local.LocalCommandError as exc:
        print(exc, file=sys.stderr)
        sys.exit(2)
print(json.dumps(report))
"""


def row(key, tag, payload=""):
    return {"key": key, "inputs": {"tag": tag, "text": "e\u0301", "payload": payload}}


def write_rows(case, rows):
    (case / "rows.json").write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")


def prepare(root, name, rows):
    case = root / name
    case.mkdir()
    (case / "cas").mkdir(mode=0o700)
    (case / "source.py").write_text(SOURCE, encoding="utf-8")
    write_rows(case, rows)
    return case


def history(case):
    with closing(sqlite3.connect(f"{(case / 'run.sqlite').as_uri()}?mode=ro", uri=True)) as db:
        return (
            dict(db.execute("SELECT task, commit_id FROM accepted")),
            dict(db.execute("SELECT task, count(*) FROM attempt GROUP BY task")),
        )


def journey(root, flow, python, env):
    def sdk(case, mode, *options, code=0):
        return json.loads(command(mode, [python, "-I", "-B", "-c", SDK, mode, *options],
                                  case, env, code=code))

    def execute(case, mode, *options, code=0, error=None, template="leaf"):
        args = [flow, mode, "source.py", "--db", "run.sqlite", "--artifact-root", "cas"]
        if template is not None:
            args += ["--keyed-child", template]
        result = command(mode, [*args, *options], case, env, code=code, error=error)
        if code < 2:
            return json.loads(result)
        assert not result
        return None

    large = row("e\u0301", "positive", "q" * 550000)
    small = row("plain", "negative")
    primary = prepare(root, "primary", [large, small])
    producer_stop = execute(primary, "run", "--max-attempts", "1", code=1)
    pending = producer_stop["keyed_children"]
    receipt = pending["producer_receipt"]
    assert pending["children"] is None and receipt["completion"]["status"] == "Succeeded"
    assert producer_stop == sdk(primary, "inspect")
    assert history(primary) == ({"discover": receipt["completion"]["commit"]}, {"discover": 1})
    assert not (primary / "leaves.log").exists()

    write_rows(primary, [small, {**large, "key": "é", "inputs": small["inputs"]}])
    execute(primary, "resume", code=2, error="resume plan does not match", template="replacement")
    # Without the template the plan has no keyed child, so it is an
    # execution-engine plan: the engine refuses this run's own store format.
    execute(primary, "resume", code=2, error="ENGINE_STORE_FORMAT", template=None)
    source = primary / "source.py"
    source.write_text(SOURCE + "\n# different bytes\n", encoding="utf-8")
    execute(primary, "resume", code=2, error="resume plan does not match")
    source.write_text(SOURCE, encoding="utf-8")

    # Loss before sealing must not create any child. The original accepted
    # return may be restored exactly and then used without calling discover.
    mark = producer_stop["tasks"]["discover"]["object"]["artifact"]
    digest = mark["blob_digest"].removeprefix("sha256:")
    blob = primary / "cas" / mark["workspace_id"] / f"blob-{digest}"
    assert blob.is_file(), blob
    offline = primary / "offline-blob"
    blob.rename(offline)
    execute(primary, "resume", code=2, error="keyed child expansion refused")
    assert sdk(primary, "inspect") == producer_stop
    offline.rename(blob)

    child_stop = sdk(primary, "resume", "bounded", code=1)
    seal = child_stop["keyed_children"]
    assert seal["producer_receipt"] == receipt
    ids = seal["children"]
    assert ids.keys() == {"é", "plain"} and ids["é"] != ids["plain"]
    assert {child_stop["tasks"][key]["status"] for key in ids.values()} == {"succeeded", "pending"}
    first = next(key for key in ids.values() if child_stop["tasks"][key]["status"] == "succeeded")
    before, attempts = history(primary)
    assert set(before) == {"discover", first} and attempts == {"discover": 1, first: 1}
    assert child_stop == sdk(primary, "inspect")

    # After sealing, even a missing producer blob cannot force rediscovery.
    blob.rename(offline)
    complete = execute(primary, "resume")
    accepted, attempts = history(primary)
    assert accepted["discover"] == before["discover"] and accepted[first] == before[first]
    assert attempts == dict.fromkeys(("discover", *ids.values()), 1)
    assert complete["keyed_children"] == seal
    assert complete["tasks"][ids["é"]]["value"] is False
    assert complete["tasks"][ids["plain"]]["value"] is None
    assert (primary / "discovery.log").read_text().splitlines() == ["discover"]
    assert sorted((primary / "leaves.log").read_text().splitlines()) == ["negative", "positive"]
    assert sdk(primary, "resume") == complete
    assert history(primary) == (accepted, attempts)

    # Fresh admission from the same source with reversed enumeration and a
    # different NFC spelling yields the same IDs and original argument values.
    reversed_case = prepare(root, "reversed", [small, {**large, "key": "é"}])
    reversed_report = sdk(reversed_case, "run")
    assert reversed_report["keyed_children"]["children"] == ids
    assert reversed_report["tasks"][ids["é"]]["value"] is False
    assert reversed_report["tasks"][ids["plain"]]["value"] is None

    source.rename(primary / "removed-source")
    (primary / "cas").rename(primary / "removed-cas")
    assert complete == sdk(primary, "inspect")
    assert complete == json.loads(command("inspect", [flow, "inspect", "--db", "run.sqlite"],
                                          primary, env))

    empty = prepare(root, "empty", [])
    report = execute(empty, "run")
    assert report["keyed_children"]["children"] == {} and report == sdk(empty, "inspect")
    assert not (empty / "leaves.log").exists()

    for name, invalid in (
        ("nfc-collision", [small, row("é", "negative"), row("e\u0301", "negative")]),
        ("missing-argument", [small, {"key": "bad", "inputs": {"tag": "negative"}}]),
        ("too-many", [row(str(index), "negative") for index in range(64)]),
    ):
        case = prepare(root, name, invalid)
        execute(case, "run", code=2, error="keyed child expansion refused")
        stopped = sdk(case, "inspect")
        assert stopped["keyed_children"]["children"] is None
        assert stopped["keyed_children"]["producer_receipt"] is not None
        assert history(case)[1] == {"discover": 1}
        assert not (case / "leaves.log").exists()
        write_rows(case, [small])
        execute(case, "resume", code=2, error="keyed child expansion refused")
        assert sdk(case, "inspect") == stopped and history(case)[1] == {"discover": 1}

    refused = prepare(root, "bad-declaration", [small])
    execute(refused, "run", code=2, error="plain Python leaf", template="not-a-leaf")
    # The YAML route reaches the native request row only from a readable
    # manifest over unadorned functions; the row then refuses keyed children.
    (refused / "tasks.py").write_text(
        SOURCE.replace("from flow_sdk.local import task\n", "").replace(
            '@task(output_codec={"id": "json", "max_bytes": 1048576})\n', ""),
        encoding="utf-8",
    )
    (refused / "dag.yaml").write_text(YAML_MANIFEST, encoding="utf-8")
    assert not command(
        "yaml run",
        [flow, "run", "tasks.py", "--yaml", "dag.yaml", "--db", "run.sqlite",
         "--artifact-root", "cas", "--keyed-child", "leaf"],
        refused, env, code=2,
        error="flow: plan: KEYED_CHILD_REQUEST_SCOPE: keyed_child requires unconfigured "
              "Python SQLite with an artifact root;",
    )
    assert not (refused / "run.sqlite").exists() and not (refused / "discovery.log").exists()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=lambda value: Path(value).resolve(strict=True))
    options = parser.parse_args()
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    with tempfile.TemporaryDirectory(prefix="rustflow-installed-keyed-") as directory:
        root = Path(directory)
        venv = root / "venv"
        command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
        python = venv / "bin/python"
        command("install wheel", [python, "-I", "-m", "pip", "--isolated", "install",
                                  "--no-index", "--no-deps", options.wheel], root, env)
        journey(root, venv / "bin/flow", python, env)
    print("installed SQLite keyed child journey passed")


if __name__ == "__main__":
    main()
