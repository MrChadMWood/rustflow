"""Differential proof that moving the SDK request rules to the native table
changed no admission decision.

`local_legacy_request_rules.py` is the frozen base-commit Python copy of the
route matrix. For every request of a corpus (plan sources x run/resume and
resume-linked options) this test records the frozen copy's verdict (`legacy`) and the exact
request the current SDK builds (arguments, authoring flags, plan frame) in
`fixtures/plan_request_corpus.json`. The always-on half checks that the file
is current; the flow-cli test
`sdk_request_corpus_keeps_every_admission_decision` reads it and proves, for
every entry, that the native table refuses it exactly when the frozen SDK copy or
the old engine would have:

    legacy refused  =>  some native row fires
    a request row fires  =>  legacy refused, or a wire/admission row fires

The second half (with ``RUSTFLOW_LOCAL_ENGINE``) asks the built engine itself.
Regenerate with ``RUSTFLOW_REGENERATE_CORPUS=1``.
"""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from rflow import local
from rflow.local_config import ConfigSnapshot
from local_plan_check import engine as local_engine

HERE = Path(__file__).resolve().parent
CORPUS = HERE / "fixtures/plan_request_corpus.json"
LEGACY = HERE / "local_legacy_request_rules.py"

_HEAD = "from rflow.local import task\n\n"
SOURCES = {
    "scalar": "@task\ndef root():\n    return 1\n\n@task(inputs={'value': 'root'})\ndef child(value):\n    return value\n",
    "retry_fixed": "@task(retry={'delay_ms': 5})\ndef root():\n    return 1\n",
    "retry_extended": "@task(retry={'delay_ms': 5, 'max_retries': 2, 'backoff': 'exponential'})\ndef root():\n    return 1\n",
    "all_done": "@task\ndef root():\n    return 1\n\n@task(after=['root'], trigger_rule='all_done')\ndef join():\n    return None\n",
    "hook": "@task\ndef root():\n    return 1\n\n@task(after=['root'], trigger_rule='on_failure')\ndef hook():\n    return None\n",
    "deadline": "@task(deadline_at_ms=4102444800000)\ndef root():\n    return 1\n",
    "deadline_retry": "@task(deadline_at_ms=4102444800000, retry={'delay_ms': 5})\ndef root():\n    return 1\n",
    "json": "@task(output_codec='json')\ndef root():\n    return {'items': []}\n\n@task(inputs={'value': 'root'})\ndef child(value):\n    return None\n",
    "pickle": "@task(output_codec='pickle')\ndef root():\n    return {'items': []}\n\n@task(inputs={'value': 'root'})\ndef child(value):\n    return None\n",
    "json_retry_fixed": "@task(output_codec='json', retry={'delay_ms': 5})\ndef root():\n    return {'items': []}\n",
    "json_retry_extended": "@task(output_codec='json', retry={'delay_ms': 5, 'max_retries': 3})\ndef root():\n    return {'items': []}\n",
    "json_all_done": "@task(output_codec='json')\ndef root():\n    return {'items': []}\n\n@task(after=['root'], trigger_rule='all_done')\ndef join():\n    return None\n",
    "json_deadline": "@task(output_codec='json', deadline_at_ms=4102444800000)\ndef root():\n    return {'items': []}\n",
    "once": "@task(once={'asset': 'wh:orders'})\ndef root():\n    return 1\n",
    "loss_policy": "@task(loss_policy='retry_safe')\ndef root():\n    return 1\n",
    "assets": "@task(assets=['ns:a'])\ndef root():\n    return b'a'\n",
    "deferral": "@task(deferral='checkpoint_v1')\ndef poll(*, checkpoint):\n    return 1\n",
    "deferral_retry": "@task(deferral='checkpoint_v1', retry={'delay_ms': 5})\ndef poll(*, checkpoint):\n    return 1\n",
    "deferral_loss_policy": "@task(deferral='checkpoint_v1', loss_policy='retry_safe')\ndef poll(*, checkpoint):\n    return 1\n",
    "config": "@task(inputs={'config': 'configuration'})\ndef consume(config):\n    return config['count']\n",
}
DB, ROOT, STORE, PYTHON = "/corpus/run.sqlite", "/corpus/cas", "/corpus/store.json", "/corpus/python"
INCARNATION = "a" * 32
SNAPSHOT = ConfigSnapshot({"count": 1}, schema={"count": int})


def _cases():
    """(source, function, positional db, kwargs) in a fixed order."""
    for name in SOURCES:
        config = name == "config"
        for command in ("run", "resume"):
            for postgres in (False, True):
                for storage in ({}, {"artifact_root": ROOT}, {"object_store": STORE}):
                    for attempts in (None, 1):
                        kwargs = {"command": command, "postgres": postgres, **storage}
                        if attempts is not None:
                            kwargs["max_attempts"] = attempts
                        if config:
                            kwargs["config"] = SNAPSHOT
                        yield name, "_run_request", kwargs
            for extra in ({"workers": 2}, {"expected_incarnation": INCARNATION}):
                for storage in ({}, {"artifact_root": ROOT}):
                    for postgres in (False, True):
                        yield name, "_run_request", {
                            "command": command, "postgres": postgres, **storage, **extra,
                        }
        for postgres in (False, True):
            for storage in ({}, {"artifact_root": ROOT}):
                for attempts in (None, 1):
                    kwargs = {"postgres": postgres, **storage}
                    if attempts is not None:
                        kwargs["max_attempts"] = attempts
                    yield name, "_resume_linked_request", kwargs


def _legacy_checkpoint_reentry(tasks):
    opted = [entry for entry in tasks if "loss_policy" in entry]
    return (
        len(opted) == 1 and "deferral" in opted[0]
        and "retry" not in opted[0] and "deadline_at_ms" not in opted[0]
    )


def _legacy():
    namespace = dict(vars(local))
    namespace["environment"] = lambda *args, **kwargs: {}
    namespace["_valid_environment"] = lambda report: True
    # A base-commit helper the SDK no longer has (the execution engine
    # lowers every task's loss_policy itself), verbatim.
    namespace["_checkpoint_reentry"] = _legacy_checkpoint_reentry
    exec(compile(LEGACY.read_text(encoding="utf-8"), str(LEGACY), "exec"), namespace)
    return namespace


def _call(function, path, kwargs):
    kwargs = dict(kwargs)
    workers = kwargs.pop("workers", 1)
    db = None if kwargs["postgres"] else DB
    if function == "_resume_linked_request":
        return lambda impl: impl(path, db, workers, **kwargs)
    return lambda impl: impl(path, db, workers, **kwargs)


def _normalize(args):
    return [PYTHON if arg == os.path.abspath(sys.executable) else arg for arg in args]


def build_corpus():
    legacy = _legacy()
    frames, entries = {}, []
    with tempfile.TemporaryDirectory() as folder, patch.object(local, "_db_path", lambda db: db):
        legacy["_db_path"] = lambda db: db
        for name, function, kwargs in _cases():
            path = Path(folder) / f"{name}.py"
            path.write_text(_HEAD + SOURCES[name], encoding="utf-8")
            call = _call(function, path, kwargs)
            try:
                call(legacy[function])
                verdict = "admitted"
            except ValueError:
                verdict = "refused"
            try:
                request = call(getattr(local, function))
            except ValueError:
                # Argument values the SDK still checks itself.
                entries.append({"source": name, "legacy": verdict, "sdk": "refused"})
                continue
            args, frame = request
            digest = hashlib.sha256(frame).hexdigest()[:16]
            frames[digest] = frame.decode("utf-8")
            entries.append({
                "source": name, "legacy": verdict, "sdk": "built",
                "args": [*request.check_flags, *_normalize(args)], "frame": digest,
            })
    return {"version": 1, "frames": frames, "entries": entries}


def _dump(corpus):
    """One frame or entry per line, compact."""
    line = lambda value: json.dumps(value, separators=(",", ":"), sort_keys=True)
    frames = ",\n".join(f"{line(key)}:{line(value)}" for key, value in sorted(corpus["frames"].items()))
    entries = ",\n".join(line(entry) for entry in corpus["entries"])
    return f'{{"version":1,\n"frames":{{\n{frames}}},\n"entries":[\n{entries}]}}\n'


class PlanRequestRules(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.corpus = build_corpus()

    def test_corpus_is_current(self):
        if os.environ.get("RUSTFLOW_REGENERATE_CORPUS"):
            CORPUS.write_text(_dump(self.corpus))
        self.assertEqual(
            json.loads(CORPUS.read_text(encoding="utf-8")), self.corpus,
            "regenerate with RUSTFLOW_REGENERATE_CORPUS=1",
        )

    def test_sdk_argument_refusals_were_legacy_refusals(self):
        entries = self.corpus["entries"]
        self.assertGreater(len(entries), 900)
        for entry in entries:
            if entry["sdk"] == "refused":
                self.assertEqual(entry["legacy"], "refused", entry)
        verdicts = {entry["legacy"] for entry in entries}
        self.assertEqual(verdicts, {"admitted", "refused"})

    def engine_route(self, engine, entry):
        args = [arg for arg in entry["args"] if not arg.startswith("--") or arg == "--postgres"]
        args = [arg for arg in args if arg in ("run", "resume", "--postgres")]
        if not args or args[0] not in ("run", "resume"):
            return False
        flags = ["--postgres"] if "--postgres" in args else []
        result = subprocess.run(
            [engine, "plan", "route", "--json", *flags],
            input=self.corpus["frames"][entry["frame"]].encode(), capture_output=True, check=False,
        )
        return result.returncode == 0 and json.loads(result.stdout)["route"] == "engine"

    def test_built_engine_refuses_exactly_the_legacy_refusals(self):
        engine = local_engine()
        # Every row, including those that now guard only the frozen PreviewStore routes.
        rules = subprocess.run(
            [engine, "plan", "rules", "--tsv", "--all"], capture_output=True, check=True,
        )
        phases = {
            line.split("\t")[0]: line.split("\t")[1]
            for line in rules.stdout.decode().splitlines()
            if not line.startswith("#") and not line.startswith("code\t")
        }
        for entry in self.corpus["entries"]:
            if entry["sdk"] != "built":
                continue
            result = subprocess.run(
                [engine, "plan", "check", "--json", *entry["args"]],
                input=self.corpus["frames"][entry["frame"]].encode(),
                capture_output=True, check=False,
            )
            self.assertIn(result.returncode, (0, 1), result.stderr)
            codes = [item["code"] for item in json.loads(result.stdout)["diagnostics"]]
            request_rows = [code for code in codes if phases[code] == "request"]
            other_rows = [code for code in codes if phases[code] != "request"]
            with self.subTest(source=entry["source"], args=entry["args"]):
                if entry["legacy"] == "refused" and not codes:
                    # A run or resume of a plan without legacy facets goes to
                    # the execution engine, which withdrew the PreviewStore routes'
                    # pins as each stage moved its facets.
                    self.assertTrue(self.engine_route(engine, entry), "a legacy refusal is now admitted")
                if request_rows:
                    self.assertTrue(
                        entry["legacy"] == "refused" or other_rows,
                        f"{request_rows} refuse a request the legacy SDK and engine admitted",
                    )


if __name__ == "__main__":
    unittest.main()
