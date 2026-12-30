"""Real offline prepared module/dependency execution through the native writer."""

import base64
import csv
import fcntl
import hashlib
import io
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import unittest
import zipfile

import test_secret_worker as fixture
from store_fixtures import database
from wall_clock_profile import (
    WALL_CLOCK_LIMITS,
    is_wall_clock_incidental,
    raise_wall_clock_limits,
    wall_clock_incidental,
    wall_clock_subject,
)


def write_fixture_wheel(
    path, files, *, metadata=None, tag="py3-none-any", record_suffix=b"", directories=()
):
    stem = "-".join(path.name.split("-")[:2])
    info = stem + ".dist-info/"
    files = dict(files)
    files[info + "METADATA"] = (
        metadata
        or (
            f"Metadata-Version: 2.1\nName: {stem.rsplit('-', 1)[0].replace('_', '-')}\n"
            f"Version: {stem.rsplit('-', 1)[1]}\n"
        ).encode()
    )
    files[info + "WHEEL"] = (
        f"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: {tag}\n"
    ).encode()
    records = io.StringIO()
    writer = csv.writer(records, lineterminator="\n")
    for name, data in files.items():
        digest = (
            base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
        )
        writer.writerow((name, "sha256=" + digest, len(data)))
    writer.writerow((info + "RECORD", "", ""))
    files[info + "RECORD"] = records.getvalue().encode() + record_suffix
    with zipfile.ZipFile(path, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for directory in directories:
            archive.writestr(directory + "/", b"")
        for name, data in files.items():
            archive.writestr(name, data)
    return path


class ResolvedWheelAdmission(unittest.TestCase):
    def test_zip_directory_and_decoding_caps(self):
        # Use ordinary ZIPs and raw DEFLATE streams, not malformed wheel artifacts.
        root = fixture.fixtures.ROOT
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                """
import io, sys, zipfile, zlib
sys.path.insert(0, sys.argv[1])
from rflow.prepare import _decode_wheel_member, _read_resolved_zip

def refuse(operation, expected):
    try:
        operation()
    except ValueError as error:
        assert str(error) == expected, str(error)
    else:
        raise AssertionError(expected)

buffer = io.BytesIO()
with zipfile.ZipFile(buffer, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
    archive.writestr('package/', b'')
    archive.writestr('package/resource', b'data')
raw = buffer.getvalue()
assert _read_resolved_zip(raw, 2, 4) == ({'package/resource': b'data'}, ['package'], 0, 0)
refuse(lambda: _read_resolved_zip(raw, 1, 4), 'PREPARED_PROJECT_LIMIT')
refuse(lambda: _read_resolved_zip(raw, 2, 3), 'PREPARED_PROJECT_LIMIT')
refuse(lambda: _read_resolved_zip(raw[:-1], 2, 4), 'INVALID_PREPARED_WHEEL')
# Change only the local timestamp; the central metadata is now inconsistent.
different_time = raw[:10] + bytes([raw[10] ^ 1]) + raw[11:]
refuse(lambda: _read_resolved_zip(different_time, 2, 4), 'INVALID_PREPARED_WHEEL')

data = b'data' * 256
crc = zlib.crc32(data)
compressor = zlib.compressobj(wbits=-zlib.MAX_WBITS)
encoded = compressor.compress(data) + compressor.flush()
def decode(raw, size, remaining):
    return _decode_wheel_member(raw, zipfile.ZIP_DEFLATED, size, crc, remaining)

assert decode(encoded, len(data), len(data)) == data
refuse(lambda: decode(encoded, len(data) - 1, len(data) - 1), 'PREPARED_PROJECT_LIMIT')
refuse(lambda: decode(encoded, len(data) - 1, len(data)), 'INVALID_PREPARED_WHEEL')
refuse(lambda: decode(encoded[:-1], len(data), len(data)), 'INVALID_PREPARED_WHEEL')
refuse(lambda: decode(encoded + b'!', len(data), len(data)), 'INVALID_PREPARED_WHEEL')
""",
                str(root / "python"),
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


# Its oracle is not elapsed time: each prepared workspace
# binds the candidate with only the wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class PreparedProjects(unittest.TestCase):
    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_PREPARED_PROJECT_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(fixture.fixtures.ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_PREPARED_PROJECT_RECOVERY",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")

    @classmethod
    def setUpClass(cls):
        fixture.SecretWorker.setUpClass.__func__(cls)
        root = fixture.fixtures.ROOT
        built = subprocess.run(
            [
                "cargo",
                "build",
                "--locked",
                "--offline",
                "-p",
                "flow-runtime",
                "--example",
                "gated_command",
            ],
            cwd=root,
            env=dict(os.environ),
            capture_output=True,
            text=True,
        )
        if built.returncode:
            raise AssertionError(built.stderr)
        cls.gate = (
            root
            / os.environ.get("CARGO_TARGET_DIR", "target")
            / "debug/examples/gated_command"
        )

    call = fixture.SecretWorker.call
    assert_not_persisted = fixture.SecretWorker.assert_not_persisted

    def setUp(self):
        fixture.SecretWorker.setUp(self)
        self.source.unlink()
        from test_environment_store import content_id

        profile = json.loads(Path(self.profile).read_text())
        profile.pop("profile_id")
        profile["limits"]["source_bytes"] = "131072"
        if is_wall_clock_incidental(self):
            profile["limits"].update(WALL_CLOCK_LIMITS)
        # A deadline-subject test may raise the lifetimes outside its subject.
        profile["limits"].update(getattr(self, "raised_limits", {}))
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "prepared-profile.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / "prepared-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        self.authorized = True
        self.project = self.root / "project"
        self.project.mkdir()
        self.entry = self.project / "entry.py"
        self.tasks = self.project / "tasks.py"
        self.entry.write_text(
            "from rflow import DAG, secret_ref\nfrom tasks import produce\nwith DAG('prepared') as workflow:\n    produce(secret_ref('credential', 'account-a'))\n"
        )
        self.tasks.write_text(
            "from rflow import task\nfrom prepared_records import total\n@task\ndef produce(credential):\n    assert credential.reveal_text()\n    return total('10,20,12')\n"
        )
        self.wheel = self.project / "prepared_records-1.0-py3-none-any.whl"
        write_fixture_wheel(
            self.wheel,
            {
                "prepared_records.py": b"def total(text):\n    return sum(int(value) for value in text.split(','))\n",
            },
        )

    def argv(self, operation="run", intent=None, trust=True, interpreter=None):
        arguments = fixture.SecretWorker.argv(
            self, operation, intent, trust, interpreter
        )
        if operation != "inspect" and self.authorized:
            arguments.append("--prepared-project")
        if operation == "run":
            arguments.append("--trusted-python-results")
        return arguments

    def prepare(
        self,
        *,
        expected=None,
        include_dependency=True,
        native_extensions=False,
        resolved=False,
        extra_wheels=(),
    ):
        root = fixture.fixtures.ROOT
        digest = (
            expected or hashlib.sha256(self.wheel.read_bytes()).hexdigest()
            if include_dependency
            else ""
        )
        modules = [
            argument
            for name, path in getattr(self, "module_inputs", [("tasks", self.tasks)])
            for argument in ("--module", name, str(path))
        ]
        return subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('rflow.prepare',run_name='__main__')",
                str(root / "python"),
                "--entry",
                str(self.entry),
                *modules,
                *(["--native-extensions"] if native_extensions else []),
                *(["--resolved-wheels", "--uv", "/nonexistent/uv"] if resolved else []),
                *(
                    ["--dependency-wheel", str(self.wheel), digest]
                    if include_dependency
                    else []
                ),
                *(
                    argument
                    for wheel in extra_wheels
                    for argument in (
                        "--dependency-wheel",
                        str(wheel),
                        hashlib.sha256(wheel.read_bytes()).hexdigest(),
                    )
                ),
                "--out",
                str(self.source),
            ],
            capture_output=True,
            text=True,
            env={"PATH": "/nonexistent"} if resolved else None,
        )

    def test_direct_resolved_wheels_match_uv_and_run_from_retained_bytes(self):
        self.wheel.unlink()
        write_fixture_wheel(
            self.wheel,
            {"prepared_records.py": b"from prepared_numbers import total\n"},
            metadata=(
                b"Metadata-Version: 2.1\nName: prepared-records\nVersion: 1.0\n"
                b"Requires-Dist: prepared-numbers (==1.0)\n"
            ),
        )
        numbers = write_fixture_wheel(
            self.project / "prepared_numbers-1.0-py3-none-any.whl",
            {
                "prepared_numbers-1.0.data/purelib/prepared_numbers.py": b"from importlib.metadata import version\ndef total(text):\n"
                b"    assert version('prepared-numbers') == '1.0'\n"
                b"    return sum(map(int, text.split(',')))\n"
            },
            directories=("prepared_numbers-1.0.data/purelib",),
        )
        via_uv = self.prepare(extra_wheels=[numbers])
        self.assertEqual(via_uv.returncode, 0, via_uv.stderr)
        expected = self.source.read_bytes()
        self.source.unlink()
        direct = self.prepare(resolved=True, extra_wheels=[numbers])
        self.assertEqual(direct.returncode, 0, direct.stderr)
        self.assertEqual(self.source.read_bytes(), expected)
        shutil.rmtree(self.project)
        self.environment["PATH"] = "/nonexistent"
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        value = json.loads(run.stdout)["data"]["workflow"]["tasks"]["produce"][
            "outputs"
        ]["result"]
        self.assertEqual(
            value["result"]["payload"]["value"], {"tag": "int", "decimal": "42"}
        )

    def test_direct_resolved_wheel_invalid_inputs_publish_nothing(self):
        for case, files, options, expected in (
            (
                "tag",
                {"valid.py": b""},
                {"tag": "py2-none-any"},
                "UNSUPPORTED_PREPARED_WHEEL_TAG",
            ),
            (
                "metadata",
                {"valid.py": b""},
                {"metadata": b"Metadata-Version: 2.1\nName: wrong\nVersion: 1.0\n"},
                "INVALID_PREPARED_WHEEL_METADATA",
            ),
            (
                "record",
                {"valid.py": b""},
                {"record_suffix": b"unlisted.py,,\n"},
                "INVALID_PREPARED_WHEEL_RECORD",
            ),
            ("module", {"tasks.py": b""}, {}, "PREPARED_MODULE_COLLISION"),
            ("path", {"../outside.txt": b""}, {}, "INVALID_PREPARED_WHEEL"),
            ("hook", {"setup.pth": b""}, {}, "UNSUPPORTED_PREPARED_DEPENDENCY_FILE"),
            (
                "script",
                {"example-1.0.data/scripts/command": b""},
                {},
                "UNSUPPORTED_PREPARED_WHEEL_LAYOUT",
            ),
            (
                "size",
                {"too_large.bin": b"0" * (1024 * 1024)},
                {},
                "PREPARED_PROJECT_LIMIT",
            ),
        ):
            with self.subTest(case=case):
                folder = self.project / case
                folder.mkdir()
                tag = options.get("tag", "py3-none-any")
                invalid = write_fixture_wheel(
                    folder / f"example-1.0-{tag}.whl", files, **options
                )
                result = self.prepare(resolved=True, extra_wheels=[invalid])
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(expected, result.stderr)
                self.assertFalse(self.source.exists())
        duplicate = write_fixture_wheel(
            self.project / "Prepared_Records-2.0-py3-none-any.whl", {"valid.py": b""}
        )
        result = self.prepare(resolved=True, extra_wheels=[duplicate])
        self.assertIn("PREPARED_DISTRIBUTION_COLLISION", result.stderr)
        self.assertFalse(self.source.exists())
        result = self.prepare(resolved=True, expected="0" * 64)
        self.assertIn("PREPARED_WHEEL_MISMATCH", result.stderr)
        self.assertFalse(self.source.exists())

    def test_direct_wheel_refuses_wrappers_without_changing_uv_role(self):
        wheel = write_fixture_wheel(
            self.project / "tool_example-1.0-py3-none-any.whl",
            {
                "tool_example.py": b"def main(): return 0\n",
                "tool_example-1.0.dist-info/entry_points.txt": (
                    b"[console_scripts]\nexample-tool = tool_example:main\n"
                ),
            },
        )
        direct = self.prepare(resolved=True, extra_wheels=[wheel])
        self.assertNotEqual(direct.returncode, 0)
        self.assertIn("UNSUPPORTED_PREPARED_WHEEL_WRAPPERS", direct.stderr)
        self.assertFalse(self.source.exists())
        legacy = self.prepare(extra_wheels=[wheel])
        self.assertEqual(legacy.returncode, 0, legacy.stderr)
        manifest = json.loads(self.source.read_text().splitlines()[1][2:])
        self.assertIn(
            "bin/example-tool", {item["path"] for item in manifest["resources"]}
        )

    def test_direct_wheel_refuses_file_directory_role_conflicts(self):
        for payload, expected in (
            ({"folder": b"data", "folder/resource": b"data"}, "INVALID_PREPARED_WHEEL"),
            (
                {
                    "folder": b"data",
                    "conflict-1.0.data/purelib/folder/resource": b"data",
                },
                "PREPARED_WHEEL_PATH_COLLISION",
            ),
        ):
            with self.subTest(expected=expected):
                wheel = write_fixture_wheel(
                    self.project / "conflict-1.0-py3-none-any.whl", payload
                )
                result = self.prepare(resolved=True, extra_wheels=[wheel])
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(
                    result.stderr.splitlines()[-1], f"ValueError: {expected}"
                )
                self.assertFalse(self.source.exists())
                wheel.unlink()

    def test_retained_second_module_and_hashed_dependency_execute_then_passive_replay(
        self,
    ):
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        shutil.rmtree(self.project)
        result = self.call()
        with database(self.workspace / "metadata.sqlite") as connection:
            stages = connection.execute(
                "SELECT kind FROM facts ORDER BY sequence DESC LIMIT 5"
            ).fetchall()
        self.assertEqual(
            result.returncode, 0, result.stdout + result.stderr + repr(stages)
        )
        task = json.loads(result.stdout)["data"]["workflow"]["tasks"]["produce"]
        self.assertEqual(
            task["outputs"]["result"]["result"]["payload"]["value"],
            {"tag": "int", "decimal": "42"},
        )
        self.assert_not_persisted(result)
        with database(self.workspace / "metadata.sqlite") as connection:
            record = json.loads(
                connection.execute("SELECT body FROM runtime_admissions").fetchone()[0]
            )
            self.assertEqual(record["context"]["callable"]["module"], "tasks")
        self.source.unlink()
        self.environment.pop("RUSTFLOW_TEST_CREDENTIAL")
        self.environment["PATH"] = "/nonexistent"
        replay = self.call("inspect")
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(
            json.loads(replay.stdout)["data"], json.loads(result.stdout)["data"]
        )
        replayed_run = self.call()
        self.assertEqual(
            replayed_run.returncode, 0, replayed_run.stdout + replayed_run.stderr
        )
        self.assertEqual(
            json.loads(replayed_run.stdout)["data"], json.loads(result.stdout)["data"]
        )

    def _prepare_yaml_source(self, yaml):
        original = self.project / "workflow.yaml"
        original.write_bytes(yaml)
        return subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                "import runpy,sys;sys.path.insert(0,sys.argv.pop(1));runpy.run_module('rflow.prepare',run_name='__main__')",
                str(fixture.fixtures.ROOT / "python"),
                "--yaml",
                str(original),
                "--module",
                "tasks",
                str(self.tasks),
                "--out",
                str(self.source),
                "--native-executable",
                str(self.flow),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--source-locations",
            ],
            capture_output=True,
            text=True,
        )

    def test_prepared_yaml_task_anchors_execute_and_inspect_without_sources(self):
        self.grants = []
        marker = self.root / "yaml-body-marker"
        self.tasks.write_text(
            "from rflow import task\nfrom pathlib import Path\n"
            "@task\ndef seed(value):\n    Path("
            + repr(str(marker))
            + ").write_text('ran')\n    return value*2\n"
            "@task\ndef finish(value): return value+1\n"
        )
        yaml = (
            "# é original YAML\r\nschema_version: 1\r\ndag_id: yaml_locations\r\n"
            "producers:\r\n"
            "  group/z_finish:\r\n    callable: tasks.finish\r\n"
            "    after: [group/a_seed]\r\n    inputs:\r\n"
            "      value: {task: group/a_seed, output: result}\r\n"
            "  group/a_seed:\r\n    callable: tasks.seed\r\n"
            "    inputs:\r\n      value:\r\n        literal: 21\r\n"
        ).encode("utf-8")
        prepared = self._prepare_yaml_source(yaml)
        self.assertEqual(prepared.returncode, 0, prepared.stdout + prepared.stderr)
        # Compare complete canonical proposals in one real prepared closure and
        # the exact same native-supplied context. Separate closures legitimately
        # have different environment/code identities; do not erase those fields.
        with self.source.open("a") as stream:
            stream.write(
                "\n_yaml_build=build_definition\n"
                "def build_definition(context):\n    yaml_definition=_yaml_build(context)\n"
                "    from rflow import DAG,TaskGroup,task\n    from tasks import seed,finish\n"
                "    seed=task(task_id='a_seed')(seed.__wrapped__)\n"
                "    finish=task(task_id='z_finish')(finish.__wrapped__)\n"
                "    with DAG('yaml_locations') as workflow:\n        with TaskGroup('group'):\n"
                "            first=seed(21)\n            last=finish(first)\n            first >> last\n"
                "    assert yaml_definition == workflow.definition(context)\n"
                "    return yaml_definition\n"
            )
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        self.assertFalse(marker.exists())
        inspected = subprocess.run(
            self.argv("inspect") + ["--source-locations"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        report = json.loads(inspected.stdout)["data"]
        captured = next(
            source
            for source in report["sources"]
            if source["snapshot"]["payload"]["language"] == "yaml"
        )
        self.assertEqual(captured["source_utf8"].encode("utf-8"), yaml)
        self.assertEqual(captured["module_paths"], ["rustflow-source/workflow.yaml"])
        self.assertEqual(
            captured["snapshot"]["payload"]["original_digest"],
            "sha256:" + hashlib.sha256(yaml).hexdigest(),
        )
        entries = report["source_map"]["payload"]["entries"][1:]
        self.assertEqual(len(entries), 2)
        for index, path in enumerate(["group/a_seed", "group/z_finish"]):
            entry = entries[index]
            span = entry["span"]
            self.assertEqual(entry["semantic_pointer"], "/tasks/" + str(index))
            self.assertEqual(span["source_id"], captured["snapshot"]["record_id"])
            start = yaml.index(b"  " + path.encode() + b":") + 2
            self.assertEqual(
                (int(span["byte_start"]), int(span["byte_end"])),
                (start, start + len(path)),
            )
            self.assertEqual(int(span["line"]), yaml[:start].count(b"\n") + 1)
            self.assertEqual(span["column"], "3")
        run = self.call("run", intent="command:r128:" + "e" * 32)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertTrue(marker.exists())
        tasks = json.loads(run.stdout)["data"]["workflow"]["tasks"]
        self.assertEqual(
            tasks["group/z_finish"]["outputs"]["result"]["result"]["payload"]["value"],
            {"tag": "int", "decimal": "43"},
        )
        shutil.rmtree(self.project)
        self.source.unlink()
        with (self.workspace / "owner.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            replay = subprocess.run(
                self.argv("inspect") + ["--source-locations"],
                env={"PATH": "/nonexistent"},
                capture_output=True,
                text=True,
            )
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        self.assertEqual(json.loads(replay.stdout)["data"], report)
        with database(self.workspace / "metadata.sqlite") as connection:
            construction = json.loads(
                connection.execute(
                    "SELECT body FROM constructions ORDER BY last_sequence LIMIT 1"
                ).fetchone()[0]
            )
        self.observations.append(
            dict(
                case=self.id(),
                mode="PREPARED_YAML_TASK_ANCHORS",
                argv=self.argv("inspect") + ["--source-locations"],
                source_free_stdout=replay.stdout,
                source_free_stderr=replay.stderr,
                raw_yaml_hex=yaml.hex(),
                definition=construction["definition"],
                common_native_context_complete_proposal_equality=True,
                profile_sha256=hashlib.sha256(
                    Path(self.profile).read_bytes()
                ).hexdigest(),
                writer_withheld=True,
                compile_body_marker_absent=True,
            )
        )

    def test_bad_prepared_yaml_maps_publish_no_definition_map_or_yaml_capture(self):
        controls = {
            "late_pointer": (
                "mapping['entries'][-1]['semantic_pointer']='/tasks/99'",
                "SOURCE_POINTER_NOT_FOUND",
            ),
            "wrong_line": (
                "mapping['entries'][-1]['span']['line']='1'",
                "SOURCE_LOCATION_MISMATCH",
            ),
            "foreign": (
                "mapping['source_snapshot_ids'][-1]='source_snapshot:sha256:'+'f'*64; mapping['entries'][-1]['span']['source_id']=mapping['source_snapshot_ids'][-1]",
                "SOURCE_BINDING_MISMATCH",
            ),
        }
        for index, (name, (mutation, expected)) in enumerate(controls.items()):
            with self.subTest(control=name):
                if index:
                    self.setUp()
                self.grants = []
                self.tasks.write_text(
                    "import __main__ as controller\noriginal=controller.prepare_candidate\n"
                    "def altered(channel,candidate,slot):\n    mapping=candidate['source_map']\n    "
                    + mutation
                    + "\n    return original(channel,candidate,slot)\n"
                    "controller.prepare_candidate=altered\nfrom rflow import task\n"
                    "@task\ndef value(): raise RuntimeError('body')\n"
                )
                prepared = self._prepare_yaml_source(
                    b"# \xc3\xa9\r\nschema_version: 1\r\ndag_id: bad_yaml\r\nproducers:\r\n  value: {callable: tasks.value}\r\n"
                )
                self.assertEqual(
                    prepared.returncode, 0, prepared.stdout + prepared.stderr
                )
                result = self.call("compile")
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(
                    json.loads(result.stdout)["error"]["code"], expected, result.stdout
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain='source_snapshot'"
                        ).fetchone()[0],
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain IN ('definition','source_map')"
                        ).fetchone()[0],
                        0,
                    )

    def test_precise_prepared_yaml_native_cycle_uses_known_yaml_labels(self):
        self.grants = []
        self.tasks.write_text(
            "from rflow import task\n@task\ndef value(input): raise RuntimeError('body')\n"
        )
        prepared = self._prepare_yaml_source(
            b"schema_version: 1\r\ndag_id: yaml_cycle\r\nproducers:\r\n"
            b"  a: {callable: tasks.value, inputs: {input: {task: b, output: result}}}\r\n"
            b"  b: {callable: tasks.value, inputs: {input: {task: a, output: result}}}\r\n"
        )
        self.assertEqual(prepared.returncode, 0, prepared.stdout + prepared.stderr)
        result = self.call("compile")
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        error = json.loads(result.stdout)["error"]
        self.assertEqual(error["code"], "GRAPH_CYCLE")
        self.assertEqual(len(error["source_spans"]), 2)
        for span in error["source_spans"]:
            self.assertEqual(
                span["source_origin"]["module_paths"], ["rustflow-source/workflow.yaml"]
            )
        self.source.unlink()
        replay = subprocess.run(
            self.argv("inspect") + ["--source-locations"],
            env={"PATH": "/nonexistent"},
            capture_output=True,
            text=True,
        )
        self.assertEqual(replay.returncode, 0, replay.stdout + replay.stderr)
        report = json.loads(replay.stdout)["data"]
        self.assertEqual(report["diagnostic"]["code"], error["code"])
        self.assertEqual(report["diagnostic"]["source_spans"], error["source_spans"])
        self.assertEqual(
            report["sources"][1]["snapshot"]["payload"]["language"], "yaml"
        )

    def test_ungranted_prepared_closure_refuses_before_construction(self):
        self.assertEqual(self.prepare().returncode, 0)
        self.authorized = False
        result = self.call()
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"],
            "PREPARED_PROJECT_NOT_AUTHORIZED",
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM launches").fetchone()[0], 0
            )

    # Proves call-site locations and source-free inspection, not elapsed
    # time: its three-task run binds the raised wall-clock lifetimes.
    @wall_clock_incidental
    def test_precise_module_calls_compile_run_and_source_free_public_inspection(self):
        self.grants = []
        self.entry.write_text("from workflow import workflow\n")
        workflow = self.project / "workflow.py"
        package = self.project / "pkg"
        package.mkdir()
        initializer = package / "__init__.py"
        workflow.write_text(
            "from rflow import DAG, TaskGroup\nfrom pkg import build\nfrom ops import build_other\nwith DAG('locations') as workflow:\n    with TaskGroup('outer'):\n        build()\n        build_other()\n"
        )
        module_text = (
            "from rflow import TaskGroup\r\nfrom ops import produce\r\n"
            "def build():\r\n    with TaskGroup('inner'):\r\n"
            "        label='é'; produce(7)\r\n"
            "        produce(\r\n            8\r\n        )\r\n"
        )
        initializer.write_bytes(module_text.encode("utf-8"))
        ops_text = (
            "from rflow import task\n@task\ndef produce(value):\n"
            "    from pathlib import Path\n    Path("
            + repr(str(self.marker))
            + ").write_text('body ran')\n"
            "    return value\ndef build_other():\n    produce(9)\n"
        )
        self.tasks.write_text(ops_text)
        self.module_inputs = [
            ("ops", self.tasks),
            ("workflow", workflow),
            ("pkg", initializer),
        ]
        prepared = self.prepare(include_dependency=False)
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        captured_project = self.source.read_bytes()
        compiled = self.call("compile", intent="command:r128:" + "c" * 32)
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        self.assertFalse(
            self.marker.exists(), "graph construction executed a task body"
        )

        def inspect(intent):
            argv = self.argv("inspect", intent=intent) + ["--source-locations"]
            result = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                env={"PATH": "/nonexistent"},
            )
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=result.returncode,
                    stdout=result.stdout,
                    stderr=result.stderr,
                )
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return json.loads(result.stdout)["data"]

        locations = inspect("command:r128:" + "c" * 32)
        mapping = locations["source_map"]["payload"]
        self.assertEqual(len(mapping["source_snapshot_ids"]), 3)
        self.assertEqual(
            mapping["source_snapshot_ids"][0], locations["root_source_snapshot_id"]
        )
        by_path = {
            path: source
            for source in locations["sources"]
            for path in source["module_paths"]
        }
        for path, text, lexemes in [
            (
                "pkg/__init__.py",
                module_text,
                ["produce(7)", "produce(\r\n            8\r\n        )"],
            ),
            ("ops.py", ops_text, ["produce(9)"]),
        ]:
            source = by_path[path]
            self.assertEqual(source["source_utf8"], text)
            raw = text.encode("utf-8")
            self.assertEqual(
                source["snapshot"]["payload"]["original_digest"],
                "sha256:" + hashlib.sha256(raw).hexdigest(),
            )
            spans = [
                entry["span"]
                for entry in mapping["entries"]
                if entry["semantic_pointer"].startswith("/tasks/")
                and entry["span"]["source_id"] == source["snapshot"]["record_id"]
            ]
            self.assertEqual(len(spans), len(lexemes))
            self.assertEqual(
                {
                    raw[int(span["byte_start"]) : int(span["byte_end"])].decode("utf-8")
                    for span in spans
                },
                set(lexemes),
            )
            for span in spans:
                prefix = (
                    raw[: int(span["byte_start"])].decode("utf-8").replace("\r\n", "\n")
                )
                self.assertEqual(
                    (span["line"], span["column"]),
                    (
                        str(prefix.count("\n") + 1),
                        str(len(prefix.rsplit("\n", 1)[-1]) + 1),
                    ),
                )
        run = self.call()
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(json.loads(run.stdout)["outcomes"]["execution"], "SUCCEEDED")
        values = [
            task["outputs"]["result"]["result"]["payload"]["value"]["decimal"]
            for task in json.loads(run.stdout)["data"]["workflow"]["tasks"].values()
        ]
        self.assertEqual(sorted(values), ["7", "8", "9"])
        self.assertTrue(self.marker.exists())
        shutil.rmtree(self.project)
        self.source.unlink()
        self.environment.clear()

        def durable_files():
            return {
                str(path.relative_to(self.workspace)): (
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                    path.stat().st_mtime_ns,
                )
                for path in self.workspace.rglob("*")
                if path.is_file() and not path.name.endswith("-shm")
            }

        with (self.workspace / "owner.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # A first passive SQLite read may initialize an empty WAL/SHM index.
            # Stabilize that existing coordination behavior before comparing
            # exact durable bytes/mtimes under the withheld writer.
            self.assertEqual(inspect("command:r128:" + "c" * 32), locations)
            before = durable_files()
            self.assertEqual(inspect("command:r128:" + "c" * 32), locations)
            self.assertEqual(durable_files(), before)
        self.observations.append(
            dict(
                case=self.id(),
                retained_locations=locations,
                prepared_source_utf8=captured_project.decode("utf-8"),
                prepared_source_sha256=hashlib.sha256(captured_project).hexdigest(),
                profile=json.loads(self.profile.read_bytes()),
                source_removed=True,
                writer_withheld=True,
                durable_files_unchanged=True,
            )
        )

    def test_root_geometry_changes_do_not_enter_semantic_task_fields(self):
        self.grants = []
        self.entry.write_text(
            "from rflow import DAG\nfrom tasks import produce\nwith DAG('same') as workflow:\n    produce()\n"
        )
        self.tasks.write_text(
            "from rflow import task\n@task\ndef produce():\n    return 7\n"
        )
        definitions, maps = [], []
        for digit, prefix in [("c", ""), ("d", "# shifted root geometry only\n")]:
            if self.source.exists():
                self.source.unlink()
            if prefix:
                self.entry.write_text(prefix + self.entry.read_text())
            prepared = self.prepare(include_dependency=False)
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            intent = "command:r128:" + digit * 32
            result = self.call("compile", intent=intent)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            argv = self.argv("inspect", intent=intent) + ["--source-locations"]
            inspected = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                env={"PATH": "/nonexistent"},
            )
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            view = json.loads(inspected.stdout)["data"]
            self.assertIn("produce()", view["sources"][0]["source_utf8"])
            definitions.append(view["definition_id"])
            maps.append(view["source_map"])
        self.assertEqual(definitions[0], definitions[1])
        self.assertNotEqual(maps[0]["record_id"], maps[1]["record_id"])
        self.assertNotEqual(
            maps[0]["payload"]["entries"][0]["span"]["byte_end"],
            maps[1]["payload"]["entries"][0]["span"]["byte_end"],
        )

    def test_worker_map_claims_are_native_validated_before_module_publication(self):
        controls = {
            "late_pointer": (
                "mapping['entries'][-1]['semantic_pointer'] = '/tasks/99999'",
                "SOURCE_POINTER_NOT_FOUND",
            ),
            "late_range": (
                "mapping['entries'][-1]['span']['byte_end'] = '99999999'",
                "INVALID_SOURCE_SPAN",
            ),
            "utf8_middle": (
                "mapping['entries'][-1]['span']['byte_start'] = '3'",
                "INVALID_SOURCE_SPAN",
            ),
            "line_column": (
                "mapping['entries'][-1]['span']['column'] = '999'",
                "SOURCE_LOCATION_MISMATCH",
            ),
            "duplicate_id": (
                "mapping['source_snapshot_ids'].append(mapping['source_snapshot_ids'][-1])",
                "INVALID_SOURCE_REFERENCE",
            ),
            "unlisted_span": (
                "mapping['entries'][-1]['span']['source_id'] = 'source_snapshot:sha256:' + 'f' * 64",
                "INVALID_SOURCE_REFERENCE",
            ),
            "foreign_member": (
                "mapping['source_snapshot_ids'].append('source_snapshot:sha256:' + 'f' * 64); mapping['entries'][-1]['span']['source_id'] = mapping['source_snapshot_ids'][-1]",
                "SOURCE_BINDING_MISMATCH",
            ),
            "root_mismatch": (
                "mapping['source_snapshot_ids'].reverse()",
                "SOURCE_BINDING_MISMATCH",
            ),
            "late_nested": (
                "mapping['entries'].append({'semantic_pointer': '/tasks/0', 'span': None})",
                "INVALID_RECORD",
            ),
        }
        for name, (mutation, expected) in controls.items():
            with self.subTest(name=name):
                if name != "late_pointer":
                    self.setUp()
                self.grants = []
                self.tasks.write_text(
                    "# é\nfrom rflow import DAG,task\n@task\ndef produce():\n    raise RuntimeError('body must not run')\nwith DAG('claims') as workflow:\n    produce()\n"
                )
                self.entry.write_text(
                    "import __main__ as controller\noriginal = controller.prepare_candidate\n"
                    "def altered(channel, candidate, slot):\n    mapping = candidate['source_map']\n    "
                    + mutation
                    + "\n    return original(channel, candidate, slot)\n"
                    "controller.prepare_candidate = altered\nfrom tasks import workflow\n"
                )
                prepared = self.prepare(include_dependency=False)
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                result = self.call("compile")
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(
                    json.loads(result.stdout)["error"]["code"], expected, result.stdout
                )
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain='source_snapshot'"
                        ).fetchone()[0],
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain IN ('definition','source_map')"
                        ).fetchone()[0],
                        0,
                    )
                self.observations.append(
                    dict(
                        case=self.id(),
                        control=name,
                        stdout=result.stdout,
                        stderr=result.stderr,
                        no_module_publication=True,
                    )
                )

    def test_identical_module_bytes_have_one_snapshot_and_captured_alias_labels(self):
        self.grants = []
        self.entry.write_text(
            "from rflow import DAG\nimport one, two\nwith DAG('aliases') as workflow:\n    one.build()\n    two.build()\n"
        )
        self.tasks.write_text(
            "from rflow import task\n@task\ndef value():\n    raise RuntimeError('body')\ndef build():\n    value()\n"
        )
        self.module_inputs = [("one", self.tasks), ("two", self.tasks)]
        prepared = self.prepare(include_dependency=False)
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        inspected = subprocess.run(
            self.argv("inspect") + ["--source-locations"],
            capture_output=True,
            text=True,
            env={"PATH": "/nonexistent"},
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        report = json.loads(inspected.stdout)["data"]
        self.assertEqual(len(report["source_map"]["payload"]["source_snapshot_ids"]), 2)
        self.assertEqual(len(report["sources"]), 2)
        self.assertEqual(report["sources"][1]["module_paths"], ["one.py", "two.py"])

    def test_unadmitted_and_dynamic_module_geometry_remain_honest_coarse(self):
        for variant in ("work_bound", "dynamic"):
            with self.subTest(variant=variant):
                if variant == "dynamic":
                    self.setUp()
                self.grants = []
                self.entry.write_text("from tasks import workflow\n")
                text = "from rflow import DAG,task\n@task\ndef value():raise RuntimeError('body')\nwith DAG('coarse') as workflow:\n    "
                text += "value()\n" if variant == "work_bound" else "exec('value()')\n"
                if variant == "work_bound":
                    text += "#" + "p" * 26000 + "\n"
                self.tasks.write_text(text)
                self.assertEqual(self.prepare(include_dependency=False).returncode, 0)
                result = self.call("compile")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                inspected = subprocess.run(
                    self.argv("inspect") + ["--source-locations"],
                    capture_output=True,
                    text=True,
                    env={"PATH": "/nonexistent"},
                )
                self.assertEqual(
                    inspected.returncode, 0, inspected.stdout + inspected.stderr
                )
                mapping = json.loads(inspected.stdout)["data"]["source_map"]["payload"]
                self.assertEqual(len(mapping["source_snapshot_ids"]), 1)
                self.assertEqual(
                    [entry["semantic_pointer"] for entry in mapping["entries"]], [""]
                )

    def test_prepared_duplicate_and_cycle_errors_do_not_mislabel_module_offsets_as_root(
        self,
    ):
        for variant, expected in [
            ("duplicate", "INVALID_AUTHORING_DEFINITION"),
            ("cycle", "GRAPH_CYCLE"),
        ]:
            with self.subTest(variant=variant):
                if variant == "cycle":
                    self.setUp()
                self.grants = []
                decorator = (
                    "@task(task_id='same')" if variant == "duplicate" else "@task"
                )
                self.tasks.write_text(
                    "from rflow import task\n"
                    + decorator
                    + "\ndef value():raise RuntimeError('body')\ndef build():return value()\n"
                )
                self.module_inputs = [("one", self.tasks), ("two", self.tasks)]
                self.entry.write_text(
                    "from rflow import DAG\nimport one,two\nwith DAG('errors') as workflow:\n    a=one.build()\n    b=two.build()\n"
                    + ("    a >> b\n    b >> a\n" if variant == "cycle" else "")
                )
                self.assertEqual(self.prepare(include_dependency=False).returncode, 0)
                result = self.call("compile")
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                error = json.loads(result.stdout)["error"]
                self.assertEqual(error["code"], expected)
                if variant == "cycle":
                    self.assertEqual(
                        [span["role"] for span in error["source_spans"]],
                        ["ERROR", "RELATED_TASK"],
                    )
                    for span in error["source_spans"]:
                        self.assertEqual(
                            span["source_origin"]["module_paths"], ["one.py", "two.py"]
                        )
                else:
                    spans = error["source_spans"]
                    self.assertEqual(len(spans), 2)
                    for span in spans:
                        self.assertEqual(
                            span["source_origin"]["module_paths"], ["one.py", "two.py"]
                        )
                        self.assertEqual(
                            self.tasks.read_bytes()[
                                span["start_byte"] : span["end_byte"]
                            ],
                            b"value()",
                        )

                    self.assertEqual(
                        spans[0]["source_origin"], spans[1]["source_origin"]
                    )
                    shutil.rmtree(self.project)
                    self.source.unlink()
                    inspected = subprocess.run(
                        self.argv("inspect") + ["--source-locations"],
                        capture_output=True,
                        text=True,
                        env={"PATH": "/nonexistent"},
                    )
                    self.assertEqual(
                        inspected.returncode, 0, inspected.stdout + inspected.stderr
                    )
                    sources = json.loads(inspected.stdout)["data"]["sources"]
                    self.assertEqual(len(sources), 2)
                    self.assertEqual(sources[1]["module_paths"], ["one.py", "two.py"])

    def duplicate_modules(
        self,
        operation="compile",
        *,
        same_module=False,
        cycle=False,
        self_cycle=False,
        third_cycle=False,
    ):
        from jsonschema import Draft202012Validator

        self.grants = []
        package = self.project / "pkg"
        package.mkdir()
        first = package / "__init__.py"
        first_text = (
            "from rflow import task\r\n"
            "@task(task_id='g/same')\r\n"
            "def value(n):\r\n"
            f"    from pathlib import Path; Path({str(self.marker)!r}).write_text('BODY')\r\n"
            "def build():\r\n    label='é'; value(\r\n        1\r\n    )\r\n"
        )
        second_text = "from pkg import value\r\ndef build():\r\n    label='é'; value(\r\n        2\r\n    )\r\n"
        if cycle:
            first_text = first_text.replace("@task(task_id='g/same')", "@task").replace(
                "label='é'; value(", "label='é'; return value("
            )
            second_text = (
                second_text.replace("def build():", "def build(n=2):")
                .replace("label='é'; value(", "label='é'; return value(")
                .replace("        2\r\n", "        n\r\n")
            )
        if same_module:
            first_text += (
                "def again():\r\n    " + ("return " if cycle else "") + "value(2)\r\n"
            )
        if third_cycle:
            first_text += "def last():\r\n    return value(3)\r\n"
        first.write_bytes(first_text.encode())
        self.tasks.write_bytes(second_text.encode())
        self.module_inputs = [("pkg", first), ("ops", self.tasks)]
        if cycle:
            self.entry.write_text(
                "from rflow import DAG, TaskGroup\nimport pkg,ops\nwith DAG('cycles') as workflow:\n    with TaskGroup('nested'):\n        a=pkg.build()\n"
                + (
                    "        a >> a\n"
                    if self_cycle
                    else "        b="
                    + ("pkg.again()" if same_module else "ops.build(a)")
                    + (
                        "\n        c=pkg.last()\n        a >> b\n        b >> c\n        c >> a\n"
                        if third_cycle
                        else "\n        a >> b\n        b >> a\n"
                    )
                )
            )
        else:
            self.entry.write_text(
                "from rflow import DAG\nimport pkg,ops\nwith DAG('duplicates') as workflow:\n    pkg.build()\n"
                + ("    pkg.again()\n" if same_module else "    ops.build()\n")
            )
        self.assertEqual(self.prepare(include_dependency=False).returncode, 0)
        argv = self.argv(operation)
        result = self.call(operation)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        envelope = json.loads(result.stdout)
        Draft202012Validator(
            json.loads(
                (
                    fixture.fixtures.ROOT / "schemas/command-result.schema.json"
                ).read_text()
            )
        ).validate(envelope)
        error = envelope["error"]
        self.assertEqual(
            error["code"], "GRAPH_CYCLE" if cycle else "INVALID_AUTHORING_DEFINITION"
        )
        if cycle:
            paths = error["details"]["cycle_paths"]
            self.assertEqual(paths[0], paths[-1])
            self.assertEqual(error["details"]["task_path"], paths[0])
            self.assertEqual(len(paths), 2 if self_cycle else 4 if third_cycle else 3)
            self.assertTrue(all(path.startswith("nested/") for path in paths))
            if not self_cycle:
                self.assertEqual(error["details"]["related_task_path"], paths[1])
                self.assertNotEqual(paths[0], paths[1])
        else:
            self.assertEqual(error["details"]["task_path"], "g/same")
        self.assertEqual(error["details"]["source_path"], str(self.source))
        self.assertFalse(self.marker.exists())
        spans = error["source_spans"]
        self.assertEqual(
            [span["role"] for span in spans],
            ["ERROR"]
            if self_cycle
            else ["ERROR", "RELATED_TASK"]
            if cycle
            else ["ERROR", "FIRST_DEFINITION"],
        )
        expected_origins = (
            []
            if cycle
            else [
                (
                    spans[0],
                    "pkg/__init__.py" if same_module else "ops.py",
                    first_text if same_module else second_text,
                    "value(2)" if same_module else "value(\r\n        2\r\n    )",
                ),
                (
                    spans[1],
                    "pkg/__init__.py",
                    first_text,
                    "value(\r\n        1\r\n    )",
                ),
            ]
        )
        if cycle:
            # Native witness order is independent of module lexicographic order.
            expected_origins = []
            texts = {"pkg/__init__.py": first_text, "ops.py": second_text}
            expected_calls = {
                "nested/value": ("pkg/__init__.py", "value(\r\n        1\r\n    )"),
                "nested/value_2": ("pkg/__init__.py", "value(2)")
                if same_module
                else ("ops.py", "value(\r\n        n\r\n    )"),
                "nested/value_3": ("pkg/__init__.py", "value(3)"),
            }
            for span, task_path in zip(spans, error["details"]["cycle_paths"]):
                path, lexeme = expected_calls[task_path]
                self.assertEqual(span["source_origin"]["module_paths"], [path])
                text = texts[path]
                expected_origins.append((span, path, text, lexeme))
        for span, path, text, lexeme in expected_origins:
            raw = text.encode()
            self.assertEqual(
                raw[span["start_byte"] : span["end_byte"]], lexeme.encode()
            )
            prefix = raw[: span["start_byte"]].decode().replace("\r\n", "\n")
            self.assertEqual(
                (span["line"], span["column"]),
                (prefix.count("\n") + 1, len(prefix.rsplit("\n", 1)[-1]) + 1),
            )
            self.assertEqual(span["source_origin"]["module_paths"], [path])
            self.assertEqual(
                span["source_origin"]["source_sha256"],
                "sha256:" + hashlib.sha256(raw).hexdigest(),
            )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('definition','source_map')"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM constructions WHERE state='COMMITTED'"
                ).fetchone()[0],
                0,
            )
            terminal = json.loads(
                connection.execute(
                    "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                ).fetchone()[0]
            )
            self.assertEqual(terminal["diagnostic"]["source_spans"], spans)
            if cycle:
                proof_sequence, proof_raw = connection.execute(
                    "SELECT sequence,canonical_body FROM facts WHERE kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED'"
                ).fetchone()
                proof = json.loads(proof_raw)
                self.assertEqual(
                    terminal["diagnostic_validation"], "NATIVE_CYCLE_EVIDENCE_V1"
                )
                self.assertLess(
                    int(terminal["process_receipt"]["committed_sequence"]),
                    proof_sequence,
                )
                self.assertLess(proof_sequence, int(terminal["committed_sequence"]))
                projection = proof["evidence"]
                self.assertEqual(projection["diagnostic"], terminal["diagnostic"])
                self.assertEqual(
                    projection["tasks"],
                    sorted(expected_calls)[
                        : 1 if self_cycle else 3 if third_cycle else 2
                    ],
                )
                actual_edges = {(paths[i], paths[i + 1]) for i in range(len(paths) - 1)}
                self.assertEqual(
                    {tuple(edge) for edge in projection["edges"]}, actual_edges
                )
            snapshots = connection.execute(
                "SELECT count(*) FROM records WHERE domain='source_snapshot'"
            ).fetchone()[0]
            self.assertEqual(snapshots, 2 if same_module or self_cycle else 3)

        def inspect():
            read_argv = self.argv("inspect") + ["--source-locations"]
            read = subprocess.run(
                read_argv,
                capture_output=True,
                text=True,
                env={"PATH": "/nonexistent"},
            )
            self.assertEqual(read.returncode, 0, read.stdout + read.stderr)
            return json.loads(read.stdout)["data"]

        locations = inspect()
        self.assertNotIn("source_map", locations)
        self.assertNotIn("definition_id", locations)
        for span in spans:
            source = next(
                source
                for source in locations["sources"]
                if source["snapshot"]["record_id"] == span["source_origin"]["source_id"]
            )
            self.assertIsInstance(source["source_utf8"], str)
            self.assertEqual(
                source["module_paths"], span["source_origin"]["module_paths"]
            )
        shutil.rmtree(self.project)
        self.source.unlink()
        self.environment.clear()
        with (self.workspace / "owner.lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(inspect(), locations)
            before = {
                str(path): (
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                    path.stat().st_mtime_ns,
                )
                for path in self.workspace.rglob("*")
                if path.is_file() and not path.name.endswith("-shm")
            }
            replay = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                env={"PATH": "/nonexistent"},
            )
            self.assertEqual(replay.returncode, 2, replay.stdout + replay.stderr)
            self.assertEqual(json.loads(replay.stdout)["error"], error)
            request = dict(
                source=str(self.source),
                workspace=str(self.workspace),
                profile=str(self.profile),
                interpreter=sys.executable,
                command_id="command:r128:" + "b" * 32,
                native_executable=str(self.flow),
                candidate_profile=True,
                trust_project=True,
                prepared_project=True,
            )
            if operation == "run":
                request["trusted_python_results"] = True
            sdk = subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-S",
                    "-c",
                    "import json,sys;sys.path.insert(0,sys.argv[1]);from rflow.client import _invoke;print(json.dumps(_invoke(sys.argv[2],json.loads(sys.argv[3]))))",
                    str(fixture.fixtures.ROOT / "python"),
                    operation,
                    json.dumps(request),
                ],
                capture_output=True,
                text=True,
                env={"PATH": "/nonexistent"},
            )
            self.assertEqual(sdk.returncode, 0, sdk.stdout + sdk.stderr)
            self.assertEqual(json.loads(sdk.stdout)["error"], error)
            self.assertEqual(inspect(), locations)
            after = {
                str(path): (
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                    path.stat().st_mtime_ns,
                )
                for path in self.workspace.rglob("*")
                if path.is_file() and not path.name.endswith("-shm")
            }
            self.assertEqual(before, after)
        self.observations.append(
            dict(
                case=self.id(),
                argv=argv,
                error=error,
                retained_locations=locations,
                source_removed=True,
                writer_withheld=True,
                durable_files_unchanged=True,
            )
        )
        return locations, argv

    def test_duplicate_cross_module_compile_origins_retained_and_source_free(self):
        self.duplicate_modules()

    def test_cycle_cross_module_compile_origins_retained_and_source_free(self):
        self.duplicate_modules(cycle=True)

    def test_cycle_cross_module_run_origins_retained_without_task_admission(self):
        self.duplicate_modules("run", cycle=True)

    def test_cycle_same_module_distinct_calls_deduplicate_retained_bytes(self):
        self.duplicate_modules(cycle=True, same_module=True)

    def test_cycle_self_witness_has_only_error_origin(self):
        self.duplicate_modules(cycle=True, self_cycle=True)

    def test_cycle_three_task_witness_retains_all_interior_members_and_edges(self):
        self.duplicate_modules(cycle=True, third_cycle=True)

    def cycle_candidate(self, mutation=""):
        """Actual prepared candidate IPC, with optional test-only late mutation."""
        self.grants = []
        self.tasks.write_text(
            "# é\nfrom rflow import task\n@task\ndef value():raise RuntimeError('BODY')\ndef build():return value()\n"
        )
        self.module_inputs = [("one", self.tasks), ("two", self.tasks)]
        prefix = ""
        if mutation:
            prefix = (
                "import __main__ as controller\noriginal=controller.prepare_candidate\ndef altered(channel,candidate,slot):\n    "
                + mutation
                + "\n    return original(channel,candidate,slot)\ncontroller.prepare_candidate=altered\n"
            )
        self.entry.write_text(
            prefix
            + "from rflow import DAG\nimport one,two\nwith DAG('cycle') as workflow:\n    a=one.build()\n    b=two.build()\n    a >> b\n    b >> a\n"
        )
        self.assertEqual(self.prepare(include_dependency=False).returncode, 0)

    def test_cycle_invalid_late_candidate_map_never_publishes_origins_or_proof(self):
        controls = {
            "worker_cycle_claim": "controller.reject_authoring(channel,{'binding':candidate['binding']},{'source_id':candidate['source_id'],'environment_id':candidate['environment_id']},'GRAPH_CYCLE',None);raise SystemExit(0)",
            "late_pointer": "candidate['source_map']['entries'][-1]['semantic_pointer']='/tasks/999'",
            "utf8_middle": "candidate['source_map']['entries'][-1]['span']['byte_start']='3'",
            "line": "candidate['source_map']['entries'][-1]['span']['line']='999'",
            "column": "candidate['source_map']['entries'][-1]['span']['column']='999'",
            "range": "candidate['source_map']['entries'][-1]['span']['byte_end']='99999'",
            "foreign": "candidate['source_map']['entries'][-1]['span']['source_id']='source_snapshot:sha256:'+'f'*64",
            "root_first": "candidate['source_map']['source_snapshot_ids'].reverse()",
            "duplicate_id": "candidate['source_map']['source_snapshot_ids'].append(candidate['source_map']['source_snapshot_ids'][-1])",
        }
        for index, (name, mutation) in enumerate(controls.items()):
            with self.subTest(control=name):
                if index:
                    self.setUp()
                self.cycle_candidate(mutation)
                result = self.call("compile")
                error = json.loads(result.stdout)["error"]
                self.assertNotEqual(
                    error["code"], "GRAPH_CYCLE", result.stdout + result.stderr
                )
                self.assertEqual(error["source_spans"], [])
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM facts WHERE kind IN ('SOURCE_COMMAND_REJECTED','SOURCE_CYCLE_DIAGNOSTIC_INSTALLED')"
                        ).fetchone()[0],
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain='source_snapshot'"
                        ).fetchone()[0],
                        1,
                    )

    def test_cycle_unmapped_or_ambiguous_origins_remain_honest_with_proof(self):
        controls = {
            "partial": ("candidate['source_map']['entries'].pop()", "PARTIAL", 1),
            "missing": (
                "candidate['source_map']['entries']=candidate['source_map']['entries'][:1];candidate['source_map']['source_snapshot_ids']=candidate['source_map']['source_snapshot_ids'][:1]",
                "UNAVAILABLE",
                0,
            ),
            "ambiguous": (
                "candidate['source_map']['entries'].extend(candidate['source_map']['entries'][1:])",
                "UNAVAILABLE",
                0,
            ),
        }
        for index, (name, (mutation, status, count)) in enumerate(controls.items()):
            with self.subTest(control=name):
                if index:
                    self.setUp()
                self.cycle_candidate(mutation)
                result = self.call("compile")
                error = json.loads(result.stdout)["error"]
                self.assertEqual(
                    error["code"], "GRAPH_CYCLE", result.stdout + result.stderr
                )
                self.assertEqual(error["details"]["source_location_status"], status)
                self.assertEqual(len(error["source_spans"]), count)
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM facts WHERE kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED'"
                        ).fetchone()[0],
                        1,
                    )

    def test_cycle_optional_evidence_shares_transaction_cap_and_keeps_essential_error(
        self,
    ):
        from test_environment_store import content_id

        self.cycle_candidate()
        profile = json.loads(self.profile.read_text())
        profile.pop("profile_id")
        profile["limits"]["transaction_batch_bytes"] = "32768"
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "limited-proof-profile.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / "limited-proof-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        result = self.call("compile")
        error = json.loads(result.stdout)["error"]
        self.assertEqual(error["code"], "GRAPH_CYCLE", result.stdout + result.stderr)
        self.assertEqual(error["source_spans"], [])
        self.assertEqual(error["cause_codes"], ["DIAGNOSTIC_RESOURCE_LIMIT"])
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('definition','source_map')"
                ).fetchone()[0],
                0,
            )
        shutil.rmtree(self.project)
        self.source.unlink()
        replay = subprocess.run(
            self.argv("compile"),
            capture_output=True,
            text=True,
            env={"PATH": "/nonexistent"},
        )
        self.assertEqual(json.loads(replay.stdout)["error"], error)

    def test_cycle_persistent_trigger_refuses_at_schema_not_writer_gate(self):
        self.cycle_candidate()
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "CREATE TRIGGER lose_cycle_evidence AFTER INSERT ON facts WHEN NEW.kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED' BEGIN DELETE FROM facts WHERE sequence=NEW.sequence; END"
            )
        result = self.call("compile")
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"],
            "UNSUPPORTED_STORE_SCHEMA",
            result.stdout + result.stderr,
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM facts WHERE kind IN ('SOURCE_CYCLE_DIAGNOSTIC_INSTALLED','SOURCE_COMMAND_REJECTED')"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('definition','source_map')"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

    def test_cycle_rehashed_retained_witness_origins_binding_and_downgrade_refuse(self):
        _, argv = self.duplicate_modules(cycle=True, third_cycle=True)
        with database(self.workspace / "metadata.sqlite") as connection:
            terminal_sequence, terminal_raw = connection.execute(
                "SELECT sequence,canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
            ).fetchone()
            proof_sequence, proof_raw = connection.execute(
                "SELECT sequence,canonical_body FROM facts WHERE kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED'"
            ).fetchone()
        controls = (
            "false_self",
            "unknown_member",
            "reverse_interior",
            "geometry_valid_other_call",
            "drop_details",
            "drop_spans",
            "legacy_downgrade",
            "label",
            "digest",
            "range",
            "alias_order",
            "role_order",
            "source_cut",
            "future_evidence",
            "source_binding",
            "pointer",
            "missing_proof",
        )
        for name in controls:
            with self.subTest(control=name):
                terminal, proof = json.loads(terminal_raw), json.loads(proof_raw)
                report = terminal["diagnostic"]
                paths = report["details"]["cycle_paths"]
                if name == "false_self":
                    report["details"]["cycle_paths"] = [paths[0], paths[0]]
                    report["details"].pop("related_task_path")
                    report["source_spans"] = report["source_spans"][:1]
                elif name == "unknown_member":
                    report["details"]["cycle_paths"][2] = "nested/foreign"
                elif name == "reverse_interior":
                    proof["evidence"]["edges"][1].reverse()
                elif name == "geometry_valid_other_call":
                    report["source_spans"][0] = dict(
                        report["source_spans"][1], role="ERROR"
                    )
                elif name == "drop_details":
                    report.pop("details")
                elif name == "drop_spans":
                    report["source_spans"] = []
                elif name == "legacy_downgrade":
                    terminal["diagnostic_validation"] = "NATIVE_AT_REJECTION"
                    report.pop("details")
                    report["source_spans"] = []
                elif name == "label":
                    report["source_spans"][0]["source_origin"]["module_paths"] = [
                        "invented.py"
                    ]
                elif name == "digest":
                    report["source_spans"][0]["source_origin"]["source_sha256"] = (
                        "sha256:" + "f" * 64
                    )
                elif name == "range":
                    report["source_spans"][1]["column"] += 1
                elif name == "alias_order":
                    report["source_spans"][0]["source_origin"]["module_paths"] *= 2
                elif name == "role_order":
                    report["source_spans"].reverse()
                elif name == "source_cut":
                    proof["source_sequence"] = terminal["committed_sequence"]
                elif name == "future_evidence":
                    proof["committed_sequence"] = terminal["committed_sequence"]
                elif name == "source_binding":
                    proof["source_command_id"] = "command:r128:" + "f" * 32
                elif name == "pointer":
                    proof["evidence"]["origins"][0]["semantic_pointer"] = "/tasks/2"
                with database(self.workspace / "metadata.sqlite") as connection:
                    for sequence, value in [
                        (terminal_sequence, terminal),
                        (proof_sequence, proof),
                    ]:
                        raw = json.dumps(
                            value,
                            sort_keys=True,
                            separators=(",", ":"),
                            ensure_ascii=False,
                        ).encode()
                        connection.execute(
                            "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                            (
                                raw,
                                "sha256:" + hashlib.sha256(raw).hexdigest(),
                                sequence,
                            ),
                        )
                    if name == "missing_proof":
                        connection.execute(
                            "UPDATE facts SET kind='UNRECOGNIZED_CYCLE_EVIDENCE' WHERE sequence=?",
                            (proof_sequence,),
                        )
                for arguments in [argv, self.argv("inspect") + ["--source-locations"]]:
                    read = subprocess.run(
                        arguments,
                        capture_output=True,
                        text=True,
                        env={"PATH": "/nonexistent"},
                    )
                    self.assertEqual(
                        json.loads(read.stdout)["error"]["code"],
                        "CORRUPT_STORE",
                        name + read.stdout + read.stderr,
                    )
                with database(self.workspace / "metadata.sqlite") as connection:
                    connection.execute(
                        "UPDATE facts SET kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED' WHERE sequence=?",
                        (proof_sequence,),
                    )

    def test_duplicate_cross_module_run_origins_retained_without_task_admission(self):
        self.duplicate_modules("run")

    def test_duplicate_same_module_distinct_calls_deduplicate_retained_bytes(self):
        self.duplicate_modules(same_module=True)

    def test_duplicate_replay_and_inspection_refuse_corrupt_retained_root_or_module(
        self,
    ):
        self.damaged_rejection_source()

    def test_cycle_retained_source_bytes_missing_truncated_mode_and_symlink_refuse(
        self,
    ):
        self.damaged_rejection_source(cycle=True)

    def damaged_rejection_source(self, *, cycle=False):
        variants = (
            ("root", "module", "missing", "truncated", "mode", "symlink")
            if cycle
            else ("root", "module")
        )
        for variant in variants:
            with self.subTest(variant=variant):
                if variant != "root":
                    self.setUp()
                locations, argv = self.duplicate_modules(cycle=cycle)
                source = locations["sources"][0 if variant == "root" else 1]
                digest = source["snapshot"]["payload"]["original_digest"].removeprefix(
                    "sha256:"
                )
                path = next(self.workspace.rglob(f"source-{digest}.utf8"))
                raw = path.read_bytes()
                if variant == "missing":
                    path.unlink()
                elif variant == "truncated":
                    path.write_bytes(raw[:-1])
                elif variant == "mode":
                    path.chmod(0o666)
                elif variant == "symlink":
                    target = self.root / "foreign-source.utf8"
                    target.write_bytes(raw)
                    path.unlink()
                    path.symlink_to(target)
                else:
                    path.write_bytes(raw[:-1] + b"!")
                for arguments in [argv, self.argv("inspect") + ["--source-locations"]]:
                    read = subprocess.run(
                        arguments,
                        capture_output=True,
                        text=True,
                        env={"PATH": "/nonexistent"},
                    )
                    self.assertNotEqual(read.returncode, 0, read.stdout + read.stderr)
                    response = json.loads(read.stdout)
                    self.assertNotEqual(
                        response["error"]["code"],
                        "GRAPH_CYCLE" if cycle else "INVALID_AUTHORING_DEFINITION",
                    )
                    self.assertEqual(response["error"]["source_spans"], [])

    def test_duplicate_forged_worker_origins_refuse_before_module_or_rejection_publication(
        self,
    ):
        controls = {
            "late_first_line": "diagnostic['first']['line']='999'",
            "utf8_middle": "diagnostic['first']['byte_start']='3'",
            "late_nested": "diagnostic['first']=None",
            "extra": "diagnostic['first']['credential']='not-allowed'",
            "foreign": "diagnostic['first']['source_id']='source_snapshot:sha256:'+'f'*64",
            "wrong_domain": "diagnostic['first']['source_id']='definition:sha256:'+'f'*64",
            "primitive": "diagnostic=7",
            "raw_label": "diagnostic['first']['source_path']='invented.py'",
        }
        for name, mutation in controls.items():
            with self.subTest(name=name):
                if name != "late_first_line":
                    self.setUp()
                self.grants = []
                self.tasks.write_text(
                    "# é\nfrom rflow import task\n@task(task_id='same')\ndef value():raise RuntimeError('no body')\ndef build():value()\n"
                )
                self.module_inputs = [("one", self.tasks), ("two", self.tasks)]
                self.entry.write_text(
                    "import __main__ as controller\noriginal=controller.reject_authoring\n"
                    "def altered(channel, initial, grant, code, diagnostic):\n    "
                    + mutation
                    + "\n    return original(channel, initial, grant, code, diagnostic)\n"
                    "controller.reject_authoring=altered\nfrom rflow import DAG\nimport one,two\nwith DAG('forged') as workflow:\n    one.build()\n    two.build()\n"
                )
                self.assertEqual(self.prepare(include_dependency=False).returncode, 0)
                result = self.call("compile")
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                response = json.loads(result.stdout)
                self.assertNotEqual(
                    response["error"]["code"], "INVALID_AUTHORING_DEFINITION"
                )
                self.assertEqual(response["error"]["source_spans"], [])
                with database(self.workspace / "metadata.sqlite") as connection:
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain='source_snapshot'"
                        ).fetchone()[0],
                        1,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM records WHERE domain IN ('definition','source_map')"
                        ).fetchone()[0],
                        0,
                    )
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
                        ).fetchone()[0],
                        0,
                    )
                self.observations.append(
                    dict(
                        case=self.id(),
                        control=name,
                        stdout=result.stdout,
                        stderr=result.stderr,
                        no_origin_publication=True,
                    )
                )

    def test_duplicate_rehashed_terminal_origins_are_rederived_not_trusted_labels(self):
        self.duplicate_modules()
        with database(self.workspace / "metadata.sqlite") as connection:
            sequence, original = connection.execute(
                "SELECT sequence,canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'"
            ).fetchone()
        for name in (
            "label",
            "digest",
            "late_first_column",
            "role_order",
            "nested_extra",
        ):
            with self.subTest(name=name):
                value = json.loads(original)
                spans = value["diagnostic"]["source_spans"]
                if name == "label":
                    spans[0]["source_origin"]["module_paths"] = ["invented.py"]
                elif name == "digest":
                    spans[1]["source_origin"]["source_sha256"] = "sha256:" + "f" * 64
                elif name == "late_first_column":
                    spans[1]["column"] += 1
                elif name == "role_order":
                    spans.reverse()
                else:
                    spans[1]["source_origin"]["extra"] = True
                raw = json.dumps(
                    value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
                ).encode()
                with database(self.workspace / "metadata.sqlite") as connection:
                    connection.execute(
                        "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                        (raw, "sha256:" + hashlib.sha256(raw).hexdigest(), sequence),
                    )
                read = subprocess.run(
                    self.argv("inspect") + ["--source-locations"],
                    capture_output=True,
                    text=True,
                    env={"PATH": "/nonexistent"},
                )
                self.assertNotEqual(read.returncode, 0, read.stdout + read.stderr)
                self.assertEqual(json.loads(read.stdout)["error"]["source_spans"], [])
                self.observations.append(
                    dict(
                        case=self.id(),
                        control=name,
                        stdout=read.stdout,
                        stderr=read.stderr,
                        rehashed_terminal=True,
                    )
                )
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE facts SET canonical_body=?,body_digest=? WHERE sequence=?",
                (original, "sha256:" + hashlib.sha256(original).hexdigest(), sequence),
            )
        read = subprocess.run(
            self.argv("inspect") + ["--source-locations"],
            capture_output=True,
            text=True,
            env={"PATH": "/nonexistent"},
        )
        self.assertEqual(read.returncode, 0, read.stdout + read.stderr)

    def test_modified_wheel_refuses_preparation_without_output(self):
        result = self.prepare(expected="0" * 64)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("PREPARED_WHEEL_MISMATCH", result.stderr)
        self.assertFalse(self.source.exists())

    def test_changed_retained_dependency_digest_refuses_before_use(self):
        self.assertEqual(self.prepare().returncode, 0)
        self.source.write_text(
            self.source.read_text().replace("return sum", "return max")
        )
        result = self.call()
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "PREPARED_MODULE_MISMATCH"
        )

    def test_preparation_interpreter_mismatch_refuses_before_construction(self):
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        lines = self.source.read_text().splitlines(keepends=True)
        manifest = json.loads(lines[1][2:])
        manifest["python"]["version"][1] += 1
        lines[1] = "# " + json.dumps(manifest) + "\n"
        self.source.write_text("".join(lines))
        result = self.call()
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "PREPARED_INTERPRETER_MISMATCH"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM launches").fetchone()[0], 0
            )

    def test_changed_closure_changes_source_environment_and_implementation_identity(
        self,
    ):
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        first = self.call("compile")
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        self.source = self.root / "reprepared.py"
        self.tasks.write_text(
            "# a separately retained code version\n" + self.tasks.read_text()
        )
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        second = self.call("compile", intent="command:r128:" + "c" * 32)
        self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
        left = json.loads(first.stdout)["data"]["definition_ref"]
        right = json.loads(second.stdout)["data"]["definition_ref"]
        self.assertNotEqual(left["source_id"], right["source_id"])
        self.assertNotEqual(left["environment_id"], right["environment_id"])
        with database(self.workspace / "metadata.sqlite") as connection:
            versions = [
                json.loads(row[0])
                for row in connection.execute(
                    "SELECT body FROM constructions ORDER BY last_sequence"
                )
            ]
        self.assertEqual(len(versions), 2)
        self.assertNotEqual(
            versions[0]["implementation_identity"],
            versions[1]["implementation_identity"],
        )

    def test_missing_wheel_fails_preparation_without_runtime_install(self):
        self.wheel.unlink()
        result = self.prepare(expected="0" * 64)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("FileNotFoundError", result.stderr)
        self.assertFalse(self.source.exists())

    def test_large_retained_module_uses_sealed_source_without_larger_control_frames(
        self,
    ):
        from test_environment_store import content_id

        profile = json.loads(Path(self.profile).read_text())
        profile.pop("profile_id")
        profile["limits"]["source_bytes"] = "131072"
        profile["profile_id"] = content_id("profile", profile)
        self.profile = self.root / "prepared-profile.json"
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / "prepared-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(initialized.returncode, 0, initialized.stderr)
        self.tasks.write_text(
            "DOCUMENTATION = "
            + repr("readable retained module documentation\n" * 700)
            + "\n"
            + self.tasks.read_text()
        )
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        self.assertGreater(self.source.stat().st_size, 16384)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_not_persisted(result)

    def test_archive_manifest_mismatch_refuses_before_entry(self):
        self.assertEqual(self.prepare().returncode, 0)
        lines = self.source.read_text().splitlines(keepends=True)
        manifest = json.loads(lines[1][2:])
        manifest["modules"] = [
            item for item in manifest["modules"] if item["name"] != "prepared_records"
        ]
        lines[1] = "# " + json.dumps(manifest) + "\n"
        self.source.write_text("".join(lines))
        result = self.call()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(
            json.loads(result.stdout)["error"]["code"],
            {"IPC_TRUNCATED", "BUILDER_EXIT_CONFLICT"},
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

    def test_unretained_callable_module_refuses_before_task_admission(self):
        from test_trusted_builder import TrustedBuilder

        self.import_marker = self.root / "construction-import"
        self.task_marker = self.root / "unreached-task"
        self.entry.write_text(
            TrustedBuilder.builder_source(self).replace(
                'module=c["module_name"]', 'module="unretained"'
            )
        )
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        result = self.call("compile")
        self.assertEqual(
            json.loads(result.stdout)["error"]["code"], "BUILDER_BINDING_MISMATCH"
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

    def test_missing_dependency_cannot_fall_back_to_original_project(self):
        tempting = "def total(text):\n    return 999\n"
        (self.root / "prepared_records.py").write_text(tempting)
        (self.project / "prepared_records.py").write_text(tempting)
        self.entry.write_text(
            "from pathlib import Path\nPath("
            + repr(str(self.marker))
            + ').write_text("entry-reached")\n'
            + self.entry.read_text()
        )
        prepared = self.prepare(include_dependency=False)
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        result = self.call()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout)["error"]["code"], "IPC_TRUNCATED")
        self.assertEqual(self.marker.read_text(), "entry-reached")
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute("SELECT count(*) FROM constructions").fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM runtime_admissions"
                ).fetchone()[0],
                0,
            )

    def test_entry_docstring_future_unicode_and_runtime_distribution_metadata(self):
        self.entry.write_text(
            '"""Maintained entry 🐍."""\nfrom __future__ import annotations\nassert __doc__ == "Maintained entry 🐍."\n'
            + self.entry.read_text()
        )
        self.tasks.write_text(
            "from importlib.metadata import version\n"
            + self.tasks.read_text().replace(
                "return total('10,20,12')",
                "return 'ready 🐍 ' + version('prepared-records')",
            )
        )
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        output = json.loads(result.stdout)["data"]["workflow"]["tasks"]["produce"][
            "outputs"
        ]["result"]["result"]["payload"]["value"]
        self.assertEqual(output, {"tag": "text", "value": "ready 🐍 1.0"})

    def test_small_file_output_limit_does_not_limit_prepared_code_archive(self):
        self.tasks.write_text("""from rflow import task, TaskContext
from prepared_records import total
@task(codec='file', max_bytes=16)
def produce(credential, *, context: TaskContext):
    assert credential.reveal_text()
    output = context.output_file()
    with output.open() as stream:
        stream.write(str(total('10,20,12')).encode())
    return output
""")
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        output = json.loads(result.stdout)["data"]["workflow"]["tasks"]["produce"][
            "outputs"
        ]["result"]["result"]["payload"]
        self.assertEqual(output["byte_count"], "2")
        self.assert_not_persisted(result)

    # The builder and task deadlines are the subjects of its deadline modes: those
    # keep the candidate task deadline (which also bounds the builder) and raise
    # only the reader and owner lifetimes, so the subject deadline fires first on
    # a loaded host. Its exit modes raise every wall-clock lifetime.
    @wall_clock_subject
    def test_forced_builder_and_task_exit_release_archive_with_process_lifetime(self):
        for mode in ("builder-exit", "builder-deadline", "task-exit", "task-deadline"):
            with self.subTest(mode=mode):
                self.raised_limits = (
                    {key: value for key, value in WALL_CLOCK_LIMITS.items() if key != "task_deadline_ms"}
                    if mode.endswith("deadline") else WALL_CLOCK_LIMITS
                )
                self.addCleanup(vars(self).pop, "raised_limits", None)
                self.setUp()
                if mode.startswith("builder"):
                    body = (
                        "import os\nos._exit(7)\n"
                        if mode.endswith("exit")
                        else "while True:\n    pass\n"
                    )
                    self.entry.write_text(
                        self.entry.read_text()
                        + "\nfrom pathlib import Path\nPath("
                        + repr(str(self.marker))
                        + ').write_text("builder-reached")\n'
                        + body
                    )
                else:
                    body = (
                        "import os\n    os._exit(7)"
                        if mode.endswith("exit")
                        else "while True:\n        pass"
                    )
                    body = (
                        "from pathlib import Path\n    Path("
                        + repr(str(self.marker))
                        + ').write_text("task-reached")\n    '
                        + body
                    )
                    self.tasks.write_text(
                        self.tasks.read_text().replace("return total('10,20,12')", body)
                    )
                prepared = self.prepare()
                self.assertEqual(prepared.returncode, 0, prepared.stderr)
                shutil.rmtree(self.project)
                before = set(Path("/tmp").glob("rustflow-prepared-*"))
                result = self.call()
                self.assertNotEqual(result.returncode, 0)
                code = json.loads(result.stdout)["error"]["code"]
                self.assertEqual(
                    code,
                    (
                        "BUILDER_DEADLINE"
                        if mode.startswith("builder")
                        else "TASK_DEADLINE"
                    )
                    if mode.endswith("deadline")
                    else "IPC_TRUNCATED",
                )
                self.assertEqual(
                    self.marker.read_text(),
                    "builder-reached" if mode.startswith("builder") else "task-reached",
                )
                self.assertEqual(set(Path("/tmp").glob("rustflow-prepared-*")), before)
                with database(self.workspace / "metadata.sqlite") as connection:
                    admitted = connection.execute(
                        "SELECT count(*) FROM runtime_admissions"
                    ).fetchone()[0]
                    permitted = connection.execute(
                        "SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_PERMITTED'"
                    ).fetchone()[0]
                    self.assertEqual(admitted, 0 if mode.startswith("builder") else 1)
                    self.assertEqual(permitted, 0 if mode.startswith("builder") else 1)
                    launches = [
                        json.loads(row[0])
                        for row in connection.execute("SELECT body FROM launches")
                    ]
                    self.assertEqual(
                        connection.execute(
                            "SELECT count(*) FROM task_completions"
                        ).fetchone()[0],
                        0,
                    )
                self.assertTrue(launches)
                self.assertEqual(len(launches), 1 if mode.startswith("builder") else 2)
                for launch in launches:
                    observed = subprocess.run(
                        [
                            str(self.gate),
                            "observe-death",
                            json.dumps(launch["process"]),
                        ],
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(observed.returncode, 0, observed.stderr)

    def test_established_prepared_library_uses_same_native_path(self):
        # Repack the already hash-installed development dependency as an explicit
        # local witness wheel. No network or package installation occurs in run.
        root = fixture.fixtures.ROOT
        # pathspec 1.1.1 is pinned in uv.lock (docs group): the contributor-tools
        # environment running this suite has it.
        spec = importlib.util.find_spec("pathspec")
        self.assertIsNotNone(spec, "Provision the contributor-tools environment (uv.lock docs group)")
        package = Path(spec.origin).parent
        self.assertEqual(importlib.metadata.version("pathspec"), "1.1.1")
        self.wheel = self.project / "pathspec-1.1.1-py3-none-any.whl"
        files = {
            "pathspec/" + path.relative_to(package).as_posix(): path.read_bytes()
            for path in sorted(package.rglob("*"))
            if path.is_file() and "__pycache__" not in path.parts
        }
        info = "pathspec-1.1.1.dist-info/"
        files[info + "METADATA"] = (
            b"Metadata-Version: 2.1\nName: pathspec\nVersion: 1.1.1\n"
        )
        files[info + "WHEEL"] = (
            b"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
        )
        record = io.StringIO()
        writer = csv.writer(record, lineterminator="\n")
        for name, data in files.items():
            writer.writerow(
                (
                    name,
                    "sha256="
                    + base64.urlsafe_b64encode(hashlib.sha256(data).digest())
                    .decode()
                    .rstrip("="),
                    len(data),
                )
            )
        writer.writerow((info + "RECORD", "", ""))
        files[info + "RECORD"] = record.getvalue().encode()
        with zipfile.ZipFile(self.wheel, "x") as archive:
            for name, data in files.items():
                archive.writestr(name, data)
        self.tasks.write_text("""from rflow import task
from pathspec import PathSpec
from importlib.resources import files
@task
def produce(credential):
    assert credential.reveal_text()
    assert files('pathspec').joinpath('py.typed').is_file()
    return PathSpec.from_lines('gitignore', ['*.py']).match_file('src/main.py')
""")
        # The closure stays explicitly finite. Other process/IPC/output budgets
        # are unchanged from the selected prepared-profile fixture.
        from test_environment_store import content_id

        profile = json.loads(
            (root / "profiles/candidates/prepared-python-linux.json").read_text()
        )
        self.assertEqual(
            profile["profile_id"],
            content_id(
                "profile",
                {key: value for key, value in profile.items() if key != "profile_id"},
            ),
        )
        # Its oracle is the produced value, not elapsed time: like setUp, its
        # workspace binds the candidate with only the wall-clock lifetimes
        # raised, so a loaded host cannot end the run with INVOCATION_DEADLINE.
        if is_wall_clock_incidental(self):
            profile = raise_wall_clock_limits(profile)
        self.profile.write_text(json.dumps(profile))
        self.workspace = self.root / "library-workspace"
        initialized = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        shutil.rmtree(self.project)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        value = json.loads(result.stdout)["data"]["workflow"]["tasks"]["produce"][
            "outputs"
        ]["result"]["result"]["payload"]["value"]
        self.assertEqual(value, {"tag": "bool", "value": True})
        self.assert_not_persisted(result)

    def test_plain_construction_callable_loads_retained_closure_without_sdk_output_semantics(
        self,
    ):
        from test_trusted_builder import TrustedBuilder

        self.import_marker = self.root / "construction-import"
        self.task_marker = self.root / "unused-root-task"
        self.grants = []
        helper = self.project / "helpers.py"
        helper.write_text(
            "from pathlib import Path\nfrom prepared_records import total\ndef run(context):\n    Path("
            + repr(str(self.marker))
            + ').write_text(str(total("10,20,12")))\n'
        )
        self.module_inputs = [("helpers", helper)]
        self.entry.write_text(
            "import helpers\n"
            + TrustedBuilder.builder_source(self).replace(
                'module=c["module_name"]', 'module="helpers"'
            )
        )
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        compiled = self.call("compile")
        self.assertEqual(compiled.returncode, 0, compiled.stdout + compiled.stderr)
        ref = json.loads(compiled.stdout)["data"]["definition_ref"]
        command = dict(
            schema_version=1,
            command_id="command:r128:" + "c" * 32,
            workspace=ref["workspace"],
            operation="run",
            profile_id=ref["profile_id"],
            trust_grants=[],
            expected_incarnation=ref["incarnation"],
            arguments=dict(
                construction_id=ref["construction_id"],
                construction_request_digest=ref["construction_request_digest"],
                task_path="task",
            ),
        )
        self.source.unlink()
        result = TrustedBuilder.task_context(self, command, mode="run-task")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.marker.read_text(), "42")
        self.assertEqual(json.loads(result.stdout)["execution_observed"], "SUCCEEDED")
        self.assertEqual(json.loads(result.stdout)["output_commit"], "NOT_COMMITTED")
        with database(self.workspace / "metadata.sqlite") as connection:
            admission = json.loads(
                connection.execute("SELECT body FROM runtime_admissions").fetchone()[0]
            )
            self.assertEqual(
                admission["context"]["callable"],
                {"module": "helpers", "qualname": "run"},
            )
            self.assertFalse(admission["context"]["sdk_bundle_digest"] is None)

    def test_packaged_relative_imports_and_preparation_name_refusals(self):
        package = self.project / "project_pkg"
        package.mkdir()
        init = package / "__init__.py"
        init.write_text('"""Prepared local package."""\n')
        helper = package / "helper.py"
        helper.write_text(
            'from prepared_records import total\ndef answer():\n    return total("10,20,12")\n'
        )
        self.tasks.write_text(
            "from rflow import task\nfrom .helper import answer\n@task\ndef produce(credential):\n    assert credential.reveal_text()\n    return answer()\n"
        )
        self.entry.write_text(
            self.entry.read_text().replace(
                "from tasks import", "from project_pkg.tasks import"
            )
        )
        self.module_inputs = [
            ("project_pkg", init),
            ("project_pkg.helper", helper),
            ("project_pkg.tasks", self.tasks),
        ]
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        result = self.call()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assert_not_persisted(result)
        for names in (
            [("json", self.tasks)],
            [("missing.child", self.tasks)],
            [("project_pkg", init), ("project_pkg.__init__", self.tasks)],
        ):
            with self.subTest(names=[name for name, _ in names]):
                self.source = self.root / (
                    "rejected-" + str(len(names)) + "-" + names[-1][0] + ".py"
                )
                self.module_inputs = names
                refused = self.prepare()
                self.assertNotEqual(refused.returncode, 0)
                self.assertFalse(self.source.exists())


if __name__ == "__main__":
    unittest.main()
