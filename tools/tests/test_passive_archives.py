"""Native ordinary-workflow archive journey; prepared tools only, retained fixtures.

Use the current CLI selector (debug by default, or provision
RUSTFLOW_CURRENT_RELEASE_CLI and its matching *_SHA256). Set
FLOW_PASSIVE_ARCHIVE_PYTHON to an admitted interpreter if it differs from the
test runner. FLOW_NATIVE_TEST_FIXTURE_ROOT selects the scratch parent for
retained fixtures and command receipts. FLOW_PASSIVE_ARCHIVE_PROFILE selects a
separately reported profile; the default remains the original 100k profile.
"""

import json
import hashlib
from html.parser import HTMLParser
import copy
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from current_cli import build_current_cli

ROOT = Path(__file__).resolve().parents[2]
PROFILE = Path(os.environ.get(
    "FLOW_PASSIVE_ARCHIVE_PROFILE", ROOT / "profiles/candidates/builder-linux.json"
))


class ReportParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.tables = []
        self.headings = []
        self.active = []
        self.csp = []
        self.current = None
        self.row = None
        self.cell = None
        self.capture = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "meta" and attrs.get("http-equiv", "").lower() == "content-security-policy":
            self.csp.append(attrs.get("content"))
        if tag in {"script", "style", "iframe", "object", "embed", "link", "img", "video", "audio", "source", "form", "base"} or (tag == "meta" and attrs.get("http-equiv", "").lower() == "refresh") or any(k.startswith("on") or k in {"src", "href", "action", "srcset", "style"} for k in attrs):
            self.active.append((tag, attrs))
        if tag in {"h1", "h2", "caption"}:
            self.capture = [tag, ""]
        if tag == "table":
            self.current = {"caption": None, "headers": [], "rows": []}
            self.tables.append(self.current)
        if tag == "tr":
            self.row = []
        if tag in {"td", "th"}:
            self.cell = [tag, attrs, ""]

    def handle_data(self, data):
        if self.capture is not None:
            self.capture[1] += data
        if self.cell is not None:
            self.cell[2] += data

    def handle_endtag(self, tag):
        if self.capture is not None and tag == self.capture[0]:
            if tag == "caption":
                self.current["caption"] = self.capture[1]
            else:
                self.headings.append(self.capture[1])
            self.capture = None
        if tag in {"td", "th"}:
            self.row.append(self.cell)
            self.cell = None
        if tag == "tr" and self.row:
            if self.row[0][0] == "th":
                self.current["headers"] = self.row
            else:
                self.current["rows"].append([cell[2] for cell in self.row])
            self.row = None


def assert_report_rows(test, html, view):
    parsed = ReportParser()
    parsed.feed(html)
    test.assertFalse(parsed.active)
    test.assertEqual(parsed.csp, ["default-src 'none'"])
    test.assertIn("Recorded outputs", parsed.headings)
    test.assertIn("Capture inventory", parsed.headings)
    tables = {table["caption"]: table for table in parsed.tables}
    outputs = tables["Recorded output identities"]
    inventory = tables["Included and omitted payloads"]
    for table, names in ((outputs, ["Task", "Slot", "Presence", "Result identity"]),
                         (inventory, ["Role", "Path", "Digest", "Bytes", "Capture", "Reason"])):
        test.assertEqual([cell[2] for cell in table["headers"]], names)
        test.assertTrue(all(cell[1].get("scope") == "col" for cell in table["headers"]))
    expected = [[path, name, slot["presence"], (slot.get("result") or {}).get("record_id", "—")]
                for path, task in view["tasks"].items() for name, slot in task["outputs"].items()]
    test.assertCountEqual(outputs["rows"], expected)
    expected = [[p["role"], p["path"], p["digest"], p["size"],
                 "INCLUDED" if p["included"] else "OMITTED", p["reason"]] for p in view["payloads"]]
    test.assertCountEqual(inventory["rows"], expected)


def unpack(raw):
    size = int.from_bytes(raw[8:16], "big")
    manifest = json.loads(raw[16 : 16 + size])
    offset = 16 + size
    members = []
    for _ in manifest["members"]:
        length = int.from_bytes(raw[offset : offset + 8], "big")
        members.append(raw[offset + 8 : offset + 8 + length])
        offset += 8 + length
    return manifest, members


def pack(manifest, members):
    header = json.dumps(
        manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode()
    raw = b"LFAR1\r\n\x1a" + len(header).to_bytes(8, "big") + header
    for member in members:
        raw += len(member).to_bytes(8, "big") + member
    raw += b"LFEND1\r\n"
    return raw + hashlib.sha256(raw).digest()


def bind_view(manifest, view):
    manifest.update(
        required_records=sorted(view["records"]),
        capabilities=view["capabilities"],
        payload_inventory=view["payloads"],
    )


class PassiveArchives(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.interpreter = Path(
            os.environ.get("FLOW_PASSIVE_ARCHIVE_PYTHON", sys.executable)
        )
        if not (
            cls.interpreter.is_absolute()
            and cls.interpreter.is_file()
            and os.access(cls.interpreter, os.X_OK)
        ):
            raise AssertionError("FLOW_PASSIVE_ARCHIVE_PYTHON must identify an absolute executable path")
        release = any(
            key in os.environ
            for key in ("RUSTFLOW_CURRENT_RELEASE_CLI", "RUSTFLOW_CURRENT_RELEASE_CLI_SHA256")
        )
        if release and any(
            key in os.environ
            for key in ("RUSTFLOW_CURRENT_DEBUG_CLI", "RUSTFLOW_CURRENT_DEBUG_CLI_SHA256")
        ):
            raise AssertionError("Supply only one of RUSTFLOW_CURRENT_DEBUG_CLI and RUSTFLOW_CURRENT_RELEASE_CLI")
        cls.flow = build_current_cli(ROOT, release=release, legacy_setting="FLOW_BINARY")

    def test_control_predecessor_at_each_admission_cut(self):
        source = self.directory / "control.py"
        source.write_text("""from flow_sdk import DAG, task
@task
def produce():
    return 7
@task
def consume():
    return 8
with DAG('control') as workflow:
    first = produce()
    second = consume()
    first >> second
""")
        workspace = self.directory / "workspace"
        common = ["--workspace", workspace, "--profile", PROFILE, "--candidate-profile"]
        self.assertEqual(
            self.command("init", *common, "--intent", "command:r128:" + "1" * 32)[0], 0
        )
        code, run = self.command(
            "run",
            source,
            *common,
            "--interpreter",
            self.interpreter,
            "--trust-project",
            "--intent",
            "command:r128:" + "2" * 32,
        )
        self.assertEqual(code, 0, run)
        code, result = self.command(
            "archive",
            "export",
            *common,
            "--workflow",
            run["data"]["workflow"]["workflow_id"],
            "--output",
            self.directory / "export",
            "--archive-budget",
            "development-20261116",
        )
        self.assertEqual(code, 0, result)
        archive = self.directory / "export/archive.lfar"
        manifest, members = unpack(archive.read_bytes())
        original = json.loads(members[0])
        for case in ("positive", "later-parent", "missing-parent", "failed-parent"):
            view = copy.deepcopy(original)
            if case == "later-parent":
                view["tasks"]["consume"]["admission_sequence"] = str(
                    int(view["initial"]["committed_sequence"]) + 1
                )
                view["terminal"]["tasks"] = copy.deepcopy(view["tasks"])
            elif case == "missing-parent":
                parent = view["tasks"].pop("produce")
                for field in ("attempt_id", "segment_id"):
                    del view["records"][parent[field]]
                view["terminal"] = None
                view["capabilities"]["input_completeness"] = "UNKNOWN"
            elif case == "failed-parent":
                parent = view["tasks"]["produce"]
                parent.update(
                    execution="FAILED",
                    required_outputs="MISSING",
                    output_commit="NOT_COMMITTED",
                    outputs={},
                )
                fields = parent["completion_proposal"]["payload"]["entries"]
                fields["outcome"]["value"] = "FAILED"
                fields["output_slots"]["items"] = []
                proposal = json.dumps(
                    parent["completion_proposal"], sort_keys=True, separators=(",", ":")
                ).encode()
                parent["completion_digest"] = (
                    "sha256:" + hashlib.sha256(proposal).hexdigest()
                )
                view["terminal"] = None
                view["capabilities"]["input_completeness"] = "UNKNOWN"
            changed = copy.deepcopy(manifest)
            body = json.dumps(view, sort_keys=True, separators=(",", ":")).encode()
            changed["members"][0].update(
                size=str(len(body)), digest="sha256:" + hashlib.sha256(body).hexdigest()
            )
            bind_view(changed, view)
            path = self.directory / f"control-{case}.lfar"
            path.write_bytes(pack(changed, [body]))
            code, result = self.command(
                "archive",
                "inspect",
                "--input",
                path,
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--archive-budget",
                "development-20261116",
                path="/nonexistent",
            )
            if case == "positive":
                self.assertEqual(code, 0, result)
            else:
                self.assertEqual(
                    result["error"]["code"],
                    "ARCHIVE_TASK_NOT_READY_AT_ADMISSION",
                    (case, result),
                )

    def test_application_values_are_not_registered_record_references(self):
        source = self.directory / "data-workflow.py"
        source.write_text("""from flow_sdk import DAG, task
@task
def produce():
    return {'record_id': 'definition:sha256:' + 'f' * 64,
            'record_type': 'definition', 'interpreter_identity': 'user data'}
@task
def consume(value):
    return value
with DAG('data') as workflow:
    consume(produce())
""")
        workspace = self.directory / "workspace"
        common = ["--workspace", workspace, "--profile", PROFILE, "--candidate-profile"]
        self.assertEqual(
            self.command("init", *common, "--intent", "command:r128:" + "1" * 32)[0], 0
        )
        code, result = self.command(
            "run",
            source,
            *common,
            "--interpreter",
            self.interpreter,
            "--trust-project",
            "--intent",
            "command:r128:" + "2" * 32,
        )
        self.assertEqual(code, 0, result)
        code, result = self.command(
            "archive",
            "export",
            *common,
            "--workflow",
            result["data"]["workflow"]["command"]["command_id"],
            "--output",
            self.directory / "export",
            "--archive-budget",
            "development-20261116",
        )
        self.assertEqual(code, 0, result)
        code, result = self.command(
            "archive",
            "inspect",
            "--input",
            self.directory / "export/archive.lfar",
            "--profile",
            PROFILE,
            "--candidate-profile",
            "--archive-budget",
            "development-20261116",
            path="/nonexistent",
        )
        self.assertEqual(code, 0, result)
        self.assertEqual(result["data"]["terminal"]["execution"], "SUCCEEDED")

    def command(self, *args, path=None):
        env = dict(os.environ)
        if path is not None:
            env["PATH"] = path
        result = subprocess.run(
            [str(self.flow), *map(str, args), "--json"],
            env=env,
            capture_output=True,
            text=True,
            timeout=40,
        )
        data = json.loads(result.stdout)
        (self.directory / f"command-{self.counter}.json").write_text(
            json.dumps(
                {
                    "args": list(map(str, args)),
                    "exit": result.returncode,
                    "stdout": data,
                    "stderr": result.stderr,
                },
                indent=2,
            )
        )
        self.counter += 1
        return result.returncode, data

    def setUp(self):
        self.directory = Path(
            tempfile.mkdtemp(
                prefix="passive-archives-",
                dir=os.environ.get("FLOW_NATIVE_TEST_FIXTURE_ROOT"),
            )
        )
        self.counter = 0

    def test_success_and_failure_offline(self):
        for fail in (False, True):
            directory = self.directory / str(fail)
            directory.mkdir()
            source = directory / "workflow.py"
            source.write_text(
                "from flow_sdk import DAG, task\n"
                "@task\ndef produce():\n    return '<script>alert(1)</script>'\n"
                "@task\ndef consume(value):\n    "
                + (
                    "raise ValueError('retained failure')"
                    if fail
                    else "return value + '!'"
                )
                + "\nwith DAG('archive') as workflow:\n    consume(produce())\n"
            )
            workspace = directory / "workspace"
            common = [
                "--workspace",
                workspace,
                "--profile",
                PROFILE,
                "--candidate-profile",
            ]
            code, result = self.command(
                "init", *common, "--intent", "command:r128:" + "1" * 32
            )
            self.assertEqual(code, 0, result)
            code, result = self.command(
                "run",
                source,
                *common,
                "--interpreter",
                self.interpreter,
                "--trust-project",
                "--intent",
                "command:r128:" + "2" * 32,
            )
            self.assertEqual(
                result["outcomes"]["execution"],
                "FAILED" if fail else "SUCCEEDED",
                result,
            )
            workflow_id = result["data"]["workflow"]["command"]["command_id"]
            before = {
                p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                for p in workspace.iterdir()
                if p.is_file()
            }
            archive_dir = directory / "export"
            code, exported = self.command(
                "archive",
                "export",
                *common,
                "--workflow",
                workflow_id,
                "--output",
                archive_dir,
                "--archive-budget",
                "development-20261116",
            )
            self.assertEqual(code, 0, exported)
            code, refused = self.command(
                "archive",
                "export",
                *common,
                "--workflow",
                workflow_id,
                "--output",
                directory / "old-budget",
            )
            self.assertNotEqual(code, 0, refused)
            self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
            self.assertFalse((directory / "old-budget/archive.lfar").exists())
            code, captured = self.command(
                "archive",
                "export",
                *common,
                "--workflow",
                workflow_id,
                "--output",
                directory / "with-source",
                "--include-source",
                "--archive-budget",
                "development-20261116",
            )
            self.assertEqual(code, 0, captured)
            after = {
                p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                for p in workspace.iterdir()
                if p.is_file()
            }
            self.assertEqual(before, {name: after[name] for name in before})
            # Existing native WAL readers can create bookkeeping sidecars after
            # the last writer closes. They do not change authoritative bytes.
            self.assertLessEqual(
                set(after) - set(before), {"metadata.sqlite-wal", "metadata.sqlite-shm"}
            )
            if "metadata.sqlite-wal" not in before and "metadata.sqlite-wal" in after:
                self.assertEqual((workspace / "metadata.sqlite-wal").stat().st_size, 0)
            source.rename(directory / "source-removed")
            workspace.rename(directory / "workspace-removed")
            args = [
                "--input",
                archive_dir / "archive.lfar",
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--archive-budget",
                "development-20261116",
            ]
            code, inspected = self.command(
                "archive", "inspect", *args, path="/nonexistent"
            )
            self.assertEqual(code, 0, inspected)
            self.assertEqual(inspected["data"]["terminal"], result["data"]["workflow"])
            for suffix in ("first", "regenerated"):
                code, report = self.command(
                    "archive",
                    "report",
                    *args,
                    "--output",
                    directory / suffix,
                    path="/nonexistent",
                )
                self.assertEqual(code, 0, report)
            self.assertEqual(
                (directory / "first/report.html").read_bytes(),
                (directory / "regenerated/report.html").read_bytes(),
            )
            html = (directory / "first/report.html").read_text()
            _, report_members = unpack((archive_dir / "archive.lfar").read_bytes())
            report_view = json.loads(report_members[0])
            assert_report_rows(self, html, report_view)
            if fail:
                self.assertEqual(report_view["tasks"]["consume"]["outputs"], {})
            self.assertNotIn("<script>", html)
            self.assertIn("&lt;script&gt;", html)
            if not fail:
                self.hostile_archives(archive_dir / "archive.lfar", directory)

    def test_regeneration_with_network_namespace_denied(self):
        unshare = shutil.which("unshare")
        if not unshare or subprocess.run([unshare, "-n", "true"], capture_output=True).returncode:
            self.skipTest("network namespace isolation unavailable")
        fixture = ROOT / "tests/fixtures/archive/native-ordinary-200k.lfar"
        profile = ROOT / "profiles/candidates/builder-linux-dx008.json"
        args = ["archive", "report", "--input", str(fixture), "--profile", str(profile),
                "--candidate-profile", "--archive-budget", "development-20261116"]
        code, result = self.command(*args, "--output", self.directory / "normal", path="/nonexistent")
        self.assertEqual(code, 0, result)
        env = dict(os.environ, PATH="/nonexistent")
        result = subprocess.run([unshare, "-n", str(self.flow), *args, "--output",
                                 str(self.directory / "isolated"), "--json"],
                                env=env, capture_output=True, text=True, timeout=40)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual((self.directory / "normal/report.html").read_bytes(),
                         (self.directory / "isolated/report.html").read_bytes())

    def hostile_archives(self, archive, directory):
        raw = archive.read_bytes()
        manifest, members = unpack(raw)
        fixtures = {
            "unknown-major": (b"LFAR2" + raw[5:], "UNSUPPORTED_FORMAT"),
            "compressed": (b"\x1f\x8b" + raw[2:], "UNSUPPORTED_FORMAT"),
            "seal-corrupt": (raw[:-1] + bytes([raw[-1] ^ 1]), "ARCHIVE_INTEGRITY"),
            "interrupted": (raw[:-4], "ARCHIVE_INCOMPLETE"),
            "trailing": (raw + b"x", "INVALID_ARCHIVE"),
        }
        for name, modify, error in (
            (
                "duplicate",
                lambda m: m["members"].append(m["members"][0].copy()),
                "INVALID_ARCHIVE_PATH",
            ),
            (
                "traversal",
                lambda m: m["members"][0].update(path="records/../outside"),
                "INVALID_ARCHIVE_PATH",
            ),
            (
                "absolute",
                lambda m: m["members"][0].update(path="/outside"),
                "INVALID_ARCHIVE_PATH",
            ),
            (
                "symlink-entry",
                lambda m: m["members"][0].update(type="symlink", target="outside"),
                "INVALID_FIELDS",
            ),
            (
                "entry-limit",
                lambda m: m["members"][0].update(size=str(1048577)),
                "RESOURCE_LIMIT",
            ),
            (
                "count-limit",
                lambda m: m.update(members=m["members"] * 1025),
                "RESOURCE_LIMIT",
            ),
            (
                "aggregate-limit",
                lambda m: m.update(
                    members=[
                        dict(m["members"][0], path=f"source/{n}", size="1048576")
                        for n in range(17)
                    ]
                ),
                "RESOURCE_LIMIT",
            ),
        ):
            changed = copy.deepcopy(manifest)
            modify(changed)
            fixtures[name] = pack(changed, members), error
        for name, modify, error in (
            (
                "false-replay",
                lambda v: v["capabilities"].update(logical_replay="AVAILABLE"),
                "INVALID_ARCHIVE_CAPABILITIES",
            ),
            (
                "missing-reference",
                lambda v: v["records"].pop(
                    v["initial"]["construction"]["definition"]["record_id"]
                ),
                "ARCHIVE_INTEGRITY",
            ),
            (
                "omitted-inventory",
                lambda v: v.update(payloads=[]),
                "INVALID_ARCHIVE_CAPABILITIES",
            ),
        ):
            changed = copy.deepcopy(manifest)
            changed_members = list(members)
            view = json.loads(members[0])
            modify(view)
            bind_view(changed, view)
            changed_members[0] = json.dumps(
                view, sort_keys=True, separators=(",", ":")
            ).encode()
            changed["members"][0].update(
                size=str(len(changed_members[0])),
                digest="sha256:" + hashlib.sha256(changed_members[0]).hexdigest(),
            )
            fixtures[name] = pack(changed, changed_members), error
        for name, (data, expected) in fixtures.items():
            path = directory / (name + ".lfar")
            path.write_bytes(data)
            code, result = self.command(
                "archive",
                "inspect",
                "--input",
                path,
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--archive-budget",
                "development-20261116",
                path="/nonexistent",
            )
            self.assertNotEqual(code, 0, name)
            self.assertEqual(result["error"]["code"], expected, name)
            self.assertEqual(path.read_bytes(), data)
        symlink = directory / "symlink.lfar"
        symlink.symlink_to(archive)
        code, result = self.command(
            "archive",
            "inspect",
            "--input",
            symlink,
            "--profile",
            PROFILE,
            "--candidate-profile",
            "--archive-budget",
            "development-20261116",
        )
        self.assertNotEqual(code, 0, result)

    def test_file_payload_capture_and_missing_selected_payload(self):
        source = self.directory / "workflow.py"
        source.write_text("""from flow_sdk import DAG,task,Output,TaskContext,ABSENT
@task(outputs={'data':Output(codec='file'),'optional':Output(optional=True)},max_bytes=1024)
def produce(*,context:TaskContext):
    with context.output_file('data').open() as stream:
        stream.write(b'passive payload')
    return {'data':context.output_file('data'), 'optional':ABSENT}
with DAG('files') as workflow:
    produce()
""")
        workspace = self.directory / "workspace"
        common = ["--workspace", workspace, "--profile", PROFILE, "--candidate-profile"]
        self.assertEqual(
            self.command("init", *common, "--intent", "command:r128:" + "1" * 32)[0], 0
        )
        code, result = self.command(
            "run",
            source,
            *common,
            "--interpreter",
            self.interpreter,
            "--trust-project",
            "--intent",
            "command:r128:" + "2" * 32,
        )
        self.assertEqual(code, 0, result)
        workflow_id = result["data"]["workflow"]["command"]["command_id"]
        export = [
            "archive",
            "export",
            *common,
            "--workflow",
            workflow_id,
            "--archive-budget",
            "development-20261116",
        ]
        code, result = self.command(
            *export, "--output", self.directory / "included", "--include-outputs"
        )
        self.assertEqual(code, 0, result)
        manifest, members = unpack(
            (self.directory / "included/archive.lfar").read_bytes()
        )
        self.assertIn(b"passive payload", members)
        self.assertTrue(
            any(m["path"].startswith("objects/sha256/") for m in manifest["members"])
        )
        blob = next(workspace.glob("blob-*"))
        blob.rename(self.directory / "removed-payload")
        code, result = self.command(*export, "--output", self.directory / "omitted")
        self.assertEqual(code, 0, result)
        source.rename(self.directory / "source-removed")
        workspace.rename(self.directory / "workspace-removed")
        for kind, capture in (("included", "INCLUDED"), ("omitted", "OMITTED")):
            archive = self.directory / kind / "archive.lfar"
            _, archived_members = unpack(archive.read_bytes())
            view = json.loads(archived_members[0])
            slot = view["tasks"]["produce"]["outputs"]["data"]
            code, report = self.command(
                "archive", "report", "--input", archive, "--profile", PROFILE,
                "--candidate-profile", "--archive-budget", "development-20261116",
                "--output", self.directory / (kind + "-report"), path="/nonexistent",
            )
            self.assertEqual(code, 0, report)
            html = (self.directory / (kind + "-report/report.html")).read_text()
            assert_report_rows(self, html, view)
            self.assertEqual(view["tasks"]["produce"]["outputs"]["optional"]["presence"], "ABSENT")
            parser = ReportParser()
            parser.feed(html)
            output_table = next(t for t in parser.tables if t["caption"] == "Recorded output identities")
            self.assertIn(["produce", "optional", "ABSENT", "—"], output_table["rows"])
            self.assertIn(slot["result"]["record_id"], html)
            self.assertIn("<td>" + capture + "</td>", html)
            self.assertIn("Recorded output identities", html)
            self.assertIn("Included and omitted payloads", html)
        workspace = self.directory / "workspace-removed"
        source = self.directory / "source-removed"
        workspace.rename(self.directory / "workspace")
        source.rename(self.directory / "workflow.py")
        code, result = self.command(
            *export, "--output", self.directory / "missing", "--include-outputs"
        )
        self.assertNotEqual(code, 0, result)
        self.assertFalse((self.directory / "missing/archive.lfar").exists())

    def test_native_entry_boundary_and_unsupported_reuse_scope(self):
        for size in (1048576, 1048577):
            directory = self.directory / str(size)
            directory.mkdir()
            source = directory / "workflow.py"
            source.write_text(f"""from flow_sdk import DAG,task,Output,TaskContext
@task(outputs={{'data':Output(codec='file')}},max_bytes={size})
def produce(*,context:TaskContext):
    with context.output_file('data').open() as stream:
        stream.write(b'x'*{size})
    return {{'data':context.output_file('data')}}
with DAG('files') as workflow:
    produce()
""")
            workspace = directory / "workspace"
            common = [
                "--workspace",
                workspace,
                "--profile",
                PROFILE,
                "--candidate-profile",
            ]
            self.assertEqual(
                self.command("init", *common, "--intent", "command:r128:" + "1" * 32)[
                    0
                ],
                0,
            )
            code, result = self.command(
                "run",
                source,
                *common,
                "--interpreter",
                self.interpreter,
                "--trust-project",
                "--intent",
                "command:r128:" + "2" * 32,
            )
            self.assertEqual(code, 0, result)
            workflow_id = result["data"]["workflow"]["command"]["command_id"]
            code, result = self.command(
                "archive",
                "export",
                *common,
                "--workflow",
                workflow_id,
                "--include-outputs",
                "--archive-budget",
                "development-20261116",
                "--output",
                directory / "export",
            )
            if size == 1048576:
                self.assertEqual(code, 0, result)
                code, result = self.command(
                    "archive",
                    "inspect",
                    "--input",
                    directory / "export/archive.lfar",
                    "--profile",
                    PROFILE,
                    "--candidate-profile",
                    "--archive-budget",
                    "development-20261116",
                    path="/nonexistent",
                )
                self.assertEqual(code, 0, result)
                self.aggregate_boundary(directory / "export/archive.lfar", directory)
            else:
                self.assertEqual(result["error"]["code"], "RESOURCE_LIMIT")
                self.assertFalse((directory / "export/archive.lfar").exists())
            code, result = self.command(
                "run",
                source,
                *common,
                "--interpreter",
                self.interpreter,
                "--trust-project",
                "--reuse-eligible",
                "--intent",
                "command:r128:" + "3" * 32,
            )
            self.assertEqual(code, 0, result)
            workflow_id = result["data"]["workflow"]["command"]["command_id"]
            code, result = self.command(
                "archive",
                "export",
                *common,
                "--workflow",
                workflow_id,
                "--archive-budget",
                "development-20261116",
                "--output",
                directory / "reuse",
            )
            self.assertEqual(result["error"]["code"], "UNSUPPORTED_ARCHIVE_SCOPE")

    def aggregate_boundary(self, archive, directory):
        """Independent transport corpus; synthetic extra Result rows, not native qualification."""
        manifest, members = unpack(archive.read_bytes())
        view = json.loads(members[0])
        # Keep the native payload, then add distinct passive synthetic results.
        for index in range(15):
            payload_bytes = bytes([index]) * 1048576
            digest = "sha256:" + hashlib.sha256(payload_bytes).hexdigest()
            payload = dict(
                blob_digest=digest,
                byte_count=str(len(payload_bytes)),
                codec="file",
                codec_version="1",
                schema_id=None,
                value=None,
            )
            raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            identity = (
                b"localflow\0"
                + b"\0\x01"
                + b"\0\x06result"
                + len(raw).to_bytes(8, "big")
                + raw
            )
            record_id = "result:sha256:" + hashlib.sha256(identity).hexdigest()
            view["records"][record_id] = dict(
                schema_version=1,
                record_type="result",
                record_id=record_id,
                payload=payload,
            )
            path = "objects/sha256/" + digest[7:]
            view["payloads"].append(
                dict(
                    path=path,
                    digest=digest,
                    size=str(len(payload_bytes)),
                    included=True,
                    role="output",
                    reason="SELECTED",
                )
            )
            manifest["members"].append(
                dict(path=path, digest=digest, size=str(len(payload_bytes)))
            )
            members.append(payload_bytes)
        # Reduce the final synthetic member to hit the complete-stream cap, with
        # all manifest/record length changes reflected. Recompute identities.
        last_id = record_id
        target = 16777216
        for _ in range(8):
            bind_view(manifest, view)
            members[0] = json.dumps(
                view, sort_keys=True, separators=(",", ":")
            ).encode()
            manifest["members"][0].update(
                size=str(len(members[0])),
                digest="sha256:" + hashlib.sha256(members[0]).hexdigest(),
            )
            encoded = pack(manifest, members)
            delta = len(encoded) - target
            if delta == 0:
                break
            size = len(members[-1]) - delta
            self.assertGreaterEqual(size, 0)
            members[-1] = bytes([14]) * size
            digest = "sha256:" + hashlib.sha256(members[-1]).hexdigest()
            payload = view["records"].pop(last_id)["payload"]
            payload.update(blob_digest=digest, byte_count=str(size))
            raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            last_id = (
                "result:sha256:"
                + hashlib.sha256(
                    b"localflow\0\0\x01\0\x06result" + len(raw).to_bytes(8, "big") + raw
                ).hexdigest()
            )
            view["records"][last_id] = dict(
                schema_version=1,
                record_type="result",
                record_id=last_id,
                payload=payload,
            )
            path = "objects/sha256/" + digest[7:]
            view["payloads"][-1].update(path=path, size=str(size), digest=digest)
            manifest["members"][-1].update(path=path, size=str(size), digest=digest)
        self.assertEqual(len(encoded), target)
        for name, data, expected in (
            ("total-at", encoded, None),
            ("total-over", encoded + b"x", "RESOURCE_LIMIT"),
        ):
            fixture = directory / (name + ".lfar")
            fixture.write_bytes(data)
            code, result = self.command(
                "archive",
                "inspect",
                "--input",
                fixture,
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--archive-budget",
                "development-20261116",
            )
            if expected is None:
                self.assertEqual(code, 0, result)
            else:
                self.assertEqual(result["error"]["code"], expected)


if __name__ == "__main__":
    unittest.main()
