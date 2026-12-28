"""Exact SDK named planning from a genuine retained trusted construction."""

from hashlib import sha256
import json
import os
from pathlib import Path
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

from current_cli import build_current_cli, build_current_example
from process_waits import fifo_open_waiter, observe_while_alive, wait_for_pidfds
from identity_reference import canonical
from store_fixtures import database
from test_named_output_authoring import SOURCE


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "profiles/candidates/builder-linux.json"
RETAINED_NAME = "named-example-01"


def durable_sqlite_files(db):
    files = {db: db.read_bytes()}
    for suffix in ("-journal", "-wal"):
        file = Path(f"{db}{suffix}")
        if file.exists():
            data = file.read_bytes()
            # SQLite readers can leave a zero-byte WAL and transient SHM locking state.
            if data or suffix != "-wal":
                files[file] = data
    return files


def private_json(file, value):
    with os.fdopen(os.open(file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "wb") as stream:
        stream.write(json.dumps(value).encode())


def retain_named_status_binding(db, original):
    deployment, producer, consumer = original
    retained = {
        "version": 1,
        "name": RETAINED_NAME,
        "binding": {"deployment": deployment, "producer": producer, "consumer": consumer},
    }
    file = Path(f"{db}.named-retained.json")
    private_json(file, retained)
    selector = {
        "version": 1,
        "name": RETAINED_NAME,
        "native_db": str(db),
        "binding_digest": "sha256:" + sha256(file.read_bytes()).hexdigest(),
    }
    return selector


@unittest.skipUnless(
    os.environ.get("RF_NAMED_PLAN_PYTHON"),
    "set RF_NAMED_PLAN_PYTHON to the reviewed builder interpreter",
)
class NamedPlanConstruction(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.flow = build_current_cli(ROOT)
        cls.builder = build_current_example(ROOT, "flow-runtime", "trusted_builder")
        cls.policy = build_current_example(ROOT, "flow-store", "execution_policy")

    def call(self, command, *, cwd=None):
        result = subprocess.run(command, cwd=cwd, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_retained_construction_binds_exact_named_plan(self):
        with tempfile.TemporaryDirectory(prefix="named-plan-") as tmp:
            probes = {}
            for slot in ("left", "right"):
                with self.subTest(slot=slot):
                    path = Path(tmp) / slot
                    path.mkdir()
                    probes[slot] = self.check_construction(path, slot)
            if probes.keys() == {"left", "right"}:
                left, _, left_capture, _ = probes["left"]
                right, retained, capture, _ = probes["right"]
                # Both are genuine committed constructions, but the left
                # authority cannot replay or replace the retained right pair.
                self.assert_refused([*left[:-1], right[-1]], "NAMED_NATIVE_REPLAY")
                self.check_native_projection(
                    self.call(right), retained, right[-1], "replayed"
                )
                self.check_damaged_native_pair(right)
                self.damage_capture(left_capture)
                self.damage_capture(capture)

    def test_retained_sdk_right_slot_takes_only_first_producer_attempt(self):
        with tempfile.TemporaryDirectory(prefix="named-producer-attempt-") as tmp:
            native, _, capture, _ = self.check_construction(Path(tmp), "right", verify_loader=False)
            self.check_producer_attempt(native, capture[1])

    def test_sdk_named_journey_accepts_exact_selected_managed_result(self):
        with tempfile.TemporaryDirectory(prefix="named-producer-journey-") as tmp:
            path = Path(tmp)
            native, _, _, _ = self.check_construction(path, "right", verify_loader=False)
            cas = path / "cas"
            cas.mkdir(mode=0o700)
            result = self.call([
                native[0], "named-native-journey", *native[2:],
                os.environ["RF_NAMED_PLAN_PYTHON"], cas,
            ])
            self.assertEqual(result["slots"], {"left": False, "right": 20})
            self.assertEqual(result["value"], 42)
            with database(native[-1]) as sql:
                self.assertEqual(sql.execute("SELECT task, epoch, state FROM invocation ORDER BY task").fetchall(),
                                 [("consumer", 1, "accepted"), ("producer", 1, "accepted")])
                self.assertEqual(sql.execute("SELECT count(*) FROM outcome_outbox").fetchone()[0], 2)
                (link,) = sql.execute("SELECT named_input FROM accepted WHERE task = 'consumer'").fetchone()
                link = json.loads(link)
                self.assertEqual(link["port"]["name"], "right")
                self.assertEqual(link["parameter"], "payload")
            for task, accepted in (("producer", []), ("consumer", [("producer",)])):
                with self.subTest(rollback=task):
                    db = path / f"abort-{task}.db"
                    self.call([*native[:-1], db])
                    root = path / f"cas-{task}"
                    root.mkdir(mode=0o700)
                    command = [
                        native[0], "named-native-journey", *native[2:-1], db,
                        os.environ["RF_NAMED_PLAN_PYTHON"], root, f"abort-{task}",
                    ]
                    self.assert_refused(command, f"NAMED_{task.upper()}_ACCEPTANCE")
                    with database(db) as sql:
                        self.assertEqual(sql.execute("SELECT task FROM accepted").fetchall(), accepted)
                        self.assertEqual(sql.execute("SELECT count(*) FROM outcome_outbox").fetchone()[0], len(accepted))
                        self.assertEqual(sql.execute("SELECT epoch,state FROM invocation WHERE task=?", [task]).fetchone(),
                                         (1, "claimed"))
                    self.assert_refused(command, "NAMED_NATIVE_PREIMPORT_NO_ATTEMPT")

    def test_named_worker_dies_with_its_killed_host_during_task_code(self):
        # The named pair worker runs outside the namespace gate. Its host is
        # killed while the producer body is blocked opening a FIFO that no one
        # writes: no frame read follows, so only the parent-death signal can
        # end it. The waits end on observed process states, not elapsed time.
        with tempfile.TemporaryDirectory(prefix="named-host-loss-") as tmp:
            path = Path(tmp)
            fifo = path / "body.fifo"
            os.mkfifo(fifo, 0o600)
            body = '    return {"left": False, "right": 20}\n'
            self.assertIn(body, SOURCE)
            source = SOURCE.replace(body, f"    open({str(fifo)!r}).close()\n{body}")
            native, _, _, _ = self.check_construction(
                path, "right", verify_loader=False, source_text=source
            )
            cas = path / "cas"
            cas.mkdir(mode=0o700)
            host = subprocess.Popen(
                [native[0], "named-native-journey", *native[2:],
                 os.environ["RF_NAMED_PLAN_PYTHON"], cas],
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            )
            try:
                worker = observe_while_alive(
                    lambda: fifo_open_waiter(host.pid), lambda: host.poll() is None
                )
                self.assertIsNotNone(worker, "host exited before its worker entered the body")
                self.assertNotEqual(worker, host.pid)
                self.assertEqual(int(Path(f"/proc/{worker}/stat").read_text()
                                     .rsplit(")", 1)[1].split()[1]), host.pid)
                handle = os.pidfd_open(worker)
            except BaseException:
                host.kill()
                host.communicate()
                raise
            try:
                host.kill()
                host.communicate()
                self.assertEqual(host.returncode, -9)
                wait_for_pidfds([handle])
            finally:
                os.close(handle)
            with database(native[-1]) as sql:
                self.assertEqual(sql.execute(
                    "SELECT count(*) FROM accepted"
                ).fetchone()[0], 0)

    def stage_named_operator_wheel(self, path, python):
        wheel = Path(os.environ["RF_NAMED_OPERATOR_WHEEL"]).resolve(strict=True)
        venv = path / "installed"
        subprocess.run([python, "-IB", "-m", "venv", "--without-pip", venv], check=True)
        subprocess.run([
            "uv", "pip", "install", "--offline", "--no-deps",
            "--python", venv / "bin/python", wheel,
        ], check=True)
        site = Path(subprocess.check_output([
            venv / "bin/python", "-IB", "-c",
            "import sysconfig;print(sysconfig.get_path('platlib'))",
        ], text=True).strip())
        native = site / "rflow/_bin/flow-local"
        self.assertTrue(native.is_file())
        (provenance_file,) = site.glob("rflow-*.dist-info/local-preview-source.json")
        provenance = json.loads(provenance_file.read_text())
        head = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True,
        ).strip()
        cut = os.environ.get("RF_NAMED_OPERATOR_WHEEL_COMMIT", head)
        self.assertRegex(cut, r"\A[0-9a-f]{40}\Z")
        self.assertEqual(provenance["commit"], cut)
        self.assertEqual(provenance["tree"], subprocess.check_output(
            ["git", "rev-parse", f"{cut}^{{tree}}"], cwd=ROOT, text=True,
        ).strip())
        if head != cut:
            paths = subprocess.check_output(
                ["git", "diff", "--name-only", cut, head], cwd=ROOT, text=True,
            ).splitlines()
            self.assertTrue(all(name.startswith(("docs/", "tools/tests/test_named_"))
                                for name in paths), paths)
        self.assertEqual(provenance["native_sha256"], sha256(native.read_bytes()).hexdigest())
        return native, venv / "bin/rflow"

    def check_named_operator(self, *, inspect_status=False, public_launch=False, source_native=None):
        with tempfile.TemporaryDirectory(prefix="named-installed-operator-") as tmp:
            path = Path(tmp)
            python = os.environ["RF_NAMED_PLAN_PYTHON"]
            if source_native is None:
                native, shim = self.stage_named_operator_wheel(path, python)
            else:
                venv = path / "venv"
                subprocess.run(
                    [sys.executable, "-IB", "-m", "venv", "--without-pip", venv],
                    check=True,
                )
                staged_python = venv / "bin/python"
                site = Path(subprocess.check_output(
                    [staged_python, "-IB", "-c",
                     "import sysconfig; print(sysconfig.get_path('platlib'))"],
                    text=True,
                ).strip())
                native, shim = site / "rflow/_bin/flow-local", venv / "bin/rflow"
                native.parent.mkdir(parents=True)
                shutil.copy2(source_native, native)
                # Every package module and subpackage the wheel ships, with the
                # package initialiser left bare (it imports the authoring API).
                package = native.parent.parent
                for module in sorted((ROOT / "python/rflow").iterdir()):
                    if module.name in ("__init__.py", "__pycache__"):
                        continue
                    if module.is_dir():
                        shutil.copytree(module, package / module.name,
                                        ignore=shutil.ignore_patterns("__pycache__"))
                    else:
                        shutil.copyfile(module, package / module.name)
                (native.parent.parent / "__init__.py").touch()
                shim.write_text(
                    f"#!{staged_python} -IB\n"
                    "from rflow._local_cli import main\n"
                    "raise SystemExit(main())\n",
                    encoding="utf-8",
                )
                shim.chmod(0o755)
            site = native.parents[2]
            # Setup ends before the installed executable is invoked. The task
            # bodies leave evidence of which executable actually started them.
            marker = path / "workers.jsonl"
            revoke = path / "revoke-at-producer"
            lose_reply = path / "lose-reply"
            event = (
                f"    with open({str(marker)!r}, 'a', encoding='utf-8') as trace:\n"
                "        trace.write(json.dumps([os.readlink('/proc/self/exe'), "
                "sys.flags.isolated, sys.flags.no_site, sorted(os.environ)]) + '\\n')\n"
            )
            if public_launch:
                event += (
                    f"    if Path({str(lose_reply)!r}).exists() and "
                    f"Path({str(lose_reply)!r}).read_text() == sys._getframe().f_code.co_name:\n"
                    "        os._exit(17)\n"
                )
            source = "import json, os, sys\nfrom pathlib import Path\n" + SOURCE.replace(
                "    return ", event + "    return "
            ).replace(
                '    return {"left": False, "right": 20}',
                f"    if Path({str(revoke)!r}).exists():\n"
                f"        Path(Path({str(revoke)!r}).read_text()).unlink()\n"
                '    return {"left": False, "right": 20}',
            )
            setup, retained, _, projection = self.check_construction(
                path, "right", verify_loader=False, source_text=source,
            )
            db = setup[-1]
            workspace = path / "workspace"
            workspace.chmod(0o700)
            cas = path / "installed-cas"
            cas.mkdir(mode=0o700)
            profile = path / "profile.json"
            shutil.copyfile(PROFILE, profile)
            profile.chmod(0o600)
            original = self.original_named_binding(db, projection)
            selector = retain_named_status_binding(db, original) if inspect_status or public_launch else None
            if inspect_status or public_launch:
                status_root = native.parent / ".named-status"
                status_root.mkdir(mode=0o700)
                private_json(status_root / "reference.json", selector)
            config = json.loads((path / "selection.json").read_text()) | {
                "version": 2, "workspace": str(workspace), "profile": str(profile),
                "native_db": str(db), "artifact_root": str(cas),
                "interpreter": python, "incarnation": original[0]["incarnation"],
            }
            config_path = path / "operator.json"
            command = [native, "__named_sqlite_operator", config_path]

            def provision(fields, mode=0o600):
                config_path.write_text(json.dumps(fields), encoding="utf-8")
                config_path.chmod(mode)

            if public_launch:
                provision(config)
                self.check_public_named_launch(
                    path, native, shim, setup, retained, original, selector, config,
                    config_path, marker, lose_reply, revoke, python,
                )
                return

            provision(config, 0o644)
            self.refuse_installed_operator(command, "INVALID_NAMED_OPERATOR_CONFIG")
            provision(config | {"slot": "left"})
            self.refuse_installed_operator(command, "PORT_CONSUMER_EDGE_MISMATCH")
            provision(config | {"incarnation": "wrong-incarnation"})
            self.refuse_installed_operator(command, "NAMED_OPERATOR_NATIVE_REFUSED")
            provision(config)
            refusal = "NAMED_OPERATOR_APPROVAL_REFUSED"
            approval_path = Path(f"{db}.named-approval.json")
            binding_path = Path(f"{db}.named-execution.json")
            approval = self.named_operator_approval(native, profile, db, original, config_path)

            def approve(fields):
                approval_path.write_text(json.dumps(fields), encoding="utf-8")
                approval_path.chmod(0o600)

            self.refuse_installed_operator(command, refusal)  # construction is not a grant
            for change in (
                {"revoked": True},
                {"expires_at_ms": 1},
                {"binding": approval["binding"] | {"producer": original[2]}},
                {"binding": approval["binding"] | {"native_digest": "sha256:" + "0" * 64}},
            ):
                approve(approval | change)
                self.refuse_installed_operator(command, refusal)
                self.assertFalse(binding_path.exists())
            approve(approval)
            approval_path.write_bytes(b'{"version":1,' + approval_path.read_bytes()[1:])
            self.refuse_installed_operator(command, refusal)
            approve(approval)
            # A partially persisted redemption is not repairable by execute.
            binding_path.touch(mode=0o600)
            self.refuse_installed_operator(command, refusal)
            self.assertEqual(binding_path.read_bytes(), b"")
            binding_path.unlink()  # synthetic fixture only, no claim was possible
            codec_file = site / "rflow/_local_object.py"
            codec = codec_file.read_bytes()
            codec_file.write_bytes(codec + b"\n# changed installed codec\n")
            self.refuse_installed_operator(command, "NAMED_INSTALLED_CODEC_MISMATCH")
            codec_file.write_bytes(codec)
            self.assertFalse(marker.exists())
            with database(db) as sql:
                self.assertEqual(sql.execute("SELECT count(*) FROM attempt").fetchone()[0], 0)
            if shim is not None:
                public = subprocess.run(
                    [shim, "__named_sqlite_operator", config_path],
                    cwd=path, capture_output=True,
                    env=os.environ | {"PYTHONDONTWRITEBYTECODE": "1"},
                )
                self.assertNotEqual(public.returncode, 0)
            result = self.call(command, cwd=path)
            self.assertEqual(binding_path.read_bytes(), approval_path.read_bytes())
            self.assertEqual(result["edge"], {"slot": "right", "parameter": "payload"})
            self.assertEqual(result["result"]["codec"], retained["consumer_result_codec"])
            self.assertEqual({slot: item["codec"] for slot, item in result["outputs"].items()},
                             retained["slots"])
            for artifact, expected in (
                (result["outputs"]["left"]["reference"], False),
                (result["outputs"]["right"]["reference"], 20),
                (result["result"]["reference"], 42),
            ):
                digest = artifact["blob_digest"].removeprefix("sha256:")
                raw = (cas / artifact["workspace_id"] / f"blob-{digest}").read_bytes()
                self.assertEqual(sha256(raw).hexdigest(), digest)
                self.assertEqual(len(raw), int(artifact["byte_count"]))
                self.assertEqual(json.loads(raw), expected)
            with database(db) as sql:
                self.assertEqual(sql.execute("SELECT count(*) FROM outcome_outbox").fetchone()[0], 2)
                (link,) = sql.execute("SELECT named_input FROM accepted WHERE task='consumer'").fetchone()
                self.assertEqual(json.loads(link)["reference"], result["outputs"]["right"]["reference"])
                for role in ("producer", "consumer"):
                    fence = result[role]["completion"]["fence"]
                    self.assertEqual(
                        sql.execute("SELECT id, worker, epoch FROM attempt WHERE task=?", [role]).fetchall(),
                        [(fence["attempt"], approval["worker_incarnation"], 1)],
                    )
            trace = marker.read_text()
            workers = [json.loads(line) for line in trace.splitlines()]
            self.assertEqual(len(workers), 2)
            for executable, isolated, no_site, environment in workers:
                self.assertEqual((executable, isolated, no_site),
                                 (str(Path(python).resolve()), 1, 1))
                # CPython may set LC_CTYPE itself while starting under C locale.
                self.assertLessEqual(set(environment), {"LC_CTYPE"})
            self.refuse_installed_operator(command, "NAMED_OPERATOR_NATIVE_REFUSED")
            self.assertEqual(marker.read_text(), trace)

            if inspect_status:
                self.check_installed_named_status(
                    native, shim, setup, original, result, config, revoke, selector,
                )

    def named_operator_approval(self, native, profile, db, original, config_path):
        deployment, producer, consumer = original
        with database(f"file:{db}?mode=ro", uri=True) as sql:
            (worker,) = sql.execute(
                "SELECT incarnation FROM worker WHERE logical_id='named-sdk-probe'"
            ).fetchone()
        return {
            "version": 1,
            "binding": {
                "deployment": deployment, "producer": producer, "consumer": consumer,
                **{
                    name: "sha256:" + sha256(file.read_bytes()).hexdigest()
                    for name, file in (
                        ("config_digest", config_path), ("profile_digest", profile),
                        ("native_digest", native),
                    )
                },
            },
            "worker_incarnation": worker,
            "expires_at_ms": time.time_ns() // 1_000_000 + 120_000,
            "revoked": False,
        }

    def original_named_binding(self, db, projection):
        # Test provisioner records this once, before any claim. Only the
        # private test provisioner reads the deployment singleton here.
        with database(f"file:{db}?mode=ro", uri=True) as sql:
            namespace, incarnation = sql.execute(
                "SELECT namespace, incarnation FROM deployment"
            ).fetchone()
        return (
            {"namespace": namespace, "incarnation": incarnation},
            projection["producer_invocation"]["id"], projection["consumer_invocation"]["id"],
        )

    def check_installed_named_status(
        self, native, shim, setup, original, accepted, config, revoke, selector,
    ):
        db = setup[-1]
        path = db.parent
        workspace, complete_cas = path / "workspace", path / "installed-cas"
        partial_db, partial_cas = path / "partial.db", path / "partial-cas"
        partial_cas.mkdir(mode=0o700)
        partial_origin = self.call([*setup[:-1], partial_db])
        partial_binding = self.original_named_binding(partial_db, partial_origin)
        partial_selector = retain_named_status_binding(partial_db, partial_binding)
        pending_db = path / "pending.db"
        pending_origin = self.call([*setup[:-1], pending_db])
        pending_binding = self.original_named_binding(pending_db, pending_origin)
        pending_selector = retain_named_status_binding(pending_db, pending_binding)
        partial_config = path / "partial-operator.json"
        partial_config.write_text(json.dumps(config | {
            "native_db": str(partial_db), "artifact_root": str(partial_cas),
            "incarnation": partial_binding[0]["incarnation"],
        }), encoding="utf-8")
        partial_config.chmod(0o600)
        approval_path = Path(f"{partial_db}.named-approval.json")
        approval = self.named_operator_approval(
            native, Path(config["profile"]), partial_db, partial_binding, partial_config,
        )
        command = [native, "__named_sqlite_operator", partial_config]
        # An unregistered incarnation must never reach a body. This is the
        # same pending pair, but a separate deployment to burn redemption in.
        wrong_db = path / "wrong-worker.db"
        wrong_origin = self.call([*setup[:-1], wrong_db])
        wrong_binding = self.original_named_binding(wrong_db, wrong_origin)
        wrong_config = path / "wrong-worker.json"
        wrong_config.write_text(json.dumps(config | {
            "native_db": str(wrong_db), "artifact_root": str(partial_cas),
            "incarnation": wrong_binding[0]["incarnation"],
        }), encoding="utf-8")
        wrong_config.chmod(0o600)
        wrong_approval = self.named_operator_approval(
            native, Path(config["profile"]), wrong_db, wrong_binding, wrong_config,
        )
        wrong_path = Path(f"{wrong_db}.named-approval.json")
        wrong_path.write_text(json.dumps(wrong_approval | {
            "worker_incarnation": approval["worker_incarnation"],
        }), encoding="utf-8")
        wrong_path.chmod(0o600)
        self.refuse_installed_operator(
            [native, "__named_sqlite_operator", wrong_config], "NAMED_OPERATOR_NATIVE_REFUSED",
        )
        with database(wrong_db) as sql:
            self.assertEqual(sql.execute("SELECT count(*) FROM attempt").fetchone(), (0,))
        # Trusted fixture code removes approval during the producer body,
        # after its release. Acceptance remains independent; the original
        # coordinator must not claim or release the consumer.
        approval_path.write_text(json.dumps(approval), encoding="utf-8")
        approval_path.chmod(0o600)
        revoke.write_text(str(approval_path), encoding="utf-8")
        self.refuse_installed_operator(command, "NAMED_OPERATOR_APPROVAL_REFUSED")
        self.assertFalse(approval_path.exists())
        approval_path.write_text(json.dumps(approval), encoding="utf-8")
        approval_path.chmod(0o600)
        self.refuse_installed_operator(command, "NAMED_OPERATOR_NATIVE_REFUSED")
        with database(f"file:{partial_db}?mode=ro", uri=True) as sql:
            producer = partial_binding[1]
            partial_commit, partial_outcome, partial_attempt = sql.execute(
                """SELECT a.commit_id, a.digest, t.id
                   FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                   WHERE (a.run,a.revision,a.task) = (?,?,?) AND a.succeeded = 1""",
                (producer["run"], producer["revision"], producer["task"]),
            ).fetchone()
            self.assertEqual(sql.execute("SELECT count(*) FROM accepted").fetchone(), (1,))
            self.assertEqual(sql.execute("SELECT count(*) FROM outcome_outbox").fetchone(), (1,))
            self.assertEqual(sql.execute("SELECT task, epoch FROM attempt").fetchall(), [("producer", 1)])

        unavailable_paths = (
            workspace, complete_cas, partial_cas, Path(config["profile"]),
            path / "operator.json", partial_config, approval_path,
            Path(f"{db}.named-approval.json"),
        )
        for unavailable in unavailable_paths:
            unavailable.rename(unavailable.with_suffix(".offline"))
        marker = path / "workers.jsonl"
        trace = marker.read_bytes()
        self.assertEqual(len(trace.splitlines()), 3)
        self.assertFalse((path / "named.py").exists())
        databases = (db, partial_db, pending_db)
        durable = {file: durable_sqlite_files(file) for file in databases}
        execution_files = [Path(f"{file}.named-execution.json") for file in (db, partial_db)]
        redemptions = {file: file.read_bytes() for file in execution_files}
        status_root = native.parent / ".named-status"
        provisioned = status_root / "reference.json"
        args = [native, "__named_sqlite_status", RETAINED_NAME]
        cli = [shim, "inspect", "--retained", RETAINED_NAME]
        bad_config = "INVALID_NAMED_OPERATOR_CONFIG"
        bad_reference = "NAMED_OPERATOR_REFERENCE_REFUSED"
        bad_native = "NAMED_OPERATOR_NATIVE_REFUSED"

        def refused(error, command=cli):
            self.refuse_installed_operator(command, error, cwd=path)

        provisioned.unlink()
        refused(bad_config)  # no fallback to the genuine redeemed marker
        self.refuse_installed_operator(args, bad_config, cwd=path)
        for malformed in (args[:-1], [*args, "extra"]):
            refused("INVALID_ARGUMENTS", malformed)

        outputs = {name: item["reference"] for name, item in accepted["outputs"].items()}
        for file, binding, entry in (
            (pending_db, pending_binding, pending_selector),
            (partial_db, partial_binding, partial_selector),
            (db, original, selector),
        ):
            with self.subTest(database=file.name):
                # Each fixture provisions only one reference at a time.
                private_json(provisioned, entry)
                deployment, producer, consumer = binding
                observed = self.call(cli, cwd=path)
                self.assertEqual(self.call(args, cwd=path), observed)
                self.assertEqual(observed["deployment"], deployment)
                self.assertEqual(observed["producer_invocation"], producer)
                self.assertEqual(observed["consumer_invocation"], consumer)
                self.assertEqual(observed["edge"], {"slot": "right", "parameter": "payload"})
                self.assertEqual(observed["outputs"], None if file == pending_db else outputs)
                if file == pending_db:
                    for field in ("producer", "consumer", "result"):
                        self.assertIsNone(observed[field])
                    # Synthetic interrupted redemption: neither absence nor
                    # ambiguous bytes can act as inspection or replay authority.
                    pending_marker = Path(f"{pending_db}.named-execution.json")
                    self.assertFalse(pending_marker.exists())
                    pending_marker.touch(mode=0o600)
                    self.assertEqual(self.call(cli, cwd=path), observed)
                    self.assertEqual(pending_marker.read_bytes(), b"")
                elif file == partial_db:
                    self.assertEqual(observed["producer"], {"completion": {
                        "commit": partial_commit, "outcome": partial_outcome, "status": "Succeeded",
                        "fence": {
                            "invocation": producer, "deployment": deployment, "epoch": 1,
                            "attempt": partial_attempt,
                            "worker_incarnation": approval["worker_incarnation"],
                        },
                    }})
                    self.assertIsNone(observed["consumer"])
                    self.assertIsNone(observed["result"])
                else:
                    for field in ("producer", "consumer", "result"):
                        self.assertEqual(observed[field], accepted[field])
                    self.assertEqual(self.call(cli, cwd=path), observed)

        for wrong in ("unknown-name", "Named-example-01", str(db), "../" + RETAINED_NAME):
            refused(bad_reference, [*cli[:-1], wrong])
        self.check_retained_arguments(shim, native, db, path)
        if os.environ.get("RF_NAMED_STATUS_CHECK_FOREIGN_UID") == "1":
            # Rootless subordinate UID: the command can start and traverse
            # the fixture, but its Linux identity is not the provisioner.
            path.chmod(0o711)
            try:
                refused(bad_config, [
                    "unshare", "--user", "--map-auto", "--map-current-user",
                    "--setuid", "1", "--setgid", "1", "--",
                    *cli,
                ])
            finally:
                path.chmod(0o700)
        refused("INVALID_ARGUMENTS", [*args[:2], db, *original[0].values(),
                                      *original[1].values(), original[2]["task"]])
        retained = Path(f"{db}.named-retained.json")
        retained_bytes = retained.read_bytes()
        alternate = Path(f"{partial_db}.named-retained.json").read_bytes()
        retained.unlink()
        refused(bad_reference)  # no fallback to the genuine marker or native rows
        try:
            retained.write_bytes(alternate)
            retained.chmod(0o600)
            refused(bad_reference)  # valid original pair, wrong independently pinned bytes
            retained.write_bytes(retained_bytes + b"\n")
            refused(bad_reference)  # exact byte pin, not just equivalent JSON
            original_retained = json.loads(retained_bytes)
            for change in (
                {"deployment": partial_binding[0]},
                {"consumer": original[2] | {"revision": "sha256:" + "0" * 64}},
                {"producer": original[2], "consumer": original[1]},
            ):
                # Conflicting native evidence even if the file matches its
                # configured digest (e.g. a provisioning error).
                private_json(retained, original_retained | {
                    "binding": original_retained["binding"] | change,
                })
                private_json(provisioned, selector | {
                    "binding_digest": "sha256:" + sha256(retained.read_bytes()).hexdigest(),
                })
                refused(bad_native)
        finally:
            retained.write_bytes(retained_bytes)
            private_json(provisioned, selector)

        for file, error in ((provisioned, bad_config), (retained, bad_reference), (db, bad_config)):
            mode = file.stat().st_mode & 0o777
            file.chmod(0o644)
            try:
                refused(error)
            finally:
                file.chmod(mode)
        alias = path / "alias.db"
        alias_retained = Path(f"{alias}.named-retained.json")
        alias_retained.write_bytes(retained_bytes)
        alias_retained.chmod(0o600)
        private_json(provisioned, selector | {"native_db": str(alias)})
        refused(bad_config)  # missing database is not an empty execution
        alias.symlink_to(db)
        refused(bad_config)
        alias.unlink()
        alias.hardlink_to(db)
        refused(bad_config)
        alias.unlink()
        private_json(provisioned, selector)
        public = subprocess.run(
            [shim, *args[1:]], cwd=path, capture_output=True,
            env=os.environ | {"PYTHONDONTWRITEBYTECODE": "1"},
        )
        self.assertNotEqual(public.returncode, 0, public.stdout)
        self.assertEqual(self.call(cli, cwd=path)["consumer"], accepted["consumer"])
        for file, snapshot in durable.items():
            self.assertEqual(durable_sqlite_files(file), snapshot)
        for file, original_bytes in redemptions.items():
            self.assertEqual(file.read_bytes(), original_bytes)
        self.assertEqual(marker.read_bytes(), trace)
        with database(f"file:{pending_db}?mode=ro", uri=True) as sql:
            self.assertEqual(sql.execute("SELECT count(*) FROM attempt").fetchone(), (0,))
        for unavailable in unavailable_paths:
            self.assertFalse(unavailable.exists(), unavailable)
        # Fault injection in the dedicated pending fixture. Exact owner
        # metadata is necessary, but missing native peer evidence still refuses.
        private_json(provisioned, pending_selector)
        with database(pending_db) as sql:
            sql.execute(
                "UPDATE invocation SET origin_required = 0, executable_origin = NULL"
                " WHERE task = 'consumer'"
            )
        refused(bad_native)
        self.assertEqual(marker.read_bytes(), trace)
        self.check_ordinary_inspect(shim, path)

    def check_retained_arguments(self, shim, native, db, path):
        selector = ("--retained", RETAINED_NAME)
        for flags in (
            ("--retained",),
            (*selector, "--db", db),
            ("--db", db, *selector),
            ("--db", "--retained"),
            (*selector, "--postgres"),
            ("--postgres", *selector),
            (*selector, *selector),
            (*selector, "project.py"),
            (*selector, "--yaml", "project.yaml"),
            (*selector, "--artifact-root", path),
            (*selector, "--workers", "1"),
        ):
            with self.subTest(arguments=flags):
                for entry in (shim, native):
                    result = subprocess.run(
                        [entry, "inspect", *flags], cwd=path, capture_output=True,
                        text=True,
                    )
                    self.assertEqual((result.returncode, result.stdout), (2, ""))
                    self.assertIn(
                        "invalid command arguments" if entry == shim else "usage:",
                        result.stderr,
                    )
        self.refuse_installed_operator(
            [shim, "run", *selector], "NAMED_OPERATOR_LAUNCH_SELECTION_REFUSED", cwd=path,
        )
        for verb in ("resume", "rerun"):
            result = subprocess.run(
                [shim, verb, *selector], cwd=path, capture_output=True,
                text=True,
            )
            self.assertEqual((result.returncode, result.stdout), (2, ""))
            self.assertIn("invalid command arguments", result.stderr)

    def check_public_named_launch(
        self, path, native, shim, setup, plan, original, status, config, config_path,
        trace, lose_reply, revoke, python,
    ):
        db = setup[-1]
        run = [shim, "run", "--retained", RETAINED_NAME]
        inspect = [shim, "inspect", "--retained", RETAINED_NAME]
        status_path = native.parent / ".named-status/reference.json"
        launch_root = native.parent / ".named-launch"
        launch_path = launch_root / "reference.json"
        selection_error = "NAMED_OPERATOR_LAUNCH_SELECTION_REFUSED"
        approval_error = "NAMED_OPERATOR_APPROVAL_REFUSED"
        native_error = "NAMED_OPERATOR_NATIVE_REFUSED"
        marker = Path(f"{db}.named-execution.json")
        approval_path = Path(f"{db}.named-approval.json")

        def refuse(error, command=run):
            self.refuse_installed_operator(command, error, cwd=path)

        def provision_launch(status, config_path):
            launch = status | {"owner_uid": os.geteuid(), "config": str(config_path)}
            private_json(launch_path, launch)
            return launch

        def approval_for(db, original, config_path):
            legacy = self.named_operator_approval(
                native, Path(config["profile"]), db, original, config_path,
            )
            return legacy | {
                "version": 2,
                "launch_selector_digest": "sha256:" + sha256(launch_path.read_bytes()).hexdigest(),
            }

        before = durable_sqlite_files(db)
        pending = self.call(inspect, cwd=path)
        self.assertIsNone(pending["producer"])
        self.assertIsNone(pending["consumer"])
        refuse(selection_error)  # passive selection is not launch provisioning
        launch_root.mkdir(mode=0o700)
        launch = provision_launch(status, config_path)
        refuse(approval_error)  # still no approval
        approval = approval_for(db, original, config_path)
        private_json(approval_path, self.named_operator_approval(
            native, Path(config["profile"]), db, original, config_path,
        ))
        refuse(approval_error)  # even valid private-operator approval is not launch approval
        for changed in (
            approval | {"expires_at_ms": 1},
            approval | {"revoked": True},
            approval | {"binding": approval["binding"] | {"consumer": original[1]}},
            approval | {"binding": approval["binding"] | {"producer": original[2]}},
            approval | {"launch_selector_digest": status["binding_digest"]},
        ):
            private_json(approval_path, changed)
            refuse(approval_error)
        private_json(approval_path, approval)
        refuse(approval_error, [native, "__named_sqlite_operator", config_path])
        private_json(launch_path, launch | {"owner_uid": os.geteuid() + 1})
        refuse(selection_error)
        private_json(launch_path, launch)
        if os.environ.get("RF_NAMED_STATUS_CHECK_FOREIGN_UID") == "1":
            path.chmod(0o711)
            try:
                refuse(selection_error, [
                    "unshare", "--user", "--map-auto", "--map-current-user",
                    "--setuid", "1", "--setgid", "1", "--", *run,
                ])
            finally:
                path.chmod(0o700)
        for wrong in ("unknown", str(db), "../" + RETAINED_NAME):
            refuse(selection_error, [*run[:-1], wrong])
        for args in (
            ("--retained",), (*run[2:], *run[2:]), (*run[2:], "--db", db),
            ("--db", db, *run[2:]), (*run[2:], "--postgres"), (*run[2:], "project.py"),
            (*run[2:], "--yaml", "project.yaml"),
            (*run[2:], "--artifact-root", path), (*run[2:], "--workers", "1"),
            (*run[2:], "--max-attempts", "1"),
        ):
            for entry in (shim, native):
                denied = subprocess.run(
                    [entry, "run", *args], cwd=path, capture_output=True, text=True,
                )
                self.assertEqual((denied.returncode, denied.stdout), (2, ""))
                self.assertIn("invalid command arguments" if entry == shim else "usage:", denied.stderr)
        retained_path = Path(f"{db}.named-retained.json")
        exact_binding = retained_path.read_bytes()
        substituted = json.loads(exact_binding)
        substituted["binding"]["producer"], substituted["binding"]["consumer"] = original[2], original[1]
        private_json(retained_path, substituted)
        refuse(selection_error)
        provision_launch(status | {
            "binding_digest": "sha256:" + sha256(retained_path.read_bytes()).hexdigest(),
        }, config_path)
        private_json(approval_path, approval_for(db, original, config_path))
        refuse(native_error)  # matching metadata hash still cannot substitute native roles
        retained_path.write_bytes(exact_binding)
        private_json(launch_path, launch)
        private_json(approval_path, approval)
        private_json(config_path, config | {"slot": "left"})
        refuse("PORT_CONSUMER_EDGE_MISMATCH")
        private_json(config_path, config)
        self.assertFalse(trace.exists())
        self.assertFalse(marker.exists())
        self.assertEqual(durable_sqlite_files(db), before)

        # Two independent callers, one original execution and one body per role.
        with subprocess.Popen(run, cwd=path, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as a:
            with subprocess.Popen(run, cwd=path, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as b:
                outcomes = [(p.communicate(), p.returncode) for p in (a, b)]
        self.assertEqual(sorted(code == 0 for _, code in outcomes), [False, True])
        [(out, err)] = [streams for streams, code in outcomes if code == 0]
        self.assertEqual(err, b"")
        accepted = json.loads(out)
        self.assertEqual(accepted["edge"], {"slot": "right", "parameter": "payload"})
        self.assertEqual(accepted["result"]["codec"], plan["consumer_result_codec"])
        cas = Path(config["artifact_root"])
        for ref, expected in (
            (accepted["outputs"]["left"]["reference"], False),
            (accepted["outputs"]["right"]["reference"], 20),
            (accepted["result"]["reference"], 42),
        ):
            digest = ref["blob_digest"].removeprefix("sha256:")
            raw = (cas / ref["workspace_id"] / f"blob-{digest}").read_bytes()
            self.assertEqual((sha256(raw).hexdigest(), len(raw)), (digest, int(ref["byte_count"])))
            self.assertEqual(type(json.loads(raw)), type(expected))
            self.assertEqual(json.loads(raw), expected)
        self.assertEqual(marker.read_bytes(), approval_path.read_bytes())
        after = durable_sqlite_files(db)
        refuse(native_error)
        observed = self.call(inspect, cwd=path)
        for role, invocation in zip(("producer", "consumer"), original[1:]):
            self.assertEqual(observed[role], accepted[role])
            fence = accepted[role]["completion"]["fence"]
            self.assertEqual((fence["deployment"], fence["invocation"]), (original[0], invocation))
            self.assertEqual((fence["epoch"], fence["worker_incarnation"]),
                             (1, approval["worker_incarnation"]))
        self.assertEqual(observed["result"], accepted["result"])
        self.assertEqual(durable_sqlite_files(db), after)
        with database(db) as sql:
            self.assertEqual(sql.execute("SELECT count(*) FROM outcome_outbox").fetchone(), (2,))
            (link,) = sql.execute("SELECT named_input FROM accepted WHERE task='consumer'").fetchone()
            self.assertEqual(json.loads(link)["reference"], accepted["outputs"]["right"]["reference"])
        workers = [json.loads(line) for line in trace.read_text().splitlines()]
        self.assertEqual(len(workers), 2)
        for executable, isolated, no_site, environment in workers:
            self.assertEqual((executable, isolated, no_site), (str(Path(python).resolve()), 1, 1))
            self.assertLessEqual(set(environment), {"LC_CTYPE"})

        for fault, attempts, accepted_roles in (
            ("spent", [], []),
            ("producer", ["producer"], []),
            ("consumer", ["producer", "consumer"], ["producer"]),
            ("revoked", ["producer"], ["producer"]),
        ):
            with self.subTest(fault=fault):
                fresh = path / f"{fault}.db"
                projected = self.call([*setup[:-1], fresh])
                binding = self.original_named_binding(fresh, projected)
                status = retain_named_status_binding(fresh, binding)
                private_json(status_path, status)
                fresh_config = path / f"{fault}.json"
                private_json(fresh_config, config | {
                    "native_db": str(fresh), "incarnation": binding[0]["incarnation"],
                })
                provision_launch(status, fresh_config)
                current = Path(f"{fresh}.named-approval.json")
                private_json(current, approval_for(fresh, binding, fresh_config))
                spent = Path(f"{fresh}.named-execution.json")
                if fault == "spent":
                    spent.touch(mode=0o600)
                elif fault == "revoked":
                    revoke.write_text(str(current))
                else:
                    lose_reply.write_text(fault)
                previous = trace.read_bytes()
                first = subprocess.run(run, cwd=path, capture_output=True)
                self.assertNotEqual(first.returncode, 0, first.stdout + first.stderr)
                self.assertEqual(first.stdout, b"")
                self.assertTrue(spent.exists())
                if fault == "revoked":
                    self.assertFalse(current.exists())
                    private_json(current, approval_for(fresh, binding, fresh_config))
                    revoke.unlink()
                elif fault != "spent":
                    lose_reply.unlink()
                self.assertEqual(len(trace.read_bytes()[len(previous):].splitlines()), len(attempts))
                failure = durable_sqlite_files(fresh)
                redemption = spent.read_bytes()
                seen = trace.read_bytes()
                status_read = self.call(inspect, cwd=path)
                self.assertIsNone(status_read["consumer"])
                self.assertEqual(status_read["producer"] is not None, bool(accepted_roles))
                refuse(approval_error if fault == "spent" else native_error)
                if fault == "spent":
                    private_json(current, self.named_operator_approval(
                        native, Path(config["profile"]), fresh, binding, fresh_config,
                    ))
                    refuse(approval_error, [native, "__named_sqlite_operator", fresh_config])
                self.assertEqual(durable_sqlite_files(fresh), failure)
                self.assertEqual(spent.read_bytes(), redemption)
                self.assertEqual(trace.read_bytes(), seen)
                with database(fresh) as sql:
                    self.assertEqual(sql.execute("SELECT task FROM attempt WHERE epoch = 1 ORDER BY task DESC").fetchall(),
                                     [(role,) for role in attempts])
                    self.assertEqual(sql.execute("SELECT task FROM accepted").fetchall(),
                                     [(role,) for role in accepted_roles])

    def check_ordinary_inspect(self, shim, path):
        source, db = path / "ordinary.py", path / "ordinary.db"
        source.write_text("from rflow.local import task\n@task\ndef one():\n    return False\n")
        accepted = self.call([shim, "run", source, "--db", db], cwd=path)
        self.assertIs(accepted["tasks"]["one"]["value"], False)
        source.unlink()
        snapshot = durable_sqlite_files(db)
        self.assertEqual(self.call([shim, "inspect", "--db", db], cwd=path), accepted)
        self.assertEqual(durable_sqlite_files(db), snapshot)

    def refuse_installed_operator(self, command, error, *, cwd=None):
        result = subprocess.run(
            command, cwd=cwd or command[-1].parent, capture_output=True, text=True,
        )
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(result.stderr, f"flow-local: {error}\n")

    def test_sdk_native_permission_resolves_only_the_exact_producer(self):
        with tempfile.TemporaryDirectory(prefix="named-native-resolve-") as tmp:
            path = Path(tmp)
            marker = path / "module-evaluated"
            body = path / "body-called"
            observed_source = (
                "from pathlib import Path\n"
                "import sys\n"
                "if any('NATIVE_RESOLVE_CAPABILITY =' in arg for arg in sys.orig_argv):\n"
                f"    with Path({str(marker)!r}).open('a') as marker:\n"
                "        marker.write('module\\n')\n"
                + SOURCE.replace("    return ", f"    Path({str(body)!r}).touch()\n    return ")
            )
            native, _, _, _ = self.check_construction(
                path, "right", verify_loader=False, source_text=observed_source
            )
            for mode in (
                "exact", "role", "source", "sdk", "abi", "fence", "channel",
                "workspace-payload", "action", "expired-frame", "expire",
                "peer-pin", "retained-fence", "lost-response",
            ):
                with self.subTest(mode=mode):
                    marker.unlink(missing_ok=True)
                    db = path / f"resolve-{mode}.db"
                    self.call([*native[:-1], db])
                    command = [
                        native[0], "named-native-resolve", *native[2:-1], db,
                        os.environ["RF_NAMED_PLAN_PYTHON"], mode,
                    ]
                    if mode == "exact":
                        self.assertEqual(self.call(command), {
                            "state": "PRODUCER_RESOLVED", "body_called": False,
                            "outputs_exposed": False,
                        })
                        self.assertEqual(marker.read_text(), "module\n")
                    elif mode in ("expire", "peer-pin", "retained-fence"):
                        self.refuse_resolve_at_release(command, db, mode, marker)
                    elif mode == "lost-response":
                        self.assert_refused(command, "NAMED_RESOLVE_UNKNOWN")
                    else:
                        self.assert_refused(command, "NAMED_NATIVE_PREIMPORT_REFUSED")
                    if mode not in ("exact", "lost-response"):
                        self.assertFalse(marker.exists())
                    if mode == "lost-response":
                        self.assertEqual(marker.read_text(), "module\n")
                        before = marker.read_bytes()
                        self.assert_refused(command, "NAMED_NATIVE_PREIMPORT_NO_ATTEMPT")
                        self.assertEqual(marker.read_bytes(), before)
                    self.assertFalse(body.exists())
                    with database(db) as sql:
                        self.assertEqual(sql.execute("SELECT task, epoch FROM attempt").fetchall(),
                                         [("producer", 1)])
                        for table in ("accepted", "outcome_outbox"):
                            self.assertEqual(sql.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)

    def refuse_resolve_at_release(self, command, db, mode, marker):
        with subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        ) as child:
            try:
                self.expect_preimport_state(child, "NAMED_RESOLVE_BEFORE_PERMISSION")
                self.assertFalse(marker.exists())
                if mode == "retained-fence":
                    with database(db) as sql:
                        sql.execute(
                            """UPDATE attempt SET worker = (
                               SELECT incarnation FROM worker WHERE logical_id = 'named-sdk-probe'
                               )"""
                        )
                else:
                    self.change_preimport_state(db, "lease" if mode == "expire" else "peer")
                stdout, stderr = child.communicate("release\n")
                self.assertEqual(
                    (child.returncode, stdout, stderr),
                    (1, "", "NAMED_NATIVE_PREIMPORT_REFUSED\n"),
                )
            finally:
                if child.poll() is None:
                    child.kill()

    def test_sdk_preimport_binds_native_attempt_without_releasing_it(self):
        with tempfile.TemporaryDirectory(prefix="named-preimport-") as tmp:
            native, retained, _, _ = self.check_construction(Path(tmp), "right", verify_loader=False)
            for fault in (None, "lease", "peer", "lease-after-bind", "lost-owner"):
                with self.subTest(fault=fault):
                    db = native[-1].with_name(f"preimport-{fault}.db")
                    self.call([*native[:-1], db])
                    command = [
                        native[0], "named-native-preimport", *native[2:-1], db,
                        os.environ["RF_NAMED_PLAN_PYTHON"],
                    ]
                    with subprocess.Popen(
                        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE, text=True,
                    ) as child:
                        try:
                            self.expect_preimport_state(child, "NAMED_PREIMPORT_BEFORE_BIND")
                            if fault in (None, "lease-after-bind", "lost-owner"):
                                child.stdin.write("release\n")
                                child.stdin.flush()
                                self.expect_preimport_state(
                                    child, "NAMED_PREIMPORT_BEFORE_RELEASE_CHECK"
                                )
                            if fault == "lost-owner":
                                child.kill()
                                child.communicate()
                            else:
                                self.change_preimport_state(db, fault)
                                child.stdin.write("release\n")
                                child.stdin.flush()
                                stdout, stderr = child.communicate()
                                if fault is None:
                                    self.assertEqual(child.returncode, 0, stderr)
                                    result = json.loads(stdout)
                                    self.assertEqual(result["state"], "NAMED_PREIMPORT_BOUND")
                                    self.assertIs(result["execution_authorized"], False)
                                    self.assertEqual(result["fence"]["epoch"], 1)
                                    self.assertEqual(
                                        result["selector"],
                                        {"module": retained["module"], "qualname": retained["producer_qualname"]},
                                    )
                                    self.assertEqual(result["source_digest"], retained["source_digest"])
                                    self.assertEqual(result["sdk_digest"], retained["sdk_bundle"]["digest"])
                                else:
                                    self.assertEqual(
                                        (child.returncode, stdout, stderr),
                                        (1, "", "NAMED_NATIVE_PREIMPORT_REFUSED\n"),
                                    )
                        finally:
                            if child.poll() is None:
                                child.kill()
                    self.assert_refused(command, "NAMED_NATIVE_PREIMPORT_NO_ATTEMPT")
                    with database(db) as sql:
                        self.assertEqual(
                            sql.execute("SELECT task, epoch FROM attempt").fetchall(),
                            [("producer", 1)],
                        )
                        self.assertEqual(sql.execute("SELECT count(*) FROM accepted").fetchone()[0], 0)

    def expect_preimport_state(self, child, state):
        self.assertTrue(select.select([child.stdout], [], [])[0])
        self.assertEqual(json.loads(child.stdout.readline())["state"], state)

    def change_preimport_state(self, db, fault):
        with database(db) as sql:
            if fault in ("lease", "lease-after-bind"):
                sql.execute("UPDATE attempt SET deadline = 0")
            if fault == "peer":
                sql.execute(
                    "UPDATE invocation SET executable_origin = ? WHERE task = 'consumer'",
                    (b"changed",),
                )

    def check_construction(self, path, slot, *, verify_loader=True, source_text=SOURCE):
        workspace = path / "workspace"
        self.call(
            [
                self.flow,
                "init",
                "--workspace",
                workspace,
                "--profile",
                PROFILE,
                "--candidate-profile",
                "--intent",
                "command:r128:" + "a" * 32,
                "--json",
            ]
        )
        capture_policy = self.call(
            [self.policy, "describe-capture", workspace, PROFILE, "unused", "unused"]
        )
        code = source_text.replace('producer()["right"]', f'producer()["{slot}"]')
        source = path / "named.py"
        source.write_text(code, encoding="utf-8")
        request = path / "request.json"
        request.write_text(
            json.dumps(
                {
                    "source_path": str(source),
                    "interpreter": os.environ["RF_NAMED_PLAN_PYTHON"],
                    "cwd": str(path),
                    "capture_policy_id": capture_policy["record_id"],
                }
            ),
            encoding="utf-8",
        )
        build = [self.builder, "build", workspace, PROFILE, request, "--trust-project"]
        result = self.call(build)
        retained = result["receipt"]
        bindings = retained["bindings"]
        definition_id = retained["definition"]["record_id"]
        self.assertEqual(retained["state"], "COMMITTED")
        self.assertIs(result["execution_authorized"], False)
        cut = int(retained["committed_sequence"])
        selector = {
            "construction_id": retained["intent_id"],
            "request_digest": retained["request_digest"],
            "cut": cut,
            "definition_id": definition_id,
            "producer": "producer",
            "slot": slot,
            "consumer": "consumer",
            "parameter": "payload",
        }
        selection_file = path / "selection.json"
        selection_file.write_text(json.dumps(selector), encoding="utf-8")
        read = [self.builder, "named-plan", workspace, PROFILE, selection_file]
        source.unlink()
        initial = self.call(read)
        # Reacquire the writer generation via exact construction replay. This
        # does not run the builder or require the author's original file.
        self.assertIs(self.call(build)["replayed"], True)
        self.assertEqual(self.call(read), initial)
        if verify_loader:
            self.check_verified_loader(read, slot)
        with database(f"file:{workspace}/metadata.sqlite?mode=ro", uri=True) as db:
            workspace_id, generation, head = db.execute(
                "SELECT workspace_id,generation,last_sequence FROM workspace_header"
            ).fetchone()
            self.assertGreater(generation, int(retained["owner_generation"]))
            self.assertGreater(head, cut)
            for table in ("runtime_admissions", "task_completions"):
                self.assertEqual(
                    db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM records WHERE domain IN ('asset_binding','result')"
                ).fetchone()[0],
                0,
            )
            environment = json.loads(
                db.execute(
                    "SELECT canonical_body FROM records WHERE record_id=?",
                    (bindings["environment_id"],),
                ).fetchone()[0]
            )
        (sdk_bundle,) = [
            entry
            for entry in environment["dependency_files"]
            if entry["path"] == "builtin:rflow/bundle-v1"
        ]
        self.assertEqual(sdk_bundle["role"], "TRUSTED_BOOTSTRAP")
        self.assertGreater(int(sdk_bundle["size_bytes"]), 0)
        codec = {"id": "json", "version": 1, "max_bytes": 16 * 1024 * 1024}
        source_hash = sha256(code.encode()).hexdigest()
        self.assertEqual(
            initial,
            {
                "workspace": workspace_id,
                "construction_id": retained["intent_id"],
                "construction_request_digest": retained["request_digest"],
                "construction_cut": cut,
                "definition_id": definition_id,
                "source_snapshot_id": bindings["source_id"],
                "source_digest": f"sha256:{source_hash}",
                "implementation_identity": retained["implementation_identity"],
                "environment_id": bindings["environment_id"],
                "abi": environment["abi"],
                "sdk_bundle": sdk_bundle,
                "module": "rustflow_captured",
                "producer_qualname": "producer.__wrapped__",
                "consumer_qualname": "consumer.__wrapped__",
                "selected_output": {
                    "owner": {"definition_id": definition_id, "task_path": "producer"},
                    "direction": "output",
                    "kind": "named_output",
                    "name": slot,
                },
                "consumer_input": {
                    "owner": {"definition_id": definition_id, "task_path": "consumer"},
                    "direction": "input",
                    "name": "payload",
                },
                "slots": {"left": codec, "right": codec},
                "consumer_result_codec": codec,
                "private_consumer_selection": "PORT_EXECUTABLE_ENVIRONMENT_MISMATCH",
                "execution_authorized": False,
            },
        )
        native_db = path / "named-native.db"
        native = [
            self.builder,
            "named-native-plan",
            workspace,
            PROFILE,
            selection_file,
            native_db,
        ]
        wrong = selector | {"slot": "right" if slot == "left" else "left"}
        selection_file.write_text(json.dumps(wrong), encoding="utf-8")
        self.assert_refused(native, "PORT_CONSUMER_EDGE_MISMATCH")
        self.assertFalse(native_db.exists())
        selection_file.write_text(json.dumps(selector), encoding="utf-8")
        capture = workspace / f"source-{source_hash}.utf8"
        result = self.native_without_capture(native, capture)
        self.check_native_projection(result, initial, native_db, "retained")
        sibling = "right" if slot == "left" else "left"
        for change, error in (
            ({"cut": cut - 1}, "PORT_CONSTRUCTION_NOT_AT_CUT"),
            ({"cut": head}, "PORT_CONSTRUCTION_NOT_AT_CUT"),
            ({"slot": sibling}, "PORT_CONSUMER_EDGE_MISMATCH"),
            (
                {"request_digest": "sha256:" + "f" * 64},
                "PORT_NAMED_CONSTRUCTION_MISMATCH",
            ),
            (
                {"definition_id": "definition:sha256:" + "f" * 64},
                "PORT_CONSUMER_DEFINITION_MISMATCH",
            ),
        ):
            selection_file.write_text(json.dumps(selector | change), encoding="utf-8")
            self.assert_refused(read, error)
        selection_file.write_text(json.dumps(selector), encoding="utf-8")
        return native, initial, (read, capture, code), result

    def native_without_capture(self, command, capture):
        with subprocess.Popen(
            [*command, "--after-named-proof"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        ) as child:
            try:
                self.assertTrue(select.select([child.stdout], [], [])[0])
                self.assertEqual(
                    json.loads(child.stdout.readline())["state"], "NAMED_PROOF_CHECKED"
                )
                moved = capture.with_suffix(".unavailable")
                capture.rename(moved)
                try:
                    stdout, stderr = child.communicate("release\n")
                finally:
                    moved.rename(capture)
                self.assertEqual(child.returncode, 0, stdout + stderr)
                return json.loads(stdout)
            finally:
                if child.poll() is None:
                    child.kill()

    def check_producer_attempt(self, native, capture):
        claim_db = native[-1]
        command = [native[0], "named-native-producer-attempt", *native[2:]]
        result = self.native_without_capture(command, capture)
        self.assertIs(result["execution_authorized"], False)
        fence = result["fence"]
        self.assertEqual(fence["epoch"], 1)
        self.assertEqual(fence["invocation"]["task"], "producer")
        self.assertEqual(
            result["origin_pin"][1]["edge"],
            {"producer": "producer", "slot": "right", "consumer": "consumer", "parameter": "payload"},
        )
        self.assertGreater(result["lease_until_ms"], 0)
        with database(f"file:{claim_db}?mode=ro", uri=True) as db:
            self.assertEqual(
                db.execute("SELECT task, epoch, state FROM invocation ORDER BY task").fetchall(),
                [("consumer", 0, "ready"), ("producer", 1, "held")],
            )
            self.assertEqual(
                db.execute(
                    """SELECT id, worker, deployment, task, epoch, state,
                              dispatch_gate, named_input
                       FROM attempt"""
                ).fetchall(),
                [(fence["attempt"], fence["worker_incarnation"],
                  fence["deployment"]["incarnation"], "producer", 1, "held", None, None)],
            )
            (pin,) = db.execute(
                "SELECT executable_origin FROM invocation WHERE task = 'producer'"
            ).fetchone()
            self.assertEqual(pin, canonical(result["origin_pin"]))
            self.assertEqual(
                fence["invocation"]["revision"], f"sha256:{sha256(pin).hexdigest()}"
            )
            for table in ("accepted", "outcome_outbox"):
                self.assertEqual(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)

    def damage_capture(self, capture_probe):
        read, capture, code = capture_probe
        capture.chmod(0o600)
        capture.write_text(code.replace("20", "21"), encoding="utf-8")
        self.assert_refused(read, "CORRUPT_SOURCE_BYTES")

    def assert_refused(self, command, error):
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(
            (result.returncode, result.stdout, result.stderr), (1, "", error + "\n")
        )

    def check_native_projection(self, result, retained, db, submission):
        self.assertEqual(result["submission"], submission)
        self.assertIs(result["execution_authorized"], False)
        with database(f"file:{db}?mode=ro", uri=True) as connection:
            rows = connection.execute(
                """SELECT task, output_contract, inputs, predecessors, epoch, state,
                          origin_required, executable_origin, named_returns
                   FROM invocation ORDER BY task"""
            ).fetchall()
            for table in ("attempt", "accepted", "outcome_outbox", "preview_object_plan"):
                self.assertEqual(
                    connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
                )
        consumer_row, producer_row = rows
        self.assertEqual(consumer_row[3:7], ('["producer"]', 0, "ready", 1))
        self.assertEqual(producer_row[3:7], ("[]", 0, "ready", 1))
        self.assertEqual(producer_row[7], consumer_row[7])
        format_id, pin = json.loads(producer_row[7])
        self.assertEqual(format_id, "rustflow/native-sdk-named-origin/v1")
        self.assertEqual(producer_row[7], canonical([format_id, pin]))
        self.assertEqual(pin["workspace"], retained["workspace"])
        self.assertEqual(pin["construction_id"], retained["construction_id"])
        self.assertEqual(pin["request_digest"], retained["construction_request_digest"])
        self.assertEqual(pin["cut"], retained["construction_cut"])
        self.assertEqual(pin["definition_id"], retained["definition_id"])
        self.assertEqual(
            pin["loader"]["source_snapshot_id"], retained["source_snapshot_id"]
        )
        self.assertEqual(pin["loader"]["source_digest"], retained["source_digest"])
        self.assertEqual(pin["loader"]["environment_id"], retained["environment_id"])
        self.assertEqual(pin["loader"]["sdk"], retained["sdk_bundle"])
        self.assertEqual(pin["loader"]["abi"], retained["abi"])
        self.assertEqual(pin["producer"]["qualname"], retained["producer_qualname"])
        self.assertEqual(pin["producer"]["slots"], retained["slots"])
        self.assertEqual(pin["consumer"]["qualname"], retained["consumer_qualname"])
        self.assertEqual(pin["consumer"]["codec"], retained["consumer_result_codec"])
        self.assertEqual(
            pin["edge"],
            {
                "producer": "producer",
                "slot": retained["selected_output"]["name"],
                "consumer": "consumer",
                "parameter": "payload",
            },
        )
        producer, consumer = (
            result[f"{role}_invocation"] for role in ("producer", "consumer")
        )
        self.assertEqual(producer["id"]["task"], "producer")
        self.assertEqual(consumer["id"]["task"], "consumer")
        revision = f"sha256:{sha256(producer_row[7]).hexdigest()}"
        for invocation, row in ((producer, producer_row), (consumer, consumer_row)):
            self.assertEqual(invocation["id"]["revision"], revision)
            self.assertEqual(invocation["definition"], revision)
            self.assertEqual(
                row[:3],
                (invocation["id"]["task"], invocation["output_contract"], invocation["inputs"]),
            )
        self.assertEqual(producer["output_contract"], result["named_output_contract"])
        self.assertEqual(
            producer["output_contract"], f"sha256:{sha256(producer_row[8]).hexdigest()}"
        )
        self.assertEqual(consumer["inputs"], result["selected_input"])
        self.assertIsNone(consumer_row[8])
        managed_digest = sha256(
            b"rustflow/native-sdk-named-managed-return/v1\0"
            + canonical(retained["consumer_result_codec"])
        )
        self.assertEqual(consumer["output_contract"], f"sha256:{managed_digest.hexdigest()}")
        named_input = [
            "payload",
            {key: producer["id"][key] for key in ("run", "revision", "task")},
            {
                "owner": {"definition_id": f"definition:{revision}", "task_path": "producer"},
                "direction": "output",
                "name": retained["selected_output"]["name"],
                "kind": "named_output",
            },
        ]
        # LocalNamedInput's v1 preimage uses its ordered serde wire form.
        encoded_input = json.dumps(named_input, separators=(",", ":")).encode()
        digest = sha256(b"rustflow/local-preview/named-input/v1\0" + encoded_input)
        self.assertEqual(consumer["inputs"], f"sha256:{digest.hexdigest()}")

    def check_damaged_native_pair(self, native):
        db = native[-1]
        with database(db) as connection:
            (pin,) = connection.execute(
                "SELECT executable_origin FROM invocation WHERE task = 'consumer'"
            ).fetchone()
        format_id, evidence = json.loads(pin)
        evidence["consumer"]["codec"]["max_bytes"] -= 1
        for column, altered in (
            ("output_contract", "sha256:" + "f" * 64),
            ("inputs", "sha256:" + "e" * 64),
            ("predecessors", "[]"),
            ("executable_origin", canonical([format_id, evidence])),
        ):
            with self.subTest(damaged_pin=column), database(db) as connection:
                (original,) = connection.execute(
                    f"SELECT {column} FROM invocation WHERE task = 'consumer'"
                ).fetchone()
                update = f"UPDATE invocation SET {column} = ? WHERE task = 'consumer'"
                connection.execute(update, [altered])
                connection.commit()
                self.assert_refused(native, "NAMED_NATIVE_REPLAY")
                self.assertEqual(
                    connection.execute(
                        f"SELECT {column} FROM invocation WHERE task = 'consumer'"
                    ).fetchone()[0],
                    altered,
                )
                connection.execute(update, [original])
        with database(db) as connection:
            connection.execute("DELETE FROM invocation WHERE task = 'consumer'")
            connection.commit()
            self.assert_refused(native, "NAMED_NATIVE_REPLAY")
            self.assertEqual(
                connection.execute("SELECT task FROM invocation").fetchall(),
                [("producer",)],
            )

    def check_verified_loader(self, read, slot):
        python = os.environ["RF_NAMED_PLAN_PYTHON"]
        fixture = Path(__file__).parent / "fixtures/named_sdk_loader.py"
        for mode, refusal in (
            ("exact", None),
            ("source", "BOOTSTRAP_PROTOCOL_REJECTED"),
            ("sdk-digest", "SDK_HANDLE_REFUSED"),
            ("sdk-size", "SDK_HANDLE_REFUSED"),
            ("abi", "NAMED_FIXTURE_INTERPRETER_MISMATCH"),
            ("image", "NAMED_FIXTURE_INTERPRETER_MISMATCH"),
        ):
            with self.subTest(loader=mode):
                sender, receiver = socket.socketpair()
                with (
                    sender,
                    receiver,
                    subprocess.Popen(
                        [
                            python,
                            "-I",
                            "-S",
                            "-B",
                            fixture,
                            ROOT / "python/rflow/_worker",
                            mode,
                        ],
                        stdin=receiver,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                    ) as child,
                ):
                    receiver.close()
                    sent = subprocess.run(
                        [*read, python],
                        stdin=sender,
                        capture_output=True,
                        text=True,
                    )
                    sender.close()
                    out, err = child.communicate()
                self.assertEqual(sent.returncode, 0, sent.stderr + err)
                if refusal is None:
                    self.assertEqual((child.returncode, err), (0, ""))
                    self.assertEqual(
                        json.loads(out),
                        {"resolved": ["producer", "consumer"], "slot": slot},
                    )
                else:
                    self.assertEqual(
                        (child.returncode, out, err), (1, "", refusal + "\n")
                    )
