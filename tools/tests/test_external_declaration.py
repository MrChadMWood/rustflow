"""Native external metadata declarations preserve explicit reference strength."""

import copy
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest

import test_alias_declaration as fixture
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = fixture.fixture.fixture.fixture.ROOT
PROFILE = fixture.fixture.fixture.fixture.PROFILE


# Registry, resolution and declaration oracles, not elapsed time: each workspace
# binds the candidate with only its wall-clock lifetimes raised (wall_clock_profile.py).
@wall_clock_incidental
class ExternalDeclaration(unittest.TestCase):
    setUpClass = classmethod(fixture.AliasDeclaration.setUpClass.__func__)
    setUp = fixture.AliasDeclaration.setUp
    argv = fixture.AliasDeclaration.argv
    call = fixture.AliasDeclaration.call
    capture = fixture.AliasDeclaration.capture
    run_asset = fixture.AliasDeclaration.run_asset
    resolve = fixture.AliasDeclaration.resolve
    alias = fixture.AliasDeclaration.alias
    alias_request = fixture.AliasDeclaration.alias_request
    counts = fixture.AliasDeclaration.counts
    register = fixture.AliasDeclaration.register
    asset_record = fixture.AliasDeclaration.asset_record

    def request(self, name="external", locator="https://example.invalid/data"):
        return dict(
            key=dict(namespace="demo", path=[name]),
            reference=dict(
                namespace="sdk",
                account_scope="local",
                resource_scope="local",
                locator=locator,
                read_binding="LOCATION_ONLY",
                version_id=None,
                native_result_id=None,
                schema_id=None,
                observed_at_ms="100",
                expires_at_ms="200",
                integrity_digest=None,
                observation_ids=[],
                read_contract_id=None,
            ),
            scope=dict(name=["local"], account_scope="local", resource_scope="local"),
            partition=None,
        )

    def external(self, payload, number, error=None):
        return self.alias_request(payload, number, error, action="external")

    def state(self):
        with database(self.workspace / "metadata.sqlite") as connection:
            header = connection.execute(
                "SELECT generation,last_sequence,record_count FROM workspace_header"
            ).fetchone()
        return self.counts(), tuple(header)

    def ordinary(self, number):
        self.source.write_text(
            "from rflow import DAG,task\n@task\ndef ordinary(): return 11\nwith DAG('next') as workflow: ordinary()\n"
        )
        result = self.call(intent="command:r128:" + f"{number:032x}")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_composed_external_declare_alias_refusal_correction_replay_and_ordinary_use(
        self,
    ):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            request = self.request(
                locator=f"http://127.0.0.1:{listener.getsockname()[1]}/external"
            )
            declared = self.external(request, 6000)
            self.assertEqual(declared["reference_strength"], "MUTABLE_LOCATION_ONLY")
            self.assertEqual(declared["materialization"], "NOT_CREATED")
            binding = declared["record"]["record_id"]
            alias = self.alias(
                dict(namespace="demo", path=["friendly-external"]), binding, 6001
            )
            pinned = self.resolve(alias["record"]["record_id"])
            before = self.state()
            self.assertEqual(self.external(request, 6000), declared)
            self.assertEqual(self.state(), before)
            newer = copy.deepcopy(request)
            newer["reference"]["observed_at_ms"] = "101"
            self.external(newer, 6000, error="INTENT_COLLISION")
            self.assertEqual(self.state(), before)
            updated = self.external(newer, 6002)
            self.assertNotEqual(updated["record"]["record_id"], binding)
            self.assertEqual(
                self.resolve(alias["record"]["record_id"])["terminal"],
                pinned["terminal"],
            )
            invalid = self.request("correctable")
            invalid["scope"]["account_scope"] = "other"
            before = self.state()
            self.external(invalid, 6003, error="EXTERNAL_ASSET_SCOPE_MISMATCH")
            self.assertEqual(self.state(), before)
            invalid["scope"]["account_scope"] = "local"
            invalid["scope"]["resource_scope"] = "other"
            self.external(invalid, 6003, error="EXTERNAL_ASSET_SCOPE_MISMATCH")
            self.assertEqual(self.state(), before)
            invalid["scope"]["resource_scope"] = "local"
            corrected = self.external(invalid, 6003)
            self.assertEqual(
                self.resolve(corrected["record"]["record_id"])["terminal"]["kind"],
                "EXTERNAL",
            )
            packet = json.loads(
                (
                    ROOT
                    / "qualification/progress/LF-T011/command-result-contract-development-v1/receipt.json"
                ).read_text()
            )
            archived = next(
                item for item in packet["binaries"] if item["name"] == "flow-release"
            )
            old = ROOT / archived["path"]
            self.assertEqual(
                hashlib.sha256(old.read_bytes()).hexdigest(), archived["sha256"]
            )
            self.resolve(binding)
            before = self.state()
            argv = [
                "",
                "asset",
                "resolve",
                binding,
                "--workspace",
                str(self.workspace),
                "--profile",
                str(getattr(self, "profile", PROFILE)),
                "--candidate-profile",
                "--json",
            ]
            # Archives retain immutable bytes, not executable permission. Run
            # an owned temporary copy without chmod'ing the shared archive.
            with tempfile.TemporaryDirectory(
                prefix="prior-reader-", dir=self.root
            ) as temporary:
                executable = Path(temporary) / "rflow"
                executable.write_bytes(old.read_bytes())
                executable.chmod(0o700)
                argv[0] = str(executable)
                previous = subprocess.run(
                    argv,
                    capture_output=True,
                    text=True,
                    env={"PATH": "/nonexistent", "HOME": str(self.root)},
                )
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=previous.returncode,
                    stdout=previous.stdout,
                    stderr=previous.stderr,
                    matched_prior_reader=archived["sha256"],
                )
            )
            # task-completion:3 deliberately fences this older workspace reader.
            # Existing portable asset meanings are still readable without a
            # workspace semantic manifest or source execution.
            self.assertEqual(
                json.loads(previous.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
            )
            portable = self.root / "external-binding.lfr"
            portable.write_bytes(b"lf/1\n" + json.dumps(declared["record"]).encode())
            argv = [
                "",
                "inspect",
                str(portable),
                "--profile",
                str(getattr(self, "profile", PROFILE)),
                "--candidate-profile",
                "--json",
            ]
            # The owned executable copy is recreated for this independent passive call.
            with tempfile.TemporaryDirectory(
                prefix="prior-reader-", dir=self.root
            ) as temporary:
                executable = Path(temporary) / "rflow"
                executable.write_bytes(old.read_bytes())
                executable.chmod(0o700)
                argv[0] = str(executable)
                inspected = subprocess.run(
                    argv, capture_output=True, text=True
                )
            self.observations.append(
                dict(
                    case=self.id(),
                    argv=argv,
                    exit_code=inspected.returncode,
                    stdout=inspected.stdout,
                    stderr=inspected.stderr,
                    matched_prior_portable_reader=archived["sha256"],
                )
            )
            self.assertEqual(
                inspected.returncode, 0, inspected.stdout + inspected.stderr
            )
            self.assertEqual(json.loads(inspected.stdout)["data"], declared["record"])
            self.assertEqual(self.state(), before)
            listener.settimeout(0.1)
            with self.assertRaises(socket.timeout):
                listener.accept()
        self.source.unlink(missing_ok=True)
        self.assertEqual(self.external(request, 6000), declared)
        self.ordinary(6004)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM records WHERE domain='materialization'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL"
                ).fetchone()[0],
                0,
            )
        self.observations.append(
            dict(case=self.id(), network_connections=0, native_counts=self.counts())
        )

    def test_all_reference_strengths_and_native_membership_remain_explicit(self):
        original = self.run_asset(7, 6100)
        for index, mode in enumerate(
            ("LOCATION_ONLY", "DECLARED_VERSION", "NATIVE_RESULT")
        ):
            request = self.request(mode.lower())
            request["reference"].update(
                read_binding=mode,
                version_id="revision-7" if mode == "DECLARED_VERSION" else None,
                read_contract_id="contract:sha256:" + "1" * 64
                if mode == "DECLARED_VERSION"
                else None,
                native_result_id=original["payload"]["result_id"]
                if mode == "NATIVE_RESULT"
                else None,
            )
            if mode == "NATIVE_RESULT":
                invalid = copy.deepcopy(request)
                invalid["reference"]["native_result_id"] = "result:sha256:" + "f" * 64
                before = self.state()
                self.external(
                    invalid, 6110 + index, error="NATIVE_ASSET_RESULT_NOT_FOUND"
                )
                self.assertEqual(self.state(), before)
            declared = self.external(request, 6110 + index)
            resolved = self.resolve(declared["record"]["record_id"])
            self.assertEqual(
                resolved["terminal"]["reference_strength"],
                declared["reference_strength"],
            )
            self.assertEqual(resolved["materialization"], "NOT_SELECTED")
            self.assertEqual(resolved["expiry"], "NOT_EVALUATED")

    def prefix(self, payload, number, count):
        request = self.root / "external-prefix.json"
        request.write_text(json.dumps(payload))
        argv = [
            str(self.prefix_driver),
            str(self.workspace),
            str(getattr(self, "profile", PROFILE)),
            str(request),
            "command:r128:" + f"{number:032x}",
            str(count),
            "external",
        ]
        result = subprocess.run(argv, capture_output=True, text=True)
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

    def test_partial_prefixes_bind_reference_but_not_uncommitted_coordinate_values(
        self,
    ):
        coordinates = [
            {"tenant": {"tag": "text", "value": value}} for value in ("a", "b")
        ]
        space = self.register(
            "partition_space", dict(axes=["tenant"], members=coordinates), 6200
        )
        alternate_space = self.register(
            "partition_space",
            dict(
                axes=["tenant"],
                members=coordinates + [{"tenant": {"tag": "text", "value": "c"}}],
            ),
            6201,
        )
        for count in (1, 2, 3):
            request = self.request(f"prefix{count}")
            request["partition"] = dict(space_revision_id=space, values=coordinates[0])
            intent = 6210 + count
            self.prefix(request, intent, count)
            changed_key = copy.deepcopy(request)
            changed_key["key"]["path"] = ["different"]
            before = self.state()
            self.external(changed_key, intent, error="INTENT_COLLISION")
            self.assertEqual(self.state(), before)
            changed = copy.deepcopy(request)
            changed["reference"]["observed_at_ms"] = "101"
            if count == 1:
                result = self.external(changed, intent)
            else:
                before = self.state()
                self.external(changed, intent, error="INTENT_COLLISION")
                self.assertEqual(self.state(), before)
                for field, value in (
                    ("scope", dict(request["scope"], name=["other"])),
                    (
                        "partition",
                        dict(request["partition"], space_revision_id=alternate_space),
                    ),
                    ("partition", None),
                ):
                    invalid = copy.deepcopy(request)
                    invalid[field] = value
                    self.external(invalid, intent, error="INTENT_COLLISION")
                    self.assertEqual(self.state(), before)
                changed = copy.deepcopy(request)
                changed["partition"]["values"] = coordinates[1]
                result = self.external(changed, intent)
                self.assertEqual(
                    result["record"]["payload"]["partition"], changed["partition"]
                )
            before = self.state()
            self.assertEqual(self.external(changed, intent), result)
            self.assertEqual(self.state(), before)
            final_changed = copy.deepcopy(changed)
            final_changed["partition"]["values"] = (
                coordinates[1]
                if changed["partition"]["values"] == coordinates[0]
                else coordinates[0]
            )
            self.external(final_changed, intent, error="INTENT_COLLISION")
            self.assertEqual(self.state(), before)
        self.ordinary(6250)

    def test_malformed_missing_null_scope_and_partition_refusals_leave_no_prefix(self):
        request = self.request()
        cases = [
            (None, "INVALID_EXTERNAL_ASSET_REQUEST"),
            ([], "INVALID_EXTERNAL_ASSET_REQUEST"),
        ]
        for field, value, error in (
            ("reference", None, "INVALID_EXTERNAL_REFERENCE"),
            ("reference", [], "INVALID_EXTERNAL_REFERENCE"),
            ("scope", None, "INVALID_EXTERNAL_ASSET_REQUEST"),
            ("partition", [], "INVALID_EXTERNAL_ASSET_REQUEST"),
        ):
            malformed = copy.deepcopy(request)
            malformed[field] = value
            cases.append((malformed, error))
        cases.append((dict(request, unknown=True), "INVALID_FIELDS"))
        missing = copy.deepcopy(request)
        del missing["partition"]
        cases.append((missing, "INVALID_FIELDS"))
        missing = copy.deepcopy(request)
        del missing["reference"]["version_id"]
        cases.append((missing, "INVALID_FIELDS"))
        unknown = copy.deepcopy(request)
        unknown["reference"]["credential"] = "not accepted"
        cases.append((unknown, "INVALID_FIELDS"))
        invalid = copy.deepcopy(request)
        invalid["partition"] = dict(
            space_revision_id="partition_space:sha256:" + "f" * 64,
            values={"tenant": {"tag": "text", "value": "a"}},
        )
        cases.append((invalid, "ASSET_RECORD_NOT_FOUND"))
        space = self.register(
            "partition_space",
            dict(axes=["tenant"], members=[{"tenant": {"tag": "text", "value": "a"}}]),
            6300,
        )
        invalid = copy.deepcopy(invalid)
        invalid["partition"]["space_revision_id"] = space
        invalid["partition"]["values"]["tenant"]["value"] = "outside"
        cases.append((invalid, "PARTITION_NOT_IN_SPACE"))
        before = self.state()
        for payload, error in cases:
            self.external(payload, 6301, error=error)
            self.assertEqual(self.state(), before)
        declared = self.external(request, 6301)
        self.assertEqual(self.external(request, 6301), declared)
        self.ordinary(6302)

    def test_external_replay_requires_all_births_and_accepts_alternative_intents(self):
        request = self.request("birth-proof")
        declared = self.external(request, 6400)
        for record in (
            declared["record"]["payload"]["asset_definition_id"],
            declared["external_data_ref_id"],
        ):
            with database(self.workspace / "metadata.sqlite") as connection:
                birth = connection.execute(
                    "SELECT i.* FROM intents i JOIN records r ON r.created_sequence=i.committed_sequence WHERE r.record_id=?",
                    (record,),
                ).fetchone()
                connection.execute("DELETE FROM intents WHERE intent_id=?", (birth[0],))
            before = self.state()
            self.external(request, 6400, error="CORRUPT_STORE")
            self.assertEqual(self.state(), before)
            with database(self.workspace / "metadata.sqlite") as connection:
                connection.execute(
                    "INSERT INTO intents VALUES (?,?,?,?,?,?,?)", tuple(birth)
                )
            self.assertEqual(self.external(request, 6400), declared)
        request = self.request("alternative-births")
        self.prefix(request, 6401, 3)
        declared = self.external(request, 6402)
        self.assertEqual(self.external(request, 6402), declared)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_EXTERNAL_DECLARATION_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Evidence path")
            with path.open("x") as stream:
                json.dump(
                    dict(
                        scope="NATIVE_EXTERNAL_ASSET_DECLARATION",
                        observations=cls.observations,
                    ),
                    stream,
                    indent=2,
                )
                stream.write("\n")
