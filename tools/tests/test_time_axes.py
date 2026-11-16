"""Registered finite TIME_INSTANTS bindings, never inferred workflow time semantics."""

import json
import os
from pathlib import Path
import struct
import subprocess
import unittest

import test_asset_registry as registry
from store_fixtures import database
from reader_fixtures import owned_pre_time_reader, use_time_binding_reader

ROOT = registry.fixture.ROOT


def tzif(
    times=(-10000, 0, 3600, 10000), offsets=(0, 3600), kinds=(0, 1, 0, 1), modern=False
):
    def block(width):
        header = b"TZif" + (b"2" if modern else b"\0") + bytes(15)
        header += struct.pack(
            ">6I", 0, 0, 0, len(times), len(offsets), 2 * len(offsets)
        )
        body = b"".join(struct.pack(">q" if width == 8 else ">i", at) for at in times)
        body += bytes(kinds)
        body += b"".join(
            struct.pack(">iBB", offset, 0, i * 2) for i, offset in enumerate(offsets)
        )
        return header + body + b"X\0" * len(offsets)

    return block(4) + (block(8) + b"\n\n" if modern else b"")


class TimeAxes(unittest.TestCase):
    setUpClass = classmethod(registry.AssetRegistry.setUpClass.__func__)
    asset = registry.AssetRegistry.asset
    seal = registry.AssetRegistry.seal
    register = registry.AssetRegistry.register
    application_state = registry.AssetRegistry.application_state

    def setUp(self):
        selected_profile = getattr(
            self, "profile", ROOT / "profiles/candidates/prepared-python-linux.json"
        )
        registry.AssetRegistry.setUp(self)
        self.profile = selected_profile
        self.workspace = self.root / "time-workspace"
        result = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "d" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_TIME_AXIS_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Time-axis evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def space(self, values, axis="hour"):
        members = [
            {
                axis: dict(tag="int", decimal=str(value)),
                "tenant": dict(tag="text", value=tenant),
            }
            for value, tenant in values
        ]
        members.sort(
            key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":"))
        )
        record = self.seal(
            "partition_space", dict(axes=sorted([axis, "tenant"]), members=members)
        )
        return self.register(record), members

    def binding(self, space, raw=None, start="-10000", end="10000", axis="hour"):
        return self.seal(
            "partition_time_axis",
            dict(
                space_revision_id=space,
                axis=axis,
                tzif_hex=(raw if raw is not None else tzif()).hex(),
                start_utc=start,
                end_utc=end,
            ),
        )

    def test_native_time_binding_resolves_calendar_ambiguity_separately_from_sparse_members(
        self,
    ):
        space, members = self.space([(400, "a"), (400, "b"), (4000, "a")])
        record = self.binding(space)
        binding = self.register(record)
        self.source.unlink()
        before = self.application_state()
        with database(self.workspace / "metadata.sqlite") as connection:
            header = list(connection.execute("SELECT * FROM workspace_header"))
        answers = []
        for local, resolution, expected in (
            (1800, "GAP", []),
            (-5000, "UNIQUE", [-5000]),
            (4000, "AMBIGUOUS", [400, 4000]),
        ):
            reply = self.asset(
                "time-axis",
                write=dict(axis_binding_id=binding, local_seconds=str(local)),
            )["data"]
            self.assertEqual(reply["resolution"], resolution)
            self.assertEqual(
                [int(item["utc_seconds"]) for item in reply["candidates"]], expected
            )
            for candidate in reply["candidates"]:
                self.assertEqual(
                    candidate["matching_member_indices"],
                    [
                        i
                        for i, member in enumerate(members)
                        if member["hour"]["decimal"] == candidate["utc_seconds"]
                    ],
                )
            self.assertEqual(reply["space_revision_id"], space)
            self.assertEqual(reply["workflow_consumption"], "NOT_INFERRED")
            answers.append(reply)
        self.assertEqual(answers[1]["candidates"][0]["matching_member_indices"], [])
        self.assertEqual(len(answers[2]["candidates"][0]["matching_member_indices"]), 2)
        self.assertEqual(self.asset("inspect", binding)["data"]["record"], record)
        self.assertEqual(self.application_state(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            self.assertEqual(
                list(connection.execute("SELECT * FROM workspace_header")), header
            )
        self.assertFalse(self.marker.exists())
        self.observations.append(
            dict(case=self.id(), scope="NATIVE_REGISTERED_TIME_AXIS", answers=answers)
        )

    def test_realistic_multitransition_calendar_registers_and_resolves_under_unchanged_limits(
        self,
    ):
        times = tuple(index * 86400 for index in range(200))
        raw = tzif(
            times, (0, 3600), tuple(index % 2 for index in range(200)), modern=True
        )
        self.assertGreater(len(raw), 2048)
        source = self.root / "finite.tzif"
        source.write_bytes(raw)
        space, _ = self.space([(86400 + 1800, "a")])
        record = self.binding(
            space, raw=source.read_bytes(), start="0", end=str(times[-1])
        )
        binding = self.register(record)
        source.unlink()
        reply = self.asset(
            "time-axis", write=dict(axis_binding_id=binding, local_seconds="90000")
        )["data"]
        self.assertEqual(reply["resolution"], "UNIQUE")
        self.assertEqual(reply["kind"], "TIME_INSTANTS")
        self.observations.append(
            dict(
                case=self.id(),
                scope="REALISTIC_FINITE_TZIF",
                source_bytes=len(raw),
                reply=reply,
            )
        )

    def test_native_refusals_correction_horizon_and_corruption_remain_distinct(self):
        space, _ = self.space([(400, "a")])
        outside, _ = self.space([(10000, "a")])
        boolean = self.register(
            self.seal(
                "partition_space",
                dict(axes=["hour"], members=[dict(hour=dict(tag="bool", value=True))]),
            )
        )
        modern = tzif(modern=True)
        future = modern[:-2] + b"\nSTD0\n"
        leaps = bytearray(tzif())
        leaps[28:32] = struct.pack(">I", 1)
        candidates = [
            (
                self.binding("partition_space:sha256:" + "e" * 64),
                "ASSET_RECORD_NOT_FOUND",
                2,
            ),
            (self.binding(space, axis="missing"), "TIME_AXIS_NOT_IN_SPACE", 2),
            (self.binding(boolean), "INVALID_TIME_AXIS_VALUE", 2),
            (self.binding(outside), "TIME_AXIS_OUTSIDE_HORIZON", 2),
            (self.binding(space, start="-10001"), "CALENDAR_HORIZON_UNPROVEN", 2),
            (self.binding(space, raw=future), "TZIF_FOOTER_BOUNDARY_MISMATCH", 2),
            (self.binding(space, raw=leaps), "UNSUPPORTED_CALENDAR_LEAP_SECONDS", 3),
        ]
        for record, code, status in candidates:
            before = self.application_state()
            refused = self.asset("register", write=record, expected=status)
            self.assertEqual(refused["error"]["code"], code)
            self.assertEqual(self.application_state(), before)
        binding = self.register(self.binding(space))
        request = dict(axis_binding_id=binding, local_seconds="4000")
        corrected = self.asset("time-axis", write=request)["data"]
        self.assertEqual(corrected["resolution"], "AMBIGUOUS")
        self.assertEqual(
            [item["matching_member_indices"] for item in corrected["candidates"]],
            [[0], []],
        )
        before = self.application_state()
        for changed, code in (
            (dict(local_seconds="10000"), "CALENDAR_HORIZON_UNPROVEN"),
            (dict(local_seconds=None), "INVALID_TIME_AXIS_QUERY"),
            (dict(local_seconds="+4000"), "INVALID_TIME_AXIS_SECONDS"),
            (
                dict(axis_binding_id="partition_time_axis:sha256:" + "f" * 64),
                "ASSET_RECORD_NOT_FOUND",
            ),
        ):
            refused = self.asset(
                "time-axis", write=dict(request, **changed), expected=2
            )
            self.assertEqual(refused["error"]["code"], code)
        self.assertEqual(self.application_state(), before)
        with database(self.workspace / "metadata.sqlite") as connection:
            birth = connection.execute(
                "SELECT created_sequence FROM records WHERE record_id=?", (space,)
            ).fetchone()[0]
            connection.execute("DELETE FROM facts WHERE sequence=?", (birth,))
        damaged = self.application_state()
        corrupt = self.asset("time-axis", write=request, expected=10)
        self.assertEqual(corrupt["error"]["code"], "CORRUPT_STORE")
        self.assertEqual(self.application_state(), damaged)
        self.observations.append(
            dict(
                case=self.id(),
                scope="TIME_AXIS_NATIVE_REFUSAL_CORRECTION",
                corrected=corrected,
                corrupt=corrupt,
            )
        )

    def test_three_calendar_candidates_and_exact_space_binding_do_not_infer_current(
        self,
    ):
        space, _ = self.space([(500, "a"), (1500, "a"), (2500, "a")])
        raw = tzif((0, 1000, 2000, 3000), (3000, 2000, 1000), (0, 1, 2, 2))
        binding = self.register(self.binding(space, raw=raw, start="0", end="3000"))
        newer, _ = self.space([(500, "a"), (1500, "a"), (2500, "a"), (2600, "new")])
        self.assertNotEqual(space, newer)
        response = self.asset(
            "time-axis", write=dict(axis_binding_id=binding, local_seconds="3500")
        )["data"]
        self.assertEqual(response["space_revision_id"], space)
        self.assertEqual(response["resolution"], "AMBIGUOUS")
        self.assertEqual(
            [item["utc_seconds"] for item in response["candidates"]],
            ["500", "1500", "2500"],
        )
        self.assertEqual(
            sum(
                len(item["matching_member_indices"]) for item in response["candidates"]
            ),
            3,
        )
        self.assertFalse(self.marker.exists())
        self.observations.append(
            dict(
                case=self.id(),
                scope="TIME_AXIS_ALL_AMBIGUOUS_CANDIDATES",
                response=response,
            )
        )

    def test_time_successor_is_exact_and_old_portable_label_spaces_keep_identity(self):
        use_time_binding_reader(self)
        previous = owned_pre_time_reader(self)
        workspace = self.root / "pre-time-workspace"
        initialized = subprocess.run(
            [
                str(previous),
                "init",
                "--workspace",
                str(workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "e" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(
            initialized.returncode, 0, initialized.stdout + initialized.stderr
        )
        old = json.loads((workspace / "format.json").read_bytes()[5:])
        current = json.loads((self.workspace / "format.json").read_bytes()[5:])
        expected = json.loads(json.dumps(current["record_contracts"]))
        self.assertEqual(expected["required_contracts"].pop("partition-time"), 1)
        self.assertEqual(expected, old["record_contracts"])
        for field in ("schema_version", "schema_digest", "ddl_source_digest"):
            self.assertEqual(current[field], old[field])
        payload = dict(
            axes=["hour"], members=[dict(hour=dict(tag="int", decimal="400"))]
        )
        request = self.root / "legacy-space.json"
        request.write_text(
            json.dumps(dict(record_type="partition_space", payload=payload))
        )
        response = subprocess.run(
            [
                str(previous),
                "asset",
                "seal",
                str(request),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(response.returncode, 0, response.stdout + response.stderr)
        original = json.loads(response.stdout)["data"]
        self.assertEqual(self.seal("partition_space", payload), original)
        binding = self.register(original)
        for executable, target_workspace in (
            (self.flow, workspace),
            (previous, self.workspace),
        ):
            before = {
                path.name: path.read_bytes()
                for path in target_workspace.iterdir()
                if path.is_file()
            }
            refused = subprocess.run(
                [
                    str(executable),
                    "asset",
                    "inspect",
                    binding,
                    "--workspace",
                    str(target_workspace),
                    "--profile",
                    str(self.profile),
                    "--candidate-profile",
                    "--json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(
                json.loads(refused.stdout)["error"]["code"],
                "UNSUPPORTED_STORE_CONTRACT",
            )
            self.assertEqual(
                {
                    path.name: path.read_bytes()
                    for path in target_workspace.iterdir()
                    if path.is_file()
                },
                before,
            )
        portable = self.root / "old-space.lfr"
        portable.write_bytes(b"lf/1\n" + json.dumps(original).encode())
        inspected = subprocess.run(
            [
                str(previous),
                "inspect",
                str(portable),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(inspected.returncode, 0, inspected.stdout + inspected.stderr)
        self.assertEqual(json.loads(inspected.stdout)["data"], original)
        self.observations.append(
            dict(
                case=self.id(),
                scope="EXACT_PARTITION_TIME_SUCCESSOR",
                unchanged_portable=original,
                old_required=old["record_contracts"],
                new_required=current["record_contracts"],
            )
        )

    def test_time_query_reply_limit_is_independent_of_internal_record_size(self):
        # A long valid axis label makes the complete reply exceed its cap
        # without first exhausting an unrelated large-membership proof budget.
        axis = "hour_" + "a" * 240
        space, _ = self.space([(400, "a"), (4000, "a")], axis=axis)
        binding_record = self.binding(space, axis=axis)
        binding = self.register(binding_record)
        request = dict(axis_binding_id=binding, local_seconds="4000")
        positive = self.asset("time-axis", write=request)["data"]
        self.assertGreater(
            len(json.dumps(positive, separators=(",", ":")).encode()), 1024
        )
        space_record = self.asset("inspect", space)["data"]["record"]
        body = json.loads(self.profile.read_bytes())
        del body["profile_id"]
        body["limits"]["query_bytes"] = "1024"
        body["profile_id"] = registry.content_id("profile", body)
        self.profile = self.root / "limited-time-profile.json"
        self.profile.write_text(json.dumps(body))
        self.workspace = self.root / "limited-time-workspace"
        result = subprocess.run(
            [
                str(self.flow),
                "init",
                "--workspace",
                str(self.workspace),
                "--profile",
                str(self.profile),
                "--candidate-profile",
                "--intent",
                "command:r128:" + "c" * 32,
                "--json",
            ],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.register(space_record)
        self.register(binding_record)
        before = self.application_state()
        refused = self.asset("time-axis", write=request, expected=8)
        self.assertEqual(refused["error"]["code"], "RESOURCE_LIMIT")
        self.assertEqual(self.application_state(), before)
        # Smaller GAP response succeeds with the same reader/profile and records.
        gap = self.asset("time-axis", write=dict(request, local_seconds="1800"))["data"]
        self.assertEqual(gap["resolution"], "GAP")
        self.observations.append(
            dict(
                case=self.id(),
                scope="TIME_AXIS_RESPONSE_BOUND",
                positive=positive,
                refused=refused,
                gap=gap,
            )
        )


if __name__ == "__main__":
    unittest.main()
