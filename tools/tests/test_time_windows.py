"""Native local-civil window previews, distinct from execution and completeness."""

import json
import os
from pathlib import Path
import unittest

import test_time_axes as axes
import test_monthly_calendars as monthly
from store_fixtures import database
from wall_clock_profile import wall_clock_incidental

ROOT = axes.ROOT


class TimeWindows(unittest.TestCase):
    setUpClass = classmethod(axes.TimeAxes.setUpClass.__func__)
    setUp = axes.TimeAxes.setUp
    asset = axes.TimeAxes.asset
    seal = axes.TimeAxes.seal
    register = axes.TimeAxes.register
    space = axes.TimeAxes.space
    binding = axes.TimeAxes.binding
    application_state = axes.TimeAxes.application_state

    @classmethod
    def tearDownClass(cls):
        destination = os.environ.get("RUSTFLOW_TIME_WINDOW_EVIDENCE")
        if destination:
            path = Path(destination)
            if not path.resolve().is_relative_to(ROOT / "target"):
                raise AssertionError("Time-window evidence path")
            with path.open("x") as stream:
                json.dump(dict(observations=cls.observations), stream, indent=2)
                stream.write("\n")

    def query(self, binding, anchor, preceding=0, grain="HOUR", expected=0):
        return self.asset(
            "time-window",
            write=dict(
                axis_binding_id=binding,
                grain=grain,
                anchor_local_seconds=str(anchor),
                preceding_grains=str(preceding),
            ),
            expected=expected,
        )

    # Partition, window, selection and replay oracles, not elapsed time: these cases
    # bind their candidates with only the wall-clock lifetimes raised
    # (wall_clock_profile.py). Compatibility cases reopen pinned stores born under
    # the candidate and keep it.
    @wall_clock_incidental
    def test_sparse_fold_gap_trailing_slots_and_source_free_preview(self):
        space, members = self.space([(400, "a"), (400, "b"), (4000, "a"), (7200, "c")])
        raw = axes.tzif(times=(-20000, 0, 3600, 20000))
        binding = self.register(self.binding(space, raw, "-20000", "20000"))
        self.source.unlink()
        before = self.application_state()
        fold = self.query(binding, 4000)["data"]
        self.assertEqual(fold["calendar_selection"], "HAS_UTC_INTERVALS")
        self.assertEqual(
            fold["utc_intervals"],
            [
                dict(start_utc="0", end_utc="3600", offset_seconds="3600"),
                dict(start_utc="3600", end_utc="7200", offset_seconds="0"),
            ],
        )
        expected = [
            i for i, m in enumerate(members) if int(m["hour"]["decimal"]) < 7200
        ]
        self.assertEqual(
            fold["subset"], dict(space_revision_id=space, member_indices=expected)
        )
        self.assertEqual(len(expected), 3)
        gap = self.query(binding, 0)["data"]
        absent = self.query(binding, -1)["data"]
        self.assertEqual(gap["calendar_selection"], "NO_UTC_CANDIDATES")
        self.assertEqual(gap["subset"]["member_indices"], [])
        self.assertEqual(absent["calendar_selection"], "HAS_UTC_INTERVALS")
        self.assertEqual(absent["subset"]["member_indices"], [])
        trailing = self.query(binding, 8000, 2)["data"]
        self.assertEqual(trailing["window_start_local"], "0")
        self.assertEqual(trailing["window_end_local"], "10800")
        self.assertEqual(len(trailing["subset"]["member_indices"]), 4)
        self.assertEqual(self.query(binding, 4000)["data"], fold)
        for reply in (fold, gap, absent, trailing):
            self.assertEqual(reply["authority"], "REGISTERED_TIME_WINDOW_PREVIEW")
            self.assertEqual(reply["completeness"], "NOT_EVALUATED")
            self.assertEqual(reply["workflow_consumption"], "NOT_INFERRED")
            self.assertEqual(reply["native_checks"], "NOT_RUN")
            self.assertEqual(reply["publication"], "NOT_PUBLISHED")
        self.assertEqual(self.application_state(), before)
        self.assertFalse(self.marker.exists())
        self.observations.append(
            dict(case=self.id(), fold=fold, gap=gap, absent=absent, trailing=trailing)
        )

    @wall_clock_incidental
    def test_day_lengths_and_three_branch_fold_keep_calendar_provenance(self):
        space, _ = self.space([])
        answers = []
        for offsets, hours in [((0, 3600), 23), ((3600, 0), 25)]:
            raw = axes.tzif(times=(0, 93600, 345600), offsets=offsets, kinds=(0, 1, 1))
            binding = self.register(self.binding(space, raw, "0", "345600"))
            reply = self.query(binding, 100000, grain="DAY")["data"]
            self.assertEqual(
                sum(
                    int(i["end_utc"]) - int(i["start_utc"])
                    for i in reply["utc_intervals"]
                ),
                hours * 3600,
            )
            self.assertEqual(reply["subset"]["member_indices"], [])
            self.assertEqual(reply["calendar_selection"], "HAS_UTC_INTERVALS")
            answers.append(reply)
        raw = axes.tzif(
            times=(-20000, 3600, 7200, 20000),
            offsets=(7200, 3600, 0),
            kinds=(0, 1, 2, 2),
        )
        binding = self.register(self.binding(space, raw, "-20000", "20000"))
        triple = self.query(binding, 8000)["data"]
        self.assertEqual(len(triple["utc_intervals"]), 3)
        self.assertEqual(
            [i["offset_seconds"] for i in triple["utc_intervals"]],
            ["7200", "3600", "0"],
        )
        self.assertNotEqual(
            answers[0]["calendar_contract_id"], answers[1]["calendar_contract_id"]
        )
        self.observations.append(dict(case=self.id(), days=answers, triple=triple))

    @wall_clock_incidental
    def test_query_refusals_and_corrupt_retained_binding_are_distinct(self):
        space, _ = self.space([(400, "a")])
        binding = self.register(self.binding(space))
        before = self.application_state()
        for anchor, preceding, error in [
            (10000, 0, "CALENDAR_HORIZON_UNPROVEN"),
            (0, 20, "CALENDAR_HORIZON_UNPROVEN"),
            (0, -1, "INVALID_TIME_WINDOW"),
            (2**63 - 1, 0, "INVALID_TIME_WINDOW"),
        ]:
            self.assertEqual(
                self.query(binding, anchor, preceding, expected=2)["error"]["code"],
                error,
            )
        self.assertEqual(self.application_state(), before)
        self.query(binding, 4000)
        for bad in ({}, None, 0):
            request = self.root / "invalid-window.json"
            request.write_text(json.dumps(bad))
            self.asset("time-window", request, expected=2)
        self.query(binding, 4000)
        # A valid registered binding with a broken retained space is corruption,
        # not an empty subset or a query-horizon refusal.
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE records SET canonical_body=x'7b7d' WHERE record_id=?", (space,)
            )
        broken = self.application_state()
        self.assertEqual(
            self.query(binding, 4000, expected=10)["error"]["code"], "CORRUPT_STORE"
        )
        self.assertEqual(self.application_state(), broken)
        self.observations.append(
            dict(case=self.id(), missing_not_gap=True, corruption_not_horizon=True)
        )

    @wall_clock_incidental
    def test_multitransition_whole_day_window_selects_existing_members_only(self):
        times = tuple(index * 86400 for index in range(200))
        raw = axes.tzif(
            times=times, kinds=tuple(index % 2 for index in range(200)), modern=True
        )
        space, members = self.space([(172400, "a"), (172400, "b"), (176000, "a")])
        binding = self.register(self.binding(space, raw, "0", str(times[-1])))
        self.source.unlink()
        before = self.application_state()
        answer = self.query(binding, 176000, 1, "DAY")["data"]
        self.assertEqual(answer["subset"]["member_indices"], list(range(len(members))))
        self.assertEqual(len(answer["utc_intervals"]), 2)
        self.assertEqual(self.application_state(), before)
        self.observations.append(dict(case=self.id(), answer=answer, transitions=200))

    @wall_clock_incidental
    def test_window_authenticates_dynamic_membership_ancestors_not_only_selected_tuples(
        self,
    ):
        def revision(previous, names):
            return self.register(
                self.seal(
                    "partition_membership",
                    dict(
                        axis="tenant",
                        value_type="TEXT",
                        previous_revision_id=previous,
                        active_values=[dict(tag="text", value=name) for name in names],
                        retired_values=[],
                    ),
                )
            )

        first = revision(None, ["a"])
        second = revision(first, ["a", "b"])
        space = self.register(
            self.seal(
                "partition_space",
                dict(
                    axes=["hour", "tenant"],
                    axis_definitions=dict(
                        tenant=dict(kind="DYNAMIC", membership_revision_id=second)
                    ),
                    members=[
                        dict(
                            hour=dict(tag="int", decimal="400"),
                            tenant=dict(tag="text", value="a"),
                        )
                    ],
                ),
            )
        )
        binding = self.register(self.binding(space))
        self.query(binding, 4000)
        unknown = "partition_time_axis:sha256:" + "f" * 64
        self.assertEqual(
            self.query(unknown, 4000, expected=2)["error"]["code"],
            "ASSET_RECORD_NOT_FOUND",
        )
        with database(self.workspace / "metadata.sqlite") as connection:
            connection.execute(
                "UPDATE records SET canonical_body=x'7b7d' WHERE record_id=?", (first,)
            )
        before = self.application_state()
        self.assertEqual(
            self.query(binding, 4000, expected=10)["error"]["code"], "CORRUPT_STORE"
        )
        self.assertEqual(self.application_state(), before)
        self.observations.append(dict(case=self.id(), full_ancestor_closure=True))


class MonthlyWindowBoundaries(unittest.TestCase):
    setUpClass = classmethod(monthly.MonthlyCalendars.setUpClass.__func__)
    setUp = monthly.MonthlyCalendars.setUp
    initialize_workspace = monthly.MonthlyCalendars.initialize_workspace
    native = monthly.MonthlyCalendars.native
    asset = monthly.MonthlyCalendars.asset
    seal = monthly.MonthlyCalendars.seal
    register = monthly.MonthlyCalendars.register
    space = axes.TimeAxes.space
    binding = axes.TimeAxes.binding
    query = TimeWindows.query
    application_state = axes.TimeAxes.application_state

    @classmethod
    def tearDownClass(cls):
        root = os.environ.get("FLOW_MONTHLY_EVIDENCE_ROOT")
        if root:
            with (Path(root) / "window-boundaries-observations.json").open("x") as stream:
                json.dump(cls.observations, stream, indent=2)

    @wall_clock_incidental
    def test_leap_year_rollover_half_open_members_and_exact_horizon(self):
        # UTC fixed offset is an independent Gregorian oracle. The binding's
        # exclusive horizon is exactly 2024-03-01; no ambient tzdata is used.
        points = [1704067200, 1706745599, 1706745600, 1709251199]
        space, members = self.space([(point, "a") for point in points])
        raw = axes.tzif(times=(), offsets=(0,), kinds=())
        binding = self.register(self.binding(space, raw, "1704067200", "1709251200"))
        before = self.application_state()
        for anchor, preceding, start, end in [
            (1706745600, 0, 1706745600, 1709251200),  # leap February
            (1706745600, 1, 1704067200, 1709251200),  # year rollover
            (1704067200, 0, 1704067200, 1706745600),
        ]:
            answer = self.query(binding, anchor, preceding, "MONTH")["data"]
            self.assertEqual((answer["window_start_local"], answer["window_end_local"]),
                             (str(start), str(end)))
            self.assertEqual(answer["utc_intervals"], [dict(
                start_utc=str(start), end_utc=str(end), offset_seconds="0")])
            self.assertEqual(answer["subset"]["member_indices"], [
                index for index, member in enumerate(members)
                if start <= int(member["hour"]["decimal"]) < end
            ])
        for anchor, preceding in [(1709251200, 0), (1704067200, 1)]:
            self.assertEqual(self.query(binding, anchor, preceding, "MONTH", expected=2)
                             ["error"]["code"], "CALENDAR_HORIZON_UNPROVEN")
        self.assertEqual(self.application_state(), before)
