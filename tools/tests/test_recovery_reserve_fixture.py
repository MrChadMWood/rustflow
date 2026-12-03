import unittest
from collections import Counter

from tools import recovery_reserve_fixture as fixture


class RecoveryReservePlan(unittest.TestCase):
    def test_ordinary_and_reserved_budgets_are_disjoint_at_recovery_probe(self):
        for ordinary in (2, 4, 12):
            with self.subTest(ordinary=ordinary):
                plan = fixture.build_plan(ordinary)
                settings = plan["settings"]
                self.assertEqual(settings["max_connections"], ordinary + 4)
                self.assertEqual(settings["reserved_connections"], 3)
                self.assertEqual(settings["superuser_reserved_connections"], 1)
                roles = plan["roles"]
                live = {}
                starts = Counter({plan["setup_role"]: 1})
                committed = False
                probes = set()
                for step in plan["steps"]:
                    if "open" in step:
                        self.assertNotIn(step["open"], live)
                        live[step["open"]] = step["role"]
                        starts[step["role"]] += 1
                    elif "close" in step:
                        del live[step["close"]]
                    elif "deny_open" in step:
                        starts[step["role"]] += 1
                        self.assertEqual(step["sqlstate"], "53300")
                        self.assertEqual(live["producer"], "producer")
                        self.assertEqual(live["control"], "control")
                        self.assertNotIn("discovery", live)
                        self.assertNotIn("replay", live)
                        self.assertNotIn("overflow-preflight", live)
                        probes.add("denied")
                    else:
                        self.assertIn(step["sql"], live)
                        if step["statement"] == "COMMIT;":
                            self.assertEqual(step["sql"], "producer")
                            committed = True
                        if step.get("expect") in ("commit-1", "accepted:version-1"):
                            self.assertTrue(committed)
                            self.assertIn("denied", probes)
                            self.assertEqual(Counter(roles[role]["lane"] for role in live.values()),
                                             plan["lanes"])
                            probes.add(step["expect"])
                    occupancy = Counter(roles[role]["lane"] for role in live.values())
                    self.assertTrue(all(count <= plan["lanes"][lane] for lane, count in occupancy.items()))
                self.assertEqual(probes, {"denied", "commit-1", "accepted:version-1"})
                self.assertFalse(live)
                self.assertEqual(starts, {role: spec["fixture_start_attempts"] for role, spec in roles.items()})

    def test_paired_authorities_and_fixture_boundary(self):
        plan = fixture.build_plan(2)
        self.assertFalse(plan["settings"]["listen_addresses"])
        self.assertEqual(plan["container"]["network"], "none")
        self.assertEqual(plan["container"]["pull"], "never")
        self.assertIn("local postgres postgres peer", plan["hba"])
        self.assertIn("host all all all reject", plan["hba"])
        self.assertEqual({line for line in plan["setup"] if "pg_use_reserved_connections" in line}, {
            "GRANT pg_use_reserved_connections TO fixture_control;",
            "GRANT pg_use_reserved_connections TO fixture_discovery;",
            "GRANT pg_use_reserved_connections TO fixture_replay;",
        })
        self.assertIn("GRANT INSERT ON reserve_fixture.inventory, reserve_fixture.receipt TO fixture_producer;",
                      plan["setup"])
        self.assertIn("GRANT SELECT ON reserve_fixture.inventory TO fixture_discovery;", plan["setup"])
        self.assertIn("GRANT SELECT ON reserve_fixture.receipt TO fixture_replay;", plan["setup"])
        self.assertEqual(Counter(step["sql"] for step in plan["steps"] if step.get("sqlstate") == "42501"),
                         {"producer": 1, "discovery": 1, "replay": 2})

    def test_invalid_slot_counts_are_rejected(self):
        for invalid in (0, 1, 13, 1_000_000):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "ordinary slots"):
                fixture.build_plan(invalid)
