"""Offline preflight for the two-host ordinary-object PostgreSQL restart fixture."""

import argparse
import json
from pathlib import Path

from tools import cross_host_fixture as fixture


# These reviews identify independently supplied capabilities. None is an
# executable, credential, or assertion that a service operation occurred.
REVIEWS = (
    "installed-binaries", "db-host-preselection", "retained-plan-selection",
    "producer-publication", "replacement-publication", "replacement-receipt-caller",
    "service-observer", "old-provider-and-owner-disposition", "operator-decoy", "exact-version-oracle",
)
PHASES = {
    "old": ("producer-registration", "producer-worker", "producer-publication"),
    "fresh": ("replacement-recovery", "replacement-worker", "replacement-publication"),
}


def restart_handoff(data, inputs, *, expected_source, plan_bytes):
    """Check nonsecret provisioning refs before allocating or invoking anything."""
    fixture.require(expected_source is not None, "select the source independently")
    handoff = fixture.handoff(data, expected_source=expected_source)
    fixture.fields(inputs, ("source", "plan", "old", "fresh", "reviews"), "restart inputs")
    fixture.require(inputs["source"] == handoff["source"] and inputs["plan"] == data["plan"],
                    "restart inputs differ from selected source or exact plan")
    fixture.require(type(plan_bytes) is bytes and 0 < len(plan_bytes) <= 128 * 1024
                    and fixture.sha256_id(plan_bytes) == data["plan"], "retained plan bytes differ from reviewed plan")
    fixture.require(data["db_host_owner"]["host"] not in (host["id"] for host in data["hosts"].values()),
                    "restart fixture requires a separate DB host; do not move a live registration debit")
    reviews = fixture.fields(inputs["reviews"], REVIEWS, "required capability reviews")
    for name, value in reviews.items():
        fixture.digest(value, name)

    pg = data["services"]["postgres"]
    old, fresh = (fixture.fields(inputs[phase], ("server_run", "budget", "overhead"), phase)
                  for phase in PHASES)
    fixture.label(fresh["server_run"], "fresh service generation")
    fixture.require(old["server_run"] == pg["server_run"] != fresh["server_run"],
                    "require the retained old service generation and a distinct fresh one")

    budgets = {}
    for phase, assignments in PHASES.items():
        entry = inputs[phase]
        overhead_fields = ("setup",) if phase == "old" else ("identity", "old_denial", "b_probe", "retirement")
        overhead = fixture.fields(entry["overhead"], overhead_fields, f"{phase} overhead")
        fixture.require(all(type(v) is int and 1 <= v <= 65535 for v in overhead.values()),
                        f"{phase}: missing explicit SQL overhead allowance")
        reserved = sum(data["start_assignments"][name]["starts"] for name in assignments)
        budget = entry["budget"]
        fixture.require(type(budget) is int and reserved + sum(overhead.values()) <= budget <= pg["start_budget"],
                        f"{phase}: insufficient or unapproved server-run budget")
        budgets[phase] = {**entry, "assignments": {name: data["start_assignments"][name] for name in assignments}}
    fixture.require(old["overhead"]["setup"] >= pg["overhead_starts"],
                    "old setup understates the base handoff allowance")
    fixture.require(sum(fresh["overhead"].values()) >= pg["overhead_starts"],
                    "fresh SQL checks understate the base handoff allowance")
    for stage in ("recovery", "consumer"):
        handoff[stage]["assignment_plan"]["scope_refs"] = {
            **handoff[stage]["assignment_plan"]["scope_refs"], "server_run": fresh["server_run"],
        }
    handoff["maintenance"].pop("setup_admin_health_starts")
    handoff["producer"]["before_recovery"] = (
        "retain exact native acceptance evidence and old binding; close the old epoch, account for old owners, "
        "observe complete stop and confirm stale denial before fresh recovery"
    )
    return {**handoff, "order": ["producer", "maintenance", "recovery", "consumer"],
            "restart_inputs": {"epochs": budgets, "reviews": dict(reviews)}, "no_redial": True}


def check_replay(handoff, original, replayed, *, durable_binding, fresh_run):
    """Compare sanitized snapshots before the fixture may exercise B's consumer.

    `durable_binding` comes from the old assignment store; `fresh_run` comes
    from the completed maintenance barrier. The snapshots come independently
    from the original native commit and the bounded native replay, respectively.
    No receipt, route or version supplied here grants access or certifies a stop.
    """
    from tools.deployment_maintenance import ServiceRun

    keys = ("binding", "invocation", "object", "bundle_sha256", "receipt_sha256")
    fixture.fields(original, ("server_run", *keys), "original acceptance")
    fixture.fields(replayed, ("server_run", "sql_starts", "object_requests", *keys), "native replay")
    scopes = handoff["producer"]["assignment_plan"]["scope_refs"]
    fixture.require(type(original["binding"]) is list and type(durable_binding) is tuple
                    and len(durable_binding) == 4 and tuple(original["binding"]) == durable_binding
                    and durable_binding[:2] == (scopes["namespace"], scopes["incarnation"]),
                    "original binding differs from durable old assignment")
    pg = handoff["shared"]["postgres_refs"]
    generation = handoff["recovery"]["assignment_plan"]["scope_refs"]["server_run"]
    fixture.require(fresh_run == ServiceRun(pg["allocation"], pg["cluster"], generation)
                    and original["server_run"] == scopes["server_run"]
                    and replayed["server_run"] == generation != original["server_run"],
                    "replay did not observe the confirmed fresh service generation")
    pin = fixture.fields(original["object"], ("bucket", "key", "version", "bytes", "sha256"), "original object")
    fixture.require(pin["bucket"] == handoff["shared"]["object_refs"]["bucket"],
                    "original bucket differs from the fixture allocation")
    fixture.require(all(type(pin[k]) is str and 0 < len(pin[k]) <= 1024 for k in ("key", "version"))
                    and pin["version"] != "null" and type(pin["bytes"]) is int and 0 < pin["bytes"] <= 96000,
                    "require bounded bytes and a specific non-null original version")
    for value in (pin["sha256"], original["bundle_sha256"], original["receipt_sha256"]):
        fixture.digest(value, "original native identity")
    fixture.require(original["invocation"] == handoff["producer"]["invocation"],
                    "replay must name the original producer invocation")
    fixture.require(all(replayed[k] == original[k] for k in keys) and type(replayed["object"]["bytes"]) is int,
                    "replay did not confirm the original invocation, commit, receipt, bundle and version pin")
    starts = fixture.fields(replayed["sql_starts"], ("discovery", "replay"), "recovery starts")
    fixture.require(all(type(v) is int and v == 1 for v in starts.values()) and replayed["object_requests"] == [],
                    "recovery must be metadata-only with exactly one start per owner; no redial")


def example_inputs(data):
    return {
        "source": data["source"], "plan": data["plan"],
        "old": {"server_run": data["services"]["postgres"]["server_run"], "budget": 15, "overhead": {"setup": 8}},
        "fresh": {"server_run": "run-fresh-example", "budget": 20,
                  "overhead": {"identity": 1, "old_denial": 5, "b_probe": 1, "retirement": 1}},
        "reviews": {name: fixture.sha256_id(name.encode()) for name in REVIEWS},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--example", action="store_true", help="print synthetic provisioning inputs and checked handoff")
    parser.add_argument("--metadata", type=Path)
    parser.add_argument("--restart-inputs", type=Path)
    parser.add_argument("--plan", type=Path, help="exact reviewed native plan bytes")
    parser.add_argument("--source", help="independently selected full source commit")
    args = parser.parse_args()
    if args.example:
        if args.metadata or args.restart_inputs or args.plan or args.source:
            parser.error("--example cannot be combined with operator inputs")
        data = fixture.example()
        data["db_host_owner"]["host"] = "example-db-host"
        inputs = example_inputs(data)
        result = {"metadata": data, "restart_inputs": inputs,
                  "handoff": restart_handoff(data, inputs, expected_source=data["source"],
                                             plan_bytes=fixture.example_plan())}
    else:
        if not (args.metadata and args.restart_inputs and args.plan and args.source):
            parser.error("require reviewed --metadata, --restart-inputs, --plan and independent --source; no service action")
        try:
            data = fixture.read_input(args.metadata)
            inputs = fixture.read_input(args.restart_inputs)
            fixture.require(type(data) is dict and data.get("kind") == "operator-input",
                            "require operator input, not synthetic examples")
            result = restart_handoff(data, inputs, expected_source=args.source,
                                     plan_bytes=fixture.read_local_file(args.plan, limit=128 * 1024))
        except (ValueError, OSError, RecursionError) as error:
            parser.error(str(error) if type(error) is ValueError else "invalid or unreadable provisioning input")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
