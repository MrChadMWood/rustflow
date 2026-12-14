"""Offline preflight for the two-host ordinary-object PostgreSQL restart fixture."""

import argparse
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from time import monotonic_ns

from tools import cross_host_fixture as fixture
from tools.deployment_assignment import AssignmentPlan, LaunchAssignment, _encode, _key
from tools.deployment_maintenance import ServiceRun


# These reviews identify independently supplied capabilities. None is an
# executable, credential, or assertion that a service operation occurred.
REVIEWS = (
    "installed-binaries", "db-host-preselection", "retained-plan-selection",
    "producer-publication", "replacement-publication", "replacement-receipt-caller",
    "service-observer", "old-provider-and-owner-disposition", "operator-decoy", "exact-version-oracle",
)
PHASES = {
    "old": ("producer-registration", "producer-worker", "producer-publication"),
    "fresh": ("replacement-registration", "replacement-recovery", "replacement-worker", "replacement-publication"),
}


def restart_handoff(data, inputs, *, expected_source, plan_bytes):
    """Check nonsecret provisioning refs before allocating or invoking anything."""
    fixture.require(expected_source is not None, "select the source independently")
    handoff = fixture.handoff(data, expected_source=expected_source)
    fixture.fields(inputs, ("source", "plan", "old", "fresh", "reviews", "replacement_registration"), "restart inputs")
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

    registration = fixture.fields(inputs["replacement_registration"], ("id", "starts"), "replacement registration")
    slot = fixture.label(registration["id"], "replacement registration slot")
    allocated = {entry["id"] for entry in data["start_assignments"].values()}
    allocated.update({data["db_host_owner"]["role"], data["maintenance"]["control"]})
    for host in data["hosts"].values():
        allocated.update(host["bindings"].values())
    fixture.require(type(registration["starts"]) is int and registration["starts"] == 1
                    and slot not in allocated,
                    "replacement registration requires a separate one-start reservation")
    all_assignments = {**data["start_assignments"], "replacement-registration": dict(registration)}
    budgets = {}
    for phase, assignments in PHASES.items():
        entry = inputs[phase]
        overhead_fields = ("setup",) if phase == "old" else ("identity", "old_denial", "b_probe", "retirement")
        overhead = fixture.fields(entry["overhead"], overhead_fields, f"{phase} overhead")
        fixture.require(all(type(v) is int and 1 <= v <= 65535 for v in overhead.values()),
                        f"{phase}: missing explicit SQL overhead allowance")
        reserved = sum(all_assignments[name]["starts"] for name in assignments)
        budget = entry["budget"]
        fixture.require(type(budget) is int and reserved + sum(overhead.values()) <= budget <= pg["start_budget"],
                        f"{phase}: insufficient or unapproved server-run budget")
        budgets[phase] = {**entry, "assignments": {name: all_assignments[name] for name in assignments}}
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
    return {**handoff, "order": ["producer", "maintenance", "replacement-registration", "recovery", "consumer"],
            "restart_inputs": {"epochs": budgets, "reviews": dict(reviews)}, "no_redial": True}


RECEIPT_KEYS = ("binding", "invocation", "object", "bundle_sha256", "receipt_sha256")


def installed_receipt_snapshot(stdout, *, durable_binding, service_run):
    """Project stdout from a successful trusted installed receipt caller.

    The operator supplies the observed service run and original durable binding
    independently. This does not execute a caller, authenticate a report, or
    replace either scoped SQL start.
    """
    fixture.require(type(stdout) is bytes and 0 < len(stdout) <= 8192, "bounded installed receipt output required")
    fixture.require(type(service_run) is ServiceRun and service_run.valid(), "observed service run required")
    value = fixture.fields(json.loads(stdout, object_pairs_hook=fixture.no_duplicates),
                           ("receipt", "artifact", "bundle_sha256"), "installed receipt output")
    receipt = fixture.fields(value["receipt"], ("completion",), "native receipt")
    completion = fixture.fields(receipt["completion"], ("fence", "commit", "status", "outcome"), "native completion")
    fence = fixture.fields(completion["fence"], ("deployment", "invocation", "worker_incarnation", "attempt", "epoch"),
                           "native fence")
    deployment = fixture.fields(fence["deployment"], ("namespace", "incarnation"), "native deployment")
    binding = (deployment["namespace"], deployment["incarnation"], fence["attempt"], completion["commit"])
    fixture.require(type(durable_binding) is tuple and binding == durable_binding
                    and all(map(_key, binding)) and completion["status"] == "Succeeded",
                    "installed receipt differs from the original durable binding")
    artifact = fixture.fields(value["artifact"], ("format", "backend", "workspace_id", "blob_digest",
                                                  "byte_count", "bucket", "version_id"), "native artifact")
    workspace, version, length = artifact["workspace_id"], artifact["version_id"], artifact["byte_count"]
    fixture.require(artifact["format"] == "artifact-ref-v1" and artifact["backend"] == "s3"
                    and workspace == binding[0] and re.fullmatch(r"workspace:r128:[0-9a-f]{32}", workspace)
                    and type(length) is str and re.fullmatch(r"[1-9][0-9]{0,4}", length)
                    and int(length) <= 96000 and type(version) is str and 0 < len(version) <= 1024
                    and version != "null", "expected bounded versioned ordinary artifact")
    digest = fixture.digest(artifact["blob_digest"], "native artifact digest")
    return {
        "server_run": service_run.generation, "binding": list(binding), "invocation": fence["invocation"],
        "object": {"bucket": artifact["bucket"],
                   "key": f"rustflow/artifacts/{workspace.removeprefix('workspace:r128:')}/blob-{digest.removeprefix('sha256:')}",
                   "version": version, "bytes": int(length), "sha256": digest},
        "bundle_sha256": fixture.digest(value["bundle_sha256"], "native bundle digest"),
        "receipt_sha256": fixture.sha256_id(_encode(receipt)),
    }


def _check_original(handoff, original, durable_binding, fresh_run):
    fixture.fields(original, ("server_run", *RECEIPT_KEYS), "original acceptance")
    scopes = handoff["producer"]["assignment_plan"]["scope_refs"]
    fixture.require(type(original["binding"]) is list and type(durable_binding) is tuple
                    and len(durable_binding) == 4 and tuple(original["binding"]) == durable_binding
                    and all(_key(key) for key in durable_binding)
                    and durable_binding[:2] == (scopes["namespace"], scopes["incarnation"]),
                    "original binding differs from durable old assignment")
    pg = handoff["shared"]["postgres_refs"]
    generation = handoff["recovery"]["assignment_plan"]["scope_refs"]["server_run"]
    fixture.require(type(fresh_run) is ServiceRun and fresh_run == ServiceRun(pg["allocation"], pg["cluster"], generation)
                    and original["server_run"] == scopes["server_run"] != generation,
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
    return generation


def check_replay(handoff, original, replayed, *, durable_binding, fresh_run):
    """Compare independently retained and freshly replayed native snapshots.

    `durable_binding` comes from the old assignment store; `fresh_run` comes
    from the completed maintenance barrier. No snapshot grants access or
    certifies a stop.
    """
    generation = _check_original(handoff, original, durable_binding, fresh_run)
    fixture.fields(replayed, ("server_run", "sql_starts", "object_requests", *RECEIPT_KEYS), "native replay")
    fixture.require(replayed["server_run"] == generation, "replay did not observe the confirmed fresh service generation")
    fixture.require(all(replayed[k] == original[k] for k in RECEIPT_KEYS) and type(replayed["object"]["bytes"]) is int,
                    "replay did not confirm the original invocation, commit, receipt, bundle and version pin")
    starts = fixture.fields(replayed["sql_starts"], ("discovery", "replay"), "recovery starts")
    fixture.require(all(type(v) is int and v == 1 for v in starts.values()) and replayed["object_requests"] == [],
                    "recovery must be metadata-only with exactly one start per owner; no redial")


@dataclass(frozen=True)
class ConfiguredRecovery:
    """B's operator-owned identity and fixed adapter, never decoded from input."""

    identity: dict
    replay_original: Callable[[int, tuple[str, str, str, str]], dict | None]


def select_replacement(data, inputs, *, expected_source, plan_bytes, expected_plan, expected_revision,
                       decision_bytes, configured_decision_pin, configured_caller,
                       original, durable_binding, fresh_run, recovery):
    """Join the B-local decision to one fresh recovery; return metadata only.

    Trusted operator inputs are separate from the candidate plan/decision:
    source, lowered identity, exact byte pins, B-local recovery adapter and
    its configured identity, old durable binding/receipt and confirmed epoch.
    The synchronous adapter must use the original lookup and the debit's
    absolute cutoff, with one discovery and one replay start, no redial.
    This fixture verifies the adapter's report; it is not the SQL adapter,
    the registration issuer, an authentication mechanism or a launch API.
    """
    handoff = restart_handoff(data, inputs, expected_source=expected_source, plan_bytes=plan_bytes)
    fixture.require((handoff["shared"]["plan"], handoff["shared"]["revision"]) == (expected_plan, expected_revision),
                    "retained plan differs from the independently expected plan identity")
    generation = _check_original(handoff, original, durable_binding, fresh_run)
    # Snapshot the checked prior evidence before calling out to recovery.
    original = json.loads(json.dumps(original))
    pin = fixture.digest(configured_decision_pin, "configured B decision pin")
    fixture.require(type(decision_bytes) is bytes and 0 < len(decision_bytes) <= 4096
                    and fixture.sha256_id(decision_bytes) == pin, "B decision differs from the configured pin")
    try:
        decision = json.loads(decision_bytes, object_pairs_hook=fixture.no_duplicates)
    except (ValueError, RecursionError):
        raise ValueError("invalid B decision record") from None

    consumer, reader = handoff["consumer"], handoff["recovery"]
    scopes = consumer["assignment_plan"]["scope_refs"]
    pg = handoff["shared"]["postgres_refs"]
    expected_caller = {"host": reader["host"], "bindings": reader["bindings"],
                       "route_review": reader["route_reviews"]["recovery-postgres"],
                       "caller_review": handoff["restart_inputs"]["reviews"]["replacement-receipt-caller"]}
    fixture.require(type(configured_caller) is ConfiguredRecovery and configured_caller.identity == expected_caller
                    and callable(configured_caller.replay_original),
                    "no matching configured B recovery caller")
    selection = {
        "plan_sha256": expected_plan, "invocation": consumer["invocation"],
        "predecessors": consumer["predecessors"], "decoder_sha256": consumer["installation"]["decoder_origin"],
    }
    fixture.fields(decision, ("source", "host", "scope", "sdk", "install_review", "selection", "recovery_caller",
                              "original_binding", "original_receipt_sha256", "registration_review"), "B decision")
    registration = fixture.fields(decision["selection"], (*selection, "worker"), "B registration selection")
    scope = decision["scope"]
    fixture.require(type(scope) is dict and scope == {
        **scopes, "allocation": pg["allocation"], "cluster": pg["cluster"], "database": pg["database"],
        "system_identifier": handoff["db_host_owner"]["system_identifier"],
        "database_oid": handoff["db_host_owner"]["database_oid"],
    } and type(scope["system_identifier"]) is int and type(scope["database_oid"]) is int,
                    "B decision differs from the confirmed fresh service scope")
    fixture.require(decision["source"] == expected_source and decision["host"] == consumer["host"]
                    and decision["sdk"] == handoff["shared"]["sdk"]
                    and decision["install_review"] == consumer["installation"]["install_review"]
                    and decision["registration_review"] == handoff["restart_inputs"]["reviews"]["retained-plan-selection"]
                    and all(registration[k] == v for k, v in selection.items())
                    and type(registration["predecessors"]) is int and _key(registration["worker"]),
                    "B registration differs from the reviewed retained selection")
    fixture.require(decision["recovery_caller"] == expected_caller, "B decision names a different recovery caller")
    fixture.require(decision["original_binding"] == original["binding"]
                    and decision["original_receipt_sha256"] == original["receipt_sha256"],
                    "B decision does not bind the original accepted receipt")

    params = reader["assignment_plan"].copy()
    plan = AssignmentPlan(**params.pop("scope_refs"), **params)
    # Fixture-side admission check, not a new debit or reusable recovery API.
    # The epoch gate must still hold when the existing one-shot caller starts.
    fixture.require(type(recovery) is LaunchAssignment and recovery._store._plan == plan
                    and recovery._store._epoch_guard is not None and recovery.slot == reader["slot"]
                    and recovery.commit != durable_binding[-1], "require the distinct fresh B recovery debit")

    def replay():
        recovery._store._require_debit(recovery)
        return configured_caller.replay_original(recovery.cutoff_ns, durable_binding)

    replayed = recovery.start_caller(replay)
    fixture.require(monotonic_ns() < recovery.cutoff_ns, "B recovery evidence arrived after the cutoff")
    check_replay(handoff, original, replayed, durable_binding=durable_binding, fresh_run=fresh_run)
    return {
        "live_ready": False, "launch_permitted": False, "host": consumer["host"], "server_run": generation,
        "decision_sha256": pin, "slot": consumer["slot"], "selection": registration,
        "original": original,
    }


def example_inputs(data):
    return {
        "source": data["source"], "plan": data["plan"],
        "old": {"server_run": data["services"]["postgres"]["server_run"], "budget": 15, "overhead": {"setup": 8}},
        "fresh": {"server_run": "run-fresh-example", "budget": 20,
                  "overhead": {"identity": 1, "old_denial": 5, "b_probe": 1, "retirement": 1}},
        "replacement_registration": {"id": "replacement-registration-slot", "starts": 1},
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
