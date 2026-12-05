"""Private offline intake of independently reviewed cross-host custody inputs."""

import json
from dataclasses import dataclass
from typing import ClassVar

from tools import cross_host_fixture as fixture
from tools.cross_host_restart import ConfiguredRecovery, restart_handoff
from tools.deployment_assignment import _key
from tools.deployment_maintenance import (
    PostgresAccess,
    PostgresDatabase,
    PostgresFenceScope,
    PostgresRole,
    PublisherRetirement,
    ServiceRun,
)


A_SQL = ("registration", "claim", "renewal", "acceptance", "issuer", "publisher", "retirement")
B_SQL = ("claim", "renewal", "acceptance", "input-discovery", "input-replay", "discovery", "replay")
A_OWNERS = ("launcher", "provider", "publication-client", "publication-forced-command", "db-importer")
CHANNELS = {"https": ("provider", "objects"), "publication": ("publication", "publication")}


@dataclass(frozen=True)
class ConfiguredBRoutes:
    """Nonsecret identities from B's independently configured local routes."""

    postgres: dict[str, PostgresAccess]
    https_principal: str
    publication_principal: str


@dataclass(frozen=True)
class CustodyPreflight:
    """Expected operands only; not observations or a writable admission root."""

    postgres_scope: PostgresFenceScope
    expected_fresh_run: ServiceRun
    configured_caller: ConfiguredRecovery
    live_ready: ClassVar[bool] = False


def fixture_inputs_digest(data, restart_inputs):
    """Bind the whole reviewed input pair, not just its plan and review labels."""
    return fixture.sha256_id(json.dumps([data, restart_inputs], sort_keys=True, separators=(",", ":")).encode())


def _access(value, lane, *, transport, old=False, binding=None, route_review=None):
    keys = ("route", "transport", "name", "oid", "route_review")
    keys += ("denial_review",) if old else ("binding",)
    record = fixture.fields(value, keys, f"{lane} SQL access")
    name = fixture.label(record["name"], f"{lane} SQL role")
    oid = record["oid"]
    fixture.require(len(name) <= 63 and type(oid) is int and 0 < oid < 2**32, "invalid SQL role name or OID")
    fixture.require(record["transport"] == transport, f"{lane}: wrong SQL transport")
    fixture.digest(record["route_review"], f"{lane} SQL route review")
    if route_review is not None:
        fixture.require(record["route_review"] == route_review, f"{lane}: wrong SQL route review")
    if old:
        fixture.digest(record["denial_review"], f"{lane} SQL denial review")
    else:
        fixture.require(record["binding"] == binding, f"{lane}: wrong B SQL binding")
    return PostgresAccess(fixture.label(record["route"], f"{lane} SQL route"), PostgresRole(oid, name))


def _channels(records, handoff, owners, configured_routes):
    for name, (binding, route) in CHANNELS.items():
        pair = fixture.fields(records[name], ("old", "fresh"), name)
        old, fresh = pair["old"], pair["fresh"]
        keys = ("binding", "route_review", "principal")
        fixture.fields(old, (*keys, "owner", "denial_review"), f"old {name}")
        fixture.fields(fresh, (*keys, "probe_review"), f"fresh {name}")
        owner = "provider" if name == "https" else "publication-forced-command"
        fixture.require(old["owner"] == owners[owner]["id"], f"{name}: wrong old channel owner")
        for record, stage in ((old, "producer"), (fresh, "consumer")):
            side = handoff[stage]
            fixture.require((record["binding"], record["route_review"]) ==
                            (side["bindings"][binding], side["route_reviews"][route]),
                            f"{name}: route or binding substituted")
            fixture.label(record["principal"], f"{name} principal")
        fixture.require(fresh["principal"] != old["principal"], f"{name}: reused old principal")
        expected = configured_routes.https_principal if name == "https" else configured_routes.publication_principal
        fixture.require(fresh["principal"] == expected, f"{name}: principal differs from B-local configuration")
        fixture.digest(old["denial_review"], f"old {name} denial review")
        fixture.digest(fresh["probe_review"], f"fresh {name} scoped probe review")


def preflight(
    data, restart_inputs, *, expected_source, plan_bytes, expected_plan, expected_revision,
    custody_bytes, configured_custody_pin, durable_binding, configured_caller, configured_routes,
):
    """Check one named owner handoff without dialing, allocating or observing.

    The pin is supplied by trusted operator configuration after authentication
    and review of the named evidence, never calculated from a submitted record.
    The SQL scope is input to the existing verifier, not a substitute for its
    independent PostgresObservations. HTTPS and SSH refs do not open a port.
    """
    handoff = restart_handoff(data, restart_inputs, expected_source=expected_source, plan_bytes=plan_bytes)
    shared = handoff["shared"]
    fixture.require((shared["plan"], shared["revision"]) == (expected_plan, expected_revision),
                    "retained plan differs from independently expected identity")
    pin = fixture.digest(configured_custody_pin, "configured custody pin")
    fixture.require(type(custody_bytes) is bytes and 0 < len(custody_bytes) <= 65536
                    and fixture.sha256_id(custody_bytes) == pin, "custody bytes differ from configured pin")
    try:
        record = json.loads(custody_bytes, object_pairs_hook=fixture.no_duplicates)
    except (ValueError, RecursionError):
        raise ValueError("invalid custody record") from None
    fixture.fields(record, ("fixture_inputs_sha256", "binding", "service", "owners", "old_sql", "b_sql",
                            "channels"), "custody")
    fixture.require(record["fixture_inputs_sha256"] == fixture_inputs_digest(data, restart_inputs),
                    "custody differs from the exact fixture inputs")

    pg, owner = shared["postgres_refs"], handoff["db_host_owner"]
    database = PostgresDatabase(owner["system_identifier"], owner["database_oid"], pg["database"],
                                pg["namespace"], pg["incarnation"])
    binding = record["binding"]
    fixture.require(type(binding) is list and type(durable_binding) is tuple and len(durable_binding) == 4
                    and all(_key(part) for part in durable_binding) and tuple(binding) == durable_binding
                    and durable_binding[:2] == (database.namespace, database.incarnation),
                    "custody differs from the durable old binding")
    epochs, reviews = (handoff["restart_inputs"][key] for key in ("epochs", "reviews"))
    old = ServiceRun(pg["allocation"], pg["cluster"], epochs["old"]["server_run"])
    fresh = ServiceRun(pg["allocation"], pg["cluster"], epochs["fresh"]["server_run"])
    service = fixture.fields(record["service"], ("host", "control", "old_run", "fresh_run", "capability_review",
                                                  "observer_review", "disposition_review"), "custody service owner")
    control = handoff["maintenance"]["control"]
    fixture.require(service == {
        "host": owner["host"], "control": control, "old_run": old.generation, "fresh_run": fresh.generation,
        "capability_review": handoff["maintenance"]["capability_review"],
        "observer_review": reviews["service-observer"],
        "disposition_review": reviews["old-provider-and-owner-disposition"],
    }, "service owner or generation differs from the reviewed transition")

    owners = fixture.fields(record["owners"], A_OWNERS, "old channel owners")
    owner_ids = set()
    for name, state in owners.items():
        fixture.fields(state, ("id", "host", "disposition", "review"), f"old {name} owner")
        ident = fixture.label(state["id"], f"old {name} owner")
        host = owner["host"] if name in ("publication-forced-command", "db-importer") else handoff["producer"]["host"]
        fixture.require(state["host"] == host and ident not in owner_ids and ident != control,
                        f"{name}: wrong or duplicate owner boundary")
        fixture.require(state["disposition"] in ("reaped-and-accounted", "isolated-charges-held"),
                        f"{name}: old owner or channels unresolved")
        fixture.digest(state["review"], f"old {name} disposition review")
        owner_ids.add(ident)

    producer, reader, consumer = (handoff[stage] for stage in ("producer", "recovery", "consumer"))
    old_sql = {}
    for lane, entry in fixture.fields(record["old_sql"], A_SQL, "old SQL inventory").items():
        serving = lane in ("claim", "renewal", "acceptance")
        review = producer["route_reviews"]["postgres"] if serving else None
        if lane == "registration":
            review = owner["import_review"]
        old_sql[lane] = _access(entry, lane, transport="tcp-tls" if serving else "unix-peer",
                                old=True, route_review=review)
    b_sql = {}
    for lane, entry in fixture.fields(record["b_sql"], B_SQL, "B SQL inventory").items():
        independent = lane in ("discovery", "replay")
        stage, route = (reader, "recovery-postgres") if independent else (consumer, "postgres")
        b_sql[lane] = _access(entry, lane, transport="tcp-tls", route_review=stage["route_reviews"][route],
                              binding=stage["bindings"][lane.removeprefix("input-")])
    roles = [access.role for access in (*old_sql.values(), *b_sql.values())]
    fixture.require(len({r.oid for r in roles}) == len({r.name for r in roles}) == len(roles),
                    "require distinct old, serving and recovery SQL role names and OIDs")
    fixture.require(old_sql["registration"].role.name == owner["role"],
                    "registration principal differs from DB-host owner")
    fixture.require(epochs["fresh"]["overhead"]["old_denial"] >= len(old_sql),
                    "insufficient fresh SQL starts for every old denial")
    fixture.require(type(configured_routes) is ConfiguredBRoutes and configured_routes.postgres == b_sql,
                    "SQL access differs from B-local configuration")

    caller_identity = {
        "host": reader["host"], "bindings": reader["bindings"],
        "route_review": reader["route_reviews"]["recovery-postgres"],
        "caller_review": reviews["replacement-receipt-caller"],
    }
    fixture.require(type(configured_caller) is ConfiguredRecovery and configured_caller.identity == caller_identity
                    and callable(configured_caller.replay_original), "no matching configured B recovery caller")
    _channels(fixture.fields(record["channels"], CHANNELS, "old and fresh HTTPS and publication routes"),
              handoff, owners, configured_routes)

    scope = PostgresFenceScope(old, control, database, frozenset(old_sql.values()), frozenset(owner_ids),
                               b_sql["discovery"], PublisherRetirement(old_sql["publisher"].role, durable_binding))
    return CustodyPreflight(scope, fresh, configured_caller)
