"""Offline input contract for one disposable cross-host ordinary-object fixture."""

import argparse
import hashlib
import json
import os
import re
import stat
from pathlib import Path, PurePosixPath


HOSTS = ("producer", "replacement")
SERVING_ROLES = ("launcher", "claim", "renewal", "acceptance", "provider", "publication")
RECOVERY_ROLES = ("recovery-launcher", "discovery", "replay")
REPLACEMENT_INPUT_ROLES = ("input-discovery", "input-replay")
LINKS = (
    "producer:postgres", "producer:objects", "producer:publication",
    "replacement:postgres", "replacement:objects", "replacement:publication",
    "replacement:recovery-postgres",
)
STARTS = {"producer-registration": 1, "producer-worker": 3, "producer-publication": 3, "replacement-worker": 5,
          "replacement-publication": 3, "replacement-recovery": 2}
BLOCKERS = (
    "No independently allocated second Linux host, host-isolation review, or host-local installation inputs supplied.",
    "No single disposable PostgreSQL cluster/run and versioned HTTPS object allocation with reviewed paths from both hosts supplied.",
    "No owner-reviewed per-host publication transport, disjoint serving/recovery bindings, or reserved start allocations supplied.",
    "No private synchronous DB-host importer, retained-plan replacement registration, or service-owner fencing capability supplied.",
    "The retained executable recovery fixture hard-codes loopback and the existing launcher assumes local mapped namespaces; "
    "a coordinator-reviewed two-host driver/transport binding is still required.",
)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def fields(value, keys, where):
    require(type(value) is dict and set(value) == set(keys), f"{where}: expected exact metadata fields")
    return value


def label(value, where):
    # Opaque references to offline-reviewed inputs, not URLs, credentials,
    # host commands, environment variables, or capability tokens.
    require(isinstance(value, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", value),
            f"{where}: expected an opaque fixture label")
    return value


def digest(value, where):
    require(isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value),
            f"{where}: expected a SHA-256 identifier")
    return value


def path(value, where):
    require(isinstance(value, str) and len(value) <= 256 and not value.startswith("//")
            and re.fullmatch(r"/[a-zA-Z0-9_./-]+", value), f"{where}: expected an absolute host-local path")
    result = PurePosixPath(value)
    require(str(result) == value and ".." not in result.parts and result != PurePosixPath("/"),
            f"{where}: expected a normalized host-local path")
    return result


def preflight(value, *, expected_source=None):
    data = fields(value, ("kind", "source", "plan", "revision", "sdk", "codec", "services", "hosts", "links", "start_assignments",
                          "isolation_review", "db_host_owner", "maintenance"), "fixture")
    require(data["kind"] in ("synthetic-example", "operator-input"), "fixture: unknown input kind")
    require(isinstance(data["source"], str) and re.fullmatch(r"[0-9a-f]{40}", data["source"]),
            "fixture: expected full source commit")
    if data["kind"] == "operator-input" or expected_source is not None:
        require(data["source"] == expected_source, "fixture: source differs from the independently selected cut")
    for key in ("plan", "revision", "sdk", "isolation_review"):
        digest(data[key], key)
    codec = fields(data["codec"], ("id", "version", "max_bytes"), "codec")
    require(codec["id"] == "json" and type(codec["version"]) is int and codec["version"] == 1
            and type(codec["max_bytes"]) is int and codec["max_bytes"] == 96000,
            "fixture: expected installed strict JSON v1 contract")

    pg, objects = (fields(data["services"], ("postgres", "objects"), "services")[key]
                   for key in ("postgres", "objects"))
    fields(pg, ("allocation", "cluster", "database", "server_run", "namespace", "incarnation", "trust", "major",
                "start_budget", "overhead_starts"), "postgres")
    fields(objects, ("allocation", "bucket", "trust", "versioning"), "objects")
    for key in ("allocation", "cluster", "database", "server_run", "namespace", "incarnation"):
        label(pg[key], f"postgres.{key}")
    for key in ("allocation", "bucket"):
        label(objects[key], f"objects.{key}")
    for service in (pg, objects):
        digest(service["trust"], "service trust")
    require(type(pg["major"]) is int and pg["major"] == 16 and objects["versioning"] == "enabled",
            "expected stock PostgreSQL 16 and enabled versioning")

    host_ids, roots, runtime_origins, installations, bindings = [], [], [], [], []
    for name, host in fields(data["hosts"], HOSTS, "hosts").items():
        fields(host, ("id", "root", "python", "platform", "python_version", "sdk", "decoder_origin",
                      "install_review", "bindings"), name)
        host_ids.append(label(host["id"], f"{name}.id"))
        root = path(host["root"], f"{name}.root")
        roots.append(root)
        require(path(host["python"], f"{name}.python") == root / "venv/bin/python",
                f"{name}: use its own installed venv entry")
        require(host["platform"] == "linux-x86_64" and isinstance(host["python_version"], str)
                and re.fullmatch(r"3\.14\.[0-9]+", host["python_version"]), f"{name}: expected the fixture's CPython 3.14/Linux input")
        require(host["sdk"] == data["sdk"], f"{name}: not the independently approved SDK")
        runtime_origins.append(digest(host["decoder_origin"], f"{name}.decoder_origin"))
        installations.append(digest(host["install_review"], f"{name}.install_review"))
        roles = SERVING_ROLES + (REPLACEMENT_INPUT_ROLES + RECOVERY_ROLES if name == "replacement" else ())
        bindings.extend(label(binding, f"{name}.binding") for binding in fields(host["bindings"], roles, name).values())
    require(len(set(host_ids)) == 2, "require two distinct host allocations")
    require(roots[0] != roots[1] and not roots[0].is_relative_to(roots[1]) and not roots[1].is_relative_to(roots[0]),
            "require disjoint host runtime paths")
    require(len(set(runtime_origins)) == 2, "require independently measured path-local decoder origins")
    require(len(set(installations)) == 2, "require independent host installation reviews")
    require(len(set(bindings)) == len(bindings), "serving and recovery bindings must be distinct")

    owner = fields(data["db_host_owner"], ("host", "system_identifier", "database_oid", "socket_path",
                                          "role", "import_review"), "DB-host owner")
    label(owner["host"], "DB-host allocation")
    require(owner["host"] != data["hosts"]["replacement"]["id"],
            "replacement host cannot own the DB-host registration or access its peer socket")
    for key, limit in (("system_identifier", 2**64), ("database_oid", 2**32)):
        require(type(owner[key]) is int and 0 < owner[key] < limit, f"DB-host owner: invalid {key}")
    peer_socket = path(owner["socket_path"], "DB-host peer socket")
    require(len(str(peer_socket)) <= 107 and re.fullmatch(r"\.s\.PGSQL\.[1-9][0-9]{0,4}", peer_socket.name)
            and int(peer_socket.suffix[1:]) <= 65535, "DB-host owner: expected full PostgreSQL peer socket path")
    role = label(owner["role"], "DB-host registration role")
    require(len(role) <= 63 and len(pg["database"]) <= 63 and role not in bindings,
            "DB-host registration requires its own peer principal and native database name")
    digest(owner["import_review"], "private importer review")

    maintenance = fields(data["maintenance"], ("control", "capability_review"), "maintenance")
    control = label(maintenance["control"], "maintenance process boundary")
    digest(maintenance["capability_review"], "maintenance capability review")
    require(control not in (*bindings, role), "maintenance custody must be separate from serving and recovery")

    for review in fields(data["links"], LINKS, "link reviews").values():
        digest(review, "link review")
    totals, slots = 0, set()
    for operation, assignment in fields(data["start_assignments"], STARTS, "start assignments").items():
        fields(assignment, ("id", "starts"), operation)
        slot = label(assignment["id"], operation)
        require(slot not in slots and slot not in (*bindings, role, control), "start assignments must be disjoint")
        slots.add(slot)
        require(type(assignment["starts"]) is int and assignment["starts"] == STARTS[operation],
                f"{operation}: wrong physical startup allowance")
        totals += assignment["starts"]
    overhead, budget = pg["overhead_starts"], pg["start_budget"]
    require(type(overhead) is int and type(budget) is int and 1 <= overhead <= budget <= 65535
            and totals + overhead <= budget, "server-run budget must fit all assignments plus explicit setup/admin/health starts")
    return {"kind": data["kind"], "source": data["source"],
            "shape": "offline input metadata valid; not installed, connected or authorized",
            "shared": ["one PostgreSQL database/deployment/server run", "one versioned HTTPS bucket"],
            "launch": ["producer on first host", "recovery and fresh consumer on second host"],
            "reserved_starts": totals, "overhead_starts": overhead,
             "cases": ["exact", "wrong-version", "unknown"], "live_ready": False}


def handoff(data, *, expected_source=None):
    """Project a validated mapping into offline requirements for the exact case."""
    verified = preflight(data, expected_source=expected_source)
    pg, objects = (data["services"][service] for service in ("postgres", "objects"))
    assignments = data["start_assignments"]
    # These three nonsecret identity pins must match the operator's separately
    # measured service and native deployment. Route/binding refs are not grants.
    scope_refs = {field: pg[field] for field in ("namespace", "incarnation", "server_run")}

    def serve(host, task, slot, predecessors):
        worker = assignments[f"{host}-worker"]
        publication = assignments[f"{host}-publication"]
        registration = (
            assignments["producer-registration"] if task == "produce"
            and data["db_host_owner"]["host"] == data["hosts"]["producer"]["id"] else None
        )
        return {
            "task": task,
            "invocation": {"run": "local-preview-v1", "revision": data["revision"], "task": task},
            "predecessors": predecessors,
            "worker_assignment_ref": worker["id"],
            "publication_assignment_ref": publication["id"],
            "slot": slot,
            "assignment_plan": {
                "scope_refs": scope_refs,
                "slots": slot + 1,
                "sql_starts_per_slot": worker["starts"] + publication["starts"] + (
                    registration["starts"] if registration else 0
                ),
                "stage_bytes_per_slot": 256 * 1024**2,
                "fds_per_slot": 256,
            },
            "worker_startup_budget": {
                "renewal": 1, "claim": 1, "discovery": predecessors,
                "replay": predecessors, "acceptance": 1,
            },
            "publication_starts": publication["starts"],
            **({"registration": {"reservation_ref": registration["id"], "starts": registration["starts"],
                                 "db_host_owner": data["db_host_owner"]}} if registration else {}),
        }

    def host_inputs(host, roles, links):
        installed = data["hosts"][host]
        return {
            "host": installed["id"],
            "bindings": {local: installed["bindings"][ref] for local, ref in roles.items()},
            "route_reviews": {link: data["links"][f"{host}:{link}"] for link in links},
        }

    def installation(host):
        return {field: data["hosts"][host][field] for field in
                ("root", "python", "platform", "python_version", "install_review", "decoder_origin")}

    serving = {role: role for role in SERVING_ROLES}
    serving_links = ("postgres", "objects", "publication")
    return {
        "kind": verified["kind"],
        "source": verified["source"],
        "case": "exact",
        "live_ready": False,
        "shared": {"plan": data["plan"], "revision": data["revision"], "sdk": data["sdk"], "codec": data["codec"],
                   "isolation_review": data["isolation_review"], "postgres_refs": pg, "object_refs": objects},
        "order": ["producer", "recovery", "consumer"],
        "db_host_owner": data["db_host_owner"],
        "registration_reservation": assignments["producer-registration"],
        "maintenance": {**data["maintenance"], "service_run": pg["server_run"],
                        "setup_admin_health_starts": pg["overhead_starts"]},
        "producer": {
            **host_inputs("producer", serving, serving_links),
            "installation": installation("producer"),
            **serve("producer", "produce", 0, 0),
            "selection": ("local private DB-host ACK" if data["db_host_owner"]["host"] == data["hosts"]["producer"]["id"]
                          else "separately confirmed selection; DB-host owner startup held, not transferable"),
            "retain": "original deployment, invocation and commit; accepted receipt and exact object identity",
            "before_recovery": "reap producer and remove its private attempt directory",
        },
        "recovery": {
            **host_inputs("replacement", {role: role for role in RECOVERY_ROLES}, ("recovery-postgres",)),
            "assignment_ref": assignments["replacement-recovery"]["id"],
            "slot": 2,
            "assignment_plan": {
                "scope_refs": scope_refs,
                "slots": 3,
                "sql_starts_per_slot": assignments["replacement-recovery"]["starts"],
                "stage_bytes_per_slot": 1,
                "fds_per_slot": 32,
            },
            "startup_budget": {"discovery": 1, "replay": 1},
            "lookup": "original producer deployment and commit, never the recovery slot's commit",
            "before_consumer": "exact native receipt replay confirmed; no artifact I/O",
        },
        "consumer": {
            **host_inputs("replacement", {**serving, "discovery": "input-discovery", "replay": "input-replay"},
                          serving_links),
            "installation": installation("replacement"),
            **serve("replacement", "consume", 1, 1),
            "input": {"value": "produce"},
            "selection": "independently confirmed worker selection against the retained plan; never reinstall it",
            "lookup": "native claim predecessor; join exact receipt before GET by retained version",
        },
    }


def producer_operands(data, *, expected_source, target, plan_bytes, task_cutoff_ms):
    """Bind resolved, in-memory inputs to the existing typed owner API; no debit.

    `target` is independently provisioned, not copied from the manifest. The
    caller owns the private importer, launch endpoints and local epoch. This
    function neither validates native graph semantics nor enables a launch.
    The reviewed revision is the native parser's result, not the byte digest.
    """
    from tools.db_host_owner import DbHostTarget
    from tools.deployment_assignment import AssignmentPlan, DbHostRegistration

    entry = handoff(data, expected_source=expected_source)["producer"]
    require("registration" in entry, "joined producer requires a local DB-host launcher; no remote live debit or worker ends")
    operand = entry["registration"]["db_host_owner"]
    pg = data["services"]["postgres"]
    expected = DbHostTarget(pg["server_run"], pg["namespace"], pg["incarnation"], operand["system_identifier"],
                            operand["database_oid"], pg["database"], operand["socket_path"], operand["role"])
    require(type(target) is DbHostTarget and target == expected,
            "DB-host target differs from the reviewed service run, deployment, database, socket or role")
    require(type(plan_bytes) is bytes and 0 < len(plan_bytes) <= 128 * 1024
            and sha256_id(plan_bytes) == data["plan"], "DB-host plan bytes differ from the reviewed plan")
    params = entry["assignment_plan"].copy()
    assignment = AssignmentPlan(**params.pop("scope_refs"), **params)
    registration = DbHostRegistration(
        server_run=target.server_run, namespace=target.namespace, incarnation=target.incarnation,
        slot=entry["slot"], system_identifier=target.system_identifier, database_oid=target.database_oid,
        database=target.database, socket_path=target.socket_path, role=target.role, plan_sha256=data["plan"],
        **entry["invocation"], predecessors=entry["predecessors"], task_cutoff_ms=task_cutoff_ms,
    )
    assignment.validate()
    registration.validate(assignment, entry["slot"])
    return assignment, registration


def sha256_id(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def example_plan():
    """One synthetic native plan, with the same exact bytes on both legs."""
    codec = {"id": "json", "version": 1, "max_bytes": 96000}
    return json.dumps({
        "version": 1,
        "source": 'from flow_sdk.local import task\n\n'
                  '@task(output_codec={"id":"json","version":1,"max_bytes":96000})\n'
                  "def produce():\n    return {'count': 41}\n\n"
                  '@task(inputs={"value":"produce"},output_codec={"id":"json","version":1,"max_bytes":96000})\n'
                  "def consume(value):\n    assert value == {'count': 41}\n    return {'count': 42}\n",
        "tasks": [
            {"name": "produce", "inputs": {}, "output_codec": codec},
            {"name": "consume", "inputs": {"value": "produce"}, "output_codec": codec},
        ],
        "artifacts": True,
    }, separators=(",", ":")).encode("ascii")


def expected(case, pin):
    """Synthetic fixture vectors, never an authority to run a task or replay."""
    prefix = [("producer", "outcome-unknown" if case == "unknown" else "accepted", pin),
              ("producer", "retired", None)]
    if case == "unknown":
        return prefix + [("recovery", "pin-present-receipt-unresolved", pin), ("fixture", "stop-no-repeat", None)]
    require(case in ("exact", "wrong-version"), "unknown scenario")
    replay = [("recovery", "exact-receipt-replayed-no-object-io", pin), ("replacement", "get-exact", pin)]
    if case == "wrong-version":
        # Same content identity; only the wire version differs.
        other = {**pin, "version": pin["version"] + "-decoy"}
        return prefix + replay + [("replacement", "provider-returned-wrong-version", other),
                                  ("fixture", "stop-before-consumer-body", None)]
    return prefix + replay + [("replacement", "provider-returned-exact", pin),
                              ("replacement", "consumer-body", {"count": 41}),
                              ("replacement", "consumer-accepted",
                               {"commit": "consumer-commit-example", "value": {"count": 42}})]


def verify_example(case, pin, observations):
    require(observations == expected(case, pin), "fixture example differs from the exact handoff/refusal oracle")


def example():
    def h(n):
        return "sha256:" + f"{n:064x}"
    return {
        "kind": "synthetic-example", "source": "2f52889a8625bbf2c642dc2890f3d5d524181a01",
        "plan": sha256_id(example_plan()),
        "revision": sha256_id(b"rustflow/local-preview/plan/v1\0" + example_plan()),
        "sdk": h(2), "isolation_review": h(3),
        "codec": {"id": "json", "version": 1, "max_bytes": 96000},
        "services": {
            "postgres": {"allocation": "pg-example", "cluster": "cluster-example", "database": "fixture-db",
                         "server_run": "run-example", "namespace": "fixture", "incarnation": "incarnation-example",
                         "trust": h(4), "major": 16, "start_budget": 25, "overhead_starts": 8},
            "objects": {"allocation": "objects-example", "bucket": "fixture-bucket", "trust": h(5),
                        "versioning": "enabled"},
        },
        "db_host_owner": {"host": "example-host-0", "system_identifier": 1234, "database_oid": 3245,
                          "socket_path": "/synthetic/pg/.s.PGSQL.5432", "role": "registration-owner",
                          "import_review": h(6)},
        "maintenance": {"control": "example-service-owner", "capability_review": h(7)},
        "hosts": {
            name: {"id": f"example-host-{i}", "root": root, "python": root + "/venv/bin/python",
                   "platform": "linux-x86_64", "python_version": "3.14.7", "sdk": h(2),
                   "decoder_origin": h(10 + i), "install_review": h(20 + i),
                   "bindings": {role: f"{name}-{role}" for role in
                                 SERVING_ROLES + (REPLACEMENT_INPUT_ROLES + RECOVERY_ROLES
                                                  if name == "replacement" else ())}}
            for i, (name, root) in enumerate(zip(HOSTS, ("/opt/fixture-a", "/srv/fixture-b"), strict=True))
        },
        "links": {link: h(30 + i) for i, link in enumerate(LINKS)},
        "start_assignments": {name: {"id": f"allowance-{name}", "starts": slots} for name, slots in STARTS.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", nargs="?", type=Path, help="local JSON metadata only; never include secret values")
    parser.add_argument("--source", help="independently selected full source commit (required for operator input)")
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--example", action="store_true", help="print an explicitly synthetic manifest")
    options.add_argument("--example-plan", action="store_true", help="emit the exact bytes of the synthetic plan")
    options.add_argument("--demo", action="store_true", help="print the offline handoff and refusal vectors")
    parser.add_argument("--handoff", action="store_true", help="project an input or --example into offline host actions")
    args = parser.parse_args()
    if args.input and (args.example or args.example_plan or args.demo):
        parser.error("choose an input file or a synthetic option")
    if args.source and not args.input:
        parser.error("--source requires an input file")
    if args.handoff and not (args.input or args.example):
        parser.error("--handoff requires an input file or --example")
    if args.example_plan:
        # No appended newline: the manifest pins the exact native bytes.
        import sys
        sys.stdout.buffer.write(example_plan())
        return
    if args.example:
        result = handoff(example()) if args.handoff else example()
    elif args.demo:
        pin = {"commit": "producer-commit-example", "version": "version-example",
               "key": "fixture/example-object", "bytes": 12,
               "digest": "sha256:9fbd205e5992699ce63d88741e36c73c06fb4435ccdbd91b45ba08ce1d875930"}
        result = {**preflight(example()), "vectors": {case: expected(case, pin)
                                                     for case in ("exact", "wrong-version", "unknown")}}
    elif args.input is None:
        result = {"live_ready": False, "missing_assigned_inputs": BLOCKERS}
    else:
        try:
            check = handoff if args.handoff else preflight
            result = check(read_input(args.input), expected_source=args.source)
        except (ValueError, OSError, RecursionError) as error:
            parser.error(str(error) if type(error) is ValueError else "invalid or unreadable manifest")
    print(json.dumps(result, indent=2))


def no_duplicates(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate manifest key")
    return result


def read_local_file(path, *, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as source:
        require(stat.S_ISREG(os.fstat(source.fileno()).st_mode), "input must be a local regular file")
        raw = source.read(limit + 1)
    require(len(raw) <= limit, f"input exceeds {limit // 1024} KiB")
    return raw


def read_input(path):
    return json.loads(read_local_file(path, limit=65536), object_pairs_hook=no_duplicates)


if __name__ == "__main__":
    main()
