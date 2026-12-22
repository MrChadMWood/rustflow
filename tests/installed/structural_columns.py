"""Verify asset roles, bound parameters and their refusals in an installed wheel.

Python and YAML declarations run on the execution engine; each body reads its
column names from the delivered view. `flow inspect` and the stopped catalog
show the roles from the stored plan. A missing role, a repeated declaration and
conflicting uses are refused before the store is opened, and a linked rerun
recomputes only the tasks whose bound asset changed. One function bound to two
assets, in Python and in YAML, runs as two tasks with their own receipts,
retries and holds; a function edit recomputes both, a role edit one. A YAML
manifest edit recomputes only the tasks whose entry or bound roles it changes.
"""

import argparse
import gzip
import json
import os
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
from time import monotonic, sleep

from local_preview import NO_VALUE, ROOT, check_report, db_snapshot, require
from postgres_preview import Journey

SOURCE_SENTINEL = "SC_PRIVATE_BODY_41B7"
ROLES = {"key": ["Customer ID"], "valid_from": ["valid_from"]}

PYTHON_DAG = f'''\
"""{SOURCE_SENTINEL}"""
from pathlib import Path
from typing import Annotated
from flow_sdk.local import AssetView, Uses, asset, task

customers = asset(
    "dw:dim_customer",
    roles={{"key": "Customer ID", "valid_from": ["valid_from"]}},
)


@task
def extract():
    return 3


@task(inputs={{"rows": "extract"}})
def load(rows, target: Annotated[AssetView, Uses(match="key")] = customers):
    Path("load.effect").write_text(target.key + "|" + target.column("key"))
    return rows + len(target.columns("key"))


@task(after=["load"], bind={{"other": {{"asset": "dw:dim_customer", "uses": {{"order": "valid_from"}}}}}})
def audit(other):
    return len(other.column("valid_from"))


@task
def side():
    return 0
'''

YAML_TASKS = '''\
from pathlib import Path
from typing import Annotated
from flow_sdk.local import AssetView, Uses


def extract():
    return 3


def load(rows, target: Annotated[AssetView, Uses(match="key")]):
    Path("load.effect").write_text(target.key + "|" + target.column("key"))
    return rows + len(target.columns("key"))


def audit(other):
    return len(other.column("valid_from"))


def side():
    return 0
'''

MANIFEST = '''\
schema_version: 1
dag_id: customers
producers:
  extract:
    callable: tasks.extract
  load:
    callable: tasks.load
    inputs:
      rows: {task: extract, output: result}
    bind:
      target: "dw:dim_customer"
  audit:
    callable: tasks.audit
    after: [load]
    bind:
      other:
        asset: "dw:dim_customer"
        uses: {order: valid_from}
  side:
    callable: tasks.side
'''

ASSETS = '''\
schema_version: 1
assets:
  "dw:dim_customer":
    roles:
      key: "Customer ID"
      valid_from: [valid_from]
  "dw:dim_store":
    roles:
      key: store_id
'''

INLINE_ASSETS = '''\
assets:
  "dw:dim_customer":
    roles:
      key: "Customer ID"
      valid_from: [valid_from]
'''

EXPECTED = {
    "extract": ("succeeded", 3),
    "load": ("succeeded", 4),
    "audit": ("succeeded", 10),
    "side": ("succeeded", 0),
}
BOUND = [
    {"parameter": "other", "task": "audit", "uses": {"order": ["valid_from"]}},
    {"parameter": "target", "task": "load", "uses": {"match": ["key"]}},
]


REUSE_BODY = """\
def count_keys(source: Annotated[AssetView, Uses(match="key")]):
    if source.key == "erp:products" and not Path("products.retried").exists():
        Path("products.retried").touch()
        raise RetryTask("products are not ready yet")
    if source.key == "crm:customers" and Path("hold").exists():
        Path("customers.started").touch()
        deadline = monotonic() + 30
        while not Path("release").exists():
            if monotonic() > deadline:
                raise RuntimeError("fixture barrier timed out")
            sleep(0.01)
    return len(source.columns("key"))
"""

REUSE_HEADER = """\
from pathlib import Path
from time import monotonic, sleep
from typing import Annotated
from flow_sdk.local import AssetView, RetryTask, Uses, asset, task
"""

REUSE_DAG = REUSE_HEADER + """
customers = asset("crm:customers", roles={"key": "customer_id"})
products = asset("erp:products", roles={"key": ["sku", "region"]})


@task(retry={"delay_ms": 10})
""" + REUSE_BODY + """

customer_keys = count_keys.bind(source=customers)
product_keys = count_keys.bind(source=products)


@task
def total(a=customer_keys.output, b=product_keys.output):
    return 10 * a + b


@task
def side():
    return 0
"""

REUSE_TASKS = REUSE_HEADER.replace(", asset, task", "") + "\n\n" + REUSE_BODY + """

def total(a, b):
    return 10 * a + b


def side():
    return 0
"""

REUSE_MANIFEST = """\
schema_version: 1
dag_id: reuse
assets:
  "crm:customers":
    roles:
      key: customer_id
  "erp:products":
    roles:
      key: [sku, region]
producers:
  customer_keys:
    callable: tasks.count_keys
    retry: {delay_ms: 10}
    bind: {source: "crm:customers"}
  product_keys:
    callable: tasks.count_keys
    retry: {delay_ms: 10}
    bind: {source: "erp:products"}
  total:
    callable: tasks.total
    inputs:
      a: {task: customer_keys, output: result}
      b: {task: product_keys, output: result}
  side:
    callable: tasks.side
"""

REUSE_EXPECTED = {
    "customer_keys": ("succeeded", 1),
    "product_keys": ("succeeded", 2),
    "total": ("succeeded", 12),
    "side": ("succeeded", 0),
}

class Case:
    def __init__(self, journey, name, postgres):
        self.journey = journey
        self.cwd = journey.root / name
        self.cwd.mkdir()
        if postgres:
            db = "structure_" + name
            journey.sql("postgres", f"CREATE DATABASE {db}")
            self.storage = ["--postgres"]
            self.env = journey.flow_env(db)
            self.snapshot = lambda: journey.snapshot(db)
        else:
            path = self.cwd / "run.sqlite"
            self.storage = ["--db", path]
            self.env = journey.env
            self.snapshot = lambda: db_snapshot(path) if path.exists() else None

    def write(self, name, text):
        path = self.cwd / name
        path.write_text(text, encoding="utf-8")
        return path

    def flow(self, label, *args, code=0, error=None):
        return self.journey.command(
            label, [self.journey.flow, *args], cwd=self.cwd, env=self.env,
            code=code, error=error,
        )


def assets_of(label, report):
    assets = report.pop("assets", None)
    require(isinstance(assets, dict), f"{label}: no assets in the report")
    return assets


def check_assets(label, assets, origins):
    require(set(assets) == {"dw:dim_customer"}, f"{label}: only bound assets: {assets}")
    entry = assets["dw:dim_customer"]
    require(entry["roles"] == ROLES, f"{label}: roles {entry['roles']}")
    expected = [{**row, "uses_origin": origins[row["task"]]} for row in BOUND]
    require(entry["bound"] == expected, f"{label}: bindings {entry['bound']}")


def check_run(case, label, argv, origins):
    report = json.loads(case.flow(label, "run", *argv, *case.storage))
    check_assets(label, assets_of(label, report), origins)
    check_report(json.dumps(report), EXPECTED)
    effect = (case.cwd / "load.effect").read_text(encoding="utf-8")
    require(effect == "dw:dim_customer|Customer ID", f"{label}: body read {effect!r}")
    (case.cwd / "load.effect").unlink()


def check_inspect(case, label, run, origins):
    # Every runner process has exited; inspect reads the stored plan only.
    retained = case.snapshot()
    report = json.loads(case.flow(label, "inspect", "--run-id", run, *case.storage))
    check_assets(label, assets_of(label, report), origins)
    require(case.snapshot() == retained, f"{label}: inspect changed durable state")


def check_catalog(case, origins):
    catalog = case.cwd / "catalog"
    catalog.mkdir(mode=0o700)
    case.flow("catalog export", "catalog", "export-engine", catalog, *case.storage)
    found = []

    def walk(value):
        if isinstance(value, dict):
            if value.get("key") == "dw:dim_customer" and "structure" in value:
                found.append(value["structure"])
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    for pack in catalog.glob("generations/*/packs/*.json.gz"):
        walk(json.loads(gzip.decompress(pack.read_bytes())))
    require(found, "catalog: the asset has no structure")
    for structure in found:
        require(len(structure) == 1, f"catalog: one plan revision: {structure}")
        [entry] = structure
        require(entry["roles"] == ROLES, f"catalog: roles {entry['roles']}")
        bound = [
            {"parameter": row["parameter"], "task": row["task"]["id"],
             "uses": row["uses"], "uses_origin": row["uses_origin"]}
            for row in entry["bound"]
        ]
        expected = [{**row, "uses_origin": origins[row["task"]]} for row in BOUND]
        require(bound == expected, f"catalog: bindings {entry['bound']}")


def check_python(journey, postgres):
    case = Case(journey, "python", postgres)
    source = case.write("dag.py", PYTHON_DAG)
    origins = {"load": "python", "audit": "python"}
    plan = json.loads(case.flow("python plan", "plan", source))
    require(plan["assets"] == {"dw:dim_customer": {"roles": ROLES}}, f"plan assets: {plan}")
    check_run(case, "python run", [source, "--run-id", "py"], origins)
    check_inspect(case, "python inspect", "py", origins)
    check_catalog(case, origins)


def check_yaml(journey, postgres):
    case = Case(journey, "yaml", postgres)
    source = case.write("tasks.py", YAML_TASKS)
    manifest = case.write("dag.yaml", MANIFEST)
    assets = case.write("assets.yaml", ASSETS)
    origins = {"load": "python", "audit": "yaml"}
    yaml = ["--yaml", manifest, "--assets", assets]
    check_run(case, "YAML run", [source, *yaml, "--run-id", "parent"], origins)
    check_inspect(case, "YAML inspect", "parent", origins)

    def decision(label, text):
        assets.write_text(text, encoding="utf-8")
        report = json.loads(case.flow(
            label, "rerun", source, "--parent", "parent", "--dry-run", "--from", "side",
            *yaml, *case.storage,
        ))
        return {row["task"]: row["action"] for row in report["decision"]["tasks"]}

    # Another asset's roles leave the bound tasks' receipts reusable.
    other = decision("other asset", ASSETS.replace("store_id", "store_key"))
    require(
        (other["load"], other["audit"], other["side"]) == ("bind", "bind", "run"),
        f"another asset changed: {other}",
    )
    # A changed role of the bound asset recomputes both bound tasks.
    changed = decision("bound asset", ASSETS.replace("[valid_from]", "[loaded_at]"))
    require(
        (changed["extract"], changed["load"], changed["audit"]) == ("bind", "run", "run"),
        f"bound asset changed: {changed}",
    )


def check_refusals(journey, postgres):
    case = Case(journey, "refusals", postgres)
    source = case.write("tasks.py", YAML_TASKS)
    assets = case.write("assets.yaml", ASSETS)
    untouched = case.snapshot()
    for label, manifest, extra, code in (
        ("missing role", MANIFEST.replace("order: valid_from", "order: version"),
         ["--assets", assets], "MISSING_STRUCTURAL_ROLE"),
        ("declared twice", MANIFEST.replace("producers:", INLINE_ASSETS + "producers:", 1),
         ["--assets", assets], "DUPLICATE_ASSET_STRUCTURE"),
        ("conflicting uses", MANIFEST.replace(
            'target: "dw:dim_customer"',
            'target: {asset: "dw:dim_customer", uses: {match: valid_from}}'),
         ["--assets", assets], "CONFLICTING_USES"),
        ("unknown asset", MANIFEST, [], "UNKNOWN_BOUND_ASSET"),
    ):
        require(manifest != MANIFEST or not extra, f"{label}: fixture did not apply")
        path = case.write("dag.yaml", manifest)
        for argv in (["plan", source], ["run", source, *case.storage, "--run-id", "r"]):
            case.flow(f"{label} {argv[0]}", *argv, "--yaml", path, *extra, code=2, error=code)
            require(case.snapshot() == untouched, f"{label}: the store was opened")
            require(not (case.cwd / "load.effect").exists(), f"{label}: a body ran")


def wait_for(path, live):
    deadline = monotonic() + 60
    while monotonic() < deadline:
        if path.exists():
            return
        if live.done():
            live.result()
            raise AssertionError(f"run exited before {path.name}")
        sleep(0.02)
    raise AssertionError(f"timed out waiting for {path.name}")


def check_reuse_run(case, label, argv):
    """SC07: two bindings of one function, independent receipts and retries."""
    report = json.loads(case.flow(f"{label} run", "run", *argv, *case.storage, "--run-id", "parent"))
    assets = assets_of(label, report)
    require(
        {key: [row["task"] for row in entry["bound"]] for key, entry in assets.items()}
        == {"crm:customers": ["customer_keys"], "erp:products": ["product_keys"]},
        f"{label}: bindings {assets}",
    )
    require(assets["erp:products"]["roles"] == {"key": ["sku", "region"]}, f"{label}: roles {assets}")
    tasks = check_report(json.dumps(report), REUSE_EXPECTED)
    attempts = {name: (row["attempts"], row["retries_used"]) for name, row in tasks.items()}
    require(attempts["customer_keys"] == (1, 0) and attempts["product_keys"] == (2, 1),
            f"{label}: one binding's retry is its own: {attempts}")


def check_reuse_hold(case, label, argv):
    """SC07: a hold of one binding leaves the other's receipt alone."""
    (case.cwd / "hold").touch()
    run = [case.journey.flow, "run", *argv, *case.storage, "--workers", "2", "--run-id", "held"]
    with ThreadPoolExecutor(max_workers=1) as executor:
        live = executor.submit(
            case.journey.command, f"{label} held run", run, cwd=case.cwd, env=case.env, code=1,
        )
        try:
            wait_for(case.cwd / "customers.started", live)
            ack = json.loads(case.flow(f"{label} cancel", "cancel", "customer_keys", *case.storage,
                                       "--run-id", "held"))
            require(ack["outcome"] == "held_for_recovery", f"{label}: cancel {ack}")
        finally:
            (case.cwd / "release").touch()
        report = json.loads(live.result())
    report.pop("assets", None)
    check_report(json.dumps(report), {
        "customer_keys": ("held", NO_VALUE),
        "product_keys": ("succeeded", 2),
        "total": ("blocked", NO_VALUE),
        "side": ("succeeded", 0),
    })
    holds = json.loads(case.flow(f"{label} holds", "recovery", "list", *case.storage))["holds"]
    require([(hold["run"], hold["task"]) for hold in holds] == [("held", "customer_keys")],
            f"{label}: holds {holds}")
    for name in ("hold", "release", "customers.started"):
        (case.cwd / name).unlink()


def reuse_decision(case, label, argv, path, text):
    original = path.read_text(encoding="utf-8")
    path.write_text(text, encoding="utf-8")
    try:
        report = json.loads(case.flow(
            label, "rerun", *argv, "--parent", "parent", "--dry-run", "--from", "side", *case.storage,
        ))
    finally:
        path.write_text(original, encoding="utf-8")
    actions = {row["task"]: row["action"] for row in report["decision"]["tasks"]}
    return tuple(actions.pop(name, "absent") for name in ("customer_keys", "product_keys", "total", "side")), actions


def check_reuse(journey, postgres):
    """SC07, SC08: one function backs two tasks in Python and in YAML."""
    case = Case(journey, "reuse_python", postgres)
    source = case.write("dag.py", REUSE_DAG)
    argv = [source]
    check_reuse_run(case, "reuse python", argv)
    # SC08: the function's edit recomputes both bindings, one asset's
    # roles or one binding statement only that binding.
    for label, text, expected in (
        ("same", REUSE_DAG, ("bind", "bind", "bind")),
        ("function", REUSE_DAG.replace("return len(", "return 0 + len("), ("run", "run", "run")),
        ("roles", REUSE_DAG.replace('["sku", "region"]', '["sku"]'), ("bind", "run", "run")),
        ("binding", REUSE_DAG.replace("bind(source=products)", "bind(source=customers)"),
         ("bind", "run", "run")),
    ):
        actual = reuse_decision(case, f"reuse python {label}", argv, source, text)
        require(actual == ((*expected, "run"), {}), f"reuse python {label}: {actual}")
    check_reuse_hold(case, "reuse python", argv)

    case = Case(journey, "reuse_yaml", postgres)
    tasks = case.write("tasks.py", REUSE_TASKS)
    manifest = case.write("dag.yaml", REUSE_MANIFEST)
    argv = [tasks, "--yaml", manifest]
    check_reuse_run(case, "reuse YAML", argv)
    # A manifest edit changes only the tasks it reaches: a task's own entry,
    # the roles of an asset it binds, or the function in tasks.py.
    entry = 'retry: {delay_ms: 10}\n    bind: {source: "erp:products"}'
    added = REUSE_MANIFEST.replace("  side:", '  more_keys:\n    callable: tasks.count_keys\n'
                                   '    bind: {source: "crm:customers"}\n  side:')
    leaf = REUSE_MANIFEST[REUSE_MANIFEST.index("  total:"):REUSE_MANIFEST.index("  side:")]
    for label, path, text, expected, new in (
        ("function", tasks, REUSE_TASKS.replace("return len(", "return 0 + len("),
         ("run", "run", "run", "run"), {}),
        ("comment and dag_id", manifest, "# edited\n" + REUSE_MANIFEST.replace("dag_id: reuse", "dag_id: other"),
         ("bind", "bind", "bind", "run"), {}),
        ("one entry", manifest, REUSE_MANIFEST.replace(entry, entry.replace("10", "20")),
         ("bind", "run", "run", "run"), {}),
        ("roles", manifest, REUSE_MANIFEST.replace("[sku, region]", "[sku]"), ("bind", "run", "run", "run"), {}),
        ("added task", manifest, added, ("bind", "bind", "bind", "run"), {"more_keys": "run"}),
        ("removed leaf", manifest, REUSE_MANIFEST.replace(leaf, ""), ("bind", "bind", "absent", "run"), {}),
    ):
        require(text not in (REUSE_MANIFEST, REUSE_TASKS), f"reuse YAML {label}: fixture did not apply")
        actual = reuse_decision(case, f"reuse YAML {label}", argv, path, text)
        require(actual == (expected, new), f"reuse YAML {label}: {actual}")
    check_reuse_hold(case, "reuse YAML", argv)


def check_installed(root, wheel, postgres, image):
    docker = shutil.which("docker") if postgres else None
    if postgres:
        require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
        require(
            len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
            "set TMPDIR to a shorter path for Unix sockets",
        )
    journey = Journey(root, docker)
    journey.install(wheel)
    journey.sentinels += (SOURCE_SENTINEL,)
    with journey.server(image) if postgres else nullcontext():
        check_python(journey, postgres)
        check_yaml(journey, postgres)
        check_refusals(journey, postgres)
        check_reuse(journey, postgres)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached PG16 image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-structure-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            check_installed(root, wheel, args.postgres, args.image)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError, KeyError) as error:
        print(f"FAIL installed structural columns ({backend}): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed structural columns ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
