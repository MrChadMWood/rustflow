"""Run the tutorials' documented commands against an exact installed wheel.

A fresh venv installs only the wheel. The workflow files come from
`examples/tutorials/`. The first tutorial shows its files inline: the journey
extracts the page's titled blocks (`page_files`), requires them to equal the
example files and runs them as shown. The other tutorials include their files.
Every command this journey runs must appear verbatim in a shell block of its
tutorial, and every documented command must run unless `EXPECTED_UNRUN` names
it with a reason. The test checks the exit status and results each page tells
the reader to expect.

The World Bank tutorial is the recorded-response variant: the extract's API
host is replaced with a loopback server that returns
`fixtures/world-bank-usa-population-2020-2023.json`, a response recorded from
the documented URL on 2026-12-20. Nothing else in the file changes, and no
network access is needed.
"""

import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402

FIXTURES = Path(__file__).resolve().with_name("fixtures")
EXAMPLES = ROOT / "examples/tutorials"
TUTORIALS = ROOT / "docs/tutorials"
RECORDED = FIXTURES / "world-bank-usa-population-2020-2023.json"
API_HOST = "https://api.worldbank.org"
API_PATH = "/v2/country/USA/indicator/SP.POP.TOTL"
API_QUERY = "date=2020:2023&format=json&per_page=4"
# Documented commands this journey does not run, by page. The harness builds
# no wheel and installs the supplied one into its own venv (`install`), as the
# Install page describes.
EXPECTED_UNRUN = {
    "first-workflow.md": {
        'work=$(mktemp -d "$HOME/rustflow-orders.XXXXXX")': "the harness creates the directory",
        'cd "$work"': "the harness runs in the work directory",
    },
    "world-bank-etl.md": {},
    "yaml-assets.md": {
        'work=$(mktemp -d "$HOME/rustflow-sales.XXXXXX")': "the harness creates the directory",
        'cd "$work"': "the harness runs in the work directory",
        "python -m http.server --bind 127.0.0.1 --directory catalog 8000":
            "serves until the reader stops it; the harness checks the exported files",
    },
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


# A fenced block at any indentation, such as one inside a content tab.
FENCE = re.compile(r"^( *)```([^\n]*)\n(.*?)^\1```$", re.MULTILINE | re.DOTALL)


def page_blocks(path, tab=None):
    """The fenced blocks of a page, dedented, as ``(info, text)``. With
    ``tab``, only the blocks of that content tab (``=== "tab"``)."""
    text = path.read_text(encoding="utf-8")
    if tab is not None:
        (text,) = [part for part in re.split(r"^=== ", text, flags=re.MULTILINE)
                   if part.startswith(f'"{tab}"')]
        text = text.split("\n## ", 1)[0]
    return [(info.strip(), textwrap.dedent(body)) for _, info, body in FENCE.findall(text)]


def page_files(path, tab=None):
    """The page's blocks with a ``title``, by title: the files it shows."""
    files = {}
    for info, text in page_blocks(path, tab):
        title = re.search(r'title="([^"]+)"', info)
        if title:
            require(title[1] not in files, f"{path.name} shows {title[1]} twice")
            files[title[1]] = text
    return files


def shell_lines(page):
    """Every command line of the page's ``sh`` blocks."""
    text = (TUTORIALS / page).read_text(encoding="utf-8")
    blocks = re.findall(r"^```sh\n(.*?)^```$", text, re.MULTILINE | re.DOTALL)
    return {line.strip() for block in blocks for line in block.splitlines()}


class Tutorial:
    def __init__(self, page, work, env):
        self.page = page
        self.documented = shell_lines(page)
        self.ran = set()
        self.work = work
        self.env = env

    def run(self, line, *, code=0):
        require(line in self.documented, f"{self.page} does not document: {line}")
        self.ran.add(line)
        result = subprocess.run(
            ["bash", "-c", line], cwd=self.work, env=self.env,
            capture_output=True, text=True, check=False,
        )
        require(
            result.returncode == code,
            f"{line}: expected exit {code}, got {result.returncode}\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}",
        )
        return result.stdout

    def finish(self):
        """Every documented command ran, or is expected not to."""
        expected = EXPECTED_UNRUN[self.page].keys()
        require(not expected - self.documented,
                f"{self.page}: EXPECTED_UNRUN names undocumented commands: "
                f"{sorted(expected - self.documented)}")
        require(not expected & self.ran,
                f"{self.page}: EXPECTED_UNRUN names commands that ran: {sorted(expected & self.ran)}")
        unrun = self.documented - self.ran - expected
        require(not unrun, f"{self.page}: documented commands not run: {sorted(unrun)}")


def tasks(stdout):
    report = json.loads(stdout)
    require(report.get("version") == 1, f"unexpected report: {report}")
    return report["tasks"]


# The execution engine's states for each state the tutorials name.
# A plan a frozen old route still runs reports `status` in those names.
ENGINE_STATES = {"succeeded": {"succeeded"}, "pending": {"waiting", "ready"}}


def status(report, expected):
    actual = {name: row.get("state", row.get("status")) for name, row in report.items()}
    require(
        actual.keys() == expected.keys()
        and all(actual[name] in ENGINE_STATES[want] | {want} for name, want in expected.items()),
        f"expected task states {expected}, got {actual}",
    )


def install(root, wheel, env):
    """Install ``rflow[all]`` from the wheel's directory into a fresh venv, as the Install page does."""
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], env=env, check=True)
    subprocess.run(
        [venv / "bin/python", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--find-links", wheel.parent, f"{wheel}[all]"],
        env=env, check=True, stdout=subprocess.DEVNULL,
    )
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))


def first_workflow(work, env):
    page = Tutorial("first-workflow.md", work, env)
    require(page.run("rflow --version").startswith("RustFlow "), "rflow --version")
    files = page_files(TUTORIALS / "first-workflow.md")
    require(set(files) == {"orders.csv", "orders.py"}, f"first-workflow.md files: {sorted(files)}")
    for name, text in files.items():
        example = EXAMPLES / "first-workflow" / name
        require(text == example.read_text(encoding="utf-8"),
                f"first-workflow.md shows a different {name} than {example.relative_to(ROOT)}")
        (work / name).write_text(text, encoding="utf-8")
    rows = list(csv.DictReader(files["orders.csv"].splitlines()))

    printed = page.run("python orders.py")
    require(printed == "4000\n", f"python orders.py printed {printed!r}")

    page.run("rflow run orders.py --db stopped.sqlite --max-attempts 1", code=1)
    report = tasks(page.run("rflow inspect --db stopped.sqlite"))
    status(report, {"read_orders": "succeeded", "paid_total": "pending"})
    require(
        set(report["read_orders"]["outputs"]) == {"return"}
        and report["read_orders"].get("value") == rows,
        f"the extract must show its saved rows and how they are stored: {report}",
    )

    page.run("mv orders.csv orders.csv.saved")
    # The same plain command continues the stopped run instead of starting one.
    report = tasks(page.run("rflow run orders.py --db stopped.sqlite"))
    status(report, {"read_orders": "succeeded", "paid_total": "succeeded"})
    require(report["paid_total"].get("value") == 4000, f"paid total: {report}")

    page.run("mv orders.py orders.py.saved")
    report = tasks(page.run("rflow inspect --db stopped.sqlite"))
    status(report, {"read_orders": "succeeded", "paid_total": "succeeded"})
    require(report["paid_total"].get("value") == 4000, f"source-free inspect: {report}")
    page.finish()


class Recorded(BaseHTTPRequestHandler):
    requests = []

    def do_GET(self):
        self.requests.append(self.path)
        if self.path != f"{API_PATH}?{API_QUERY}":
            self.send_error(404)
            return
        body = RECORDED.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def world_bank(work, env, host):
    page = Tutorial("world-bank-etl.md", work, env)
    source = (EXAMPLES / "world-bank-etl/population.py").read_text(encoding="utf-8")
    require(source.count(API_HOST) == 1, "population.py must name the API host once")
    require(
        f'"{API_HOST}{API_PATH}"' in source and f'"?{API_QUERY}"' in source,
        "documented URL changed",
    )
    (work / "population.py").write_text(source.replace(API_HOST, host), encoding="utf-8")
    _, records = json.loads(RECORDED.read_text(encoding="utf-8"))
    expected = [["year", "population"]] + [
        [record["date"], str(record["value"])]
        for record in sorted(records, key=lambda record: int(record["date"]))
    ]

    def written():
        with (work / "population.csv").open(newline="", encoding="utf-8") as file:
            return list(csv.reader(file))

    page.run("mkdir -m 700 artifacts")
    report = tasks(
        page.run('rflow run population.py --db population.sqlite --artifact-root "$PWD/artifacts"')
    )
    status(report, dict.fromkeys(("extract", "transform", "load_csv"), "succeeded"))
    require(report["load_csv"].get("value") == 4, f"row count: {report}")
    require(page.run("cat population.csv").startswith("year,population"), "CSV header")
    require(written() == expected, f"population.csv: {written()}")
    require(len(Recorded.requests) == 1, f"API requests: {Recorded.requests}")

    (work / "population.csv").unlink()
    page.run("mkdir -m 700 paused-artifacts")
    page.run(
        'rflow run population.py --db paused.sqlite --artifact-root "$PWD/paused-artifacts"'
        " --max-attempts 1",
        code=1,
    )
    report = tasks(page.run("rflow inspect --db paused.sqlite"))
    status(report, {"extract": "succeeded", "transform": "pending", "load_csv": "pending"})
    require(len(Recorded.requests) == 2, f"API requests: {Recorded.requests}")
    report = tasks(
        page.run(
            'rflow resume population.py --db paused.sqlite --artifact-root "$PWD/paused-artifacts"'
        )
    )
    status(report, dict.fromkeys(("extract", "transform", "load_csv"), "succeeded"))
    require(len(Recorded.requests) == 2, "resume must reuse the saved API response")
    require(written() == expected, f"resumed population.csv: {written()}")
    page.finish()


def yaml_assets(work, env):
    page = Tutorial("yaml-assets.md", work, env)
    require(page.run("rflow --version").startswith("RustFlow "), "rflow --version")
    for name in ("sales.csv", "tasks.py", "pipeline.yaml", "snapshot.yaml"):
        shutil.copyfile(EXAMPLES / "yaml-assets" / name, work / name)
    plan = "publish_totals: sales <- read_sales.result"
    require(plan in page.run("rflow list tasks.py --yaml pipeline.yaml"), "rflow list")
    require(plan in page.run("rflow plan tasks.py --yaml pipeline.yaml"), "rflow plan")
    check = 'rflow run tasks.py --yaml pipeline.yaml --db sales.sqlite --artifact-root "$PWD/artifacts"'
    require(
        json.loads(page.run(f"{check} --check")) == {"version": 1, "ok": True, "diagnostics": []},
        "admission check",
    )
    refused = subprocess.run(
        ["bash", "-c", f"{check} --max-attempts 1 --check"], cwd=work, env=env,
        capture_output=True, text=True, check=False,
    )
    require(refused.returncode == 1, f"attempt-limited check: {refused}")
    codes = [row["code"] for row in json.loads(refused.stdout)["diagnostics"]]
    require(codes == ["RECORD_ASSETS_REQUEST_SCOPE"], f"diagnostics: {codes}")

    page.run("mkdir -m 700 artifacts")
    report = tasks(page.run(check))
    status(report, {"read_sales": "succeeded", "publish_totals": "succeeded"})
    assets = report["publish_totals"]["assets"]
    sizes = {key: row["artifact"]["byte_count"] for key, row in assets.items()}
    require(sizes == {"sales:totals/by_region": "40", "sales:totals/all": "5"}, f"{sizes}")
    require(
        assets["sales:totals/by_region"]["checks"]
        == {"has_regions": {"severity": "error", "verdict": "pass"}},
        f"checks: {assets}",
    )
    expected = {
        "sales:totals/by_region": b"region,amount_cents\neast,2700\nwest,1300\n",
        "sales:totals/all": b"4000\n",
    }
    for key, row in assets.items():
        blob = row["artifact"]["blob_digest"].removeprefix("sha256:")
        stored = [path for path in (work / "artifacts").rglob(f"*{blob}") if path.is_file()]
        require([path.read_bytes() for path in stored] == [expected[key]], f"{key}: {stored}")
    require(tasks(page.run("rflow inspect --db sales.sqlite")) == report, "inspect")

    manifest = json.loads(page.run("rflow validate-asset-yaml snapshot.yaml"))
    require(manifest["status"] == "ASSET_MANIFEST_VALIDATED", f"{manifest}")
    materialized = json.loads(page.run(
        "rflow materialize tasks.py --yaml snapshot.yaml --db snapshot.sqlite"
        ' --artifact-root "$PWD/artifacts"'
    ))
    require(materialized["status"] == "succeeded", f"{materialized}")
    require(materialized["materialization"]["artifact"]["byte_count"] == "106", f"{materialized}")
    inspected = json.loads(
        page.run("rflow inspect-materialization sales:raw/daily --db snapshot.sqlite")
    )
    require(inspected == materialized, f"inspect-materialization: {inspected}")

    page.run("mkdir -m 700 catalog")
    summary = json.loads(page.run(
        'rflow catalog export-workspace "$PWD/catalog" sales.sqlite snapshot.sqlite'
    ))
    require(summary["sources"] == 2, f"catalog: {summary}")
    require((work / "catalog/index.html").is_file(), "catalog index.html")
    authored_catalog(Export(work / "catalog"))
    page.finish()


def search(export, query):
    """Titles of the search documents with a term starting with `query`."""
    shards = export.data["derived"]["search"]["shards"]
    return sorted(
        doc["title"]
        for shard in shards if query.startswith(shard["prefix"]) or shard["prefix"].startswith(query)
        for doc in export.body(shard["ref"])["data"]
        if any(term.startswith(query) for term in doc["terms"]))


def authored_catalog(export):
    """The catalog names the YAML keys and check, not their content IDs."""
    assets = {asset["key"]: asset for asset in export.collection("assets")}
    for key in ("sales:totals/by_region", "sales:totals/all", "sales:raw/daily"):
        require(key in assets, f"catalog asset {key}: {sorted(map(str, assets))}")
    checks = export.related(assets["sales:totals/by_region"], "check_results")
    require(
        [(c["check"], c["severity"], c["verdict"]) for c in checks] == [("has_regions", "error", "pass")],
        f"check results: {checks}",
    )
    require(assets["sales:totals/by_region"]["checks"] == ["has_regions"], "asset checks")
    found = search(export, "sales")
    for key in assets:
        require(key in found, f"search sales: {found}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-tutorials-") as temporary, \
                ThreadingHTTPServer(("127.0.0.1", 0), Recorded) as server:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root),
                       "LANG": "C.UTF-8"}
                install(root, wheel, env)
                for name, journey, extra in (
                    ("first-workflow", first_workflow, ()),
                    ("world-bank-etl", world_bank, (f"http://127.0.0.1:{server.server_port}",)),
                    ("yaml-assets", yaml_assets, ()),
                ):
                    work = root / name
                    work.mkdir()
                    journey(work, dict(env), *extra)
            finally:
                server.shutdown()
                thread.join()
    except (AssertionError, KeyError, OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"tutorial examples failed: {exc}", file=sys.stderr)
        return 1
    print("tutorial examples passed: first-workflow, world-bank-etl (recorded response), yaml-assets")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
