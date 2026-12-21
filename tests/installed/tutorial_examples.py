"""Run both tutorials' documented commands against an exact installed wheel.

A fresh venv installs only the wheel. The workflow files come from
`examples/tutorials/`, which the tutorials include, and every command this
journey runs must appear verbatim in a shell block of its tutorial, and every
documented command must run unless `EXPECTED_UNRUN` names it with a reason. The
test checks the exit status and results each page tells the reader to expect.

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
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).resolve().with_name("fixtures")
EXAMPLES = ROOT / "examples/tutorials"
TUTORIALS = ROOT / "docs/tutorials"
RECORDED = FIXTURES / "world-bank-usa-population-2020-2023.json"
API_HOST = "https://api.worldbank.org"
API_PATH = "/v2/country/USA/indicator/SP.POP.TOTL"
API_QUERY = "date=2020:2023&format=json&per_page=4"
# Documented commands this journey does not run, by page. The harness builds
# no wheel and installs the supplied one into its own venv (`install`).
_SETUP = "the harness installs the supplied wheel into its own venv"
EXPECTED_UNRUN = {
    "first-workflow.md": {
        "wheel=/absolute/path/to/rustflow_local_preview-...-cp313-none-linux_x86_64.whl": _SETUP,
        "git clone https://github.com/MrChadMWood/rustflow.git": "no wheel build or network",
        "cd rustflow": "no wheel build",
        "build_dir=$(mktemp -d)": "no wheel build",
        'python3.13 -B tools/build_local_preview.py --out-dir "$build_dir" --jobs 2':
            "no wheel build",
        "wheel=$(find \"$build_dir\" -maxdepth 1 -name '*.whl' -print)": "no wheel build",
        'work=$(mktemp -d "$HOME/rustflow-orders.XXXXXX")': "the harness creates the directory",
        'cd "$work"': "the harness runs in the work directory",
        "unset PYTHONPATH PYTHONHOME": "the harness passes a minimal environment",
        "python3.13 -m venv .venv": _SETUP,
        ". .venv/bin/activate": _SETUP,
        'python -m pip --isolated install --no-index --no-deps "$wheel"': _SETUP,
    },
    "world-bank-etl.md": {},
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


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


def status(report, expected):
    actual = {name: row["status"] for name, row in report.items()}
    require(actual == expected, f"expected task states {expected}, got {actual}")


def install(root, wheel, env):
    """Install the wheel alone into a fresh venv, as the first tutorial does."""
    venv = root / "venv"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], env=env, check=True)
    subprocess.run(
        [venv / "bin/python", "-m", "pip", "--isolated", "--disable-pip-version-check",
         "install", "--no-index", "--no-deps", wheel],
        env=env, check=True, stdout=subprocess.DEVNULL,
    )
    env["PATH"] = os.pathsep.join((str(venv / "bin"), os.defpath))


def first_workflow(work, env):
    page = Tutorial("first-workflow.md", work, env)
    require(page.run("flow --version").startswith("RustFlow "), "flow --version")
    for name in ("orders.csv", "orders.py"):
        shutil.copyfile(EXAMPLES / "first-workflow" / name, work / name)

    page.run("mkdir -m 700 artifacts")
    page.run(
        'flow run orders.py --db orders.sqlite --artifact-root "$PWD/artifacts" --max-attempts 1',
        code=1,
    )
    report = tasks(page.run("flow inspect --db orders.sqlite"))
    status(report, {"read_orders": "succeeded", "paid_total": "pending"})
    require(
        "object" in report["read_orders"] and "value" not in report["read_orders"],
        f"the extract must be an object reference: {report}",
    )

    page.run("mv orders.csv orders.csv.saved")
    report = tasks(
        page.run('flow resume orders.py --db orders.sqlite --artifact-root "$PWD/artifacts"')
    )
    status(report, {"read_orders": "succeeded", "paid_total": "succeeded"})
    require(report["paid_total"].get("value") == 4000, f"paid total: {report}")

    page.run("mv orders.py orders.py.saved")
    report = tasks(page.run("flow inspect --db orders.sqlite"))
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
        page.run('flow run population.py --db population.sqlite --artifact-root "$PWD/artifacts"')
    )
    status(report, dict.fromkeys(("extract", "transform", "load_csv"), "succeeded"))
    require(report["load_csv"].get("value") == 4, f"row count: {report}")
    require(page.run("cat population.csv").startswith("year,population"), "CSV header")
    require(written() == expected, f"population.csv: {written()}")
    require(len(Recorded.requests) == 1, f"API requests: {Recorded.requests}")

    (work / "population.csv").unlink()
    page.run("mkdir -m 700 paused-artifacts")
    page.run(
        'flow run population.py --db paused.sqlite --artifact-root "$PWD/paused-artifacts"'
        " --max-attempts 1",
        code=1,
    )
    report = tasks(page.run("flow inspect --db paused.sqlite"))
    status(report, {"extract": "succeeded", "transform": "pending", "load_csv": "pending"})
    require(len(Recorded.requests) == 2, f"API requests: {Recorded.requests}")
    report = tasks(
        page.run(
            'flow resume population.py --db paused.sqlite --artifact-root "$PWD/paused-artifacts"'
        )
    )
    status(report, dict.fromkeys(("extract", "transform", "load_csv"), "succeeded"))
    require(len(Recorded.requests) == 2, "resume must reuse the saved API response")
    require(written() == expected, f"resumed population.csv: {written()}")
    page.finish()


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
    print("tutorial examples passed: first-workflow, world-bank-etl (recorded response)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
