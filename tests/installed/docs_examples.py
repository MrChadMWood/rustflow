"""Run the Learn and Guides pages as written, against an exact installed wheel.

    python3 -B tests/installed/docs_examples.py WHEEL [--postgres] [--page PAGE ...]

A fresh venv installs only the wheel. Each page of `PAGES` is then followed
from top to bottom in a new directory outside the checkout, the way a reader
follows it:

- a fenced block with a `title="NAME"` is a file the page shows. The lane
  writes it to `NAME` at that point of the page. Its text is the block, or
  the `examples/` file its one snippet line includes;
- a `sh` block is run with `bash -e`, from the page's directory: a command
  that fails ends the block;
- a block titled `Output` (or `Standard error`) after a `sh` block is what
  the block printed. `Output, exit status N` also states the block's exit
  status; without it the status is 0. In the block, `…` stands for text
  that differs between machines and a line `...` for lines left out. A
  `json` output block is compared as data: a key the page leaves out is not
  compared, and the value `"…"` matches anything.

So every command a page shows is run, in order, and every output it shows is
compared. What the lane must not do as written is marked on the page, in a
comment before the block, and always with a reason:

    <!-- lane: skip REASON -->          the next block is not run or written
    <!-- lane: postgres -->             the page needs the PostgreSQL server
    <!-- lane: s3 -->                   the page also needs an S3 bucket

Pages that share a directory in `PAGES` are one walk: the tutorial's steps
run in order in one project, as its reader builds it. With `--postgres` the
lane starts a disposable PostgreSQL server for each walk that has a page
marked `postgres`, runs only those walks, and points the documented address (`POSTGRES_URL`)
at that server; without it, those pages are left out. A page marked `s3`
runs in that lane too, with a disposable MinIO server: the lane creates the
documented bucket (`S3_BUCKET`) and points the documented endpoint and
credentials (`S3_ENDPOINT`, `S3_KEY_ID`, `S3_SECRET`) at that server.

`--fill` is for writing a page: it replaces the body of each output block
that is the single line `(fill)` with what the command printed.

Pages whose steps a reader cannot type in order (a runner killed from a
second terminal, a wait for a retry) are run by `guide_examples.py` and
`tutorial_examples.py`; `OTHER_LANES` names them. `NO_COMMANDS` names the
pages without a command to run. `tools/tests/test_docs_navigation.py`
requires every Learn and Guides page to be in exactly one of the three.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"

GATE_LANES = {
    "family": "install, authoring and plan emission",
    "interpreters": "release",
    "summary": "the Learn and Guides pages run as written: every file a page shows is "
               "saved, every command is run in order and every shown output is compared; "
               "the PostgreSQL lane runs the pages that need a PostgreSQL server or an "
               "S3 bucket (MinIO).",
    "lanes": {"docs_examples": (), "postgres-docs_examples": ("--postgres",)},
}

# The address the pages document for a throwaway local PostgreSQL server.
POSTGRES_URL = "postgresql://postgres@127.0.0.1:5432/postgres?sslmode=disable"
# The bucket, endpoint and credentials the pages document for S3.
S3_BUCKET = "shop-values"
S3_ENDPOINT = "http://127.0.0.1:9000"
S3_KEY_ID = "shop-writer"
S3_SECRET = "example-secret-key"

TUTORIAL = "learn/tutorial"
# Each page the lane follows, with the directory it runs in. Pages that share
# a directory run in this order, each continuing from the files the previous
# one left.
PAGES = {
    "index.md": "home",
    f"{TUTORIAL}/first-flow.md": "orders",
    f"{TUTORIAL}/stop-and-continue.md": "orders",
    f"{TUTORIAL}/values.md": "orders",
    f"{TUTORIAL}/failure.md": "orders",
    f"{TUTORIAL}/held.md": "orders",
    f"{TUTORIAL}/assets.md": "orders",
    f"{TUTORIAL}/project.md": "orders",
    f"{TUTORIAL}/schedule.md": "orders",
    f"{TUTORIAL}/backfill.md": "orders",
    f"{TUTORIAL}/shared.md": "orders",
    f"{TUTORIAL}/observe.md": "orders",
    "guides/run/once-only.md": "once-only",
    "guides/run/deadlines.md": "deadlines",
    "guides/automate/projects.md": "project",
    "guides/automate/plan-apply.md": "plan-apply",
    "guides/automate/schedules.md": "schedules",
    "guides/automate/triggers.md": "triggers",
    "guides/automate/sensors.md": "sensors",
    "guides/automate/backfills.md": "backfills",
    "guides/automate/limits.md": "limits",
    "guides/automate/pacing.md": "pacing",
    # Guides: Author
    "guides/author/tasks.md": "tasks",
    "guides/author/values.md": "values",
    "guides/author/yaml.md": "yaml",
    "guides/author/resources.md": "resources",
    "guides/author/hooks.md": "hooks",
    "guides/author/fan-out.md": "fan-out",
    "guides/author/run-context.md": "run-context",
    # Guides: Data
    "guides/data/assets.md": "assets",
    "guides/data/checks.md": "checks",
    "guides/data/partitions.md": "partitions",
    "guides/data/partition-inputs.md": "partitions",
    "guides/data/partition-status.md": "partitions",
    "guides/data/sources.md": "sources",
    "guides/data/consumers.md": "sources",
    "guides/data/streams.md": "streams",
    # Guides: Deploy and operate
    "guides/deploy/storage.md": "storage",
    # Deploy and operate
    "guides/deploy/shared-deployment.md": "shared-deployment",
    "guides/deploy/workers.md": "workers",
    "guides/deploy/scheduled-command.md": "scheduled-command",
    "guides/deploy/run-concurrency.md": "run-concurrency",
    "guides/deploy/placement.md": "placement",
    "guides/deploy/database-roles.md": "database-roles",
    "guides/deploy/maintenance.md": "maintenance",
    "guides/deploy/retention.md": "retention",
    "guides/deploy/restore.md": "restore",
    "guides/automate/recovery-evaluators.md": "recovery-evaluators",
    # Observe
    "guides/observe/inspect.md": "inspect",
    "guides/observe/catalog.md": "catalog",
    "guides/observe/openlineage.md": "openlineage",
    "guides/observe/openlineage-import.md": "openlineage-import",
    "guides/observe/history.md": "history",
}
# Pages another installed journey runs, with the journey.
OTHER_LANES = {
    "learn/why.md": "guide_examples",
    "learn/choose-what-to-install.md": "ui_distribution",
    "learn/examples/world-bank-etl.md": "tutorial_examples",
    "learn/examples/yaml-assets.md": "tutorial_examples",
    "guides/author/order.md": "guide_examples",
    "guides/data/asset-roles.md": "guide_examples",
    "guides/run/resume.md": "guide_examples",
    "guides/run/retry.md": "guide_examples",
    "guides/run/rerun.md": "guide_examples",
    "guides/run/cancel.md": "guide_examples",
    "guides/run/held-task.md": "guide_examples",
    "guides/run/external-jobs.md": "external_job",
}
# Learn and Guides pages whose commands no journey runs from the page, with
# the reason. A new page does not belong here: give it an example this lane
# runs. `tools/tests/test_docs_navigation.py` holds the list to these pages.
UNRUN = {
    "learn/install.md": "builds and installs the wheel, which every journey does before it starts",
    f"{TUTORIAL}/index.md": "creates the directory and virtual environment the lane provides",
}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


FENCE = re.compile(r"^( *)(`{3,})([^\n`]*)\n(.*?)^\1\2[ \t]*$", re.MULTILINE | re.DOTALL)
DIRECTIVE = re.compile(r"<!-- lane: (\w+)(?: ([^>]*?))? -->")
SNIPPET = re.compile(r'^-+8<-+ "([^"\n]+)"$')
TITLE = re.compile(r'title="([^"]+)"')
OUTPUT_TITLE = re.compile(r"^(Output|Standard error)(?:, exit status (\d+))?$")
FILL = "(fill)"


class Block:
    def __init__(self, page, match, directives):
        self.page = page
        self.start, self.end = match.span(4)
        self.info = match[3].strip()
        self.language = self.info.split(" ", 1)[0]
        self.text = textwrap.dedent(match[4])
        title = TITLE.search(self.info)
        self.title = title[1] if title else None
        self.output = OUTPUT_TITLE.match(self.title) if self.title else None
        self.skip = next((value for name, value in directives if name == "skip"), None)
        require(self.skip is None or self.skip,
                f"{page}: a `lane: skip` before {self.info!r} needs a reason")

    @property
    def kind(self):
        if self.output:
            return "output"
        if self.language == "sh":
            return "commands"
        return "file" if self.title else "shown"


def page_blocks(page, text):
    """The page's fenced blocks in order, each with the directives before it."""
    blocks, position = [], 0
    for match in FENCE.finditer(text):
        between = text[position:match.start()]
        blocks.append(Block(page, match, DIRECTIVE.findall(between)))
        position = match.end()
    return blocks


def page_directives(text):
    outside = FENCE.sub("", text)
    found = DIRECTIVE.findall(outside)
    unknown = sorted({name for name, _ in found} - {"skip", "postgres", "s3"})
    require(not unknown, f"unknown lane directives: {unknown}")
    return {name for name, _ in found}


def file_text(block):
    """The text of a file block: its lines, or the examples/ file it includes."""
    lines = block.text.splitlines()
    if len(lines) == 1 and (snippet := SNIPPET.match(lines[0])):
        name = snippet[1]
        require(name.startswith("examples/") and ".." not in name,
                f"{block.page}: snippets come only from examples/: {name}")
        return (ROOT / name).read_text(encoding="utf-8")
    require(not any(SNIPPET.match(line) for line in lines),
            f"{block.page}: {block.title} mixes a snippet line with other text")
    return block.text


def text_pattern(expected):
    """`…` is any text inside a line; a line `...` is any number of lines."""
    parts = []
    for line in expected.rstrip("\n").split("\n"):
        if line.strip() == "...":
            parts.append(r"(?:[^\n]*\n)*?")
        else:
            parts.append(".*?".join(map(re.escape, line.rstrip().split("…"))) + r"[ \t]*\n")
    return re.compile("".join(parts))


def json_matches(expected, actual):
    if expected == "…":
        return True
    if isinstance(expected, str) and isinstance(actual, str) and "…" in expected:
        return re.fullmatch(".*".join(map(re.escape, expected.split("…"))), actual, re.S) is not None
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            key in actual and json_matches(value, actual[key]) for key, value in expected.items())
    if isinstance(expected, list):
        if not isinstance(actual, list):
            return False
        if expected and expected[-1] == "…":
            expected = expected[:-1]
            actual = actual[:len(expected)]
        return len(expected) == len(actual) and all(map(json_matches, expected, actual))
    return type(expected) is type(actual) and expected == actual


def documents(text):
    """The JSON documents of an output, however they are laid out."""
    decoder, found, position = json.JSONDecoder(), [], 0
    while (position := len(text) - len(text[position:].lstrip())) < len(text):
        value, position = decoder.raw_decode(text, position)
        found.append(value)
    return found


def compare(block, actual, what):
    if block.language == "json":
        try:
            shown, printed = documents(block.text), documents(actual)
        except json.JSONDecodeError as error:
            raise AssertionError(f"{block.page}: {what}: not JSON ({error}):\n{actual}") from None
        require(len(shown) == len(printed) and all(map(json_matches, shown, printed)),
                f"{block.page}: {what} differs from the page.\nshown:\n{block.text}\nprinted:\n{actual}")
    else:
        printed = "".join(line.rstrip() + "\n" for line in actual.rstrip("\n").split("\n"))
        require(text_pattern(block.text).fullmatch(printed) is not None,
                f"{block.page}: {what} differs from the page.\nshown:\n{block.text}\nprinted:\n{actual}")


def filled(block, actual):
    if block.language == "json":
        docs = documents(actual)
        return "\n".join(json.dumps(doc, indent=2, ensure_ascii=False) for doc in docs) + "\n"
    return actual if actual.endswith("\n") else actual + "\n"


class Walk:
    """One directory and the pages followed in it."""

    def __init__(self, work, env, *, postgres_url=None, s3=None, fill=False):
        self.work, self.env, self.postgres_url, self.fill = work, env, postgres_url, fill
        self.s3 = s3 or {}

    def write(self, block):
        text = file_text(block)
        if self.postgres_url is not None:
            text = text.replace(POSTGRES_URL, self.postgres_url)
        for documented, actual in self.s3.items():
            text = text.replace(documented, actual)
        target = (self.work / block.title).resolve()
        require(target.is_relative_to(self.work), f"{block.page}: {block.title} leaves the directory")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def run(self, block, outputs):
        # `bash -e`: a command that fails ends the block with its status, so
        # the block's status is that of its last command, or of the first
        # one that failed.
        result = subprocess.run(["bash", "-e", "-c", block.text], cwd=self.work, env=self.env,
                                stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                check=False)
        last = block.text.strip().splitlines()[-1].strip()
        codes = {int(out.output[2]) for out in outputs if out.output[2] is not None}
        require(len(codes) <= 1, f"{block.page}: two exit statuses for: {last}")
        code = codes.pop() if codes else 0
        require(result.returncode == code,
                f"{block.page}: {last}: expected exit {code}, got {result.returncode}\n"
                f"stdout: {result.stdout}\nstderr: {result.stderr}")
        fills = []
        for out in outputs:
            stream, actual = (("standard output", result.stdout) if out.output[1] == "Output"
                              else ("standard error", result.stderr))
            if self.fill and out.text.strip() == FILL:
                fills.append((out, filled(out, actual)))
            else:
                compare(out, actual, f"{stream} of `{last}`")
        return fills

    def follow(self, page):
        path = DOCS / page
        text = path.read_text(encoding="utf-8")
        blocks = page_blocks(page, text)
        fills, index, ran = [], 0, 0
        while index < len(blocks):
            block = blocks[index]
            index += 1
            if block.kind == "output":
                raise AssertionError(f"{page}: the output block {block.title!r} follows no command")
            outputs = []
            if block.kind == "commands":
                while index < len(blocks) and blocks[index].kind == "output":
                    outputs.append(blocks[index])
                    index += 1
            if block.skip is not None:
                continue
            if block.kind == "file":
                self.write(block)
            elif block.kind == "commands":
                fills += self.run(block, outputs)
                ran += 1
        if fills:
            for out, body in sorted(fills, key=lambda item: -item[0].start):
                indent = re.search(r"[ \t]*$", text[:out.start])[0]
                text = text[:out.start] + textwrap.indent(body, indent) + text[out.end:]
            path.write_text(text, encoding="utf-8")
        return ran


def needs_postgres(page):
    """Whether the page runs in the lane with the PostgreSQL (and MinIO) servers."""
    return bool({"postgres", "s3"} & page_directives((DOCS / page).read_text(encoding="utf-8")))


def needs_s3(page):
    return "s3" in page_directives((DOCS / page).read_text(encoding="utf-8"))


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


def walks(selected, postgres):
    """The pages to follow, by directory, for this lane."""
    grouped = {}
    for page, name in PAGES.items():
        grouped.setdefault(name, []).append(page)
    chosen = {}
    for name, pages in grouped.items():
        with_server = [page for page in pages if needs_postgres(page)]
        if postgres and not with_server:
            continue
        if not postgres:
            pages = [page for page in pages if page not in with_server]
        if selected and not set(selected) & set(pages):
            continue
        if selected:
            # A page of a walk starts from what the pages before it left.
            pages = pages[:max(pages.index(page) for page in selected if page in pages) + 1]
        chosen[name] = pages
    return chosen


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="run the walks that need PostgreSQL, on a disposable server")
    parser.add_argument("--image", default="postgres:16.4", help="PostgreSQL image (default %(default)s)")
    parser.add_argument("--page", action="append", default=[],
                        help="follow only the walk of this docs-relative page, up to it (repeatable)")
    parser.add_argument("--fill", action="store_true",
                        help="write what was printed into the output blocks whose body is (fill)")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    if unknown := sorted(set(args.page) - PAGES.keys()):
        parser.error(f"not pages of this lane: {unknown}")
    ran = {}
    try:
        chosen = walks(args.page, args.postgres)
        require(chosen, "no page selected")
        with tempfile.TemporaryDirectory(prefix="rf-docs-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            bucket, s3, docker = nullcontext(), None, None
            if args.postgres:
                from postgres_preview import Journey
                docker = shutil.which("docker")
                require(docker is not None, "the PostgreSQL server needs Docker")
                if any(needs_s3(page) for pages in chosen.values() for page in pages):
                    from minio_fixture import Minio
                    bucket = Minio(root, docker)
            install(root, wheel, env)
            with bucket:
                if isinstance(bucket, nullcontext):
                    s3 = None
                else:
                    bucket.make_bucket(S3_BUCKET)
                    s3 = {S3_ENDPOINT: bucket.endpoint, S3_KEY_ID: bucket.user,
                          S3_SECRET: bucket.password}
                for name, pages in chosen.items():
                    work = root / name
                    work.mkdir()
                    # Each walk is one reader's project: on PostgreSQL it gets a
                    # server of its own, so two walks never share a schema.
                    url, server = None, nullcontext()
                    if args.postgres:
                        # Its container is named after this unique directory.
                        journey = Journey(Path(tempfile.mkdtemp(prefix="rf-docs-pg-", dir=root)), docker)
                        server = journey.server(args.image)
                        url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/postgres"
                    with server:
                        walk = Walk(work, dict(env), postgres_url=url, s3=s3, fill=args.fill)
                        for page in pages:
                            ran[page] = walk.follow(page)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(f"docs examples failed: {exc}", file=sys.stderr)
        return 1
    print(f"docs examples passed: {len(ran)} pages, {sum(ran.values())} command blocks"
          + (" (PostgreSQL)" if args.postgres else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
