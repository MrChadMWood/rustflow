"""History compaction racing a pinned reader and export recovery, from an exact installed wheel.

    python3 -B tests/installed/history_compaction.py WHEEL [--postgres]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project with one two-task flow (``etl.orders``), a directory history
destination, ``retention.runs.keep-last: 1`` and ``auto-maintenance:
false`` is planned and applied; runs are submitted by flow name and run by
a tasks-only ``rflow worker``; history is exported only by ``rflow history
export-engine``, compacted only by ``rflow history compact-engine`` and read
only by ``rflow history read-engine`` and the detached ``rflow history
inspect-batch`` / ``inspect-pack``. Every interruption is a real process
exit at a deterministic point (``RUSTFLOW_HISTORY_CRASH``, exit 86), and a
reader is held between pinning its generation and opening any file by a
FIFO (``RUSTFLOW_HISTORY_PAUSE=reader-pinned``); no store row or archive
file is edited. The journey checks (R32-P19, R32-H):

1. an export stopped after writing an outcome batch, before acknowledging
   it, leaves that batch open with its files in place;
2. a reader pins generation 0 and is held; compaction is then stopped after
   linking its Parquet file, after linking its layout, and after its
   generation commits (the reply lost), and a fourth run finds the pack
   published: exactly one pack (one Parquet file and one layout) of the two
   acknowledged batches is the new generation 1, the open batch is not in
   it, and no file was removed or changed;
3. the held reader resumes and reads generation 0 from the original files,
   the same rows it would have read before the compaction; a reader of
   generation 1 reads the packed batches from the pack with the same batch
   IDs, acknowledged manifest pins and events; generation 2 is unknown;
4. the export recovery acknowledges the open batch with the very manifest
   and Parquet file it wrote before it stopped; every outcome event of every
   run is in exactly one batch;
5. with the packed batches' original files moved away, generation 1 still
   reads them from the pack, checked against the acknowledged pins the
   layout embeds, while a reader pinned at generation 0 answers
   ``HISTORY_BATCH_UNAVAILABLE``: the originals are what it pins, so
   compaction keeps them;
6. run retention removes the archived older runs; ``rflow deploy inspect``
   answers a removed run from its tombstone and one run batch file, and its
   outcomes, whose rows the store no longer holds, are read from the pack;
   a second compaction packs a batch of a removed run from its files;
7. with the store and every other file gone, ``rflow history inspect-pack``
   and ``inspect-batch`` read one old run from a copy of just the pack or
   just the batch files and the caller's retained pins.
"""

import argparse
import contextlib
import errno
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "flow_native_v2"
DATABASE = "archive"
PASSWORD = "rflow-compaction-password-never-in-a-plan"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
    auto-maintenance: false
retention:
  runs:
    keep-last: 1
destinations:
  archive:
    kind: history
    location: ../history
"""
FLOW = """\
from rflow.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={"rows": "extract"})
def orders(rows):
    return len(rows)
"""
CRASH = "RUSTFLOW_HISTORY_CRASH"
PAUSE = "RUSTFLOW_HISTORY_PAUSE"
PAUSE_FIFO = "RUSTFLOW_HISTORY_PAUSE_FIFO"


def sha(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def private_json(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as file:
        json.dump(data, file)


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "compaction"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        self.archive = self.root / "history"
        (self.project / "flows" / "etl").mkdir(parents=True)
        self.empty.mkdir()
        self.profile = self.root / "profile.json"
        self.runs = []
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                       "password: {env: RFLOW_PASSWORD}}}")
            self.env = {**journey.flow_env(DATABASE), "RFLOW_PASSWORD": PASSWORD}
            self.store = ["--postgres"]
        else:
            self.db = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.db)}
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = dict(journey.env)
            self.store = ["--db", str(self.db)]
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        (self.project / "flows" / "etl" / "orders.py").write_text(FLOW)

    def command(self, label, *args, cwd=None, env=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.empty,
                                    env=env or self.env, code=code, error=error)

    def json(self, label, *args, **kwargs):
        return json.loads(self.command(label, *args, **kwargs))

    def setup(self):
        self.command("deploy init", "deploy", "init", "--profile", self.profile)
        plan = self.root / "plan.json"
        self.json("project plan", "project", "plan", "--out", plan, "--json", cwd=self.project)
        self.json("project apply", "project", "apply", plan, "--json", cwd=self.project)

    def run_once(self):
        run_id = f"orders-{len(self.runs) + 1}"
        self.runs.append(run_id)
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                     run_id, "--profile", self.profile)
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1",
                              "--role", "tasks")
        exited = next(e for e in map(json.loads, filter(lambda l: l.startswith("{"),
                                                         stdout.splitlines()))
                      if e.get("event") == "exited")
        require(exited["succeeded"] == 2, f"{run_id}: {exited}")
        return run_id

    def export(self, crash=None, limit=2):
        env = {**self.env, CRASH: crash} if crash else None
        stdout = self.command(f"export {crash or ''}", "history", "export-engine",
                              self.archive, *self.store, "--limit", str(limit), env=env,
                              code=86 if crash else 0)
        return None if crash else json.loads(stdout)

    def compact(self, crash=None):
        env = {**self.env, CRASH: crash} if crash else None
        stdout = self.command(f"compact {crash or ''}", "history", "compact-engine",
                              self.archive, *self.store, env=env, code=86 if crash else 0)
        return None if crash else json.loads(stdout)

    def read_args(self, generation=None):
        return ["history", "read-engine", str(self.archive), *self.store,
                *(["--generation", str(generation)] if generation is not None else [])]

    def read(self, generation=None, code=0, error=None):
        stdout = self.command(f"read {generation}", *self.read_args(generation), code=code,
                              error=error)
        return json.loads(stdout) if code == 0 else None

    @contextlib.contextmanager
    def held_reader(self, generation=None):
        """A reader that has pinned its generation and opened no file, held
        until the block ends; yields a list that then holds its reply."""
        fifo = self.root / "reader.fifo"
        os.mkfifo(fifo, 0o600)
        env = {**self.env, PAUSE: "reader-pinned", PAUSE_FIFO: str(fifo)}
        process = subprocess.Popen([self.journey.flow, *self.read_args(generation)],
                                   cwd=self.empty, env=env, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE)
        reply = []
        try:
            # The write end opens once the reader has opened the read end:
            # it has pinned its generation. A reader that exits first fails.
            while True:
                try:
                    writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
                    break
                except OSError as error:
                    if error.errno != errno.ENXIO:
                        raise
                    require(process.poll() is None, "the reader exited before pinning")
                    time.sleep(0.01)
            try:
                yield reply
            finally:
                os.close(writer)
        finally:
            out, err = process.communicate()
            fifo.unlink()
        require(process.returncode == 0, f"held reader: {process.returncode} {err!r}")
        reply.append(json.loads(out))

    def files(self):
        """The published files; a killed writer may leave a private
        ``.stage-*`` file, which names nothing."""
        return {p.name: p.read_bytes() for p in self.archive.iterdir()
                if p.is_file() and not p.name.startswith(".stage-")}


def events(read):
    return {b["batch"]: b["events"] for b in read["batches"]}


def check_batches(case, read, kind):
    for batch in read["batches"]:
        require(batch["read_from"]["kind"] == kind, f"{batch['batch']}: {batch['read_from']}")
        manifest = case.archive / batch["manifest"]["path"]
        if manifest.exists():
            require(sha(manifest.read_bytes()) == batch["manifest"]["sha256"],
                    f"manifest pin of {batch['batch']}")


def run(journey, postgres):
    case = Case(journey, postgres)
    case.setup()
    # Two runs exported as two acknowledged batches (four events, limit 2).
    case.run_once()
    case.run_once()
    first = case.export()
    require(len(first["batches"]) == 2 and first["pending"] == 0, f"export: {first}")

    # 1. A third run's export stops after writing its batch, before the ack.
    case.run_once()
    before_files = case.files()
    case.export(crash="after-outcomes-write")
    written = {n: d for n, d in case.files().items() if n not in before_files}
    [open_manifest] = [n for n in written if n.startswith("batch-")]
    require(len(written) == 2 and any(n.startswith("outcomes-") for n in written),
            f"stopped export wrote: {sorted(written)}")
    open_batch = "sha256:" + open_manifest.removeprefix("batch-").removesuffix(".json")
    gen0 = case.read()
    require(gen0["generation"] == 0 and gen0["current_generation"] == 0
            and gen0["open_batch"] == open_batch and len(gen0["batches"]) == 2
            and open_batch not in events(gen0), f"before compaction: {gen0}")
    check_batches(case, gen0, "batch")
    originals = case.files()

    # 2. A reader pins generation 0 and is held; compaction is stopped at
    # each of its points, then finds its pack published.
    with case.held_reader() as held:
        case.compact(crash="after-pack-data")
        after_data = {n: d for n, d in case.files().items() if n not in originals}
        require(len(after_data) == 1 and next(iter(after_data)).startswith("outcomes-"),
                f"after the data link: {sorted(after_data)}")
        require(case.read()["generation"] == 0, "a pack was published before its layout")
        case.compact(crash="after-pack-layout")
        after_layout = {n: d for n, d in case.files().items() if n not in originals}
        require(len(after_layout) == 2 and after_data.items() <= after_layout.items()
                and any(n.startswith("layout-") for n in after_layout),
                f"after the layout link: {sorted(after_layout)}")
        require(case.read()["generation"] == 0, "a pack was published before its commit")
        case.compact(crash="after-pack-publish")
        done = case.compact()
        require(done["generation"] == 1 and done["packs"] == [] and done["unpacked"] == 0,
                f"compaction after a lost reply: {done}")
        now = case.files()
        require({n: d for n, d in now.items() if n not in originals} == after_layout,
                "a resumed compaction wrote other files")
        require(all(now[n] == d for n, d in originals.items()),
                "compaction removed or changed a file")
    # 3. The held reader reads generation 0 from the originals.
    [held_reply] = held
    require(held_reply == gen0, f"held reader of generation 0: {held_reply} != {gen0}")
    gen1 = case.read()
    require(gen1["generation"] == 1 and gen1["open_batch"] == open_batch, f"gen 1: {gen1}")
    check_batches(case, gen1, "pack")
    layout = next(n for n in after_layout if n.startswith("layout-"))
    require(all(b["read_from"]["layout"]["path"] == layout
                and b["read_from"]["generation"] == 1 for b in gen1["batches"]),
            f"generation 1 packs: {gen1['batches']}")
    require(events(gen1) == events(gen0)
            and [b["manifest"] for b in gen1["batches"]] == [b["manifest"] for b in gen0["batches"]],
            "the pack changed a batch's events or acknowledged pin")
    require(case.read(0)["batches"] == gen0["batches"], "generation 0 changed after the pack")
    case.read(2, code=2, error="HISTORY_GENERATION_UNKNOWN")

    # 4. Export recovery acknowledges the open batch with its original files.
    recovered = case.export()
    require([b["manifest"] for b in recovered["batches"]] == [open_manifest]
            and recovered["batches"][0]["sha256"] == sha(written[open_manifest])
            and recovered["pending"] == 0, f"recovery: {recovered}")
    require(all(case.files()[n] == d for n, d in written.items()),
            "the recovery rewrote the files it published before it stopped")
    full = case.read()
    every = [e["event"] for evs in events(full).values() for e in evs]
    require(len(every) == 6 and len(set(every)) == 6 and full["open_batch"] is None
            and {e["run"] for evs in events(full).values() for e in evs} == set(case.runs),
            f"events after recovery: {full}")
    require(next(b for b in full["batches"] if b["batch"] == open_batch)["read_from"]["kind"]
            == "batch", "the recovered batch was packed")

    # 5. Without the packed batches' originals, generation 1 reads the pack
    # and generation 0 refuses.
    aside = case.root / "aside"
    aside.mkdir()
    moved = []
    for batch in gen0["batches"]:
        for path in (batch["manifest"]["path"], batch["read_from"]["parquet"]["path"]):
            shutil.move(case.archive / path, aside / path)
            moved.append(path)
    require(events(case.read(1)) == events(full), "generation 1 needs the originals")
    case.read(0, code=2, error="HISTORY_BATCH_UNAVAILABLE")
    for path in moved:
        shutil.move(aside / path, case.archive / path)
    again = {b["batch"]: b for b in case.read(0)["batches"]}
    require(all(again[b["batch"]] == b for b in gen0["batches"])
            and all(b["read_from"]["kind"] == "batch" for b in again.values()),
            "generation 0 after the originals came back")

    # 6. Retention removes the older runs; an old run is answered from its
    # tombstone, one run batch file and the pack.
    maintenance = case.json("maintenance run", "maintenance", "run", "--profile", case.profile,
                            "--json")
    removed = {job["kind"]: job for job in maintenance["jobs"]}["retention.runs"]["removed"]
    require(removed == case.runs[:2], f"retention removed {removed}")
    old = case.json("inspect", "deploy", "inspect", "--run-id", case.runs[0],
                    "--profile", case.profile)
    require(old["state"] == "removed" and old["archive"]["run"]["run"] == case.runs[0],
            f"inspect of a removed run: {old}")
    after = case.read()
    by_event = {e["event"]: (b["batch"], b["read_from"]["kind"])
                for b in after["batches"] for e in b["events"]}
    for outcome in old["archive"]["run"]["outcomes"]:
        require(by_event.get(outcome["event"]) == (outcome["batch"], "pack"),
                f"{outcome} is not in its pack: {by_event}")
    case.run_once()
    case.export()
    maintenance = case.json("maintenance run", "maintenance", "run", "--profile", case.profile,
                            "--json")
    require({job["kind"]: job for job in maintenance["jobs"]}["retention.runs"]["removed"]
            == [case.runs[2]], "the third run was not removed")
    before_second = case.read()
    second = case.compact()
    [pack] = second["packs"]
    require(second["generation"] == 2 and open_batch in pack["batches"]
            and len(pack["batches"]) == 2, f"second compaction: {second}")
    gen2 = case.read()
    require(events(gen2) == events(before_second)
            and all(b["read_from"]["kind"] == "pack" for b in gen2["batches"]),
            f"generation 2: {gen2}")
    require(case.read(1)["batches"] == before_second["batches"],
            "generation 1 changed after the second pack")

    # 7. Detached: only the pack or only one batch's files, and the pins.
    pins = case.root / "pins"
    pins.mkdir(mode=0o700)
    packed = next(b for b in gen2["batches"] if b["read_from"]["generation"] == 1)
    members = [b for b in gen2["batches"] if b["read_from"]["generation"] == 1]
    pack_dir = case.root / "detached-pack"
    batch_dir = case.root / "detached-batch"
    pack_dir.mkdir(mode=0o700)
    batch_dir.mkdir(mode=0o700)
    for name in (packed["read_from"]["layout"]["path"], packed["read_from"]["parquet"]["path"]):
        shutil.copyfile(case.archive / name, pack_dir / name)
    old_run = case.runs[0]
    original = next(b for b in gen0["batches"] if any(e["run"] == old_run for e in b["events"]))
    for name in (original["manifest"]["path"], original["read_from"]["parquet"]["path"]):
        shutil.copyfile(case.archive / name, batch_dir / name)
    private_json(pins / "layout.json", packed["read_from"]["layout"])
    private_json(pins / "acks.json", {"manifests": [b["manifest"] for b in members]})
    private_json(pins / "ack.json", original["manifest"])
    if not postgres:
        case.db.unlink()
    shutil.rmtree(case.archive)
    wanted = sorted(e["event"] for b in members for e in b["events"] if e["run"] == old_run)
    inspected = case.json("inspect-pack", "history", "inspect-pack", pack_dir,
                          pins / "layout.json", pins / "acks.json", "--run", old_run)
    require(inspected["status"] == "verified"
            and sorted(e["event_id"] for g in inspected["groups"] for e in g["events"]) == wanted,
            f"detached pack: {inspected}")
    batch = case.json("inspect-batch", "history", "inspect-batch", batch_dir, pins / "ack.json",
                      "--run", old_run)
    require(batch["status"] == "verified" and batch["batch_id"] == original["batch"]
            and [e["event_id"] for e in batch["events"]]
            == [e["event"] for e in original["events"] if e["run"] == old_run],
            f"detached batch: {batch}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="r32-history-compaction-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with contextlib.ExitStack() as stack:
                if args.postgres:
                    stack.enter_context(journey.server(args.image))
                run(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed history compaction ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed history compaction ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
