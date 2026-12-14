"""Compare serial and pipelined daily backfill using an installed local wheel."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from dataclasses import dataclass
from hashlib import file_digest
import json
from math import ceil
from pathlib import Path
import platform
import sqlite3
from statistics import median
import subprocess
import sys
import tempfile
from time import perf_counter
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests" / "installed"))
from daily_backfill_campaign import install_sqlite_venv, private, require, write_source
sys.path.pop(0)

FIRST_DAY = 20_000
SEED = 20261213
MODES = ("serial", "pipelined", "stage-all")


def generate(days, rows_per_day):
    last_nonempty = []
    for day in range(days):
        if day % 17 == 1:
            yield []
        elif day % 29 == 3:
            yield last_nonempty
        else:
            count = rows_per_day + (rows_per_day // 2 if day % 37 == 2 else 0)
            shared = rows_per_day * 7 // 10
            last_nonempty = [
                (
                    f"shared:{row}" if row < shared else f"bucket:{day % 16}:{row}",
                    SEED + day * (2 * rows_per_day) + row,
                )
                for row in range(count)
            ]
            yield last_nonempty


@dataclass
class Dataset:
    path: Path
    snapshot: str
    row_counts: list
    changed_counts: list
    final_rows: dict
    slice_bytes: list
    slice_digests: list
    proof_bytes: int


def make_dataset(path, days, rows_per_day):
    row_counts, changed_counts, final_rows = [], [], {}

    def slices():
        for rows in generate(days, rows_per_day):
            row_counts.append(len(rows))
            changed_counts.append(sum(final_rows.get(key) != value for key, value in rows))
            final_rows.update(rows)
            yield rows

    snapshot = write_source(path, range(FIRST_DAY, FIRST_DAY + days), slices())
    files = [path / f"{index}.json" for index in range(days)]
    return Dataset(
        path, snapshot, row_counts, changed_counts, final_rows,
        [file.stat().st_size for file in files],
        [sha(file) for file in files],
        sum((path / f"{index}.proof.json").stat().st_size for index in range(days)),
    )


def sha(path):
    with path.open("rb") as stream:
        return "sha256:" + file_digest(stream, "sha256").hexdigest()


@dataclass
class Command:
    report: dict
    start: float
    end: float

    @property
    def seconds(self):
        return self.end - self.start


def invoke(flow, env, work, *args, parse=True):
    start = perf_counter()
    result = subprocess.run(
        [flow, *map(str, args)], cwd=work, env=env, capture_output=True, timeout=120, check=False,
    )
    end = perf_counter()
    require(result.returncode == 0, f"{args[0]} {args[1:2]}: {result.stderr.decode()}")
    return Command(json.loads(result.stdout) if parse else {}, start, end)


def stats(samples):
    ordered = sorted(samples)
    return {
        "samples": len(ordered),
        "sum_seconds": sum(ordered),
        "median_seconds": median(ordered),
        "p95_seconds": ordered[ceil(0.95 * len(ordered)) - 1],
    }


def overlap(stages, applies):
    # Apply calls never overlap each other. Union stage intervals first so
    # two simultaneous fetches don't count the same apply time twice.
    spans = []
    for stage in sorted(stages, key=lambda item: item.start):
        if spans and stage.start <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], stage.end))
        else:
            spans.append((stage.start, stage.end))
    seconds = 0.0
    span = 0
    for apply in applies:
        while span < len(spans) and spans[span][0] < apply.end:
            start, end = spans[span]
            seconds += max(0.0, min(end, apply.end) - max(start, apply.start))
            if end > apply.end:
                break
            span += 1
    return seconds


def peak_staged_bytes(dataset, stages, applies):
    events = []
    for index, apply in enumerate(applies):
        if dataset.row_counts[index]:
            size = dataset.slice_bytes[index]
            events.extend(((stages[index].end, size), (apply.end, -size)))
    # Estimate the visible backlog from command acknowledgements, counting
    # each unsettled input even if the CAS deduplicates equal bytes.
    pending = peak = 0
    for _, change in sorted(events):
        pending += change
        peak = max(peak, pending)
    return peak


def run_campaign(flow, env, root, dataset, mode, workers, window, page_days):
    days = len(dataset.row_counts)
    workspace = root / "workspace"
    target = root / "target.sqlite"
    profile = root / "campaign.json"
    namespace = invoke(flow, env, root, "capture", "init", workspace).report["namespace"]
    target_identity = invoke(flow, env, root, "backfill", "init-target", target).report["identity"]
    stage_bytes = max(dataset.slice_bytes)
    admission = {
        "request_page_days": page_days,
        "max_active_fetches": workers,
        "max_unsettled_stage_days": window,
        "max_stage_bytes_per_day": stage_bytes,
        "max_unsettled_stage_bytes": window * stage_bytes,
    }
    private(profile, json.dumps({
        "workspace": str(workspace), "source": str(dataset.path), "target_path": str(target),
        "destination_identity": target_identity,
        "target_scope": {
            "namespace": namespace, "consumer": "measure", "target": "orders", "generation": 1,
            "target_incarnation": "first",
        },
        "campaign": {
            "version": 1, "name": "history", "first_day": FIRST_DAY, "last_day": FIRST_DAY + days - 1,
            "source_snapshot": dataset.snapshot, "reprocessing": "all_selected",
            "ordering": "previous_day_from_scope_origin", "admission": admission,
        },
    }).encode())

    def call(verb, *args):
        return invoke(flow, env, root, "backfill", verb, profile, *args)

    provision = call("provision")
    require(provision.report["requested"] == days, provision.report)
    queued = 0
    queue_calls = []
    stages = {}
    applies = []

    def queue_through(end):
        nonlocal queued
        while queued < end:
            result = call("queue")
            next_index = result.report["queued_through"]
            require(result.report["status"] == "queued" and queued < next_index <= days, result.report)
            queued = next_index
            queue_calls.append(result)

    start = perf_counter()
    waiting_seconds = 0.0
    stage_phase_seconds = merge_phase_seconds = None
    if mode == "stage-all":
        queue_through(days)
        with ThreadPoolExecutor(max_workers=workers) as executor:
            remaining = iter(range(days))
            pending = {executor.submit(call, "stage", index): index
                       for index in (next(remaining) for _ in range(workers))}
            while pending:
                done, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    stages[pending.pop(future)] = future.result()
                    index = next(remaining, None)
                    if index is not None:
                        pending[executor.submit(call, "stage", index)] = index
        staged_at = perf_counter()
        for index in range(days):
            applies.append(call("apply", index))
        end = perf_counter()
        stage_phase_seconds = staged_at - start
        merge_phase_seconds = end - staged_at
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            pending = {}
            submitted = 0
            for index in range(days):
                frontier = min(days, index + window)
                queue_through(frontier)
                for candidate in range(submitted, frontier):
                    pending[candidate] = executor.submit(call, "stage", candidate)
                submitted = frontier
                waiting = perf_counter()
                stages[index] = pending.pop(index).result()
                waiting_seconds += perf_counter() - waiting
                applies.append(call("apply", index))
        end = perf_counter()

    position = call("inspect").report["position"]
    require(position["requested"] == position["queued_through"] == position["settled_through"] == days,
            position)
    require(position["active_fetch_reservations"] == 0 and position["stage_capacity"] == window, position)
    rows_and_receipts = verify_destination(dataset, target, stages, applies)
    with closing(sqlite3.connect((workspace / "native.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        user_version, = db.execute("PRAGMA user_version").fetchone()
        journal, = db.execute("PRAGMA journal_mode").fetchone()
    require(journal == "wal", f"native store is not WAL: {journal}")
    return {
        "mode": mode,
        "admission": admission,
        "native_format": user_version,
        "destination": rows_and_receipts,
        "provision_seconds": provision.seconds,
        "end_to_end_seconds": end - start,
        "days_per_second": days / (end - start),
        "input_rows_per_second": sum(dataset.row_counts) / (end - start),
        "queue_commands": stats([item.seconds for item in queue_calls]),
        "stage_commands": stats([item.seconds for item in stages.values()]),
        "apply_commands": stats([item.seconds for item in applies]),
        "nonempty_apply_commands": stats([item.seconds for item in applies if "confirmation" in item.report]),
        "ordered_wait_for_stage_seconds": waiting_seconds if mode != "stage-all" else None,
        "stage_apply_overlap_seconds": overlap(stages.values(), applies),
        "peak_acknowledged_unsettled_input_bytes": peak_staged_bytes(dataset, stages, applies),
        "queue_and_stage_wall_seconds": stage_phase_seconds,
        "merge_only_wall_seconds": merge_phase_seconds,
    }


def verify_destination(dataset, target, stages, applies):
    expected_receipts = []
    for index, apply in enumerate(applies):
        stage = stages[index].report
        require(apply.report["status"] == "settled" and apply.report["stage_receipt"] == stage["receipt"],
                f"day {index}: apply did not settle the exact staged receipt")
        if not dataset.row_counts[index]:
            require(stage["status"] == "completed_empty" and "confirmation" not in apply.report,
                    f"day {index}: empty stage was not distinguished from an apply")
            continue
        require(stage["status"] == "staged" and stage["artifact"] == {
            "bytes": dataset.slice_bytes[index], "digest": dataset.slice_digests[index],
        }, f"day {index}: stage artifact did not match input")
        confirmation = apply.report["confirmation"]
        require(confirmation["changed_rows"] == dataset.changed_counts[index],
                f"day {index}: unexpected destination change count")
        expected_receipts.append((FIRST_DAY + index, confirmation["operation"], confirmation))

    with closing(sqlite3.connect(target.as_uri() + "?mode=ro", uri=True)) as db:
        journal, = db.execute("PRAGMA journal_mode").fetchone()
        require(journal == "delete", f"destination is not rollback-journal DELETE: {journal}")
        retained = [(day, op, json.loads(raw)) for day, op, raw in db.execute(
            "SELECT day, operation, confirmation FROM target_receipt ORDER BY day"
        )]
        require(retained == expected_receipts, "retained destination receipts differ from applied days")
        require(dict(db.execute("SELECT key, value FROM target_rows")) == dataset.final_rows,
                "destination differs from the independent chronological row oracle")
    return {
        "rows": len(dataset.final_rows),
        "receipts": len(expected_receipts),
        "journal_mode": journal,
        "changed_rows": sum(dataset.changed_counts),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--scratch", type=Path, help="parent directory for disposable campaign files")
    parser.add_argument("--smoke", action="store_true", help="six days with about 40 rows each")
    parser.add_argument(
        "--mode", choices=MODES, action="append", help="default: all three, sequentially",
    )
    parser.add_argument("--samples", type=int, default=1, help="number of campaigns per mode")
    parser.add_argument("--fetch-workers", type=int, default=4)
    parser.add_argument("--prefetched-days", type=int, default=8)
    parser.add_argument("--page-days", type=int, default=17)
    args = parser.parse_args()
    if (args.samples < 1 or not 1 <= args.fetch_workers <= args.prefetched_days
            or not 1 <= args.page_days <= 64 or (args.mode and len(set(args.mode)) != len(args.mode))):
        parser.error("use positive samples, distinct modes, 1–64 page days and 1 <= workers <= prefetched days")
    days, rows = (6, 40) if args.smoke else (1000, 10_000)
    wheel = args.wheel.resolve(strict=True)
    require(wheel.is_file() and wheel.suffix == ".whl", "expected a built wheel")
    with ZipFile(wheel) as archive:
        provenance, = (name for name in archive.namelist() if name.endswith(".dist-info/local-preview-source.json"))
        source = json.loads(archive.read(provenance))
    modes = args.mode or MODES
    with tempfile.TemporaryDirectory(prefix="rf-backfill-measure-", dir=args.scratch) as directory:
        root = Path(directory).resolve()
        flow, env = install_sqlite_venv(root, wheel)
        dataset = make_dataset(root / "source", days, rows)
        results = []
        for sample in range(args.samples):
            # Rotate the mode order without overlapping campaigns or dropping OS caches.
            rotation = sample % len(modes)
            for mode in (*modes[rotation:], *modes[:rotation]):
                print(f"{mode} sample {sample + 1}/{args.samples} ({days} days)", file=sys.stderr, flush=True)
                workers = 1 if mode == "serial" else min(args.fetch_workers, days)
                window = {"serial": 1, "pipelined": min(args.prefetched_days, days), "stage-all": days}[mode]
                with tempfile.TemporaryDirectory(prefix=f"{mode}-", dir=root) as work:
                    results.append({"sample": sample + 1, **run_campaign(
                        flow, env, Path(work), dataset, mode, workers, window, args.page_days,
                    )})
        launch = stats([invoke(flow, env, root, "--help", parse=False).seconds for _ in range(7)])
        serial = [item for item in results if item["mode"] == "serial"]
        pipelined = [item for item in results if item["mode"] == "pipelined"]
        comparison = None
        if serial and pipelined:
            serial_seconds = median(item["end_to_end_seconds"] for item in serial)
            pipelined_seconds = median(item["end_to_end_seconds"] for item in pipelined)
            comparison = {
                "serial_median_end_to_end_seconds": serial_seconds,
                "pipelined_median_end_to_end_seconds": pipelined_seconds,
                "pipelined_end_to_end_speedup": serial_seconds / pipelined_seconds,
            }
        report = {
            "wheel": {"filename": wheel.name, "sha256": sha(wheel), "source_commit": source["commit"]},
            "environment": {"platform": platform.platform(), "python": platform.python_version(),
                            "sqlite_oracle": sqlite3.sqlite_version},
            "durability": {"native": "WAL + synchronous FULL", "destination": "DELETE + synchronous FULL"},
            "workload": {
                "kind": "smoke" if args.smoke else "local_campaign",
                "first_day": FIRST_DAY, "days": days, "seed": SEED, "base_rows_per_day": rows,
                "source_snapshot": dataset.snapshot,
                "input_rows": sum(dataset.row_counts), "empty_days": dataset.row_counts.count(0),
                "heavier_days": sum(count > rows for count in dataset.row_counts),
                "nonempty_no_change_days": sum(
                    count > 0 and changes == 0 for count, changes in zip(dataset.row_counts, dataset.changed_counts)
                ),
                "source_bytes": sum(dataset.slice_bytes), "proof_bytes": dataset.proof_bytes,
                "max_slice_bytes": max(dataset.slice_bytes),
            },
            "flow_help_seconds": launch,
            "serial_vs_pipelined": comparison,
            "results": results,
        }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
