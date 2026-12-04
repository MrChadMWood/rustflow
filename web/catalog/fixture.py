"""Stage synthetic v1 data and the static browser in a dedicated directory."""

import argparse
import hashlib
import json
import shutil
from pathlib import Path

FORMAT = "rustflow.static-catalog/1"
CAPTURE_TIME = 1796040000
NAMESPACE = "fixture-workspace"


def encode(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True) + "\n").encode()


def write_member(directory, generation, group, value):
    raw = encode(value)
    digest = hashlib.sha256(raw).hexdigest()
    ref = dict(path=f"generations/{generation}/{group}/{digest}.json", sha256=digest, size=len(raw))
    path = directory / ref["path"]
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("xb") as file:
            file.write(raw)
    except FileExistsError:
        if path.read_bytes() != raw:
            raise
    return ref


def publish_root(directory, root):
    temporary = directory / ".fixture-root.tmp"
    temporary.write_bytes(encode(root))
    temporary.replace(directory / "catalog-v1.json")


def invocation_evidence(released):
    def point(revision, task, accepted=None, hold=None, found=True):
        return dict(
            invocation=dict(run="run:alpha", revision=revision, task=task), found=found,
            captured_at=CAPTURE_TIME if found else None, accepted=accepted, recovery_hold=hold,
        )

    def receipt(attempt, status, commit, incarnation):
        return dict(
            commit=commit, status=status, outcome_digest="sha256:" + hashlib.sha256(status.encode()).hexdigest(),
            namespace=NAMESPACE, attempt_incarnation=incarnation, attempt=attempt, epoch="1",
        )

    failed = receipt("attempt:1", "failed", "commit:failed", "fixture-incarnation")
    succeeded = receipt("attempt:2", "succeeded", "commit:ok", "fixture-previous-incarnation")
    scoped = dict(
        kind="scoped", attempt="attempt:1", epoch="1", reservation_generation="9007199254740993",
        namespace=NAMESPACE, reason=dict(kind="accepted_failure", commit=failed["commit"]),
        declared_write_scopes=[
            dict(kind="asset", asset="mart:daily", partition="2026-11-29"),
            dict(kind="asset", asset="stage:orders", partition=None),
            dict(kind="resource", name="sink"),
        ],
    )
    unscoped = dict(kind="unscoped", attempt="attempt:3", epoch="1", reason=dict(kind="cancelled_after_admission"))
    return dict(format="rustflow.catalog-invocation-evidence/1", points=[
        point("rev:1", "publish", accepted=failed, hold=None if released else scoped),
        point("rev:2", "publish", accepted=succeeded),
        point("rev:2", "notify", hold=unscoped),
        point("rev:2", "waiting"),
        point("rev:3", "publish", found=False),
    ])


def stage_frontend(directory):
    directory.mkdir(parents=True, exist_ok=True)
    for name in ("index.html", "catalog.js", "source.js", "catalog.css"):
        shutil.copyfile(Path(__file__).with_name(name), directory / name)


def stage(directory, generation, read_cut, *, released=False):
    def page(page_type, kind, data):
        envelope = dict(format=FORMAT, generation=generation, type=page_type, kind=kind, data=data)
        return write_member(directory, generation, "pages", envelope)

    def detail(kind, id_, label, lineage, **fields):
        obj = dict(id=id_, label=label, status=None, source_url=None, lineage=lineage) | fields
        return dict(id=id_, label=label, detail=page("detail", kind, obj))

    def edge(kind, source, target, **fields):
        return dict(kind=kind, source=source, target=target, evidence_id=None, at=None, mapping=None, confidence="unknown") | fields

    raw = detail("asset", "raw:orders", "Orders", [
        edge("observed", "Synthetic external event", "mart:daily", confidence="conflicting"),
    ], partitions=None)
    cleaned = detail("asset", "stage:orders", "Orders", [
        edge("declared", "Synthetic definition", raw["id"], evidence_id="definition:1", confidence="reported"),
        edge("supplied", "Synthetic native binding", raw["id"], evidence_id="binding:1", confidence="verified"),
        edge("observed", "Synthetic external event", None, evidence_id="event:2", confidence="conflicting"),
    ], partitions=[])
    served = detail("asset", "mart:daily", "Daily <b>orders</b>", [
        edge("declared", "Synthetic definition", cleaned["id"], mapping="date → date", confidence="reported"),
    ], status="materialized", source_url="javascript:void(0)", partitions=[
        dict(key="2026-11-29", version="version:4", schema="orders/2", checks=["nonnegative: passed"]),
        dict(key="2026-11-30", version=None, schema=None, checks=None),
    ])
    run = detail("run", "run:alpha", "Daily pipeline", [
        edge("execution", "Synthetic native attempt", served["id"], at="2026-11-30T12:00:00Z", evidence_id="attempt:2"),
    ], attempts=[dict(id="attempt:1", status="failed"), dict(id="attempt:2", status="succeeded")],
        invocation_evidence=invocation_evidence(released))

    def range_(kind, *rows):
        return dict(first=rows[0]["id"], last=rows[-1]["id"], ref=page("index", kind, rows))

    archive = write_member(directory, generation, "manifests", {
        "format": "synthetic-archive-manifest/1", "synthetic": True, "through": "fixture-batch:3",
    })
    return dict(
        format=FORMAT, generation=generation, mode="fixture",
        native=dict(workspace=NAMESPACE, incarnation="fixture-incarnation", read_cut=read_cut, cut_kind="sequence"),
        freshness=dict(captured_at=CAPTURE_TIME, stale_after_seconds=1),
        coverage=dict(native="partial", archive="partial", observed="unknown", archive_watermark="fixture-batch:3",
                      observed_watermark=None, note="Illustrative rows only; no production history or freshness claim."),
        observation=None, archives=[archive],
        indexes=dict(asset=[range_("asset", served, raw), range_("asset", cleaned)], run=[range_("run", run)], observed=[]),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="New empty fixture docroot (never point at a real export)")
    args = parser.parse_args()
    if args.directory.exists() and any(args.directory.iterdir()):
        parser.error("fixture destination must be empty")
    stage_frontend(args.directory)
    publish_root(args.directory, stage(args.directory, "fixture-g1", "42"))


if __name__ == "__main__":
    main()
