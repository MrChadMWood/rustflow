"""Stage synthetic v1 data and the static browser in a dedicated directory."""

import argparse
import hashlib
import json
import shutil
from pathlib import Path

FORMAT = "rustflow.static-catalog/1"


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


def stage(directory, generation, read_cut):
    directory.mkdir(parents=True, exist_ok=True)
    for name in ("index.html", "catalog.js", "source.js", "catalog.css"):
        shutil.copyfile(Path(__file__).with_name(name), directory / name)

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
    ], attempts=[dict(id="attempt:1", status="failed"), dict(id="attempt:2", status="succeeded")], status="succeeded")

    def range_(kind, *rows):
        return dict(first=rows[0]["id"], last=rows[-1]["id"], ref=page("index", kind, rows))

    archive = write_member(directory, generation, "manifests", {
        "format": "synthetic-archive-manifest/1", "synthetic": True, "through": "fixture-batch:3",
    })
    return dict(
        format=FORMAT, generation=generation, mode="fixture",
        native=dict(workspace="fixture-workspace", incarnation="fixture-incarnation", read_cut=read_cut, cut_kind="sequence"),
        freshness=dict(captured_at=1796040000, stale_after_seconds=1),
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
    publish_root(args.directory, stage(args.directory, "fixture-g1", "42"))


if __name__ == "__main__":
    main()
