"""A small verifying reader of one served rustflow.read/2 export, for journeys.

It follows the same rules as the app's static source: every pack is
decompressed with a bound, checked against its SHA-256 and uncompressed size
and its generation; same-pack cursors resolve inside the pack that holds
them; resources are located through the derived ID index; an invocation is
reached through its run.
"""

import gzip
import hashlib
import io
import json
from pathlib import Path

SCHEMA = "rustflow.read/2"
HEAD = "catalog-v1.json"
MAX_PACK = 2 << 20


def index_key(ref):
    """Unique derived-index key: the native ID, then `/`-joined qualifiers."""
    return ref["id"] if ref["type"] in ("asset", "deployment") else f"{ref['id']}/{ref['deployment']}"


class Export:
    def __init__(self, directory):
        self.dir = Path(directory)
        self.raw = (self.dir / HEAD).read_bytes()
        self.root = json.loads(self.raw)
        assert self.root["schema"] == SCHEMA and self.root["kind"] == "resource", self.root.get("schema")
        self.generation = self.root["generation"]
        self.data = self.root["data"]
        assert self.data["type"] == "export" and self.data["id"] == self.generation
        assert self.data["format"]["version"].startswith("2."), self.data["format"]
        self.packs = {}
        self.reads = []

    def pack_path(self, digest):
        return self.dir / "generations" / self.generation / "packs" / f"{digest}.json.gz"

    def pack(self, digest, size):
        if digest not in self.packs:
            stored = self.pack_path(digest).read_bytes()
            self.reads.append(digest)
            with gzip.GzipFile(fileobj=io.BytesIO(stored)) as f:
                raw = f.read(MAX_PACK + 1)
            assert len(raw) == size <= MAX_PACK and hashlib.sha256(raw).hexdigest() == digest, digest
            pack = json.loads(raw)
            assert pack["schema"] == SCHEMA and pack["generation"] == self.generation and pack["kind"] == "pack"
            assert pack["bodies"], digest
            self.packs[digest] = pack
        return self.packs[digest]

    def absolute(self, value, cursor):
        """Rewrite the same-pack cursors of a body read through `cursor`."""
        if isinstance(value, dict):
            if set(value) == {"body"} and isinstance(value["body"], int):
                return {"pack": cursor["pack"], "size": cursor["size"], "body": value["body"]}
            return {k: self.absolute(v, cursor) for k, v in value.items()}
        if isinstance(value, list):
            return [self.absolute(v, cursor) for v in value]
        return value

    def body(self, cursor):
        assert set(cursor) == {"pack", "size", "body"}, cursor
        pack = self.pack(cursor["pack"], cursor["size"])
        body = pack["bodies"][cursor["body"]]
        assert body["schema"] == SCHEMA and body["generation"] == self.generation
        return self.absolute(body, cursor)

    def listing(self, first):
        """Every record of a paged listing, following its next cursors."""
        rows, cursor = [], first
        while cursor is not None:
            page = self.body(cursor)
            assert page["kind"] == "page" and page["page"]["count"] == len(page["data"])
            rows += page["data"]
            cursor = page["page"]["next"]
        return rows

    def collection(self, name):
        entry = self.data["collections"][name]
        rows = self.listing(entry["first"]) if entry["first"] else []
        assert len(rows) == entry["total"], name
        return rows

    def related(self, node, relation):
        """Rows of a relation; an omitted relation is one counted as empty."""
        if relation not in node["links"]:
            assert node["counts"][relation] == 0, node
            return []
        return self.listing(node["links"][relation])

    def leaf_rows(self, name, key):
        ranges = self.data["derived"]["id_index"][name]
        while True:
            hits = [r for r in ranges if r["first"] <= key <= r["last"]]
            if not hits:
                return []
            [hit] = hits
            leaf = self.body(hit["ref"])
            assert leaf["kind"] == "derived" and leaf["collection"] == name
            if leaf["name"] == "id_index":
                return leaf["data"]
            assert leaf["name"] == "id_index_ranges"
            ranges = leaf["data"]

    def get(self, name, ref):
        """Exact lookup through the derived ID index: index leaf, then resource."""
        if ref["type"] == "invocation":
            run = self.get("runs", {"type": "run", "id": ref["run"], "deployment": ref["deployment"]})
            hits = [i for i in self.related(run, "invocations")
                    if (i["revision"], i["task"]) == (ref["revision"], ref["task"])]
            [hit] = hits
            return hit
        key = index_key(ref)
        [row] = [r for r in self.leaf_rows(name, key) if r["key"] == key and r["ref"] == ref]
        body = self.body(row["resource"])
        assert body["kind"] == "resource"
        return body["data"]

    def invocations(self):
        """Every exported invocation, through its run."""
        return [i for run in self.collection("runs") for i in self.related(run, "invocations")]

    def attempts(self):
        return [a for run in self.collection("runs") for a in self.related(run, "attempts")]


def invocation_ref(deployment, run, revision, task):
    return {"type": "invocation", "deployment": deployment, "run": run, "revision": revision, "task": task}
