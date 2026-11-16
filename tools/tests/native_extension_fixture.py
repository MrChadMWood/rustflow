"""Offline derivative-wheel fixture from independently RECORD-verified cache bytes."""

import base64
import csv
import hashlib
import io
import json
from pathlib import Path
import zipfile

ROOT = Path(__file__).resolve().parents[2]
SOURCE = Path("/home/developer/.cache/uv/archive-v0/ZEhHVVknwDtxGrFf")
RECORD = "markupsafe-3.0.3.dist-info/RECORD"
WHEEL = "markupsafe-3.0.3-cp313-cp313-manylinux_2_17_x86_64.whl"
DIGEST = "d8d45dcce026b21af800228fed75a595d6a28c1cf150eea32d463f0e676b4899"


def prepare_wheel():
    retained = ROOT / "qualification/raw/native-wheels" / DIGEST
    if (retained / WHEEL).is_file():
        path = retained / WHEEL
        assert hashlib.sha256(path.read_bytes()).hexdigest() == DIGEST
        provenance = json.loads((retained / "provenance.json").read_bytes())
        assert provenance["wheel_sha256"] == DIGEST
        return path, provenance
    record = (SOURCE / RECORD).read_bytes()
    files = {}
    for name, expected, length in csv.reader(io.StringIO(record.decode())):
        if name.startswith("/") or any(
            part in ("", ".", "..") for part in name.split("/")
        ):
            raise AssertionError("invalid cached wheel path")
        data = (SOURCE / name).read_bytes()
        if name != RECORD:
            digest = (
                base64.urlsafe_b64encode(hashlib.sha256(data).digest())
                .decode()
                .rstrip("=")
            )
            assert expected == "sha256=" + digest and len(data) == int(length)
        files[name] = data
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as wheel:
        for name, data in sorted(files.items()):
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.external_attr = 0o600 << 16
            wheel.writestr(info, data)
    raw = archive.getvalue()
    digest = hashlib.sha256(raw).hexdigest()
    assert digest == DIGEST
    destination = ROOT / "qualification/raw/native-wheels" / digest
    destination.mkdir(parents=True, exist_ok=True)
    path = destination / WHEEL
    if path.exists():
        assert path.read_bytes() == raw
    else:
        with path.open("xb") as output:
            output.write(raw)
    provenance = dict(
        classification="LOCAL_DERIVATIVE_WHEEL_NOT_ORIGINAL_UPSTREAM_ZIP",
        distribution="MarkupSafe",
        version="3.0.3",
        source=str(SOURCE),
        original_record_sha256=hashlib.sha256(record).hexdigest(),
        wheel_path=str(path.relative_to(ROOT)),
        wheel_sha256=digest,
        files={
            name: dict(size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
            for name, data in files.items()
        },
        preparation="Exact RECORD-listed files including original metadata/license; deterministic ZIP_STORED reconstruction; no network/cache mutation",
    )
    evidence = destination / "provenance.json"
    if evidence.exists():
        assert json.loads(evidence.read_bytes()) == provenance
    else:
        with evidence.open("x") as output:
            json.dump(provenance, output, indent=2)
            output.write("\n")
    return path, provenance
