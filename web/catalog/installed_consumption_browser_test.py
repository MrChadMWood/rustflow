"""Install/check the stock wheel and deploy only sealed files from the native operator."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

from native_consumption_browser_test import FIXTURE, browse, check_generation, server, sync_playwright

FRONTEND = ("index.html", "catalog.js", "source.js", "catalog.css")
NATIVE = "rflow/_bin/flow-local"
MAX_PROVENANCE = 1 << 20


def matching_provenance(wheel, archive, commit, wheel_sha256):
    """The stock wheel's provenance, without installing or executing the wheel."""
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("expected a full lowercase source commit")
    if not re.fullmatch(r"[0-9a-f]{64}", wheel_sha256):
        raise ValueError("expected a trusted lowercase wheel SHA-256")
    version = f"rflow-0.1.0.dev0+g{commit}"
    tag = re.fullmatch(re.escape(version) + r"-(py3-none-manylinux_2_28_(x86_64|aarch64))\.whl", wheel.name)
    if tag is None or archive.name != f"rustflow-source-{commit}.tar.gz":
        raise ValueError("expected the exact stock preview wheel and its named source archive")
    record = f"{version}.dist-info/local-preview-source.json"
    if digest(wheel) != wheel_sha256:
        raise ValueError("wheel SHA-256 mismatch")
    with zipfile.ZipFile(wheel) as package:
        names = package.namelist()
        if (names.count(record) != 1 or package.getinfo(record).file_size > MAX_PROVENANCE
                or [name for name in names if name.startswith("rflow/_bin/")] != [NATIVE]
                or any(Path(name).name in FRONTEND for name in names)):
            raise ValueError("expected stock wheel provenance and payload")
        provenance = json.loads(package.read(record))
    if (not isinstance(provenance, dict) or "kind" in provenance
            or provenance.get("commit") != commit or provenance.get("profile") != "dist"
            or provenance.get("target") != f"{tag[2]}-unknown-linux-gnu"
            or provenance.get("wheel_tag") != tag[1]
            or provenance.get("source_archive") != archive.name
            or provenance.get("source_archive_sha256") != digest(archive)):
        raise ValueError("stock wheel provenance mismatch")
    return provenance


def ui_reader(ui):
    """The single-run reader of the installed rflow-ui package, checked against its manifest."""
    manifest = json.loads((ui / "manifest.json").read_bytes())
    reader = {}
    for name in FRONTEND:
        entry, data = manifest["files"][f"catalog/{name}"], (ui / "catalog" / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != entry["sha256"] or len(data) != entry["bytes"]:
            raise ValueError(f"rflow-ui reader differs from its manifest: {name}")
        reader[name] = data
    return reader


def install_frontend(reader, exported, destination):
    """Check the export's reader against rflow-ui and stage it into a fresh directory."""
    for name in FRONTEND:
        path = exported / name
        if path.is_symlink() or not path.is_file() or path.read_bytes() != reader[name]:
            raise ValueError(f"native export frontend mismatch: {name}")
    destination.mkdir()
    for name in FRONTEND:
        with (destination / name).open("xb") as file:
            file.write(reader[name])


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def artifact_hashes(paths):
    return {str(path): digest(path) for path in paths}


def check_native_artifact(path, expected, label):
    if not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError(f"expected trusted lowercase {label} SHA-256")
    if path.is_symlink() or not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"{label} must be a regular executable file")
    if digest(path) != expected:
        raise ValueError(f"{label} SHA-256 mismatch")


def check_stock(wheel, provenance, work, env):
    venv = work / "ordinary"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], cwd=work, env=env, check=True)
    python = venv / "bin/python"
    subprocess.run(
        [python, "-I", "-m", "pip", "--isolated", "--disable-pip-version-check", "install",
         "--no-index", "--find-links", Path(wheel).parent, f"{wheel}[all]"], cwd=work, env=env, check=True,
    )
    installed = subprocess.check_output(
        [python, "-I", "-c",
         "import json; from importlib.metadata import distribution; "
         "dist = distribution('rflow'); "
         f"print(dist.locate_file('{NATIVE}').resolve()); "
         "print(json.dumps(json.loads(dist.read_text('local-preview-source.json'))))"],
        cwd=work, env=env, text=True,
    )
    native_path, installed_provenance = installed.splitlines()
    assert json.loads(installed_provenance) == provenance
    native = Path(native_path)
    assert native.is_relative_to(venv) and digest(native) == provenance["native_sha256"]
    empty = work / "wheel-refusal"
    empty.mkdir()
    result = subprocess.run(
        [venv / "bin/rflow", "catalog", "export-sqlite", work / "absent.sqlite", empty,
         "static-consumption-run", "--exact-consumption", work / "absent.json", "--json"],
        cwd=work, env=env, capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 2 and "invalid command arguments" in result.stderr, result
    assert not result.stdout and not list(empty.iterdir()) and not (work / "absent.sqlite").exists()
    print("Stock wheel: matching installed native member; console script refused catalog with no effects.", flush=True)
    return Path(subprocess.check_output(
        [python, "-I", "-c", "import os, rflow_ui; print(os.path.dirname(rflow_ui.__file__))"],
        cwd=work, env=env, text=True,
    ).strip())


def inspect(root, flow, helper, wheel, archive, commit, wheel_sha256, operator_sha256, helper_sha256):
    # Authenticate all inputs before making any output, invoking any supplied
    # executable, or installing the wheel. A matching frontend cannot identify
    # a native operator (it may be unchanged across many source cuts).
    provenance = matching_provenance(wheel, archive, commit, wheel_sha256)
    check_native_artifact(flow, operator_sha256, "native operator")
    check_native_artifact(helper, helper_sha256, "native fixture helper")
    if flow.name != "rflow" or operator_sha256 in (helper_sha256, provenance["native_sha256"]):
        raise ValueError("expected a separate installed native catalog operator")
    paths = [flow, helper, wheel, archive]
    hashes = artifact_hashes(paths)
    root.mkdir(mode=0o700)
    (root / "artifact-sha256.json").write_text(json.dumps(hashes, indent=2) + "\n")
    print(f"Verified source/wheel and pinned native operator/helper: {commit}", flush=True)
    try:
        with tempfile.TemporaryDirectory(prefix="native-", dir=root) as temporary:
            work = Path(temporary)
            home = work / "home"
            home.mkdir()
            env = dict(PATH=os.defpath, HOME=str(home), LC_ALL="C", TZ="UTC")
            ui = check_stock(wheel, provenance, work, env)
            reader = ui_reader(ui)
            seed = work / "seed"
            seed.mkdir()
            result = subprocess.run(
                [helper, "--ignored", "--exact", "--nocapture", FIXTURE],
                cwd=work, env=dict(env, CATALOG_TEST_CONSUMPTION_ROOT=str(seed), CATALOG_TEST_FLOW=str(flow),
                         RFLOW_UI_DIR=str(ui)),
                capture_output=True, text=True, timeout=60,
            )
            (root / "native-fixture.log").write_text(result.stdout + result.stderr)
            result.check_returncode()
            [line] = [line for line in result.stdout.splitlines() if line.startswith("CATALOG_CONSUMPTION_PINS ")]
            pins = json.loads(line.split(" ", 1)[1])
            assert not (seed / "source").exists() and not list((seed / "refused").iterdir())
            exports = {}
            http = root / "http"

            for case in ("confirmed", "sibling"):
                published = seed / "http" / case / "catalog"
                snapshot, point, pages = check_generation(published, pins, case)
                deploy = http / case / "catalog"
                deploy.parent.mkdir(parents=True)
                install_frontend(reader, published, deploy)
                # Copy only verified sealed data, never the publisher directory or its lock.
                for name in ("catalog-v1.json", f"generations/{snapshot['generation']}/root.json", *pages):
                    destination = deploy / name
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    destination.write_bytes((published / name).read_bytes())
                exports[case] = snapshot, point, pages
            existing = http / "confirmed/catalog"
            prior = artifact_hashes(sorted(p for p in existing.rglob("*") if p.is_file()))
            absent = work / "mismatched-install"
            substituted = work / "substituted-export"
            shutil.copytree(seed / "http/confirmed/catalog", substituted)
            script = substituted / "source.js"
            script.write_bytes(b"x" * script.stat().st_size)
            for output in (absent, existing):
                try:
                    install_frontend(reader, substituted, output)
                except ValueError as exc:
                    assert "native export frontend mismatch: source.js" in str(exc), exc
                else:
                    raise AssertionError("a substituted reader was staged")
            assert not absent.exists()
            assert artifact_hashes(sorted(p for p in existing.rglob("*") if p.is_file())) == prior
            print("Frontend: the rflow-ui reader staged; a substituted export reader left prior output intact.")
        # Seed, native DB/CAS/inbox, pin file and wheel venv are now gone.
        assert not work.exists()
        assert exports["confirmed"][0]["native"]["read_cut"] != exports["sibling"][0]["native"]["read_cut"]
        static = sorted(path for path in http.rglob("*") if path.is_file())
        local_paths = [os.fsencode(path) for path in (root, flow.parent, archive.parent)]
        assert all(not any(local in path.read_bytes() for local in local_paths) for path in static)
        static_hashes = artifact_hashes(static)
        (root / "static-SHA256SUMS").write_text("".join(
            f"{static_hashes[str(path)]}  {path.relative_to(http)}\n" for path in static
        ))
        with sync_playwright() as pw, server(http) as url:
            base = url.removesuffix("catalog/")
            browser = pw.chromium.launch(executable_path=os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE"))
            try:
                for case, export in exports.items():
                    browse(browser, f"{base}{case}/catalog/", pins["run"], *export, credential_probe=False)
                    print(f"{case}: generation={export[0]['generation']} read_cut={export[0]['native']['read_cut']}")
            finally:
                browser.close()
        assert artifact_hashes(static) == static_hashes
    finally:
        assert artifact_hashes(paths) == hashes
    print("PASS: installed exact confirmation, same-byte Unknown, and wrong-cut refusal without publication changes.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--wheel-sha256", required=True)
    parser.add_argument("--operator-sha256", required=True, help="from the trusted exact-source Cargo install record")
    parser.add_argument("--helper-sha256", required=True, help="from the same trusted fixture build")
    for name in ("wheel", "source-archive", "operator-flow", "helper", "out"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    try:
        inspect(args.out.absolute(), *(p.absolute() for p in (
            args.operator_flow, args.helper, args.wheel, args.source_archive,
        )), args.commit, args.wheel_sha256, args.operator_sha256, args.helper_sha256)
    except (OSError, ValueError) as exc:
        parser.exit(2, f"offline catalog install refused: {exc}\n")


if __name__ == "__main__":
    main()
