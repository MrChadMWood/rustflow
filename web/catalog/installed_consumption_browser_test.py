"""Install/check the stock wheel and deploy only sealed files from the native operator."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

from native_consumption_browser_test import (
    FIXTURE, FRONTEND, browse, check_generation, server, sync_playwright,
)

NATIVE = "flow_sdk/_bin/flow-local"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def artifact_hashes(paths):
    return {str(path): digest(path) for path in paths}


def wheel_and_frontend(wheel, archive, commit):
    abi = f"cp{sys.version_info.major}{sys.version_info.minor}"
    assert wheel.name.endswith(f"+g{commit}-{abi}-none-linux_x86_64.whl")
    with zipfile.ZipFile(wheel) as package:
        names = package.namelist()
        [record] = [name for name in names if name.endswith(".dist-info/local-preview-source.json")]
        provenance = json.loads(package.read(record))
        assert provenance["commit"] == commit and provenance["profile"] == "release"
        assert provenance["source_archive"] == archive.name == f"rustflow-source-{commit}.tar.gz"
        assert provenance["source_archive_sha256"] == digest(archive)
        assert [name for name in names if name.startswith("flow_sdk/_bin/")] == [NATIVE]
        assert not FRONTEND.intersection(Path(name).name for name in names)
        assert provenance["native_sha256"] == hashlib.sha256(package.read(NATIVE)).hexdigest()
    with tarfile.open(archive, "r:gz") as source:
        assert source.pax_headers["comment"] == commit
        frontend = {}
        for name in sorted(FRONTEND):
            member = source.getmember(f"web/catalog/{name}")
            assert member.isfile()
            with source.extractfile(member) as stream:
                frontend[name] = stream.read()
    return provenance, frontend


def check_stock(wheel, provenance, work, env):
    venv = work / "ordinary"
    subprocess.run([sys.executable, "-I", "-m", "venv", venv], cwd=work, env=env, check=True)
    python = venv / "bin/python"
    subprocess.run(
        [python, "-I", "-m", "pip", "--isolated", "--disable-pip-version-check", "install",
         "--no-index", "--no-deps", wheel], cwd=work, env=env, check=True,
    )
    installed = subprocess.check_output(
        [python, "-I", "-c",
         "from importlib.metadata import distribution; "
         f"print(distribution('rustflow-local-preview').locate_file('{NATIVE}').resolve())"],
        cwd=work, env=env, text=True,
    )
    native = Path(installed.strip())
    assert native.is_relative_to(venv) and digest(native) == provenance["native_sha256"]
    empty = work / "wheel-refusal"
    empty.mkdir()
    result = subprocess.run(
        [venv / "bin/flow", "catalog", "export-sqlite", work / "absent.sqlite", empty,
         "static-consumption-run", "--exact-consumption", work / "absent.json", "--json"],
        cwd=work, env=env, capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 2 and "invalid command arguments" in result.stderr, result
    assert not result.stdout and not list(empty.iterdir()) and not (work / "absent.sqlite").exists()
    print("Stock wheel: matching installed native member; console script refused catalog with no effects.", flush=True)


def inspect(root, flow, helper, wheel, archive, commit):
    paths = [flow, helper, wheel, archive]
    hashes = artifact_hashes(paths)
    (root / "artifact-sha256.json").write_text(json.dumps(hashes, indent=2) + "\n")
    assert flow.name == "flow" and hashes[str(flow)] != hashes[str(helper)]
    try:
        provenance, frontend = wheel_and_frontend(wheel, archive, commit)
        assert hashes[str(flow)] != provenance["native_sha256"]
        with tempfile.TemporaryDirectory(prefix="native-", dir=root) as temporary:
            work = Path(temporary)
            home = work / "home"
            home.mkdir()
            env = dict(PATH=os.defpath, HOME=str(home), LC_ALL="C", TZ="UTC")
            check_stock(wheel, provenance, work, env)
            seed = work / "seed"
            seed.mkdir()
            result = subprocess.run(
                [helper, "--ignored", "--exact", "--nocapture", FIXTURE],
                cwd=work, env=dict(env, CATALOG_TEST_CONSUMPTION_ROOT=str(seed), CATALOG_TEST_FLOW=str(flow)),
                capture_output=True, text=True, timeout=60,
            )
            (root / "native-fixture.log").write_text(result.stdout + result.stderr)
            result.check_returncode()
            [line] = [line for line in result.stdout.splitlines() if line.startswith("CATALOG_CONSUMPTION_PINS ")]
            pins = json.loads(line.split(" ", 1)[1])
            assert not (seed / "source").exists() and not list((seed / "refused").iterdir())
            exports = {}
            http = root / "http"
            # Deploy the four exact static assets independently. Copy only the
            # verified sealed data, never the publisher directory or its lock.
            for case in ("confirmed", "sibling"):
                published = seed / "http" / case / "catalog"
                snapshot, point, pages = check_generation(published, pins, case)
                deploy = http / case / "catalog"
                deploy.mkdir(parents=True)
                for name, data in frontend.items():
                    assert (published / name).read_bytes() == data
                    (deploy / name).write_bytes(data)
                for name in ("catalog-v1.json", f"generations/{snapshot['generation']}/root.json", *pages):
                    destination = deploy / name
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    destination.write_bytes((published / name).read_bytes())
                exports[case] = snapshot, point, pages
        # Seed, native DB/CAS/inbox, pin file and wheel venv are now gone.
        assert not work.exists()
        assert exports["confirmed"][0]["native"]["read_cut"] != exports["sibling"][0]["native"]["read_cut"]
        static = sorted(path for path in http.rglob("*") if path.is_file())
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
    for name in ("wheel", "source-archive", "operator-flow", "helper", "out"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    root = args.out.resolve()
    root.mkdir(mode=0o700)
    inspect(root, *(p.resolve(strict=True) for p in (
        args.operator_flow, args.helper, args.wheel, args.source_archive,
    )), args.commit)


if __name__ == "__main__":
    main()
