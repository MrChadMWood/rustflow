"""Check the opt-in web UI distribution of an exact cut, offline.

The cut's wheel directory holds the platform's ``rflow`` wheel and the
``rflow-ui`` wheel of the same version. Three modes:

``--core-only``
    Install ``rflow`` alone, run the first tutorial as documented, export its
    store to a catalog and require data files only, the documented message on
    stderr, no ``rflow_ui`` package and a clean ``pip check``.
``--metadata``
    Read both wheels' metadata (one version, one Python range, the ``ui`` and
    ``all`` extras pinning ``rflow-ui`` exactly), install ``rflow[ui]`` and
    ``rflow[all]`` from a wheelhouse holding only these two files, export the
    web app and the single-run reader, then refuse a ``rflow-ui`` of another
    version at install and, when forced, in every catalog export that writes
    browser files while other commands run, and refuse a changed web file in
    the engine.
``--sizes``
    Report both wheels' sizes and installed footprints (scale tier, no budget).
"""

import argparse
import base64
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import zipfile
from email.parser import BytesParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import tutorial_examples  # noqa: E402

PIP = ("-I", "-m", "pip", "--isolated", "--disable-pip-version-check")
UI_FILES = ("catalog/index.html", "catalog/catalog.js", "catalog/source.js", "catalog/catalog.css",
            "app/index.html", "app/app.js", "app/app.css", "app/app-layout.js")
# The browser files an export writes beside its data: the app, or the single-run reader.
SERVED = {"index.html", "app.js", "app.css", "app-layout.js", "catalog.js", "source.js", "catalog.css"}
CHOOSE = ROOT / "docs/get-started/choose-what-to-install.md"
# An old-route materialization whose single-run catalog serves the reader.
MATERIALIZE = ROOT / "tests/fixtures/store/dependent_scalar_materialization.py"
FOUND = "import importlib.util as u; print(u.find_spec('rflow_ui') is not None)"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def ui_wheel(wheel):
    version = wheel.name.split("-")[1]
    ui = wheel.parent / f"rflow_ui-{version}-py3-none-any.whl"
    require(ui.is_file(), f"no rflow-ui wheel of version {version} beside {wheel.name}")
    return ui


def metadata(wheel):
    with zipfile.ZipFile(wheel) as package:
        (path,) = [name for name in package.namelist()
                   if name.count("/") == 1 and name.endswith(".dist-info/METADATA")]
        message = BytesParser().parsebytes(package.read(path))
    return {key: message.get_all(key) or [] for key in set(message.keys())}


def run(argv, env, cwd, code=0):
    result = subprocess.run([str(arg) for arg in argv], env=env, cwd=cwd, capture_output=True,
                            text=True, check=False)
    require(result.returncode == code,
            f"{argv}: expected exit {code}, got {result.returncode}\n"
            f"stdout: {result.stdout}\nstderr: {result.stderr}")
    return result


class Venv:
    def __init__(self, root, name):
        self.root = root
        self.dir = root / name
        self.env = {"PATH": os.pathsep.join((str(self.dir / "bin"), os.defpath)),
                    "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        run([sys.executable, "-I", "-m", "venv", self.dir], self.env, root)
        self.python = self.dir / "bin/python"

    def pip(self, *args, code=0):
        return run([self.python, *PIP, *args], self.env, self.root, code)

    def found(self):
        return run([self.python, "-I", "-c", FOUND], self.env, self.root).stdout.strip() == "True"

    def ui_dir(self):
        return Path(run([self.python, "-I", "-c", "import rflow_ui, os; "
                         "print(os.path.dirname(rflow_ui.__file__))"],
                        self.env, self.root).stdout.strip())

    def catalog(self, verb, operands, code=0):
        """Run ``rflow catalog VERB`` with ``{dest}`` replaced by a fresh empty
        dedicated directory; a refusal must leave it empty. Returns the
        names written, or the refusal's result."""
        destination = self.root / f"catalog-{verb}"
        shutil.rmtree(destination, ignore_errors=True)
        destination.mkdir(mode=0o700)
        argv = [destination if arg == "{dest}" else arg for arg in operands]
        result = run([self.dir / "bin/rflow", "catalog", verb, *argv], self.env, self.root, code)
        written = {path.name for path in destination.iterdir()}
        if code:
            require(not written, f"a refused {verb} wrote {sorted(written)}")
            return result
        return written

    def export(self, work, code=0):
        """Export ``work``'s first-tutorial store into a fresh ``catalog`` directory."""
        catalog = work / "catalog"
        shutil.rmtree(catalog, ignore_errors=True)
        catalog.mkdir(mode=0o700)
        result = run([self.dir / "bin/rflow", "catalog", "export-workspace", catalog,
                      work / "stopped.sqlite"], self.env, work, code)
        return catalog, result


def first_tutorial(venv):
    work = venv.root / "first-workflow"
    work.mkdir()
    tutorial_examples.first_workflow(work, dict(venv.env))
    return work


def core_only(wheel, root):
    venv = Venv(root, "core")
    venv.pip("install", "--no-index", wheel)
    require(not venv.found(), "rflow alone installed rflow_ui")
    work = first_tutorial(venv)
    catalog, result = venv.export(work)
    require(json.loads(result.stdout)["sources"] == 1, f"export summary: {result.stdout}")
    message = result.stderr.strip()
    require(message.startswith("rflow: the web UI is not installed")
            and 'pip install "rflow[ui]"' in message,
            f"core-only export must name rflow[ui]: {result.stderr!r}")
    # The page that explains the choice shows the message verbatim.
    require(message in CHOOSE.read_text(encoding="utf-8"), f"{CHOOSE.name} does not show: {message}")
    written = {path.name for path in catalog.iterdir()}
    require(written and not written & SERVED, f"core-only export wrote browser files: {sorted(written)}")
    tutorial_examples.Export(catalog)
    venv.pip("check")
    print("core-only: rflow alone ran the first tutorial; the export wrote data only")


def check_metadata(wheel, ui):
    core, companion = metadata(wheel), metadata(ui)
    (version,) = core["Version"]
    require(core["Name"] == ["rflow"] and companion["Name"] == ["rflow-ui"], "distribution names")
    require(companion["Version"] == [version], f"versions differ: {wheel.name}, {ui.name}")
    require(core["Requires-Python"] == companion["Requires-Python"] == [">=3.11,<3.15"],
            "Requires-Python differs")
    require(core["Provides-Extra"] == ["ui", "all"], f"extras: {core['Provides-Extra']}")
    require(core["Requires-Dist"] == [f'rflow-ui=={version}; extra == "{extra}"' for extra in ("ui", "all")],
            f"core pins: {core['Requires-Dist']}")
    require(companion["Requires-Dist"] == [f"rflow=={version}"], f"rflow-ui pin: {companion['Requires-Dist']}")
    with zipfile.ZipFile(ui) as package:
        names = set(package.namelist())
        manifest = json.loads(package.read("rflow_ui/manifest.json"))
        require(manifest["version"] == version and set(manifest["files"]) == set(UI_FILES),
                f"manifest: {manifest}")
        for name, entry in manifest["files"].items():
            data = package.read(f"rflow_ui/{name}")
            require(hashlib.sha256(data).hexdigest() == entry["sha256"] and len(data) == entry["bytes"],
                    f"manifest differs from {name}")
        require(not any(name.endswith("entry_points.txt") for name in names), "rflow-ui has entry points")
    return version


def other_version(version):
    """Another valid version: a post-release of the same release, placed
    before any development segment as PEP 440 orders them."""
    base, plus, local = version.partition("+")
    release, dev, number = base.partition(".dev")
    return f"{release}.post1{dev}{number}{plus}{local}"


def record_line(name, data):
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
    return f"{name},sha256={digest},{len(data)}\n"


def mismatched(ui, version, directory):
    """The same rflow-ui with another version, pinning rflow to that version."""
    wrong = other_version(version)
    target = directory / f"rflow_ui-{wrong}-py3-none-any.whl"
    old, new = f"rflow_ui-{version}.dist-info/", f"rflow_ui-{wrong}.dist-info/"
    files = {}
    with zipfile.ZipFile(ui) as package:
        for name in package.namelist():
            data = package.read(name)
            if name == "rflow_ui/manifest.json":
                manifest = json.loads(data)
                manifest["version"] = wrong
                data = json.dumps(manifest, indent=2, sort_keys=True).encode() + b"\n"
            elif name == old + "METADATA":
                data = data.replace(f"Version: {version}\n".encode(), f"Version: {wrong}\n".encode())
                data = data.replace(f"rflow=={version}".encode(), f"rflow=={wrong}".encode())
            if name != old + "RECORD":
                files[name.replace(old, new, 1)] = data
    record = "".join(record_line(name, data) for name, data in files.items()) + f"{new}RECORD,,\n"
    files[new + "RECORD"] = record.encode()
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as package:
        for name, data in files.items():
            package.writestr(name, data)
    target.write_bytes(buffer.getvalue())
    return wrong, target


def metadata_check(wheel, root):
    ui = ui_wheel(wheel)
    version = check_metadata(wheel, ui)
    # Exactly the cut's two files: pip can find nothing else.
    house = root / "wheelhouse"
    house.mkdir()
    for path in (wheel, ui):
        shutil.copyfile(path, house / path.name)
    target = house / wheel.name
    for extra in ("ui", "all"):
        venv = Venv(root, f"venv-{extra}")
        venv.pip("install", "--no-index", "--find-links", house, f"{target}[{extra}]")
        require(venv.found(), f"rflow[{extra}] did not install rflow_ui")
        versions = run([venv.python, "-I", "-c", "from importlib.metadata import version; "
                        "print(version('rflow'), version('rflow-ui'))"], venv.env, root).stdout.split()
        require(versions == [version, version], f"installed versions: {versions}")
        venv.pip("check")
    # rflow[all] serves the web app from the installed, verified files.
    work = first_tutorial(venv)
    catalog, result = venv.export(work)
    require(result.stderr == "", f"rflow[all] export stderr: {result.stderr!r}")
    installed = venv.ui_dir()
    for name in ("index.html", "app.js", "app.css", "app-layout.js"):
        require((catalog / name).read_bytes() == (installed / "app" / name).read_bytes(),
                f"exported {name} differs from rflow_ui")

    # pip refuses a rflow-ui of another version: it pins a core that is not there.
    wrong, other = mismatched(ui, version, root)
    refused = venv.pip("install", "--no-index", "--find-links", house, other, code=1)
    require(f"rflow=={wrong}" in refused.stdout + refused.stderr, f"pip refusal: {refused.stderr}")
    # Every catalog export that writes browser files, each into a fresh
    # dedicated directory. With the matching rflow-ui the ones with a real
    # source here write their browser files.
    exports = catalog_exports(venv, work)
    for verb, (argv, source, served) in exports.items():
        if source:
            written = venv.catalog(verb, argv)
            require(served <= written, f"{verb} did not write its browser files: {sorted(written)}")

    # pip refuses a rflow-ui of another version: it pins a core that is not there.
    wrong, other = mismatched(ui, version, root)
    refused = venv.pip("install", "--no-index", "--find-links", house, other, code=1)
    require(f"rflow=={wrong}" in refused.stdout + refused.stderr, f"pip refusal: {refused.stderr}")
    # Forced past pip, every catalog export refuses it at run time, naming
    # both versions and writing nothing; commands that use no browser files
    # run as usual.
    venv.pip("install", "--no-index", "--no-deps", "--force-reinstall", other)
    for verb, (argv, _, _) in exports.items():
        result = venv.catalog(verb, argv, code=2)
        require(f"rflow-ui {wrong} does not match rflow {version}" in result.stderr
                and f'pip install "rflow[ui]=={version}"' in result.stderr,
                f"{verb} mismatch: {result.stderr!r}")
    run([venv.dir / "bin/rflow", "inspect", "--db", work / "stopped.sqlite"], venv.env, work)
    run([venv.dir / "bin/rflow", "runs", "list", "--db", work / "stopped.sqlite"], venv.env, work)

    # The matching version again, with one changed web file: the engine
    # refuses it before writing, on each export path that verifies the files.
    venv.pip("install", "--no-index", "--find-links", house, "--force-reinstall", f"{target}[all]")
    for verb, (argv, source, served) in exports.items():
        if source:
            require(served <= venv.catalog(verb, argv), f"{verb} after reinstall")
    app = venv.ui_dir() / "app/app.js"
    app.write_bytes(app.read_bytes() + b"\n")
    for verb, (argv, source, _) in exports.items():
        if source or verb == "publish-managed":
            result = venv.catalog(verb, argv, code=2)
            require("UI_FILES_INVALID" in result.stdout + result.stderr,
                    f"{verb} tampered: {result.stderr!r}")
    run([venv.dir / "bin/rflow", "inspect", "--db", work / "stopped.sqlite"], venv.env, work)
    print(f"metadata: rflow and rflow-ui {version} resolve offline from the cut's two wheels; "
          f"a mismatched rflow-ui is refused by {len(exports)} catalog exports and a changed "
          "web file by the engine")


def catalog_exports(venv, work):
    """Each ``rflow catalog`` command that writes browser files: its operands
    after the destination placeholder, whether this journey has a real source
    for it, and the browser files a successful export writes."""
    old = work / "old-route"
    old.mkdir(mode=0o700)
    (old / "cas").mkdir(mode=0o700)
    (old / "tasks.py").write_text(MATERIALIZE.read_text(encoding="utf-8"), encoding="utf-8")
    run([venv.dir / "bin/rflow", "materialize", old / "tasks.py", "--db", old / "native.sqlite",
         "--artifact-root", old / "cas"], venv.env, old)
    # Owner-private placeholder inputs for the exports whose sources need a
    # PostgreSQL reader, a capture cut or an enrolled history scope.
    placeholder = work / "placeholder.json"
    placeholder.write_text("{}\n", encoding="utf-8")
    placeholder.chmod(0o600)
    engine = work / "stopped.sqlite"
    app = {"index.html", "app.js", "app.css", "app-layout.js"}
    reader = {"index.html", "catalog.js", "source.js", "catalog.css"}
    return {
        "export-workspace": (["{dest}", engine], True, app),
        "export-engine": (["{dest}", "--db", engine], True, app),
        "export-sqlite": ([old / "native.sqlite", "{dest}", "local-materialization-v1"], True, reader),
        "export-workspace-postgres": (["{dest}", placeholder], False, app),
        "export-postgres": ([placeholder, "{dest}"], False, reader),
        "export-capture": ([engine, "{dest}", "run", "--pins", placeholder], False, reader),
        "publish-managed": ([placeholder, placeholder], False, reader),
    }


def tree_bytes(path):
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def sizes(wheel, root):
    ui = ui_wheel(wheel)
    venv = Venv(root, "venv")
    venv.pip("install", "--no-index", "--find-links", wheel.parent, f"{wheel}[all]")
    core = Path(run([venv.python, "-I", "-c", "import rflow, os; print(os.path.dirname(rflow.__file__))"],
                    venv.env, root).stdout.strip())
    report = {
        "rflow_wheel_bytes": wheel.stat().st_size,
        "rflow_ui_wheel_bytes": ui.stat().st_size,
        "rflow_installed_bytes": tree_bytes(core),
        "rflow_ui_installed_bytes": tree_bytes(venv.ui_dir()),
    }
    print(json.dumps(report, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("wheel", type=Path, help="the cut's rflow wheel, beside its rflow-ui wheel")
    mode = parser.add_mutually_exclusive_group(required=True)
    for flag in ("--core-only", "--metadata", "--sizes"):
        mode.add_argument(flag, action="store_true")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    check = core_only if args.core_only else metadata_check if args.metadata else sizes
    try:
        with tempfile.TemporaryDirectory(prefix="rf-ui-distribution-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            check(wheel, root)
    except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"ui distribution check failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
