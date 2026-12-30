"""Run private merge recovery and sensor fixtures in a disposable role namespace."""

import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.tests.provider_upload_ipc_subprocess import check, check_namespace


def sealed_cross_run_members(catalog, *, managed_generation=None, predecessor_detail=None, retained=False):
    # Select only the sealed run and checked asset pages, manifests and matching frontend. Never copy
    # the publisher's tree wholesale, its lock, or any native input.
    check(__debug__, "the detached fixture requires enabled Python assertions")
    frontend = {"index.html", "catalog.js", "source.js", "catalog.css"}
    source = Path(__file__).resolve().parents[2] / "web/catalog"

    def read(name, links=1):
        path = catalog / name
        check(path.resolve(strict=True) == path, f"noncanonical catalog member: {name}")
        meta = path.lstat()
        check(stat.S_ISREG(meta.st_mode) and meta.st_nlink == links, f"unsafe catalog member: {name}")
        check(meta.st_size <= 4 * 1024 * 1024, f"oversized catalog member: {name}")
        return path.read_bytes()

    pointer = f"generations/{managed_generation}/root.json" if retained else "catalog-v1.json"
    active = catalog / pointer
    check(active.resolve(strict=True) == active, "noncanonical active catalog")
    active_links = active.lstat().st_nlink
    check(active_links in (1, 2), "unexpected active root links")
    raw = read(pointer, active_links)
    root = json.loads(raw)
    gen = root["generation"]
    check(gen == managed_generation if managed_generation else re.fullmatch(r"native-[0-9a-f]{32}", gen),
          "unexpected catalog generation")
    sealed = f"generations/{gen}/root.json"
    check(read(sealed, active_links) == raw, "seal differs from active root")
    if not retained:
        check((catalog / sealed).samefile(active) == (active_links == 2), "unexpected seal link")
    check(root["indexes"]["observed"] == [], "unexpected observation index")
    files = {"catalog-v1.json": raw, sealed: raw}

    def page(reference, kind, root, collection="run"):
        gen = root["generation"]
        digest = reference["sha256"]
        check(re.fullmatch(r"[0-9a-f]{64}", digest), "invalid member digest")
        name = f"generations/{gen}/pages/{digest}.json"
        check(reference["path"] == name, "invalid member path")
        data = read(name)
        check(
            len(data) == reference["size"] and hashlib.sha256(data).hexdigest() == digest,
            "member differs from seal",
        )
        value = json.loads(data)
        check(
            (value["generation"], value["format"], value["kind"], value["type"])
            == (gen, root["format"], collection, kind),
            "member identity differs from seal",
        )
        files[name] = data
        return value["data"]

    def run_detail(root):
        [index] = root["indexes"]["run"]
        [row] = page(index["ref"], "index", root)
        detail = page(row["detail"], "detail", root)
        check(index["first"] == index["last"] == row["id"] == detail["id"], "unexpected run")
        return detail

    detail = run_detail(root)
    if bound := detail.get("capture_window", {}).get("bound_check"):
        [index] = root["indexes"]["asset"]
        [row] = page(index["ref"], "index", root, "asset")
        asset = page(row["detail"], "detail", root, "asset")
        [partition] = asset["partitions"]
        check(index["first"] == index["last"] == row["id"] == asset["id"], "unexpected checked asset")
        check(partition["version"] == bound["subject"]["materialization_id"],
              "asset page changed the checked version")
    else:
        check(root["indexes"]["asset"] == [], "unexpected asset index")
    if managed_generation:
        [reference] = root["archives"]
        digest = reference["sha256"]
        check(re.fullmatch(r"[0-9a-f]{64}", digest), "invalid manifest digest")
        name = f"generations/{gen}/manifests/{digest}.json"
        check(reference["path"] == name, "invalid manifest path")
        data = read(name)
        check(len(data) == reference["size"] and hashlib.sha256(data).hexdigest() == digest,
              "manifest differs from seal")
        confirmation = detail["consumption_evidence"]["retained_confirmation"]["commit"]
        check(json.loads(data)["member_ids"] == [confirmation], "crossed manifest members")
        files[name] = data
    else:
        check(not root["archives"], "unexpected manifests")
    for name in frontend:
        files[name] = read(name)
        check(files[name] == (source / name).read_bytes(), f"frontend mismatch: {name}")
    check(read(".rustflow-history.lock") == b"", "unexpected publication lock")
    dirs = {"generations", f"generations/{gen}", f"generations/{gen}/pages"}
    if predecessor_detail:
        [previous] = {path.name for path in (catalog / "generations").iterdir()} - {gen}
        check(re.fullmatch(r"native-[0-9a-f]{32}", previous), "invalid predecessor generation")
        previous_dir = f"generations/{previous}"
        path = f"{previous_dir}/root.json"
        files[path] = read(path)
        predecessor = json.loads(files[path])
        check(predecessor["generation"] == previous and not predecessor["archives"],
              "invalid predecessor root")
        check(predecessor["indexes"]["asset"] == predecessor["indexes"]["observed"] == [],
              "unexpected predecessor indexes")
        old = run_detail(predecessor)
        old_point, new_point = (
            (item.get("capture_window", {}) if predecessor_detail == "capture_recency" else item)
            for item in (old, detail)
        )
        check(old["id"] == detail["id"] and predecessor_detail not in old_point
              and predecessor_detail in new_point, "unexpected old or new delivery detail")
        dirs.update((previous_dir, f"{previous_dir}/pages"))
    if not managed_generation:
        check(
            {path.relative_to(catalog).as_posix() for path in catalog.rglob("*")}
            == files.keys() | dirs | {".rustflow-history.lock"},
            "unexpected files in publication",
        )
    return files


def stage_dependencies(root, source, *, absolute_libraries=False):
    check(source.is_absolute() and source.is_file(), f"expected absolute local ELF: {source}")
    # These are the trusted, locally built test and sidecar, not supplied task
    # artifacts. Stage just their loader and shared libraries, not the host tree.
    linked = subprocess.check_output(
        ["ldd", str(source)], text=True, env={"PATH": os.defpath, "LC_ALL": "C"}
    )
    for line in linked.splitlines():
        check("not found" not in line, f"{source}: {line}")
        parts = line.split("=>")
        path = parts[-1].strip().split()[0]
        if path.startswith("/"):
            # The ELF interpreter needs its absolute path. DT_NEEDED
            # libraries may have come from the host's ld.so cache, which
            # is intentionally absent from the isolated root.
            relative = (
                f"fixture-libs/{parts[0].strip()}"
                if len(parts) == 2 and not absolute_libraries else path.lstrip("/")
            )
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                check(
                    target.read_bytes() == Path(path).read_bytes(),
                    f"conflicting ELF dependency: {path}",
                )
            else:
                shutil.copyfile(path, target)
                target.chmod(0o555)


def stage(root, source, name):
    stage_dependencies(root, source)
    target = root / name
    shutil.copyfile(source, target)
    target.chmod(0o555)
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    check(hashlib.sha256(target.read_bytes()).hexdigest() == digest, f"stage mismatch: {source}")
    print(f"{name} sha256={digest}", flush=True)


def installed_ui(engine):
    """The ``rflow_ui`` package installed next to the wheel-installed engine."""
    ui = Path(engine).resolve(strict=True).parents[2] / "rflow_ui"
    check((ui / "manifest.json").is_file(), "expected rflow[all]: no rflow_ui next to the engine")
    return ui


def stage_ui(root, engine):
    """Stage the installed web UI files read-only as /rflow-ui for a direct engine."""
    shutil.copytree(installed_ui(engine), root / "rflow-ui",
                    ignore=shutil.ignore_patterns("__pycache__"))
    for path in sorted((root / "rflow-ui").rglob("*"), reverse=True):
        path.chmod(0o555 if path.is_dir() else 0o444)
    (root / "rflow-ui").chmod(0o555)


def stage_daily_python(root, python, engine):
    check(python.is_absolute() and python.is_file(), "expected the installed venv Python")
    executable, stdlib, version = json.loads(subprocess.check_output(
        [python, "-I", "-S", "-c",
         "import json, sys, sysconfig; "
         "print(json.dumps([sys._base_executable, sysconfig.get_path('stdlib'), "
         "f'python{sys.version_info.major}.{sys.version_info.minor}']))"],
        text=True,
    ))
    executable, stdlib = Path(executable), Path(stdlib)
    check(executable.is_absolute() and stdlib.is_absolute(), "expected absolute Python paths")
    # The headless runner never imports Tk. Some compatible Python builds
    # ship the optional extension without its system GUI libraries.
    extensions = sorted(
        binary for binary in (stdlib / "lib-dynload").glob("*.so")
        if not binary.name.startswith("_tkinter.")
    )
    for binary in [executable, *extensions]:
        stage_dependencies(root, binary, absolute_libraries=True)
    installed = root / executable.relative_to("/")
    installed.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(executable, installed)
    installed.chmod(0o555)
    shutil.copytree(stdlib, root / stdlib.relative_to("/"),
                    ignore=shutil.ignore_patterns("site-packages", "__pycache__", "_tkinter.*.so"))
    venv = root / "daily-venv"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin/python").symlink_to(executable)
    (venv / "pyvenv.cfg").write_text(
        f"home = {executable.parent}\ninclude-system-site-packages = false\n"
    )
    sdk = venv / "lib" / version / "site-packages/rflow"
    (sdk / "_bin").mkdir(parents=True)
    package = engine.parent.parent
    check((package / "_local_cli.py").is_file(), "expected engine in the installed SDK")
    for module in package.glob("*.py"):
        shutil.copyfile(module, sdk / module.name)
    (sdk / "_bin/flow-local").symlink_to("/flow-local")
    # The console finds rflow-ui by module name and compares both versions.
    site = sdk.parent
    shutil.copytree(installed_ui(engine), site / "rflow_ui", ignore=shutil.ignore_patterns("__pycache__"))
    for name in ("rflow", "rflow_ui"):
        (info,) = package.parent.glob(f"{name}-*.dist-info")
        shutil.copytree(info, site / info.name)


def main():
    with ExitStack() as detached:
        run(detached)


def run(detached):
    static = len(sys.argv) == 6 and sys.argv[2] == "--sensor-timer-reconcile-static"
    timer = static or (len(sys.argv) == 4 and sys.argv[2] == "--sensor-timer-reconcile")
    reconcile = timer or (len(sys.argv) == 4 and sys.argv[2] == "--sensor-reconcile")
    fresh = reconcile or (len(sys.argv) == 4 and sys.argv[2] == "--sensor-fresh-writer")
    checked = len(sys.argv) == 5 and sys.argv[2] == "--sensor-pass-runtime"
    runtime = checked or (len(sys.argv) == 5 and sys.argv[2] == "--sensor-runtime")
    registered_landing = len(sys.argv) == 7 and sys.argv[6] == "--registered-landing"
    installed_capture = (len(sys.argv) == 6 or registered_landing) and sys.argv[3:5] == [
        "--sparse-associated", "--installed-capture",
    ]
    pass_catalog = len(sys.argv) == 6 and sys.argv[3] == "--exact-pass-static"
    managed_capture = len(sys.argv) == 6 and sys.argv[3] == "--checked-ordered-archive-static"
    recency = len(sys.argv) == 6 and sys.argv[3] == "--capture-recency-static"
    checked_catalog = managed_capture or (len(sys.argv) == 6 and sys.argv[3] == "--checked-ordered-static")
    cross_run_sensor = recency or checked_catalog or (len(sys.argv) == 6 and sys.argv[3] == "--cross-run-sensor-static")
    cross_run_static = pass_catalog or cross_run_sensor or (len(sys.argv) == 6 and sys.argv[3] == "--cross-run-static")
    cross_run = cross_run_static or (len(sys.argv) == 5 and sys.argv[3] == "--cross-run-hold")
    sensor_race = len(sys.argv) == 6 and sys.argv[3] == "--ordered-sensor-race"
    checked_ordered = len(sys.argv) == 5 and sys.argv[3] == "--checked-ordered-sensor"
    held_static = len(sys.argv) == 6 and sys.argv[3] == "--two-ordered-held-passive-static"
    ordinary_capture = len(sys.argv) == 6 and sys.argv[3] == "--ordinary-capture-consumers-static"
    independent = held_static or (
        len(sys.argv) == 6 and sys.argv[3] == "--two-ordered-consumers-static"
    ) or ordinary_capture
    held_passive = held_static or (
        len(sys.argv) == 5 and sys.argv[3] == "--two-ordered-held-passive"
    )
    correction_static = len(sys.argv) == 6 and sys.argv[3] in (
        "--two-ordered-pass-correction-static", "--two-ordered-fail-correction-static",
    )
    correction = correction_static or (len(sys.argv) == 5 and sys.argv[3] in (
        "--two-ordered-pass-correction", "--two-ordered-fail-correction",
    ))
    two_pass = correction or (len(sys.argv) == 5 and sys.argv[3] == "--two-ordered-pass-sensors")
    two_consumers = two_pass or held_passive or independent or (
        len(sys.argv) == 5 and sys.argv[3] == "--two-ordered-consumers"
    )
    detached_catalog = cross_run_static or independent or correction_static
    exact_pass = pass_catalog or (len(sys.argv) == 5 and sys.argv[3] == "--exact-pass-sensor")
    ordered_sensor = (
        sensor_race or checked_ordered or exact_pass or two_consumers
        or (len(sys.argv) == 5 and sys.argv[3] == "--ordered-sensor")
    )
    sparse = installed_capture or cross_run or ordered_sensor or (
        len(sys.argv) == 4 and sys.argv[3] in ("--sparse", "--sparse-associated")
    )
    check(
        len(sys.argv) == 3 or sparse or runtime or fresh,
        "supply the built local_merge_binding test and installed sidecar "
        "[--sparse | --sparse-associated [--installed-capture FLOW_LOCAL [--registered-landing]] "
        "| [--ordered-sensor | --checked-ordered-sensor | --exact-pass-sensor] FLOW_LOCAL "
        "| --two-ordered-consumers FLOW (or FLOW_LOCAL for the direct-daily control) "
        "| --two-ordered-held-passive FLOW (or FLOW_LOCAL for the direct-daily control) "
        "| --two-ordered-pass-sensors FLOW (or FLOW_LOCAL for the direct-daily control) "
        "| [--two-ordered-pass-correction | --two-ordered-fail-correction] FLOW "
        "| [--two-ordered-pass-correction-static | --two-ordered-fail-correction-static] FLOW FRESH_OUTPUT_DIR "
        "| --two-ordered-consumers-static FLOW FRESH_OUTPUT_DIR "
        "| --ordinary-capture-consumers-static FLOW FRESH_OUTPUT_DIR "
        "| --two-ordered-held-passive-static FLOW FRESH_OUTPUT_DIR "
        "| --ordered-sensor-race FLOW_LOCAL PYTHON "
        "| --cross-run-hold FLOW_LOCAL "
        "| [--cross-run-static | --cross-run-sensor-static | --checked-ordered-static "
        "| --checked-ordered-archive-static] FLOW_LOCAL FRESH_OUTPUT_DIR "
        "| --capture-recency-static FLOW FRESH_OUTPUT_DIR "
        "| --exact-pass-static FLOW FRESH_OUTPUT_DIR], "
        "or the built flow_store unit test and --sensor-association "
        "or [--sensor-runtime | --sensor-pass-runtime] SIDECAR HELD_LOOKUP, "
        "or the built flow_store unit test and "
        "[--sensor-fresh-writer | --sensor-reconcile | --sensor-timer-reconcile] FRESH_WRITER "
        "or --sensor-timer-reconcile-static FRESH_WRITER PUBLISHER BROWSER_PYTHON",
    )
    association = runtime or fresh or sys.argv[2] == "--sensor-association"
    check(not (association and sparse), "sensor association and sparse are separate modes")
    check_namespace()
    check(os.getpid() == 1, "launch with private PID and mount namespaces; see store.md")
    if static:
        check(__debug__, "the detached fixture requires enabled Python assertions")
        browser_python = Path(sys.argv[5])
        check(
            browser_python.is_absolute() and browser_python.is_file(),
            "expected absolute browser Python",
        )
    if detached_catalog:
        host = Path(sys.argv[5])
        check(
            host.is_absolute() and host.parent.resolve(strict=True) == host.parent
            and not os.path.lexists(host),
            "expected a fresh absolute detached output path below a canonical directory",
        )
    if static or detached_catalog:
        links = json.loads(subprocess.check_output(["ip", "-j", "link", "show"]))
        check(
            [link["ifname"] for link in links] == ["lo"],
            "expected a loopback-only network namespace",
        )
    check(
        not any(
            " shared:" in line.split(" - ", 1)[0]
            for line in Path("/proc/self/mountinfo").read_text().splitlines()
        ),
        "the fixture requires private mount propagation",
    )
    for kind in ("uid", "gid"):
        print(f"{kind}_map:\n" + Path(f"/proc/self/{kind}_map").read_text(), end="", flush=True)
    # The outer random mountpoint stays private; the staged child roles need
    # traversal in the isolated tree regardless of the caller's umask.
    os.umask(0o022)
    with TemporaryDirectory(prefix="rf-merge-split-") as scratch, ExitStack() as mounts:
        # Keep the 0700 outer directory. The chroot sees the traversable
        # child directory as /, with no unmapped host ancestors. Use the
        # backing filesystem so the CAS still enforces its normal FS gate.
        root = Path(scratch).resolve() / "root"
        root.mkdir()
        for name in ("tmp", "dev", "proc"):
            (root / name).mkdir()

        def mount(target, *args):
            subprocess.run(["mount", *args, target], check=True)
            mounts.callback(subprocess.run, ["umount", "--lazy", target], check=True)

        mount(root / "proc", "-t", "proc", "-o", "nosuid,nodev,noexec", "proc")
        for name in ("null", "urandom"):
            device = root / "dev" / name
            device.touch()
            mount(device, "--bind", f"/dev/{name}")
        stage(root, Path(sys.argv[1]), "fixture")
        if fresh:
            stage(root, Path(sys.argv[3]), "sensor-fresh-writer")
        elif runtime:
            stage(root, Path(sys.argv[3]), "sidecar")
            stage(root, Path(sys.argv[4]), "sensor-held-lookup")
        elif not association:
            stage(root, Path(sys.argv[2]), "sidecar")
        public_flow = (pass_catalog or two_consumers or recency) and Path(sys.argv[4]).name == "rflow"
        check(not (independent or recency or correction_static) or public_flow,
              "the fixture requires the installed flow console")
        if public_flow:
            flow = Path(sys.argv[4])
            check(flow.is_absolute() and flow.is_file(), "expected the installed flow console")
            python = flow.with_name("python")
            engine = Path(subprocess.check_output(
                [python, "-I", "-B", "-c", "from rflow.local import _NATIVE; print(_NATIVE)"],
                text=True,
            ).strip())
            stage(root, engine, "flow-local")
            stage_ui(root, engine)
            stage_daily_python(root, python, engine)
            shutil.copyfile(flow, root / "installed-flow")
            (root / "installed-flow").chmod(0o444)
            digest = hashlib.sha256(flow.read_bytes()).hexdigest()
            check(hashlib.sha256((root / "installed-flow").read_bytes()).hexdigest() == digest,
                  "installed flow console stage mismatch")
            print(f"installed-flow sha256={digest}", flush=True)
        elif installed_capture or cross_run or ordered_sensor:
            engine = Path(sys.argv[4] if cross_run or ordered_sensor else sys.argv[5])
            stage(root, engine, "flow-local")
            stage_ui(root, engine)
        if sensor_race:
            stage_daily_python(root, Path(sys.argv[5]), Path(sys.argv[4]))
        if static:
            stage(root, Path(sys.argv[4]), "reconciled-static-publisher")
            catalog = root / "reconciled-static/catalog"
            catalog.parent.mkdir(mode=0o700)
            catalog.mkdir(mode=0o700)
        if detached_catalog:
            catalog = root / "cross-run/catalog"
            catalog.parent.mkdir(mode=0o700)
            catalog.mkdir(mode=0o700)
            for path in (catalog.parent, catalog):
                os.chown(path, 2, 1)  # Same mapped operator as the capture workspace.
        (root / "merge-fixture").write_text(
            "sensor fresh writer\n"
            if fresh
            else ("sensor association\n" if association else "split roles\n")
        )
        if timer:
            test = (
                "native_task::trigger::catalog::scheduled_batch::tests::sensor_handoff::"
                "fresh_format77_timer_capture_reconciles_original_checked_load"
            )
        elif fresh:
            test = (
                "native_task::trigger::journey::selected::pinned_load::"
                "sensor_pinned_load_recovers_fresh_original_zero_row_receipt"
            )
        elif association:
            test = (
                "native_task::trigger::journey::selected::pinned_load::"
                + (
                    "sensor_pinned_load_checks_original_pass_held_lookup"
                    if checked
                    else "sensor_pinned_load_checks_owner_role_association"
                )
            )
        elif sensor_race:
            test = "installed_ordered_sensor_and_daily_root_races"
        elif checked_ordered:
            test = "installed_checked_capture_and_ordered_sensor_restore"
        elif two_consumers:
            test = "installed_sparse_capture_delivers_to_two_ordered_consumers"
        elif exact_pass:
            test = "installed_ordered_sensor_requires_the_owner_exact_pass"
        elif ordered_sensor:
            test = "installed_scheduled_capture_wakes_ordered_sensor"
        elif cross_run_sensor:
            test = "installed_sensor_cross_run_confirmation_and_hold"
        elif cross_run:
            test = "installed_scheduled_cross_run_confirmation_and_hold"
        elif installed_capture:
            test = "installed_capture_feeds_exact_ordered_owner_pair"
        elif sparse and sys.argv[3] == "--sparse-associated":
            test = "sparse_same_target_exact_owner_association"
        elif sparse:
            test = "sparse_same_target_successor_requires_destination_authority"
        else:
            test = "distinct_uid_reader_recovers_the_original_hold"

        def enter():
            os.chroot(root)
            os.chdir("/")
            os.setgroups([])
            os.umask(0o077)

        env = {
            "TMPDIR": "/tmp",
            "RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE": "/sidecar",
            "LD_LIBRARY_PATH": "/fixture-libs",
            # Wall-clock incidental: these fixtures prove commit, race and
            # delivery shapes, not the static declaration check's deployment
            # bound, which a loaded host can otherwise spend (the installed
            # journeys' local_preview.WALL_CLOCK_ENV).
            "RUSTFLOW_STATIC_CHECK_MS": "300000",
        }
        if (root / "rflow-ui").is_dir():
            env["RFLOW_UI_DIR"] = "/rflow-ui"
        if installed_capture or cross_run or ordered_sensor:
            env["RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE"] = "/flow-local"
        if installed_capture and registered_landing:
            env["RUSTFLOW_TEST_REGISTERED_LANDING"] = "1"
        if checked_ordered or checked_catalog:
            env["RUSTFLOW_TEST_CHECKED_ORDERED"] = "1"
        if managed_capture:
            env["RUSTFLOW_TEST_MANAGED_CAPTURE_CATALOG"] = "1"
        if sensor_race:
            env["RUSTFLOW_TEST_DAILY_PYTHON"] = "/daily-venv/bin/python"
        if runtime:
            env["RUSTFLOW_TEST_SENSOR_HELD_LOOKUP"] = "/sensor-held-lookup"
        if reconcile:
            env["RUSTFLOW_TEST_SENSOR_RECONCILE"] = "1"
        if static:
            env["RUSTFLOW_TEST_SENSOR_STATIC"] = "1"
        if cross_run_static:
            name = "RUSTFLOW_TEST_ORDERED_PASS_CATALOG" if pass_catalog else "RUSTFLOW_TEST_CROSS_RUN_CATALOG"
            env[name] = "/cross-run/catalog"
        if independent:
            env["RUSTFLOW_TEST_INDEPENDENT_DELIVERY_CATALOG"] = "/cross-run/catalog"
        if public_flow and (pass_catalog or correction_static):
            env["RUSTFLOW_TEST_ORDERED_PASS_CONSOLE"] = "/installed-flow"
        if public_flow and two_consumers:
            env["RUSTFLOW_TEST_CAPTURE_BACKFILL_CONSOLE"] = "/installed-flow"
        if ordinary_capture:
            env["RUSTFLOW_TEST_ORDINARY_CAPTURE"] = "1"
        if held_passive:
            env["RUSTFLOW_TEST_TWO_ORDERED_HELD_PASSIVE"] = "1"
        if two_pass:
            env["RUSTFLOW_TEST_TWO_ORDERED_PASS_SENSORS"] = "1"
        if correction:
            env["RUSTFLOW_TEST_ORDERED_CORRECTION"] = (
                "PASS" if sys.argv[3].startswith("--two-ordered-pass-correction") else "FAIL"
            )
        if correction_static:
            env["RUSTFLOW_TEST_ORDERED_CORRECTION_CATALOG"] = "/cross-run/catalog"
        if recency:
            env["RUSTFLOW_TEST_CAPTURE_RECENCY_CONSOLE"] = "/installed-flow"
        subprocess.run(
            [
                "/fixture", "--ignored", "--exact", test, "--nocapture",
            ],
            env=env,
            preexec_fn=enter,
            close_fds=True,
            check=True,
        )
        if static:
            from web.catalog.reconciled_sensor_browser_test import verify

            # No native path is transferred. Check the finished seal and
            # copy only verified static members once all test children exit.
            check(
                {p.name for p in (root / "proc").iterdir() if p.name.isdecimal()} == {"1"},
                "native process survived the fixture",
            )
            _, _, _, files = verify(catalog)
            host = Path(
                detached.enter_context(TemporaryDirectory(prefix="rf-reconciled-static-"))
            ).resolve()
            for name in sorted(files):
                out = host / "catalog" / name
                out.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(catalog / name, out)
            removed = root.parent
        if detached_catalog:
            check(
                {p.name for p in (root / "proc").iterdir() if p.name.isdecimal()} == {"1"},
                "native process survived the cross-run fixture",
            )
            check(not list((root / "tmp").iterdir()), "native cross-run workspace survived cleanup")
            generation = ("ordered-pass-first-rechecked" if correction_static else
                          "ordered-pass" if pass_catalog else "checked-successor" if managed_capture else None)
            predecessor = (
                "independent_delivery" if independent and not held_static
                else "capture_recency" if recency else None
            )
            files = sealed_cross_run_members(catalog, managed_generation=generation, predecessor_detail=predecessor)
            if correction_static:
                retained = ["ordered-pass-a-first", "ordered-pass-b-first"]
                if env["RUSTFLOW_TEST_ORDERED_CORRECTION"] == "PASS":
                    retained.extend(("ordered-pass-a-correction", "ordered-pass-b-correction"))
                views = {name: sealed_cross_run_members(catalog, managed_generation=name, retained=True)
                         for name in retained}
                views[generation] = files
                files = {f"{name}/catalog/{path}": data
                         for name, view in views.items() for path, data in view.items()}
            removed = root.parent

    if static:
        check(not os.path.lexists(removed), "native fixture scratch survived cleanup")
        subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
        browser_test = Path(__file__).resolve().parents[2] / "web/catalog/reconciled_sensor_browser_test.py"
        subprocess.run(
            [browser_python, "-B", browser_test, host, "--removed-source", removed],
            check=True,
        )
    if detached_catalog:
        check(not os.path.lexists(removed), "native fixture scratch survived cleanup")
        host.mkdir(mode=0o700)
        for name, data in files.items():
            path = host / name if correction_static else host / "catalog" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as file:
                file.write(data)
        print(f"Detached catalog: {host if correction_static else host / 'catalog'}", flush=True)


if __name__ == "__main__":
    main()
