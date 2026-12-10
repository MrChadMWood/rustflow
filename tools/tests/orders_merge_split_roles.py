"""Run private merge recovery and sensor fixtures in a disposable role namespace."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.tests.provider_upload_ipc_subprocess import check, check_namespace


def stage(root, source, name):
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
            relative = f"fixture-libs/{parts[0].strip()}" if len(parts) == 2 else path.lstrip("/")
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
    target = root / name
    shutil.copyfile(source, target)
    target.chmod(0o555)
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    check(hashlib.sha256(target.read_bytes()).hexdigest() == digest, f"stage mismatch: {source}")
    print(f"{name} sha256={digest}", flush=True)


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
    installed_capture = len(sys.argv) == 6 and sys.argv[3:5] == [
        "--sparse-associated", "--installed-capture",
    ]
    sparse = installed_capture or (
        len(sys.argv) == 4 and sys.argv[3] in ("--sparse", "--sparse-associated")
    )
    check(
        len(sys.argv) == 3 or sparse or runtime or fresh,
        "supply the built local_merge_binding test and installed sidecar "
        "[--sparse | --sparse-associated [--installed-capture FLOW_LOCAL]], "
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
        if installed_capture:
            stage(root, Path(sys.argv[5]), "flow-local")
        if static:
            stage(root, Path(sys.argv[4]), "reconciled-static-publisher")
            catalog = root / "reconciled-static/catalog"
            catalog.parent.mkdir(mode=0o700)
            catalog.mkdir(mode=0o700)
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
        }
        if installed_capture:
            env["RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE"] = "/flow-local"
        if runtime:
            env["RUSTFLOW_TEST_SENSOR_HELD_LOOKUP"] = "/sensor-held-lookup"
        if reconcile:
            env["RUSTFLOW_TEST_SENSOR_RECONCILE"] = "1"
        if static:
            env["RUSTFLOW_TEST_SENSOR_STATIC"] = "1"
        subprocess.run(
            [
                "/fixture", "--ignored", "--exact", test, "--nocapture",
            ],
            env=env,
            preexec_fn=enter,
            close_fds=True,
            timeout=60,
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

    if static:
        check(not os.path.lexists(removed), "native fixture scratch survived cleanup")
        subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
        browser_test = Path(__file__).resolve().parents[2] / "web/catalog/reconciled_sensor_browser_test.py"
        subprocess.run(
            [browser_python, "-B", browser_test, host, "--removed-source", removed],
            timeout=60,
            check=True,
        )


if __name__ == "__main__":
    main()
