"""Run the source-built ordered sensor and stock recovery CLI proof."""

import json
import os
import subprocess
import sys
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from tools.tests.orders_merge_split_roles import sealed_cross_run_members, stage, stage_ui
from tools.tests.provider_upload_ipc_subprocess import check, check_namespace


def main():
    args = sys.argv[1:]
    restore = args[:1] == ["--restore"]
    if restore:
        args = args[1:]
    check(len(args) == 4, "expected [--restore] FIXTURE SIDECAR FLOW_LOCAL FLOW")
    check_namespace()
    check(os.getpid() == 1, "use the private PID namespace launcher in store.md")
    check(
        all(" shared:" not in line.split(" - ", 1)[0]
            for line in Path("/proc/self/mountinfo").read_text().splitlines()),
        "the fixture requires private mount propagation",
    )
    links = json.loads(subprocess.check_output(["ip", "-j", "link", "show"]))
    check([link["ifname"] for link in links] == ["lo"], "expected a loopback-only namespace")
    os.umask(0o022)
    with TemporaryDirectory(prefix="rf-ordered-audit-") as scratch, ExitStack() as mounts:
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
        for source, name in zip(args, ("fixture", "sidecar", "flow-local", "flow"), strict=True):
            stage(root, Path(source), name)
        stage_ui(root, args[2])
        (root / "merge-fixture").write_text("split roles\n")
        catalog = root / "hold-view/catalog"
        catalog.parent.mkdir(mode=0o700)
        catalog.mkdir(mode=0o700)
        for path in (catalog.parent, catalog):
            os.chown(path, 2, 1)  # The same mapped operator owns native and export state.

        def enter():
            os.chroot(root)
            os.chdir("/")
            os.setgroups([])
            os.umask(0o077)

        env = {
            "TMPDIR": "/tmp",
            "LD_LIBRARY_PATH": "/fixture-libs",
            "RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE": "/sidecar",
            "RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE": "/flow-local",
            "RUSTFLOW_TEST_ORDERED_HOLD_AUDIT": "/flow",
            "RUSTFLOW_TEST_CROSS_RUN_CATALOG": "/hold-view/catalog",
            "RFLOW_UI_DIR": "/rflow-ui",
        }
        if restore:
            env["RUSTFLOW_TEST_ORDERED_RESTORE"] = "1"
        subprocess.run(
            ["/fixture", "--ignored", "--exact", "installed_sensor_cross_run_confirmation_and_hold",
             "--nocapture"],
            env=env,
            preexec_fn=enter,
            close_fds=True,
            timeout=60,
            check=True,
        )
        sealed_cross_run_members(catalog)


if __name__ == "__main__":
    main()
