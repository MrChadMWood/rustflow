"""Local input checks for the existing installed shared worker fixture; no services."""

import hashlib
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

from tools.build_local_preview import PYTHON_MODULES


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def fixed_path(env, key):
    path = Path(env[key])
    require(path.is_absolute() and path == path.resolve(strict=True), f"{key}: use a resolved absolute path")
    return path


def check_artifact(env, key, root, *, executable=False):
    path = fixed_path(env, key)
    require(path.is_relative_to(root) and path.is_file(), f"{key}: outside successor inputs")
    st = path.stat()
    require(st.st_uid == os.getuid() and not st.st_mode & 0o022 and st.st_nlink == 1,
            f"{key}: require owner-controlled, unaliased input")
    if executable:
        require(os.access(path, os.X_OK), f"{key}: not executable")
    actual = digest(path)
    require(actual == env[key + "_SHA256"], f"{key}: byte identity mismatch")
    return path, actual


def check_wheel(path, repo, commit, tree):
    def read(archive, name, cap):
        info = archive.getinfo(name)
        require(info.file_size <= cap and archive.namelist().count(name) == 1, "invalid SDK member")
        return archive.read(info)

    with zipfile.ZipFile(path) as archive:
        [provenance] = [name for name in archive.namelist() if name.endswith(".dist-info/local-preview-source.json")]
        data = json.loads(read(archive, provenance, 256 * 1024))
        require((data["commit"], data["tree"], data["cargo_lock_sha256"]) ==
                (commit, tree, digest(repo / "Cargo.lock")), "SDK provenance differs from successor source")
        tag = f"cp{sys.version_info.major}{sys.version_info.minor}-none-linux_{platform.machine()}"
        require(data["wheel_tag"] == tag and path.name.endswith(f"-{tag}.whl"), "SDK interpreter/platform tag mismatch")
        for name in PYTHON_MODULES:
            require(read(archive, f"flow_sdk/{name}", 512 * 1024) == (repo / "python/flow_sdk" / name).read_bytes(),
                    f"SDK module differs from source: {name}")


def preflight(repo, test_binary, env=os.environ):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=repo, text=True, timeout=5).strip()

    commit = env["RF_M201_SOURCE"]
    require(re.fullmatch(r"[0-9a-f]{40}", commit) is not None and git("rev-parse", "HEAD") == commit,
            "verification source differs from requested successor")
    require(not git("status", "--porcelain=v1", "--untracked-files=all"), "successor source is not clean")
    root = fixed_path(env, "RF_M201_RUN_ROOT")
    require(root.parent == Path("/tmp/opencode") and root.name.startswith("m201-provisioning-successor.")
            and root.stat().st_uid == os.getuid() and stat.S_IMODE(root.stat().st_mode) == 0o755,
            "use a fresh searchable successor-only root")
    for key, subdir in (("TMPDIR", "fixture"), ("CARGO_TARGET_DIR", "target")):
        path = fixed_path(env, key)
        require(path == root / subdir and path.is_dir() and path.stat().st_uid == os.getuid()
                and not path.stat().st_mode & 0o022,
                f"{key}: not the successor run directory")
    require((root / "fixture").stat().st_mode & 0o001, "mapped fixture roles need searchable scratch")
    require(not any((root / "fixture").iterdir()), "fixture scratch must start empty")
    require(Path(test_binary).resolve(strict=True).is_relative_to(root / "target"),
            "test runner was not built under the successor target")
    observed = {"source": commit, "tree": git("rev-parse", "HEAD^{tree}"), "test_binary_sha256": digest(Path(test_binary))}
    for key, name in (("RF_M201_INSTALLED_WORKER", "flow-shared-worker"),
                      ("RF_M201_INSTALLED_OWNER", "flow-publication-owner")):
        path, value = check_artifact(env, key, root, executable=True)
        require(path == root / "install/bin" / name, f"{key}: not the successor installed entry")
        observed[name] = value
    wheel, observed["sdk_sha256"] = check_artifact(env, "RF_M201_INSTALLED_SDK", root)
    check_wheel(wheel, repo, commit, observed["tree"])
    require(fixed_path(env, "NATIVE_PROVIDER_FIXTURE_PYTHON") == Path(sys.executable).resolve(),
            "fixture interpreter differs from requested interpreter")
    deps = fixed_path(env, "NATIVE_PROVIDER_FIXTURE_DEPS")
    require(deps.is_relative_to(root / "inputs") and (deps / "botocore/__init__.py").is_file(),
            "copy provisioned Botocore packages into successor inputs")
    require(not any(env.get(key) for key in ("PYTHONPATH", "PYTHONHOME", "PYTHONOPTIMIZE", "DOCKER_HOST", "DOCKER_CONTEXT")),
            "remove ambient Python and Docker endpoint configuration")
    for command in ("docker", "openssl", "socat", "ssh", "sshd", "ssh-keygen", "unshare", "mount", "ip", "ldd"):
        require(shutil.which(command) is not None, f"missing offline fixture tool: {command}")
    return observed
