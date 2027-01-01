"""Packaging controls only; the tiny fixture has no RustFlow execution logic."""

import base64
import csv
import hashlib
import io
import json
import os
import runpy
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

from tools import build_local_preview as preview

SOURCE = Path(__file__).resolve().parents[2]
PROJECT = SOURCE / "packaging/local-preview"
PROTECTED_CLIENT = SOURCE / "python/rflow/_protected_recovery.py"
INBOX_CLIENT = SOURCE / "python/rflow/_inbox_resolution.py"
FIXTURE_SQLITE = {"sqlite_compile_options": ["FIXTURE"], "sqlite_provenance_options": ["COMPILER=fixture"]}
FIXTURE_TOOLS = {"zig": "fixture zig", "cargo_zigbuild": "fixture cargo-zigbuild", "objcopy": "fixture-objcopy"}


# The web UI sources the builder packages into the rflow-ui companion.
UI_FIXTURE = {path: f"/* fixture {name} */\n" for name, path in preview.UI_FILES.items()} | {
    path: f"fixture notice {name}\n" for name, path in preview.UI_NOTICES.items()}


def fixture_identity(binary, arch):
    return {"arch": arch, "fixture": True}


def fixture_debug(binary, debug, name=preview.NATIVE_DEBUG):
    return {"file": name, "sha256": hashlib.sha256(debug).hexdigest(), "fixture": True}


def objcopy(args, **kwargs):
    """Stand in for the ``llvm-objcopy`` steps: drop DWARF, split the debug file, strip the engine."""
    if args[:2] == ["fixture-objcopy", "--strip-debug"]:
        shutil.copyfile(args[2], args[3])
        shutil.copymode(args[2], args[3])
        return subprocess.CompletedProcess(args, 0)
    if args[:2] == ["fixture-objcopy", "--only-keep-debug"]:
        Path(args[3]).write_bytes(b"symbols of " + Path(args[2]).read_bytes())
        return subprocess.CompletedProcess(args, 0)
    assert args[:2] == ["fixture-objcopy", "--strip-all"] and args[2].startswith("--add-gnu-debuglink="), args
    assert Path(args[2].partition("=")[2]).is_file(), args
    shutil.copyfile(args[3], args[4])
    shutil.copymode(args[3], args[4])
    return subprocess.CompletedProcess(args, 0)


def elf(machine=62, interpreter="/lib64/ld-linux-x86-64.so.2", needed=("libc.so.6",),
        versions=(("libc.so.6", "GLIBC_2.17", 0),), symbols=(("write", 0, 2),)):
    """A minimal ELF64 LE executable carrying only what native_identity reads.

    ``versions`` is (library, version name, vna_flags); ``symbols`` is
    (name, binding, version index) for undefined dynamic symbols, where the
    index counts from 2 in ``versions`` order.
    """
    import struct

    strings = bytearray(b"\0")

    def name(text):
        offset = len(strings)
        strings.extend(text.encode() + b"\0")
        return offset

    dynamic = b"".join(struct.pack("<qQ", 1, name(lib)) for lib in needed) + struct.pack("<qQ", 0, 0)
    libraries = list(dict.fromkeys(lib for lib, _, _ in versions))
    verneed = bytearray()
    index = 2
    for position, library in enumerate(libraries):
        entries = [(version, flags) for lib, version, flags in versions if lib == library]
        following = 0 if position == len(libraries) - 1 else 16 + 16 * len(entries)
        verneed += struct.pack("<HHIII", 1, len(entries), name(library), 16, following)
        for number, (version, flags) in enumerate(entries):
            last = number == len(entries) - 1
            verneed += struct.pack("<IHHII", 0, flags, index, name(version), 0 if last else 16)
            index += 1
    dynsym = bytes(24) + b"".join(struct.pack("<IBBHQQ", name(sym), bind << 4 | 2, 0, 0, 0, 0)
                                  for sym, bind, _ in symbols)
    versym = struct.pack("<H", 0) + b"".join(struct.pack("<H", version) for _, _, version in symbols)
    interp = interpreter.encode() + b"\0"
    shstr = b"\0.dynstr\0.dynamic\0.dynsym\0.gnu.version\0.gnu.version_r\0.shstrtab\0"
    blobs = [interp, bytes(strings), dynamic, dynsym, versym, bytes(verneed), shstr]
    offsets, cursor = [], 64 + 56
    for blob in blobs:
        offsets.append(cursor)
        cursor += len(blob)
    shoff = cursor
    # null, .dynstr(1), .dynamic(2), .dynsym(3), .gnu.version(4), .gnu.version_r(5), .shstrtab(6)
    kinds = ((3, 0, 0), (6, 1, 0), (11, 1, 0), (0x6FFFFFFF, 3, 0), (0x6FFFFFFE, 1, len(libraries)), (3, 0, 0))
    sections = bytes(64) + b"".join(
        struct.pack("<IIQQQQIIQQ", 0, kind, 0, 0, offsets[number + 1], len(blobs[number + 1]), link, info, 1, 0)
        for number, (kind, link, info) in enumerate(kinds))
    header = (b"\x7fELF\x02\x01\x01" + bytes(9) + struct.pack("<HHIQQQIHHHHHH", 3, machine, 1, 0, 64,
              shoff, 0, 64, 56, 1, 64, 7, 6))
    program = struct.pack("<IIQQQQQQ", 3, 4, offsets[0], 0, 0, len(interp), len(interp), 1)
    return header + program + b"".join(blobs) + sections


def option_table(options, machine=62, neighbours=(), relr=False):
    """An ELF64 LE file holding a SQLite-style compile-option pointer table.

    ``options`` become consecutive load-relative pointer slots; ``neighbours``
    are further string pointers placed right after the table, as a linker may.
    """
    import struct

    rodata, addresses = bytearray(b"\0"), []
    for text in (*options, *neighbours):
        addresses.append(0x1000 + len(rodata))
        rodata.extend(text.encode() + b"\0")
    relative = {62: 8, 183: 1027}[machine]
    rela = b"".join(struct.pack("<QQq", 0x8000 + 8 * index, relative, address)
                    for index, address in enumerate(addresses))
    blobs = [bytes(rodata), rela]
    offsets, cursor = [], 64
    for blob in blobs:
        offsets.append(cursor)
        cursor += len(blob)
    headers = [(0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
               (0, 1, 2, 0x1000, offsets[0], len(blobs[0]), 0, 0, 1, 0),
               (0, 4, 2, 0, offsets[1], len(blobs[1]), 0, 0, 8, 24)]
    if relr:
        headers.append((0, 19, 2, 0, offsets[1], 0, 0, 0, 8, 8))
    sections = b"".join(struct.pack("<IIQQQQIIQQ", *header) for header in headers)
    header = (b"\x7fELF\x02\x01\x01" + bytes(9) + struct.pack("<HHIQQQIHHHHHH", 3, machine, 1, 0, 0,
              cursor, 0, 64, 56, 0, 64, len(headers), 0))
    return header + b"".join(blobs) + sections


class LocalPreviewPackage(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_dirty_checkout_refuses_before_build(self):
        repo = self.root / "repo"
        repo.mkdir()
        preview.git(repo, "init", "-q")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "source cut")
        (repo / "untracked.py").touch()
        with mock.patch.object(preview, "platform_policy", return_value=("tag", "version", "libc")):
            with self.assertRaisesRegex(ValueError, "source checkout must be clean"):
                preview.build(repo, self.root / "out", offline=True, jobs=1)
        self.assertFalse((self.root / "out").exists())

    def test_binary_rejects_scripts_and_wrong_architecture(self):
        binary = self.root / "flow-local"
        binary.write_bytes(b"#!/bin/sh\nexit 0\n")
        binary.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "Linux x86_64 ELF"):
            preview.checked_binary(binary)
        data = bytearray(64)
        data[:7] = b"\x7fELF\x02\x01\x01"
        data[16:20] = b"\x02\x00\xb7\x00"  # ET_EXEC/EM_AARCH64
        binary.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "Linux x86_64 ELF"):
            preview.checked_binary(binary)
        self.assertEqual(preview.checked_binary(binary, "aarch64"), bytes(data))
        data[18] = 62  # EM_X86_64
        binary.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "Linux aarch64 ELF"):
            preview.checked_binary(binary, "aarch64")

    def test_one_interpreter_independent_tag_per_platform(self):
        self.assertEqual(preview.platform_tag("x86_64"), "manylinux_2_28_x86_64")
        self.assertEqual(preview.platform_tag("aarch64"), "manylinux_2_28_aarch64")
        for arch in preview.PLATFORMS:
            self.assertEqual(preview.wheel_tag(arch), f"py3-none-{preview.platform_tag(arch)}")
        self.assertEqual(preview.REQUIRES_PYTHON, ">=3.11,<3.15")
        self.assertEqual(preview.DIST, "rflow")
        self.assertEqual(preview.zig_target("aarch64"), "aarch64-unknown-linux-gnu.2.28")
        with mock.patch.object(preview, "GLIBC_FLOOR", (2, 34)):
            self.assertEqual(preview.platform_tag("aarch64"), "manylinux_2_34_aarch64")
        with self.assertRaisesRegex(ValueError, "unsupported wheel platform riscv64"):
            preview.build(self.root, self.root / "out", offline=True, jobs=1, arch="riscv64")

    def test_packaged_sqlite_options_match_the_contract_and_the_compiler_is_provenance(self):
        contract = json.loads((SOURCE / preview.SQLITE_CONTRACT).read_text())
        pinned = contract["sqlite_compile_options"]

        def table(compiler, options=pinned, **kwargs):
            return option_table(sorted([*options, *compiler]), **kwargs)

        # The developer build (gcc) and the zig wheel build (clang) on either
        # architecture both report the pinned functional options.
        for compiler in ("COMPILER=gcc-15.3.0", "COMPILER=clang-22.1.8"):
            for machine in (62, 183):
                self.assertEqual(preview.native_sqlite_build(table([compiler], machine=machine), contract),
                                 {"sqlite_compile_options": pinned, "sqlite_provenance_options": [compiler]})
        # A linker may place another string table next to it; it is not read.
        self.assertEqual(preview.native_sqlite_build(
            table(["COMPILER=clang-22.1.8"], neighbours=("RESTRICT", "ABORT")), contract)["sqlite_compile_options"],
            pinned)
        refusals = {
            "added": table(["COMPILER=clang-22.1.8"], [*pinned, "ENABLE_JSON1"]),
            "changed": table(["COMPILER=clang-22.1.8"],
                             ["THREADSAFE=2" if option == "THREADSAFE=1" else option for option in pinned]),
            "missing": table(["COMPILER=clang-22.1.8"], [o for o in pinned if o != "ENABLE_STAT4"]),
            "no compiler": table([]),
            "empty compiler": table(["COMPILER="]),
            "packed relocations": table(["COMPILER=clang-22.1.8"], relr=True),
        }
        for case, binary in refusals.items():
            with self.subTest(case), self.assertRaisesRegex(ValueError, "not the pinned build"):
                preview.native_sqlite_build(binary, contract)
        # Two compile-option tables, so two compiler records.
        twice = option_table(sorted([*pinned, "COMPILER=clang-22.1.8"]) + sorted([*pinned, "COMPILER=gcc-15.3.0"]))
        with self.assertRaisesRegex(ValueError, "not the pinned build"):
            preview.native_sqlite_build(twice, contract)

    def test_native_identity_matches_the_platform_tag(self):
        identity = preview.native_identity(elf(), "x86_64")
        self.assertEqual(identity, {
            "arch": "x86_64", "elf_machine": 62, "interpreter": "/lib64/ld-linux-x86-64.so.2",
            "needed": ["libc.so.6"], "glibc_max": "2.17", "platform_tag": "manylinux_2_28_x86_64",
        })
        arm = dict(machine=183, interpreter="/lib/ld-linux-aarch64.so.1")
        self.assertEqual(preview.native_identity(elf(**arm), "aarch64")["platform_tag"], "manylinux_2_28_aarch64")
        # The highest needed version sets the floor.
        two = (("libc.so.6", "GLIBC_2.17", 0), ("libc.so.6", "GLIBC_2.28", 0))
        self.assertEqual(preview.native_identity(elf(versions=two), "x86_64")["glibc_max"], "2.28")
        refusals = {
            "ELF machine 183, expected 62": (elf(**arm), "x86_64"),
            "dynamic loader": (elf(interpreter="/lib/ld-linux-aarch64.so.1"), "x86_64"),
            r"links non-glibc libraries \['libgcc_s.so.1'\]": (elf(needed=("libc.so.6", "libgcc_s.so.1")), "x86_64"),
            "needs version GCC_3.0 of libgcc_s.so.1": (
                elf(versions=(("libc.so.6", "GLIBC_2.17", 0), ("libgcc_s.so.1", "GCC_3.0", 0))), "x86_64"),
            "requires glibc .2, 34., above": (
                elf(versions=(("libc.so.6", "GLIBC_2.17", 0), ("libc.so.6", "GLIBC_2.34", 0))), "x86_64"),
            # The loader refuses a missing version even if only weak symbols
            # use it (the host-linked 2.39 pidfd_spawnp case).
            "requires glibc .2, 39., above": (
                elf(versions=(("libc.so.6", "GLIBC_2.17", 0), ("libc.so.6", "GLIBC_2.39", 0)),
                    symbols=(("write", 0, 2), ("pidfd_spawnp", 2, 3))), "x86_64"),
            "strong symbol write is not versioned by glibc": (elf(symbols=(("write", 1, 1),)), "x86_64"),
            "not an ELF64": (b"#!/bin/sh\n" + bytes(64), "x86_64"),
        }
        for reason, (binary, arch) in refusals.items():
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                preview.native_identity(binary, arch)
        # Only a version entry the linker marked weak may exceed the floor.
        weak = (("libc.so.6", "GLIBC_2.17", 0), ("libc.so.6", "GLIBC_2.39", 2))
        self.assertEqual(preview.native_identity(
            elf(versions=weak, symbols=(("write", 0, 2), ("pidfd_spawnp", 2, 3))), "x86_64")["glibc_max"], "2.17")

    def test_pep517_refuses_unsupported_modes_and_settings(self):
        hooks = runpy.run_path(str(PROJECT / "preview_backend.py"))
        with self.assertRaisesRegex(NotImplementedError, "wheel-only"):
            hooks["build_sdist"](str(self.root))
        self.assertNotIn("build_editable", hooks)
        self.assertNotIn("prepare_metadata_for_build_wheel", hooks)
        with self.assertRaisesRegex(ValueError, "precomputed metadata"):
            hooks["build_wheel"](str(self.root), metadata_directory=str(self.root))
        for settings in (None, {"unexpected": "option"}, {"preview-out-dir": "relative"},
                         {"preview-out-dir": str(self.root), "deferral72": "true"},
                         {"preview-out-dir": ["/one", "/two"]}):
            with self.subTest(settings=settings), self.assertRaisesRegex(ValueError, "preview-out-dir"):
                hooks["build_wheel"](str(self.root), settings)

    def test_pep517_rejects_copied_or_uncommitted_adapter(self):
        repo = self.root / "repo"
        project = repo / "packaging/local-preview"
        shutil.copytree(PROJECT, project)
        hooks = runpy.run_path(str(project / "preview_backend.py"))
        settings = {"preview-out-dir": str(self.root / "retained")}
        with self.assertRaisesRegex(ValueError, "complete committed RustFlow Git checkout"):
            hooks["build_wheel"](str(self.root), settings)
        preview.git(repo, "init", "-q")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "source cut")
        with self.assertRaisesRegex(ValueError, "complete committed RustFlow Git checkout"):
            hooks["build_wheel"](str(self.root), settings)
        self.assertFalse((self.root / "retained").exists())

    def test_registry_license_inventory_requires_locked_crate_bytes(self):
        repo = self.root / "source"
        for name in preview.REPO_NOTICES:
            notice = repo / name
            notice.parent.mkdir(parents=True, exist_ok=True)
            notice.write_text("fixture repository notice")
        name = "test-crate-1.2.3"
        home = self.root / "cargo-home"
        manifest = home / "registry/src/index" / name / "Cargo.toml"
        manifest.parent.mkdir(parents=True)
        manifest.write_text('[package]\nname = "test-crate"\nversion = "1.2.3"\nlicense = "MIT"\n')
        archive = home / "registry/cache/index" / f"{name}.crate"
        archive.parent.mkdir(parents=True)
        with tarfile.open(archive, "w:gz") as tar:
            for path, body in {"Cargo.toml": manifest.read_bytes(), "LICENSE-MIT": b"fixture MIT"}.items():
                entry = tarfile.TarInfo(f"{name}/{path}")
                entry.size = len(body)
                tar.addfile(entry, io.BytesIO(body))
        checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
        (repo / "Cargo.lock").write_text(f'[[package]]\nname = "test-crate"\nversion = "1.2.3"\n'
                                         f'source = "{preview.REGISTRY}"\nchecksum = "{checksum}"\n')
        notices, inventory = preview.native_notices(repo, home, {manifest})
        path = f"crates/{name}/LICENSE-MIT"
        self.assertEqual(notices[path], b"fixture MIT")
        self.assertEqual(inventory[0]["notices"], [path])
        self.assertEqual(inventory[0]["sha256"], checksum)
        archive.write_bytes(b"not the locked crate")
        with self.assertRaisesRegex(ValueError, "Cargo.lock checksum mismatch"):
            preview.native_notices(repo, home, {manifest})

    def test_stock_payload_imports_only_protected_recovery_and_uses_literal_cli(self):
        payload = preview.preview_payload(SOURCE, b"not an executable")
        self.assertEqual(payload["rflow/_protected_recovery.py"], PROTECTED_CLIENT.read_bytes())
        self.assertEqual(payload["rflow/_inbox_resolution.py"], INBOX_CLIENT.read_bytes())
        self.assertNotIn("rflow/client.py", payload)
        self.assertNotIn("rflow/authoring.py", payload)
        for name, data in payload.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        # The console script lives in its own bin directory, as in a venv, beside the package.
        (self.root / "bin").mkdir()
        script = self.root / "bin/rflow"
        explicit = self.root / "other flow"
        fixture = f"#!{sys.executable}\n" + '''\
import json
import sys
mode, action, db, *rest = sys.argv[1:]
assert mode == "recovery" and db.endswith("protected db.sqlite") and rest.pop() == "--json"
assert action in ("hold", "exclusion-release", "release-without-repeat", "repeat-once")
if action == "repeat-once":
    assert rest == ["ns", "inc", "run", "rev", "task", "attempt", "7", "new-run", "rev", "task",
                    "actor", "reason", "possible_overlap_and_duplicate_effects"]
    unknown = sys.argv[0].endswith("other flow")
    code = "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY" if unknown else "DELIBERATE_REPEAT_DENIED"
    status, rc, data = ("UNCERTAIN", 6, None) if unknown else ("INVALID", 2, None)
    error = {"code": code}
elif action == "release-without-repeat":
    assert rest == ["ns", "inc", "run", "rev", "task", "attempt", "7", "actor", "reason"]
    unknown = sys.argv[0].endswith("other flow")
    code = "EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY" if unknown else "EXCLUSION_RELEASE_DENIED"
    status, rc, data = ("UNCERTAIN", 6, None) if unknown else ("INVALID", 2, None)
    error = {"code": code}
else:
    assert rest == ["run", "rev", "task"]
    status, rc, error = "OK", 0, None
    data = {"invocation": dict(zip(("run", "revision", "task"), rest)), "found": False, "record": None}
print(json.dumps({"schema_version": 1, "operation": "recovery",
                  "operation_status": status, "error": error, "data": data}))
sys.exit(rc)
'''
        for executable in (script, explicit):
            executable.write_text(fixture)
            executable.chmod(0o700)
        check = '''\
import importlib.util
from pathlib import Path
import sys
sys.path.insert(0, sys.argv[1])
import rflow
# Every export loads on first use, to its defining module's own object.
assert "rflow._inbox_resolution" not in sys.modules
assert "rflow._protected_recovery" not in sys.modules
assert set(rflow.__all__) <= set(dir(rflow))
for name in rflow.__all__:
    module = importlib.import_module("rflow." + rflow._EXPORTS[name])
    assert getattr(rflow, name) is getattr(module, name), name
from rflow import (ExclusionReleaseUnknown, NativeCommandError, RepeatOnceUnknown,
                      exclusion_release_history, inspect_recovery_hold, release_without_repeat,
                      repeat_once)
assert Path(rflow.__file__).is_relative_to(sys.argv[1])
assert set(rflow.__all__) == {
    "ExclusionReleaseUnknown", "NativeCommandError", "PostgresRecoverySocket",
    "exclusion_release_history", "inspect_recovery_hold", "release_without_repeat",
    "DispatchSealUnknown", "InboxHoldSelector", "ReconciliationUnknown",
    "dispatch_seal_history", "inbox_reconciliation_history", "reconcile_inbox",
    "seal_non_start", "RepeatOnceUnknown", "repeat_once", "repeat_once_history",
    "OnceReconcileUnknown", "once_reconciliation_history", "reconcile_once",
}
assert importlib.util.find_spec("rflow.client") is None
assert not hasattr(rflow, "record_once_recovery")
db = Path(sys.argv[1]) / "protected db.sqlite"
identity = {"run": "run", "revision": "rev", "task": "task"}
assert inspect_recovery_hold(db, **identity) is None
assert exclusion_release_history(db, **identity, native_executable=sys.argv[2]) is None
selection = dict(identity, namespace="ns", incarnation="inc", attempt="attempt",
                 hold_generation=7, actor="actor", reason="reason")
try:
    release_without_repeat(db, **selection)
except NativeCommandError as error:
    assert type(error) is NativeCommandError and str(error) == "EXCLUSION_RELEASE_DENIED"
else:
    raise AssertionError("native denial not surfaced")
try:
    release_without_repeat(db, **selection, native_executable=sys.argv[2])
except ExclusionReleaseUnknown as error:
    assert isinstance(error, NativeCommandError)
    assert str(error) == "EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY"
else:
    raise AssertionError("unknown result not surfaced")
repeat = dict(selection, replacement_run="new-run", replacement_revision="rev",
              replacement_task="task", risk="possible_overlap_and_duplicate_effects")
try:
    repeat_once(db, **repeat)
except NativeCommandError as error:
    assert type(error) is NativeCommandError and str(error) == "DELIBERATE_REPEAT_DENIED"
else:
    raise AssertionError("native repeat denial not surfaced")
try:
    repeat_once(db, **repeat, native_executable=sys.argv[2])
except RepeatOnceUnknown as error:
    assert str(error) == "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY"
else:
    raise AssertionError("unknown repeat result not surfaced")
for bad in ({"risk": "accepted"}, {"replacement_run": "run"}):
    try:
        repeat_once(db, **dict(repeat, **bad))
    except ValueError as error:
        assert str(error) == "INVALID_ARGUMENTS"
    else:
        raise AssertionError(f"invalid repeat accepted: {bad}")
'''
        subprocess.run([sys.executable, "-IB", "-c", check, str(self.root), str(explicit)],
                       cwd=self.root, env=dict(os.environ, PATH=str(self.root / "bin")), check=True)

    def test_clean_fixture_builds_and_pip_installs_narrow_wheel(self):
        try:
            tag, _, _ = preview.platform_policy()
        except (OSError, ValueError) as error:
            self.skipTest(str(error))

        repo = self.root / "source"
        repo.mkdir()
        fixture = {
            "Cargo.toml": ('[workspace]\nmembers = ["crates/flow-cli"]\nresolver = "3"\n'
                           '[profile.dist]\ninherits = "release"\nstrip = "none"\n'),
            "crates/flow-cli/Cargo.toml": '[package]\nname = "flow-cli"\nversion = "0.0.0"\nedition = "2024"\n',
            "crates/flow-cli/src/bin/flow-local.rs": 'fn main() { println!("fixture native"); }\n',
            "python/rflow/__init__.py": "from .client import protected\n",
            preview.PREVIEW_INIT: (SOURCE / preview.PREVIEW_INIT).read_text(),
            "python/rflow/client.py": "protected = True\n",
            "python/rflow/local.py": "fixture = 'installed'\n",
            "python/rflow/local_config.py": "fixture = 'config'\n",
            "python/rflow/_project.py": "fixture = 'project'\n",
            "python/rflow/_local_worker.py": "fixture = 'worker'\n",
            "python/rflow/_local_deferral_worker.py": "fixture = 'checkpoint worker'\n",
            "python/rflow/_local_repair.py": "fixture = 'repair'\n",
            "python/rflow/_local_object.py": "fixture = 'object'\n",
            "python/rflow/_local_keyed.py": "fixture = 'keyed leaf'\n",
            "python/rflow/_local_deployment.py": "fixture = 'shared deployments'\n",
            "python/rflow/_local_engine_rerun.py": "fixture = 'linked engine runs'\n",
            "python/rflow/_task_changes.py": "fixture = 'task changes'\n",
            "python/rflow/_engine_worker.py": "fixture = 'engine worker'\n",
            "python/rflow/_values.py": "fixture = 'task values'\n",
            "python/rflow/observations.py": "fixture = 'observations'\n",
            "python/rflow/schedule_timer.py": "fixture = 'schedule timer'\n",
            "python/rflow/capture.py": "fixture = 'ordinary capture declaration'\n",
            "python/rflow/_protected_recovery.py": PROTECTED_CLIENT.read_text(),
            "python/rflow/_inbox_resolution.py": INBOX_CLIENT.read_text(),
            "python/rflow/_dependency.py": "fixture = 'dependency markers'\n",
            "python/rflow/_structure.py": "fixture = 'asset structure'\n",
            "python/rflow/_partitions.py": "fixture = 'partition domains'\n",
            "python/rflow/_order.py": "fixture = 'ordered tasks'\n",
            "python/rflow/_ui.py": "fixture = 'web ui lookup'\n",
            "python/rflow/py.typed": "",
            "python/rflow/_local_cli.py": (
                "import subprocess\nfrom pathlib import Path\n"
                "def main():\n    return subprocess.call([Path(__file__).parent / '_bin/flow-local'])\n"
            ),
            ".gitignore": "/ignored.py\n__pycache__/\n",
            **UI_FIXTURE,
        }
        for name, body in [*fixture.items(), *((name, "fixture license\n") for name in preview.REPO_NOTICES)]:
            path = repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
        project = repo / "packaging/local-preview"
        project.mkdir(parents=True, exist_ok=True)
        for name in ("pyproject.toml", "preview_backend.py"):
            shutil.copyfile(PROJECT / name, project / name)
        builder = repo / "tools/build_local_preview.py"
        builder.parent.mkdir()
        shutil.copyfile(Path(preview.__file__).resolve(), builder)
        env = {
            k: v for k, v in os.environ.items()
            if not k.startswith(("CARGO_", "RUST")) or k == "RUSTUP_HOME"
        }
        # The fixture has no registry inputs and must not read or write the user's Cargo cache.
        env["CARGO_HOME"] = str(self.root / "empty-cargo-home")
        subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=repo, env=env, check=True)
        (repo / "ignored.py").touch()
        preview.git(repo, "init", "-q")
        preview.git(repo, "add", ".")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "-qm", "synthetic source")
        out = self.root / "out"
        wheelhouse = self.root / "wheelhouse"
        hooks = runpy.run_path(str(project / "preview_backend.py"))
        for destination, retained in ((repo, out), (self.root, repo)):
            with self.assertRaisesRegex(ValueError, "outside the source checkout"):
                hooks["build_wheel"](str(destination), {"preview-out-dir": str(retained)})
        run_dir = self.root / "unrelated"
        run_dir.mkdir()
        clean_env = {k: v for k, v in env.items() if not k.startswith(("PYTHON", "PIP_"))}

        def run(*args):
            return subprocess.check_output(args, cwd=run_dir, env=clean_env, text=True)

        run(Path(sys.executable).resolve(), "-m", "venv", "env")
        python = run_dir / "env/bin/python"
        command = (python, "-m", "pip", "--isolated", "wheel", "--no-index", "--no-deps",
                   "--no-build-isolation", "--no-cache-dir", f"--config-settings=preview-out-dir={out}",
                   "--wheel-dir", wheelhouse, project)
        dirty = repo / "untracked.py"
        dirty.touch()
        refused = subprocess.run(command, cwd=run_dir, env=clean_env, capture_output=True, text=True)
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("source checkout must be clean", refused.stderr)
        self.assertFalse(out.exists())
        dirty.unlink()
        run(*command)
        wheel, = wheelhouse.iterdir()
        self.assertEqual(wheel.read_bytes(), (out / wheel.name).read_bytes())
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(ValueError, "output already exists"):
                preview.build(repo, out, offline=True, jobs=1)

        with zipfile.ZipFile(wheel) as package:
            info = next(name.rpartition("/")[0] for name in package.namelist() if name.endswith("/WHEEL"))
            self.assertEqual({name for name in package.namelist() if not name.startswith(f"{info}/")}, {
                "rflow/__init__.py", preview.NATIVE, *(f"rflow/{name}" for name in preview.PYTHON_MODULES),
            })
            self.assertIn(f"Tag: {tag}\n".encode(), package.read(f"{info}/WHEEL"))
            self.assertEqual(package.read(f"{info}/licenses/LICENSE"), b"fixture license\n")
            metadata = package.read(f"{info}/METADATA")
            self.assertIn(b"\nName: rflow\n", metadata)
            self.assertIn(b"\nRequires-Python: >=3.11,<3.15\n", metadata)
            self.assertEqual(package.read(f"{info}/entry_points.txt"),
                             b"[console_scripts]\nrflow = rflow._local_cli:main\n")
            source = json.loads(package.read(f"{info}/local-preview-source.json"))
            self.assertEqual(source["commit"], preview.git(repo, "rev-parse", "HEAD"))
            self.assertEqual(source["tree"], preview.git(repo, "rev-parse", "HEAD^{tree}"))
            self.assertEqual(source["wheel_tag"], tag)
            self.assertEqual(source["cargo_lock_sha256"], hashlib.sha256((repo / "Cargo.lock").read_bytes()).hexdigest())
            self.assertEqual(source["native_sha256"], hashlib.sha256(package.read(preview.NATIVE)).hexdigest())
            # A real link and split: the shipped engine is fully stripped and the
            # debug file next to the wheel holds its symbols under one build ID.
            native, debug = package.read(preview.NATIVE), (out / preview.NATIVE_DEBUG).read_bytes()
            self.assertEqual(source["native_debug"], preview.native_debug(native, debug))
            self.assertEqual(source["native_debug"]["sha256"], hashlib.sha256(debug).hexdigest())
            self.assertRegex(source["native_debug"]["build_id"], "^[0-9a-f]{40}$")
            self.assertNotIn("native_unstripped_sha256", source)
            self.assertEqual(source["profile"], "dist")
            self.assertNotIn(b"rustflow-local-build-", debug)  # no build-host paths
            # The build ID is a SHA-1 of the file with the ID zeroed: stamping
            # depends only on the content, so it is idempotent.
            stamped = self.root / "stamped"
            stamped.write_bytes(debug)
            first = preview.stamp_build_id(stamped)
            self.assertEqual(preview.elf_build_id(preview.elf_sections(stamped.read_bytes())), first)
            self.assertEqual(preview.stamp_build_id(stamped), first)
            with self.assertRaisesRegex(ValueError, "unreadable ELF|no GNU build ID"):
                (self.root / "no-id").write_bytes(b"\x7fELF" + bytes(60))
                preview.stamp_build_id(self.root / "no-id")
            for shipped, symbols, reason in ((native, debug + b"\0", "CRC-32"), (native, native, "CRC-32"),
                                             (debug, debug, "not fully stripped")):
                with self.assertRaisesRegex(ValueError, reason):
                    preview.native_debug(shipped, symbols)
            # A real cargo-zigbuild link: the static platform check holds for its bytes.
            identity = preview.native_identity(package.read(preview.NATIVE), "x86_64")
            self.assertEqual(source["native_platform"], identity)
            self.assertLessEqual(tuple(map(int, identity["glibc_max"].split("."))), preview.GLIBC_FLOOR)
            self.assertEqual(source["glibc_floor"], "2.28")
            # The fixture links no store, so it carries no SQLite contract.
            self.assertIsNone(source["native_sqlite"])
            record = list(csv.reader(io.StringIO(package.read(f"{info}/RECORD").decode())))
            self.assertEqual({name for name, _, _ in record}, set(package.namelist()))
            self.assertEqual(record[-1], [f"{info}/RECORD", "", ""])
            for name, checksum, size in record[:-1]:
                data = package.read(name)
                expected = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
                self.assertEqual((checksum, size), (f"sha256={expected}", str(len(data))))
        source_archive = out / source["source_archive"]
        self.assertEqual(source["source_archive_sha256"], hashlib.sha256(source_archive.read_bytes()).hexdigest())
        with tarfile.open(source_archive) as archive:
            self.assertNotIn("ignored.py", archive.getnames())
            self.assertIn("python/rflow/client.py", archive.getnames())  # source, not the wheel

        run(python, "-m", "pip", "--isolated", "install", "--no-index", "--no-deps", wheel)
        native = Path(run(python, "-c", "from rflow import local; from pathlib import Path; "
                          "print(Path(local.__file__).parent / '_bin/flow-local')").strip())
        self.assertTrue(native.is_relative_to(run_dir / "env"))
        self.assertTrue(native.stat().st_mode & stat.S_IXUSR)
        self.assertEqual(run(run_dir / "env/bin/rflow").strip(), "fixture native")
        self.assertEqual(run(python, "-I", "-c", "from rflow import schedule_timer; "
                             "print(schedule_timer.fixture)").strip(), "schedule timer")
        # The core alone has no UI; rflow[all] adds exactly the cut's companion, offline.
        installed = "import importlib.util as u; print(u.find_spec('rflow_ui') is not None)"
        self.assertEqual(run(python, "-I", "-c", installed).strip(), "False")
        ui = out / preview.ui_wheel_name(wheel.name.split("-")[1])
        self.check_ui_pair(out / wheel.name, ui)
        run(python, "-m", "pip", "--isolated", "install", "--no-index", "--find-links", out, f"{wheel}[all]")
        self.assertEqual(run(python, "-I", "-c", installed).strip(), "True")
        run(python, "-m", "pip", "--isolated", "check")

    def test_explicit_cli_selection_and_offline_requirement(self):
        out = self.root / "output"
        for extra in ([], ["--semantic-yield"], ["--release"]):
            with mock.patch.object(sys, "argv", ["builder", "--out-dir", str(out), "--offline", *extra]), \
                    mock.patch.object(preview, "build_host", return_value="x86_64"), \
                    mock.patch.object(preview, "build", return_value=out / "fixture.whl") as build, \
                    mock.patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(preview.main(), 0)
                self.assertEqual(build.call_args.kwargs,
                                  {"offline": True, "jobs": None, "arch": "x86_64",
                                   "semantic_yield": "--semantic-yield" in extra,
                                   "release": "--release" in extra})
        with mock.patch.object(sys, "argv", ["builder", "--out-dir", str(out), "--deferral72"]), \
                mock.patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(SystemExit):
            preview.main()
        for offline, jobs in ((False, 1), (True, None), (True, 2)):
            with self.assertRaisesRegex(ValueError, "--semantic-yield requires --offline --jobs 1"):
                preview.build(self.root, out, offline=offline, jobs=jobs, semantic_yield=True)
        with self.assertRaisesRegex(ValueError, "cannot include private preview features"):
            preview.build(self.root, out, offline=True, jobs=1, semantic_yield=True, release=True)
        self.assertFalse(out.exists())

    def test_stock_wheel_packages_checkpoint_worker_and_one_native_engine(self):
        repo = self.root / "source"
        normal = (
            "local.py", "local_config.py", "_local_cli.py", "_project.py", "_local_worker.py",
            "_local_repair.py", "_local_object.py", "_local_keyed.py", "_local_deferral_worker.py",
            "_local_deployment.py", "_local_engine_rerun.py", "_task_changes.py",
            "_engine_worker.py", "_values.py", "observations.py",
            "schedule_timer.py", "capture.py", "_protected_recovery.py", "_inbox_resolution.py",
            "_dependency.py", "_structure.py", "_partitions.py", "_order.py", "_ui.py", "py.typed",
        )
        native = "rflow/_bin/flow-local"
        manifest = '[package]\nname = "flow-cli"\nversion = "0.0.1-alpha.1"\n'
        lock = '[[package]]\nname = "flow-cli"\nversion = "0.0.1-alpha.1"\n'
        for name, data in {
            **{f"python/rflow/{name}": f"# fixture {name}\n" for name in (*normal, "client.py")},
            preview.PREVIEW_INIT: (SOURCE / preview.PREVIEW_INIT).read_text(),
            "python/rflow/_protected_recovery.py": PROTECTED_CLIENT.read_text(),
            "python/rflow/_inbox_resolution.py": INBOX_CLIENT.read_text(),
            **{name: "fixture license\n" for name in preview.REPO_NOTICES},
            "Cargo.lock": lock, "crates/flow-cli/Cargo.toml": manifest, **UI_FIXTURE,
        }.items():
            path = repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(data)
        preview.git(repo, "init", "-q")
        preview.git(repo, "add", ".")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "-qm", "synthetic source")
        commit = preview.git(repo, "rev-parse", "HEAD")
        tree = preview.git(repo, "rev-parse", "HEAD^{tree}")

        header = b"\x7fELF\x02\x01\x01" + bytes(9) + b"\x03\x00\x3e\x00" + bytes(44)
        native_bytes = header + b"stock fixture"
        run = subprocess.run
        calls = []

        def fixture_run(args, **kwargs):
            if args[0] == "rustc":
                return subprocess.CompletedProcess(args, 0, stdout=f"fixture rustc\nhost: {preview.TARGET}\n")
            if args[:2] == ["cargo", "--version"]:
                return subprocess.CompletedProcess(args, 0, stdout="fixture cargo\n")
            if args[0] == "fixture-objcopy":
                return objcopy(args, **kwargs)
            if args[0] != "cargo":
                return run(args, **kwargs)
            self.assertEqual(args[:2], ["cargo", "zigbuild"])
            self.assertEqual(args[args.index("--target") + 1], "x86_64-unknown-linux-gnu.2.28")
            env, source = kwargs["env"], kwargs["cwd"]
            calls.append((args, source))
            exe = Path(env["CARGO_TARGET_DIR"]) / preview.TARGET / "dist/flow-local"
            exe.parent.mkdir(parents=True, exist_ok=True)
            exe.write_bytes(native_bytes)
            exe.chmod(0o755)
            manifest = str(source / "crates/flow-cli/Cargo.toml")
            output = [{"reason": "compiler-artifact", "executable": str(exe), "manifest_path": manifest,
                       "target": {"name": "flow-local", "kind": ["bin"]}}]
            return subprocess.CompletedProcess(args, 0, stdout="\n".join(map(json.dumps, output)))

        try:
            install_tag, _, _ = preview.platform_policy()
        except (OSError, ValueError):
            install_tag = None
        for mode in ("dev", "release"):
            with self.subTest(mode=mode):
                calls.clear()
                tag = "py3-none-manylinux_2_28_x86_64"
                out = self.root / f"wheel-{mode}"
                with mock.patch.object(preview, "platform_policy",
                                       return_value=(tag, preview.REQUIRES_PYTHON, "glibc fixture")), \
                        mock.patch.object(preview, "toolchain", return_value=FIXTURE_TOOLS), \
                        mock.patch.object(preview, "native_sqlite", return_value=FIXTURE_SQLITE), \
                        mock.patch.object(preview, "native_identity", side_effect=fixture_identity), \
                        mock.patch.object(preview, "native_debug", side_effect=fixture_debug), \
                        mock.patch.object(preview, "stamp_build_id"), \
                        mock.patch.object(subprocess, "run", side_effect=fixture_run), \
                        mock.patch.dict(os.environ, CARGO_HOME=str(self.root / "empty-cargo-home")), \
                        mock.patch.object(preview, "native_notices", wraps=preview.native_notices) as notices:
                    wheel = preview.build(repo, out, offline=True, jobs=1, release=mode == "release")
                self.assertEqual(len(calls), 1)
                baseline, source = calls[0]
                self.assertIn("--locked", baseline)
                self.assertEqual(baseline[baseline.index("--profile") + 1], "dist")
                self.assertNotIn("--release", baseline)
                self.assertIn("--offline", baseline)
                self.assertNotIn("--features", baseline)
                manifests = {source / "crates/flow-cli/Cargo.toml"}
                self.assertEqual(notices.call_args.args[2], manifests)

                version = f"0.1.0.dev0+g{commit}"
                source_version = commit
                if mode == "release":
                    version = "0.0.1a1"
                    source_version = "0.0.1-alpha.1"
                info = f"rflow-{version}.dist-info"
                self.assertEqual(wheel.name, f"rflow-{version}-{tag}.whl")
                with zipfile.ZipFile(wheel) as archive:
                    names = {"rflow/__init__.py", native, *(f"rflow/{name}" for name in normal)}
                    self.assertEqual({n for n in archive.namelist() if not n.startswith(info + "/")}, names)
                    self.assertEqual(archive.read(native), native_bytes)
                    self.assertIn(f"\nVersion: {version}\n".encode(), archive.read(f"{info}/METADATA"))
                    self.assertIn(f"\nTag: {tag}\n".encode(), archive.read(f"{info}/WHEEL"))
                    self.assertEqual(archive.read(f"{info}/entry_points.txt"),
                                     b"[console_scripts]\nrflow = rflow._local_cli:main\n")
                    prov = json.loads(archive.read(f"{info}/local-preview-source.json"))
                    self.assertEqual((prov["commit"], prov["tree"], prov["wheel_tag"]), (commit, tree, tag))
                    self.assertEqual(prov["profile"], "dist")
                    self.assertEqual(prov["native_debug"], fixture_debug(None, b"symbols of " + native_bytes))
                    self.assertEqual((out / preview.NATIVE_DEBUG).read_bytes(), b"symbols of " + native_bytes)
                    self.assertEqual(prov["cargo"], "fixture cargo")
                    self.assertEqual(prov["rustc"], f"fixture rustc\nhost: {preview.TARGET}")
                    self.assertEqual((prov["target"], prov["glibc_floor"], prov["zig"], prov["cargo_zigbuild"]),
                                     (preview.TARGET, "2.28", "fixture zig", "fixture cargo-zigbuild"))
                    self.assertEqual(prov["native_platform"], {"arch": "x86_64", "fixture": True})
                    self.assertEqual(prov["cargo_lock_sha256"], hashlib.sha256(lock.encode()).hexdigest())
                    self.assertEqual(prov["native_sha256"], hashlib.sha256(native_bytes).hexdigest())
                    self.assertEqual(prov["source_archive"], f"rustflow-source-{source_version}.tar.gz")
                    self.assertEqual(prov["source_archive_sha256"],
                                     hashlib.sha256((out / prov["source_archive"]).read_bytes()).hexdigest())
                    self.assertTrue({"kind", "features", "interpreter_sha256", "payload_sha256",
                                     "cpython"}.isdisjoint(prov))
                    self.assertEqual({n.filename for n in archive.infolist() if n.external_attr >> 16 & 0o111},
                                     {native})
                    for name in archive.namelist():
                        permissions = 0o755 if name == native else 0o644
                        self.assertEqual(stat.S_IMODE(archive.getinfo(name).external_attr >> 16), permissions)
                    record = list(csv.reader(io.StringIO(archive.read(f"{info}/RECORD").decode())))
                    self.assertEqual({name for name, _, _ in record}, set(archive.namelist()))
                    self.assertEqual(record[-1], [f"{info}/RECORD", "", ""])
                    for name, checksum, size in record[:-1]:
                        data = archive.read(name)
                        expected = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
                        self.assertEqual((checksum, size), (f"sha256={expected}", str(len(data))))
                if tag == install_tag:
                    # Install controlled bytes only. Exercise the exact same
                    # verification as the installed engine store supplement, not the ELF.
                    venv = out / "venv"
                    subprocess.run([sys.executable, "-IB", "-m", "venv", venv], cwd=out, check=True)
                    python = venv / "bin/python"
                    subprocess.run([python, "-IB", "-m", "pip", "--isolated", "install", "--no-index",
                                    "--no-deps", "--no-compile", wheel], cwd=out, check=True)
                    check = Path(__file__).with_name("installed_engine_store.py").resolve()
                    verify = [python, "-IB", "-c",
                              f"import runpy; runpy.run_path({str(check)!r})['verify_package']()"]
                    env = dict(os.environ, RF_ENGINE_STORE_WHEEL=str(wheel))
                    subprocess.run(verify, cwd=out, env=env, check=True)
                    # The wheel cannot be accepted as an installed exact
                    # artifact if the retained wheel is replaced after pip.
                    with wheel.open("ab") as stream:
                        stream.write(b"fixture tamper")
                    refused = subprocess.run(verify, cwd=out, env=env, capture_output=True)
                    self.assertNotEqual(refused.returncode, 0)
                    self.assertIn(b"expected an exact pip-installed stock wheel", refused.stderr)

    def test_one_native_build_is_packaged_into_one_platform_wheel(self):
        repo = self.root / "source"
        for name, data in {
            **{f"python/rflow/{name}": f"# fixture {name}\n" for name in preview.PYTHON_MODULES},
            preview.PREVIEW_INIT: (SOURCE / preview.PREVIEW_INIT).read_text(),
            **{name: "fixture license\n" for name in preview.REPO_NOTICES},
            "Cargo.lock": '[[package]]\nname = "flow-cli"\nversion = "0.0.0"\n',
            "crates/flow-cli/Cargo.toml": '[package]\nname = "flow-cli"\nversion = "0.0.0"\n',
            **UI_FIXTURE,
        }.items():
            path = repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(data)
        preview.git(repo, "init", "-q")
        preview.git(repo, "add", ".")
        preview.git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test",
                    "-c", "commit.gpgsign=false", "commit", "-qm", "synthetic source")
        builds = []
        run = subprocess.run
        arch = getattr(self, "wheel_arch", "x86_64")
        host = getattr(self, "build_host", "x86_64")
        target = preview.PLATFORMS[arch].target
        header = (b"\x7fELF\x02\x01\x01" + bytes(9) + b"\x03\x00"
                  + preview.PLATFORMS[arch].elf_machine.to_bytes(2, "little") + bytes(44))

        def fixture_run(args, **kwargs):
            if args[0] == "rustc":
                host_target = preview.PLATFORMS[host].target
                return subprocess.CompletedProcess(args, 0, stdout=f"fixture rustc\nhost: {host_target}\n")
            if args[:2] == ["cargo", "--version"]:
                return subprocess.CompletedProcess(args, 0, stdout="fixture cargo\n")
            if args[0] == "fixture-objcopy":
                return objcopy(args, **kwargs)
            if args[0] != "cargo":
                return run(args, **kwargs)
            builds.append(args)
            self.assertEqual(args[args.index("--target") + 1], f"{target}.2.28")
            exe = Path(kwargs["env"]["CARGO_TARGET_DIR"]) / target / "dist/flow-local"
            exe.parent.mkdir(parents=True, exist_ok=True)
            # A second build would not reproduce these bytes.
            exe.write_bytes(header + f"build {len(builds)}".encode())
            exe.chmod(0o755)
            output = {"reason": "compiler-artifact", "executable": str(exe),
                      "manifest_path": str(kwargs["cwd"] / "crates/flow-cli/Cargo.toml"),
                      "target": {"name": "flow-local", "kind": ["bin"]}}
            return subprocess.CompletedProcess(args, 0, stdout=json.dumps(output))

        out = self.root / "wheel"
        tag = f"py3-none-manylinux_2_28_{arch}"
        with mock.patch.object(preview, "platform_policy",
                               return_value=(tag, preview.REQUIRES_PYTHON, "glibc fixture")), \
                mock.patch.object(preview, "build_host", return_value=host), \
                mock.patch.object(preview, "toolchain", return_value=FIXTURE_TOOLS) as tools, \
                mock.patch.object(preview, "native_sqlite", return_value=FIXTURE_SQLITE), \
                mock.patch.object(preview, "native_identity", side_effect=fixture_identity), \
                mock.patch.object(preview, "native_debug", side_effect=fixture_debug), \
                mock.patch.object(preview, "stamp_build_id"), \
                mock.patch.object(subprocess, "run", side_effect=fixture_run), \
                mock.patch.dict(os.environ, CARGO_HOME=str(self.root / "empty-cargo-home")):
            wheel = preview.build(repo, out, offline=True, jobs=16, arch=arch)
            # The objcopy that splits the symbols is the host toolchain's.
            self.assertEqual(tools.call_args.args[2:], (arch, host))
            with self.assertRaisesRegex(ValueError, "output already exists"):
                preview.build(repo, out, offline=True, jobs=16, arch=arch)
        self.assertEqual(len(builds), 1)
        self.assertEqual(builds[0][builds[0].index("--jobs") + 1], "16")
        self.assertEqual(wheel.parent, out)
        self.assertTrue(wheel.name.startswith("rflow-") and wheel.name.endswith(f"-{tag}.whl"))
        with zipfile.ZipFile(wheel) as archive:
            info = next(n.rpartition("/")[0] for n in archive.namelist() if n.endswith("/WHEEL"))
            prov = json.loads(archive.read(f"{info}/local-preview-source.json"))
            native = archive.read(preview.NATIVE)
            self.assertIn(f"\nTag: {tag}\n".encode(), archive.read(f"{info}/WHEEL"))
            self.assertIn(b"\nRequires-Python: >=3.11,<3.15\n", archive.read(f"{info}/METADATA"))
        self.assertEqual(prov["wheel_tag"], tag)
        self.assertNotIn("cpython", prov)
        self.assertEqual((prov["target"], prov["native_platform"]), (target, {"arch": arch, "fixture": True}))
        self.assertEqual(prov["build_host"], {"arch": host, "native": host == arch})
        self.assertEqual(prov["native_sha256"], hashlib.sha256(native).hexdigest())
        source_archive = out / prov["source_archive"]
        self.assertEqual(prov["source_archive_sha256"], hashlib.sha256(source_archive.read_bytes()).hexdigest())
        ui = out / preview.ui_wheel_name(wheel.name.split("-")[1])
        self.assertEqual(sorted(p.name for p in out.iterdir()),
                         sorted((wheel.name, ui.name, source_archive.name, preview.NATIVE_DEBUG)))
        self.check_ui_pair(wheel, ui)
        debug = (out / preview.NATIVE_DEBUG).read_bytes()
        self.assertEqual(debug, b"symbols of " + header + b"build 1")
        self.assertEqual(prov["native_debug"], fixture_debug(native, debug))
        self.assertEqual(native, header + b"build 1")

    def check_ui_pair(self, wheel, ui):
        """The companion holds exactly the manifest-pinned UI files and pins the core both ways."""
        version = preview.check_pair(wheel, ui)
        self.assertTrue(ui.name.startswith("rflow_ui-") and ui.name.endswith("-py3-none-any.whl"))
        core = preview.wheel_metadata(wheel)
        self.assertEqual(core["Provides-Extra"], ["ui", "all"])
        self.assertEqual(core["Requires-Dist"], [f'rflow-ui=={version}; extra == "ui"',
                                                 f'rflow-ui=={version}; extra == "all"'])
        companion = preview.wheel_metadata(ui)
        self.assertEqual(companion["Requires-Dist"], [f"rflow=={version}"])
        self.assertEqual(companion["Requires-Python"], [preview.REQUIRES_PYTHON])
        info = f"rflow_ui-{version}.dist-info"
        with zipfile.ZipFile(ui) as archive:
            names = set(archive.namelist())
            manifest = json.loads(archive.read(preview.UI_MANIFEST))
            self.assertEqual(manifest["format"], "rflow-ui/1")
            self.assertEqual(manifest["version"], version)
            self.assertEqual(set(manifest["files"]), set(preview.UI_FILES))
            self.assertEqual(set(manifest["notices"]), set(preview.UI_NOTICES))
            for members in (manifest["files"], manifest["notices"]):
                for name, pin in members.items():
                    body = archive.read(f"rflow_ui/{name}")
                    self.assertEqual(pin, {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)})
            self.assertEqual({n for n in names if not n.startswith(f"{info}/")}, {
                "rflow_ui/__init__.py", preview.UI_MANIFEST,
                *(f"rflow_ui/{name}" for name in (*preview.UI_FILES, *preview.UI_NOTICES))})
            self.assertIn(b"\nRoot-Is-Purelib: true\nTag: py3-none-any\n", archive.read(f"{info}/WHEEL"))
            self.assertIn(f"{info}/licenses/THIRD_PARTY_NOTICES.md", names)
            self.assertNotIn(f"{info}/entry_points.txt", names)
            self.assertFalse(any(n.external_attr >> 16 & 0o111 for n in archive.infolist()))
        # A pair of differing versions, or a core without the exact pins, is refused.
        other = self.root / "other"
        other.mkdir(exist_ok=True)
        with zipfile.ZipFile(ui) as archive:
            payload = {n: archive.read(n) for n in archive.namelist() if n.startswith("rflow_ui/")}
            licenses = {n.removeprefix(f"{info}/licenses/"): archive.read(n)
                        for n in archive.namelist() if n.startswith(f"{info}/licenses/")}
        for name, label, variant in (
            (preview.ui_wheel_name("9.9.9"), "versions differ", "9.9.9"),
            (ui.name, "Requires-Python", ">=3.12"),
        ):
            stray = other / name
            stray.unlink(missing_ok=True)
            if label == "versions differ":
                preview.package_ui(stray, variant, preview.REQUIRES_PYTHON, payload, licenses)
            else:
                preview.package_ui(stray, version, variant, payload, licenses)
            with self.assertRaisesRegex(ValueError, label):
                preview.check_pair(wheel, stray)

    def test_one_cross_built_native_build_is_packaged_into_one_aarch64_wheel(self):
        self.wheel_arch = "aarch64"
        self.test_one_native_build_is_packaged_into_one_platform_wheel()

    def test_an_aarch64_host_builds_its_own_wheel_natively(self):
        self.wheel_arch = self.build_host = "aarch64"
        self.test_one_native_build_is_packaged_into_one_platform_wheel()


class BuildHostSelection(unittest.TestCase):
    """Which wheels a Linux build host may build, and which one it builds by default."""

    def test_linux_x86_64_and_aarch64_hosts_are_build_hosts(self):
        with mock.patch.object(sys, "platform", "linux"):
            for machine, host in (("x86_64", "x86_64"), ("AMD64", "x86_64"),
                                  ("aarch64", "aarch64"), ("arm64", "aarch64")):
                self.assertEqual(preview.build_host(machine), host)
            for machine in ("riscv64", "armv7l", "i686", "ppc64le"):
                with self.assertRaisesRegex(ValueError, f"64-bit Linux build host.*this host: linux {machine}"):
                    preview.build_host(machine)
        with mock.patch.object(sys, "platform", "darwin"):
            with self.assertRaisesRegex(ValueError, "this host: darwin arm64"):
                preview.build_host("arm64")

    def test_an_x86_64_host_builds_both_wheels_and_an_aarch64_host_only_its_own(self):
        self.assertEqual(preview.BUILD_HOSTS, {"x86_64": ("x86_64", "aarch64"), "aarch64": ("aarch64",)})
        libc = os.confstr("CS_GNU_LIBC_VERSION") or ""
        if not libc.startswith("glibc ") or sys.version_info[:2] not in {(3, m) for m in preview.PYTHON_MINORS}:
            self.skipTest("the rest of the policy needs a glibc CPython this builder supports")
        for host, arch in (("x86_64", "x86_64"), ("x86_64", "aarch64"), ("aarch64", "aarch64")):
            with mock.patch.object(preview, "build_host", return_value=host):
                tag, requires, _ = preview.platform_policy(arch)
                self.assertEqual((tag, requires), (preview.wheel_tag(arch), preview.REQUIRES_PYTHON))
        with mock.patch.object(preview, "build_host", return_value="aarch64"), \
                self.assertRaisesRegex(ValueError, "an aarch64 build host cannot build the x86_64 wheel"):
            preview.platform_policy("x86_64")

    def test_the_default_wheel_is_the_build_hosts_own(self):
        out = Path(tempfile.gettempdir()) / "unused-out"
        for host in ("x86_64", "aarch64"):
            with mock.patch.object(sys, "argv", ["builder", "--out-dir", str(out)]), \
                    mock.patch.object(preview, "build_host", return_value=host), \
                    mock.patch.object(preview, "build", return_value=out / "fixture.whl") as build, \
                    mock.patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(preview.main(), 0)
                self.assertEqual(build.call_args.kwargs["arch"], host)
        # An unsupported host is still refused by the policy with its full reason.
        with mock.patch.object(preview, "build_host", side_effect=ValueError("refused")):
            self.assertEqual(preview.default_arch(), preview.HOST_ARCH)

    def test_the_host_toolchain_supplies_objcopy(self):
        with tempfile.TemporaryDirectory() as root:
            sysroot = Path(root)
            for triple in ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"):
                (sysroot / "lib/rustlib" / triple / "lib").mkdir(parents=True)
            objcopy = sysroot / "lib/rustlib/aarch64-unknown-linux-gnu/bin/llvm-objcopy"
            objcopy.parent.mkdir()
            objcopy.write_bytes(b"")
            objcopy.chmod(0o755)

            def output(args, **_):
                return f"{sysroot}\n" if args[1:] == ["--print", "sysroot"] else "fixture\n"

            env = {"PATH": "/fixture", "CARGO_ENCODED_RUSTFLAGS": ""}
            with mock.patch.object(preview, "zig_path", return_value="zig"), \
                    mock.patch.object(preview, "which", return_value="cargo-zigbuild"), \
                    mock.patch.object(subprocess, "check_output", side_effect=output):
                tools = preview.toolchain(Path(root), dict(env), "aarch64", "aarch64")
                self.assertEqual(tools["objcopy"], str(objcopy))
                # An x86_64 host's toolchain has no llvm-tools here: refused with the install hint.
                with self.assertRaisesRegex(ValueError, "lacks aarch64-unknown-linux-gnu or llvm-tools"):
                    preview.toolchain(Path(root), dict(env), "aarch64", "x86_64")


if __name__ == "__main__":
    unittest.main()
