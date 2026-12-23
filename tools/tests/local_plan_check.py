"""Native plan-check support for SDK unit tests.

The SDK holds no feature-combination rules: before launching an execution
command it asks the native admission table (`flow-local plan check --json`).
Unit tests that fake the engine at the subprocess boundary admit every check
with ``admit_checks``. Refusal tests build the exact request the SDK would
launch and assert the native diagnostic codes of a built ``flow-local``:
``RUSTFLOW_LOCAL_ENGINE``, or the current source's debug build.
"""

import atexit
import contextlib
import functools
import io
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

from current_cli import build_current_binary
from flow_sdk import local

# Tests may admit every check (``admit_checks``) or fake the subprocess
# boundary; refusal checks use the real check against the real engine.
_REAL_CHECK = local._check_plan
_RUN = subprocess.run


def _CHECK(built, request):
    with patch.object(subprocess, "run", _RUN):
        _REAL_CHECK(built, request)


@functools.cache
def engine():
    """``RUSTFLOW_LOCAL_ENGINE``, or the current source's debug ``flow-local``
    built once per test process."""
    path = os.environ.get("RUSTFLOW_LOCAL_ENGINE")
    if path:
        return Path(path)
    return build_current_binary(Path(__file__).resolve().parents[2], "flow-cli", "flow-local")


def admit_checks(test):
    """Every native plan check admits (the engine is faked by the test)."""
    test.enterContext(patch.object(local, "_check_plan"))


@functools.cache
def body_python():
    """An interpreter that imports this checkout's ``flow_sdk`` in isolated
    mode, as the engine starts task bodies: this one, or a private venv of
    it whose site-packages names the checkout's ``python`` directory."""
    probe = subprocess.run([sys.executable, "-I", "-c", "import flow_sdk.local"],
                           capture_output=True, check=False)
    if probe.returncode == 0:
        return Path(sys.executable)
    venv = Path(tempfile.mkdtemp(prefix="rf-body-python-"))
    atexit.register(shutil.rmtree, venv, True)
    subprocess.run([sys.executable, "-I", "-m", "venv", "--without-pip", venv],
                   check=True, capture_output=True)
    [site] = venv.glob("lib/python*/site-packages")
    (site / "rustflow-checkout.pth").write_text(
        str(Path(__file__).resolve().parents[2] / "python") + "\n", encoding="utf-8")
    return venv / "bin" / "python"


def use_engine(test):
    """Run the test's SDK calls on the built engine, with task bodies in an
    interpreter that imports this checkout's ``flow_sdk``."""
    test.enterContext(patch.object(local, "_NATIVE", engine()))
    test.enterContext(patch.object(sys, "executable", str(body_python())))


class Unchecked(ValueError, AssertionError):
    """Without a built engine the native check cannot run: the request reached
    it without launching, which both refusal and admission tests accept."""


class Admitted(AssertionError):
    """The native check admitted the request; a launch would follow."""


def check(request):
    """The native codes for one built request, or None without an engine."""
    built = engine()
    if built is None:
        return None
    try:
        _CHECK(built, request)
    except local.PlanRefused as refused:
        return refused.codes
    return []


def _native(requests, other):
    def launch(request, **options):
        if not isinstance(request, local._ExecutionRequest):
            if other is None:
                raise AssertionError("unexpected native launch")
            return other(request, **options)
        requests.append(request)
        built = engine()
        if built is None:
            raise Unchecked("native plan check not run without RUSTFLOW_LOCAL_ENGINE")
        _CHECK(built, request)
        raise Admitted("native check admitted; launch")

    return patch.object(local, "_native", side_effect=launch)


def refusing_native(other=None):
    """Patch the native boundary: execution requests get the real native check
    (refused -> PlanRefused, admitted -> Admitted); ``other`` answers any
    non-execution native call."""
    return _native([], other)


def _codes(test, codes, raised):
    if isinstance(raised, Unchecked):
        return
    test.assertIsInstance(raised, local.PlanRefused)
    missing = set(codes) - set(raised.codes)
    test.assertFalse(missing, f"{raised.codes} lacks {sorted(missing)}")


def assert_refused(test, codes, operation, *args, other=None, **kwargs):
    """``operation`` builds an execution request that the table refuses with
    at least ``codes``, and launches nothing. ``other`` answers any
    non-execution native call (such as YAML authoring) the request needs."""
    requests = []
    with _native(requests, other), test.assertRaises(ValueError) as raised:
        operation(*args, **kwargs)
    _codes(test, codes, raised.exception)
    test.assertEqual(len(requests), 1)
    return requests[0]


def assert_admitted(test, operation, *args, other=None, **kwargs):
    """``operation`` builds an execution request that the table admits; the
    launch itself is stopped at the native boundary."""
    requests = []
    with _native(requests, other), test.assertRaises((Admitted, Unchecked)):
        operation(*args, **kwargs)
    test.assertEqual(len(requests), 1)
    return requests[0]


_EXECUTION = frozenset({"run", "resume", "rerun", "resume_linked"})


def assert_refused_or_raises(test, message, codes, operation, *args, other=None, **kwargs):
    """An execution operation is refused by the native table with ``codes``;
    any other operation (materialization, preview) still raises ``message``
    in the SDK."""
    if operation.__name__ in _EXECUTION:
        return assert_refused(test, codes, operation, *args, other=other, **kwargs)
    with test.assertRaisesRegex(ValueError, message):
        operation(*args, **kwargs)
    return None


def assert_cli_refused(test, codes, argv, other=None):
    """The ``flow`` CLI builds an execution request for ``argv`` that the
    table refuses with ``codes``: exit 2 with the codes on stderr, no launch.
    Returns stderr."""
    from flow_sdk import _local_cli

    requests = []
    stderr = io.StringIO()
    with _native(requests, other), contextlib.redirect_stderr(stderr):
        test.assertEqual(_local_cli.main(argv), 2)
    if engine() is None:
        test.assertIn("native plan check not run", stderr.getvalue())
    else:
        for code in codes:
            test.assertIn(code, stderr.getvalue())
    test.assertEqual(len(requests), 1)
    return stderr.getvalue()


def assert_request_refused(test, codes, request):
    """A built execution request is refused by the table with ``codes``."""
    test.assertIsInstance(request, local._ExecutionRequest)
    refused = check(request)
    if refused is not None:
        missing = set(codes) - set(refused)
        test.assertFalse(missing, f"{refused} lacks {sorted(missing)}")
    return request
