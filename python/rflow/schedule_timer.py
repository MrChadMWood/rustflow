"""One-shot schedule timer handoffs for a trusted local Linux SQLite owner."""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import stat
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

_MAX = 64 * 1024  # Native v1 profile bound, also cap the designation.
_DESIGNATION = "designation.json"
_PENDING = "wake.json.pending"
_PROFILE = "wake.json"
_REVOKED = "revoked"
_EXPIRED = "expired"


class Refused(Exception):
    """This call did not launch a native wake; an earlier call may have done so."""


def _path(value: str) -> Path:
    path = Path(value)
    if not path.is_absolute() or ".." in path.parts or path.anchor != "/":
        raise Refused("expected a trusted absolute path")
    for parent in reversed(path.parents):
        meta = parent.lstat()
        if (
            not stat.S_ISDIR(meta.st_mode)
            or meta.st_uid not in (0, os.geteuid())
            or (meta.st_mode & 0o022 and not (meta.st_uid == 0 and meta.st_mode & stat.S_ISVTX))
        ):
            raise Refused("untrusted parent")
    return path


@contextlib.contextmanager
def _private_directory(path: Path) -> Iterator[int]:
    fd = os.open(_path(os.fspath(path)), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        meta = os.fstat(fd)
        if stat.S_IMODE(meta.st_mode) != 0o700 or meta.st_uid != os.geteuid():
            raise Refused("expected an owner-private directory")
        yield fd
    finally:
        os.close(fd)


@contextlib.contextmanager
def _owner(directory: Path) -> Iterator[int]:
    with _private_directory(directory) as fd:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as err:
            raise Refused("designation busy") from err
        try:
            yield fd
        finally:
            # Release on the description itself, even if a child spawned by
            # another thread still holds a copy before its exec.
            fcntl.flock(fd, fcntl.LOCK_UN)


def _read(fd: int, name: str) -> tuple[os.stat_result, bytes]:
    with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd), "rb") as stream:
        meta = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(meta.st_mode)
            or stat.S_IMODE(meta.st_mode) != 0o600
            or meta.st_uid != os.geteuid()
        ):
            raise Refused("expected an owner-private regular file")
        data = stream.read(_MAX + 1)
        if len(data) > _MAX:
            raise Refused("designation or profile too large")
    return meta, data


def _write(fd: int, name: str, data: bytes) -> os.stat_result:
    with os.fdopen(
        os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd),
        "wb",
    ) as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
        return os.fstat(stream.fileno())


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise Refused("duplicate designation field")
        result[key] = value
    return result


def _check_unspent(fd: int) -> None:
    for name, reason in (
        (_REVOKED, "designation revoked"),
        (_EXPIRED, "designation expired"),
        (_PENDING, "designation spent or interrupted"),
        (_PROFILE, "designation spent or interrupted"),
    ):
        try:
            os.stat(name, dir_fd=fd, follow_symlinks=False)
        except FileNotFoundError:
            continue
        raise Refused(reason)


def revoke(directory: str | os.PathLike[str]) -> None:
    """Permanently refuse an unused designation. Busy is not revocation."""
    with _owner(Path(directory)) as fd:
        _check_unspent(fd)
        _read(fd, _DESIGNATION)
        _write(fd, _REVOKED, b"")
        os.fsync(fd)


def wake_on_notification(
    directory: str | os.PathLike[str], sample_utc_ns: Callable[[], int | None]
) -> subprocess.CompletedProcess[bytes]:
    """Take one external timer hint for a fixed designation, with no timer operands.

    The trusted clock port returns fresh synchronized UTC nanoseconds or None
    when unhealthy (including known discontinuity). No clock fallback or retry.
    The CLI writes its normal output and diagnostics to the owner's streams.
    Check its return code. After publication, even a launch error, child failure
    or lost reply requires resolution of the original wake.json, never a retry.
    """
    directory = Path(directory)
    with _owner(directory) as fd:
        _check_unspent(fd)
        _, raw = _read(fd, _DESIGNATION)
        try:
            config = json.loads(raw, object_pairs_hook=_object)
            if not isinstance(config, dict) or config.keys() != {
                "flow", "not_before_utc", "not_after_utc", "profile",
            }:
                raise Refused("invalid designation fields")
            start, end = config["not_before_utc"], config["not_after_utc"]
            profile = config["profile"]
            wake = profile["wake"]
            if (
                type(start) is not int or type(end) is not int
                or not -(2**63) <= start <= end < 2**63
                or not isinstance(wake, dict)
                or wake.keys() != {
                    "page_days", "after_revision", "evaluation_limit", "expected_cursor_revision",
                }
                or type(wake["expected_cursor_revision"]) is not int
                or not 0 <= wake["expected_cursor_revision"] < 2**63
            ):
                raise Refused("invalid window or wake fence")
            flow = _path(config["flow"])
            commands = _path(profile["commands_dir"])
        except (TypeError, ValueError, KeyError, RecursionError) as err:
            raise Refused("invalid designation") from err

        executable = flow.lstat()
        if (
            not stat.S_ISREG(executable.st_mode)
            or executable.st_uid not in (0, os.geteuid())
            or executable.st_mode & 0o022
            or not os.access(flow, os.X_OK)
        ):
            raise Refused("expected a trusted rflow executable")
        if commands == directory:
            raise Refused("expected a separate native handoff directory")
        with _private_directory(commands) as handoff, os.scandir(handoff) as entries:
            if next(entries, None) is not None:
                raise Refused("expected a fresh native handoff directory")
        sample = sample_utc_ns()
        if type(sample) is not int or not -(2**63) <= sample // 1_000_000_000 < 2**63:
            raise Refused("unhealthy clock")
        cut = sample // 1_000_000_000
        if cut > end:
            _write(fd, _EXPIRED, b"")
            os.fsync(fd)
            raise Refused("designation expired")
        if cut < start:
            raise Refused("outside designated wake window")
        wake["observed_utc"] = cut
        exact = json.dumps(profile, allow_nan=False, separators=(",", ":")).encode()
        if len(exact) > _MAX:
            raise Refused("profile too large")

        staged = _write(fd, _PENDING, exact)
        os.link(_PENDING, _PROFILE, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
        os.fsync(fd)
        installed, actual = _read(fd, _PROFILE)
        if not os.path.samestat(staged, installed) or actual != exact:
            raise Refused("profile changed before launch")

        # Hold the owner lock through the command. Competing revocation must
        # either win before this wake or observe busy/spent, not claim rollback.
        return subprocess.run(
            [flow, "schedule", "wake-once", directory / _PROFILE],
            stdin=subprocess.DEVNULL, env={}, check=False,
        )
