"""Literal-argv client for the installed protected exclusion release operations."""

import json
import os
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


class NativeCommandError(RuntimeError):
    def __init__(self, result):
        self.result = result
        super().__init__(result.get("error", {}).get("code", "NATIVE_COMMAND_FAILED"))


class RepeatOnceUnknown(NativeCommandError):
    """The deliberate repeat may have committed. Inspect repeat_once_history before acting."""

    def __init__(self):
        super().__init__({"error": {"code": "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY"}})


class OnceReconcileUnknown(NativeCommandError):
    """The reconciliation may have committed. Inspect once_reconciliation_history before acting."""

    def __init__(self):
        super().__init__({"error": {"code": "ONCE_RECONCILE_UNKNOWN_CHECK_HISTORY"}})


class ExclusionReleaseUnknown(NativeCommandError):
    """Release may have committed. Inspect the original exclusion-release history."""

    def __init__(self):
        super().__init__({"error": {"code": "EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY"}})


def _is_recovery_key(value: Any) -> bool:
    return (
        type(value) is str
        and 1 <= len(value) <= 128
        and value.isascii()
        and all(char.isalnum() or char in "_-.:" for char in value)
    )


def _recovery_key(value: str) -> str:
    if not _is_recovery_key(value):
        raise ValueError("INVALID_ARGUMENTS")
    return value


def _recovery_path(value: str | os.PathLike[str]) -> str:
    path = os.fspath(value)
    if not isinstance(path, str) or not path or "\0" in path or path.startswith("-"):
        raise ValueError("INVALID_ARGUMENTS")
    return path


@dataclass(frozen=True)
class PostgresRecoverySocket:
    """Explicit local PostgreSQL Unix-socket endpoint for protected recovery.

    No DSN, password, libpq environment or TCP fallback is used. Releases need
    an owner-private socket directory (mode 0700, owned by the caller).
    """

    socket_dir: str | os.PathLike[str]
    port: int
    database: str
    role: str

    def _argv(self) -> list[str]:
        directory = _recovery_path(self.socket_dir)
        if (
            not os.path.isabs(directory)
            or type(self.port) is not int
            or not 0 < self.port < 65536
        ):
            raise ValueError("INVALID_ARGUMENTS")
        return [
            "--postgres-socket", directory, str(self.port),
            _recovery_key(self.database), _recovery_key(self.role),
        ]


def _target(native_db: "str | os.PathLike[str] | PostgresRecoverySocket") -> list[str]:
    if isinstance(native_db, PostgresRecoverySocket):
        return native_db._argv()
    path = _recovery_path(native_db)
    if not os.path.isabs(path):
        raise ValueError("INVALID_ARGUMENTS")
    return [path]


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return obj


def _reject_json_constant(_: str) -> Any:
    raise ValueError("INVALID_NATIVE_RESPONSE")


def _recovery_envelope(
    executable: str,
    action: str,
    args: list[str],
    unknown: Callable[[], Exception],
    *,
    reject_constant: bool,
    unique_keys: bool,
) -> tuple[int, dict[str, Any]]:
    try:
        completed = subprocess.run(
            [executable, "recovery", action, *args, "--json"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise unknown() from None
    if len(completed.stdout) > 512 * 1024:
        raise unknown()
    try:
        result = json.loads(
            completed.stdout,
            parse_constant=_reject_json_constant if reject_constant else None,
            object_pairs_hook=_unique_json_object if unique_keys else None,
        )
    except (ValueError, RecursionError):
        raise unknown() from None
    if (
        type(result) is not dict
        or type(result.get("schema_version")) is not int
        or result["schema_version"] != 1
        or result.get("operation") != "recovery"
    ):
        raise unknown()
    return completed.returncode, result


_MUTATIONS = {
    "release-without-repeat": (
        ExclusionReleaseUnknown, "EXCLUSION_RELEASE_DENIED", "UNSUPPORTED_EXCLUSION_RELEASE",
    ),
    "repeat-once": (
        RepeatOnceUnknown, "DELIBERATE_REPEAT_DENIED", "UNSUPPORTED_DELIBERATE_REPEAT",
    ),
    "reconcile-once": (
        OnceReconcileUnknown, "ONCE_RECONCILE_DENIED", "UNSUPPORTED_ONCE_RECONCILE",
    ),
}


def _protected_response(executable: str, action: str, args: list[str]) -> Any:
    if action not in ("hold", "exclusion-release", "once-recovery", "once-reconciliation", *_MUTATIONS):
        raise ValueError("INVALID_ARGUMENTS")
    mutation = _MUTATIONS.get(action)

    def unknown() -> Exception:
        return mutation[0]() if mutation else ValueError("INVALID_NATIVE_RESPONSE")

    status, result = _recovery_envelope(
        executable, action, args, unknown,
        reject_constant=action != "hold", unique_keys=True,
    )
    if status == 0 and result.get("operation_status") == "OK" and "error" in result and result["error"] is None:
        return result.get("data")
    error = result.get("error")
    if status > 0 and type(error) is dict and type(error.get("code")) is str:
        code = error["code"]
        if mutation:
            _, denied, unsupported = mutation
            expected = (3, "UNSUPPORTED") if code == unsupported else (2, "INVALID")
            if (
                (status, result.get("operation_status")) == expected
                and "data" in result and result["data"] is None
                and code in ("INVALID_ARGUMENTS", denied, unsupported)
            ):
                raise NativeCommandError({"error": {"code": code}})
        elif code in ("INVALID_ARGUMENTS", "READ_FAILED", "CORRUPT_STORE"):
            raise NativeCommandError({"error": {"code": code}})
    raise unknown()


def _has_fields(value: Any, *fields: str) -> bool:
    return type(value) is dict and value.keys() == set(fields)


def _history_generation(value: Any) -> int:
    if type(value) is str and 1 <= len(value) <= 19 and value.isascii() and value.isdecimal():
        if value[0] != "0" and (number := int(value)) < 2**63:
            return number
    return 0


def _hold_summary_generation(summary: Any) -> int:
    if (
        not _has_fields(summary, "invocation", "attempt", "epoch", "generation", "reason")
        or not _has_fields(summary["invocation"], "run", "revision", "task")
        or not all(_is_recovery_key(value) for value in summary["invocation"].values())
        or not _is_recovery_key(summary["attempt"])
        or type(summary["epoch"]) is not int
        or not 0 < summary["epoch"] < 2**63
    ):
        return 0
    reason = summary["reason"]
    if _has_fields(reason, "kind", "commit"):
        if reason["kind"] != "accepted_failure" or not _is_recovery_key(reason["commit"]):
            return 0
    elif not _has_fields(reason, "kind") or reason["kind"] not in (
        "prior_dispatch_unresolved", "cancelled_after_admission",
    ):
        return 0
    return _history_generation(summary["generation"])


def _hold_details_generation(
    hold: Any, invocation: dict[str, str], namespace: str | None = None
) -> int:
    if (
        not _has_fields(hold, "summary", "namespace", "scopes")
        or not _is_recovery_key(hold["namespace"])
        or (namespace is not None and hold["namespace"] != namespace)
    ):
        return 0
    summary, scopes = hold["summary"], hold["scopes"]
    generation = _hold_summary_generation(summary)
    if (
        not generation or summary["invocation"] != invocation
        or type(scopes) is not list or not 1 <= len(scopes) <= 256  # Native MAX_WRITE_SCOPES.
    ):
        return 0
    seen = set()
    for scope in scopes:
        if _has_fields(scope, "kind", "name"):
            if scope["kind"] != "resource" or not _is_recovery_key(scope["name"]):
                return 0
        elif (
            not _has_fields(scope, "kind", "asset", "partition")
            or scope["kind"] != "asset"
            or not _is_recovery_key(scope["asset"])
            or (scope["partition"] is not None and not _is_recovery_key(scope["partition"]))
        ):
            return 0
        identity = (scope["kind"], scope.get("name", scope.get("asset")), scope.get("partition"))
        if identity in seen:
            return 0
        seen.add(identity)
    return generation


def release_without_repeat(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    *,
    namespace: str,
    incarnation: str,
    run: str,
    revision: str,
    task: str,
    attempt: str,
    hold_generation: int,
    actor: str,
    reason: str,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any]:
    """Release only native exclusion on an exact protected hold.

    ``native_db`` is an owner-private Linux SQLite path or a
    ``PostgresRecoverySocket``. No stop, non-start, or repeat is established.
    An exact replay returns the original record. On ExclusionReleaseUnknown,
    inspect history before acting.
    """
    target = _target(native_db)
    if type(hold_generation) is not int or not 0 < hold_generation < 2**63:
        raise ValueError("INVALID_ARGUMENTS")
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    authority = {"namespace": _recovery_key(namespace), "incarnation": _recovery_key(incarnation)}
    data = _protected_response(
        _recovery_path(native_executable), "release-without-repeat",
        [*target, *authority.values(), *invocation.values(), _recovery_key(attempt),
         str(hold_generation), _recovery_key(actor), _recovery_key(reason)],
    )
    if (
        _valid_exclusion_release(data, invocation)
        and data["authority"] == authority
        and data["original"]["summary"]["attempt"] == attempt
        and _history_generation(data["original"]["summary"]["generation"]) == hold_generation
        and data["actor"] == actor and data["reason"] == reason
    ):
        return data
    raise ExclusionReleaseUnknown()


def repeat_once(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    *,
    namespace: str,
    incarnation: str,
    run: str,
    revision: str,
    task: str,
    attempt: str,
    hold_generation: int,
    replacement_run: str,
    replacement_revision: str,
    replacement_task: str,
    actor: str,
    reason: str,
    risk: str,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any]:
    """Record one deliberate repeat for an exact held once-only original.

    ``risk`` must be ``"possible_overlap_and_duplicate_effects"``: an old
    process or delayed request may still act. The named replacement must
    already be submitted. Recording neither releases exclusion nor dispatches;
    the decision is spent only by one explicit replacement run. An exact
    replay returns the retained record; a different decision is denied. On
    RepeatOnceUnknown, inspect repeat_once_history before acting.
    """
    target = _target(native_db)
    if type(hold_generation) is not int or not 0 < hold_generation < 2**63:
        raise ValueError("INVALID_ARGUMENTS")
    if risk != "possible_overlap_and_duplicate_effects":
        raise ValueError("INVALID_ARGUMENTS")
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    replacement = {
        "run": _recovery_key(replacement_run),
        "revision": _recovery_key(replacement_revision),
        "task": _recovery_key(replacement_task),
    }
    if replacement == invocation or replacement_run.startswith("trigger-run-v1:"):
        raise ValueError("INVALID_ARGUMENTS")
    authority = {"namespace": _recovery_key(namespace), "incarnation": _recovery_key(incarnation)}
    data = _protected_response(
        _recovery_path(native_executable), "repeat-once",
        [*target, *authority.values(), *invocation.values(), _recovery_key(attempt),
         str(hold_generation), *replacement.values(), _recovery_key(actor), _recovery_key(reason), risk],
    )
    if (
        _valid_once_recovery(data, invocation)
        and data["action"] == "deliberate_repeat"
        and data["authority"] == authority
        and data["replacement"] == replacement
        and data["original"]["summary"]["attempt"] == attempt
        and _history_generation(data["original"]["summary"]["generation"]) == hold_generation
        and data["actor"] == actor and data["reason"] == reason
    ):
        return data
    raise RepeatOnceUnknown()


def reconcile_once(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    *,
    namespace: str,
    incarnation: str,
    run: str,
    revision: str,
    task: str,
    attempt: str,
    hold_generation: int,
    value: None | bool | int,
    actor: str,
    reason: str,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any]:
    """Record the confirmed result of a held ordinary once-only task without running it.

    ``native_db`` is the owner-private Linux SQLite path or a
    ``PostgresRecoverySocket``. ``value`` (None, a
    bool or a 64-bit integer) becomes the task's accepted result and feeds
    downstream tasks on the next resume. The selector may name the original
    or its deliberate replacement. An exact replay returns the retained
    record. On OnceReconcileUnknown, inspect once_reconciliation_history.
    """
    target = _target(native_db)
    if type(hold_generation) is not int or not 0 < hold_generation < 2**63:
        raise ValueError("INVALID_ARGUMENTS")
    if value is None:
        literal = "null"
    elif type(value) is bool:
        literal = "true" if value else "false"
    elif type(value) is int and -(2**63) <= value < 2**63:
        literal = str(value)
    else:
        raise ValueError("INVALID_ARGUMENTS")
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    authority = {"namespace": _recovery_key(namespace), "incarnation": _recovery_key(incarnation)}
    data = _protected_response(
        _recovery_path(native_executable), "reconcile-once",
        [*target, *authority.values(), *invocation.values(), _recovery_key(attempt),
         str(hold_generation), literal, _recovery_key(actor), _recovery_key(reason)],
    )
    if (
        _valid_once_reconciliation(data, invocation)
        and data["action"] == "reconcile_completed"
        and data["authority"] == authority
        and data["original"]["summary"]["attempt"] == attempt
        and _history_generation(data["original"]["summary"]["generation"]) == hold_generation
        and type(data["value"]) is type(value) and data["value"] == value
        and data["actor"] == actor and data["reason"] == reason
    ):
        return data
    raise OnceReconcileUnknown()


def once_reconciliation_history(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    run: str,
    revision: str,
    task: str,
    *,
    namespace: str | None = None,
    incarnation: str | None = None,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read how a held ordinary once task was completed without re-execution.

    The record is an operator reconciliation, or the original's adoption of
    its deliberate replacement's accepted result. It grants nothing. A
    ``PostgresRecoverySocket`` also needs ``namespace`` and ``incarnation``.
    """
    return _history(
        "once-reconciliation", native_db, run, revision, task, namespace, incarnation,
        native_executable,
    )


def repeat_once_history(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    run: str,
    revision: str,
    task: str,
    *,
    namespace: str | None = None,
    incarnation: str | None = None,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the retained once-recovery audit (deliberate repeat or non-start).

    History is not a claimability check or permission to run. A
    ``PostgresRecoverySocket`` also needs ``namespace`` and ``incarnation``.
    """
    return _history(
        "once-recovery", native_db, run, revision, task, namespace, incarnation, native_executable
    )


def exclusion_release_history(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    run: str,
    revision: str,
    task: str,
    *,
    namespace: str | None = None,
    incarnation: str | None = None,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Inspect the exact exclusion-only release, not an assessed stop or repeat audit.

    A ``PostgresRecoverySocket`` also needs the expected deployment
    ``namespace`` and ``incarnation``.
    """
    return _history(
        "exclusion-release", native_db, run, revision, task, namespace, incarnation, native_executable
    )


def inspect_recovery_hold(
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    run: str,
    revision: str,
    task: str,
    *,
    namespace: str | None = None,
    incarnation: str | None = None,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the exact live hold and full write scopes, or a confirmed miss.

    A ``PostgresRecoverySocket`` also needs the expected deployment
    ``namespace`` and ``incarnation``.
    """
    return _history("hold", native_db, run, revision, task, namespace, incarnation, native_executable)


def _history(
    action: str,
    native_db: str | os.PathLike[str] | PostgresRecoverySocket,
    run: str,
    revision: str,
    task: str,
    namespace: str | None,
    incarnation: str | None,
    native_executable: str | os.PathLike[str],
) -> dict[str, Any] | None:
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    if isinstance(native_db, PostgresRecoverySocket):
        if namespace is None or incarnation is None:
            raise ValueError("INVALID_ARGUMENTS")
        target = [*native_db._argv(), _recovery_key(namespace), _recovery_key(incarnation)]
    elif namespace is not None or incarnation is not None:
        raise ValueError("INVALID_ARGUMENTS")
    else:
        target = [_recovery_path(native_db)]
    data = _protected_response(
        _recovery_path(native_executable), action, [*target, *invocation.values()]
    )
    if _has_fields(data, "invocation", "found", "record") and data["invocation"] == invocation:
        record = data["record"]
        if data["found"] is False and record is None:
            return None
        if data["found"] is True:
            if action == "hold" and _hold_details_generation(record, invocation):
                return record
            if action == "exclusion-release" and _valid_exclusion_release(record, invocation):
                return record
            if action == "once-recovery" and _valid_once_recovery(record, invocation):
                return record
            if action == "once-reconciliation" and _valid_once_reconciliation(record, invocation):
                return record
    raise ValueError("INVALID_NATIVE_RESPONSE")


def _valid_exclusion_release(record: Any, invocation: dict[str, str]) -> bool:
    if (
        not _has_fields(record, "action", "authority", "original", "actor", "reason", "resolution_generation")
        or record["action"] != "release_without_repeat"
        or not _has_fields(record["authority"], "namespace", "incarnation")
        or not all(_is_recovery_key(key) for key in record["authority"].values())
        or not _is_recovery_key(record["actor"])
        or not _is_recovery_key(record["reason"])
    ):
        return False
    hold = record["original"]
    generation = _hold_details_generation(hold, invocation, record["authority"]["namespace"])
    return (
        0 < generation < _history_generation(record["resolution_generation"])
        and hold["summary"]["epoch"] == 1
    )


def _valid_once_recovery(record: Any, invocation: dict[str, str]) -> bool:
    if not _has_fields(record, "authority", "original", "replacement", "actor", "reason", "action", "evidence"):
        return False
    authority, original, replacement = record["authority"], record["original"], record["replacement"]
    if (
        not _valid_recovery_audit_actor(record)
        or not _hold_details_generation(original, invocation, authority["namespace"])
        or original["summary"]["epoch"] != 1
        or not _has_fields(replacement, "run", "revision", "task")
        or not all(_is_recovery_key(key) for key in replacement.values())
        or replacement == invocation
        or replacement["run"].startswith("trigger-run-v1:")
    ):
        return False
    assets = [scope for scope in original["scopes"] if scope["kind"] == "asset"]
    whole = {scope["asset"] for scope in assets if scope["partition"] is None}
    if not assets or any(scope["partition"] is not None and scope["asset"] in whole for scope in assets):
        return False
    evidence = record["evidence"]
    if record["action"] == "deliberate_repeat":
        return evidence == {"risk": "possible_overlap_and_duplicate_effects"}
    if (
        record["action"] != "non_start"
        or not _has_fields(evidence, "authority", "original", "actor", "reason")
        or not _valid_recovery_audit_actor(evidence)
        or evidence["authority"]["namespace"] != authority["namespace"]
        or not _hold_details_generation(evidence["original"], invocation, authority["namespace"])
    ):
        return False
    sealed, held = evidence["original"], original
    sealed_summary, held_summary = sealed["summary"], held["summary"]
    sealed_reason, held_reason = sealed_summary["reason"]["kind"], held_summary["reason"]["kind"]
    return (
        sealed["scopes"] == held["scopes"]
        and all(sealed_summary[key] == held_summary[key] for key in ("attempt", "epoch", "generation"))
        and (sealed_reason, held_reason) in (
            ("prior_dispatch_unresolved", "prior_dispatch_unresolved"),
            ("prior_dispatch_unresolved", "cancelled_after_admission"),
            ("cancelled_after_admission", "cancelled_after_admission"),
        )
    )


def _valid_once_reconciliation(record: Any, invocation: dict[str, str]) -> bool:
    if (
        not _has_fields(
            record, "action", "authority", "original", "actor", "reason",
            "resolution_generation", "receipt", "value", "replacement",
        )
        or record["action"] not in ("reconcile_completed", "adopt_deliberate_repeat")
        or not _valid_recovery_audit_actor(record)
        or (record["value"] is not None and type(record["value"]) not in (bool, int))
        or (record["replacement"] is None) != (record["action"] == "reconcile_completed")
        or type(record["receipt"]) is not dict
    ):
        return False
    generation = _hold_details_generation(record["original"], invocation, record["authority"]["namespace"])
    return (
        0 < generation < _history_generation(record["resolution_generation"])
        and record["original"]["summary"]["epoch"] == 1
        and record["original"]["summary"]["reason"]["kind"] != "accepted_failure"
    )


def _valid_recovery_audit_actor(record: dict[str, Any]) -> bool:
    authority = record["authority"]
    return (
        _has_fields(authority, "namespace", "incarnation")
        and all(_is_recovery_key(key) for key in authority.values())
        and _is_recovery_key(record["actor"])
        and _is_recovery_key(record["reason"])
    )
