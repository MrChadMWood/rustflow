"""Literal-argv client for settling a held append-inbox delivery.

Shipped in the installed preview wheel and re-exported by the source SDK.
Both decisions go through a deployment-owned, one-connection Linux service
(`rflow recovery serve-inbox-once` / `serve-seal-once`) that holds the grant;
the client sends only the exact hold selector and never opens the database.
"""

import os
from dataclasses import dataclass
from typing import Any

from ._protected_recovery import (
    NativeCommandError,
    _recovery_envelope,
    _recovery_key,
    _recovery_path,
)


class ReconciliationUnknown(NativeCommandError):
    """The decision may have committed. Check read-only history; do not retry blindly."""

    def __init__(self):
        super().__init__({"error": {"code": "RECONCILIATION_UNKNOWN_CHECK_HISTORY"}})


class DispatchSealUnknown(NativeCommandError):
    """The seal may have committed. Inspect history rather than retrying blindly."""

    def __init__(self):
        super().__init__({"error": {"code": "DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY"}})


@dataclass(frozen=True)
class InboxHoldSelector:
    namespace: str
    incarnation: str
    run: str
    revision: str
    task: str
    attempt: str
    generation: int


_ENDPOINT_CODES = frozenset({
    "INVALID_ARGUMENTS",
    "RECOVERY_ENDPOINT_UNAVAILABLE",
    "STALE_RECOVERY_SELECTION",
    "UNSUPPORTED_INBOX_RECOVERY",
})
_DECISIONS = {
    "reconcile-inbox": (ReconciliationUnknown, {"RECONCILIATION_DENIED", "UNRESOLVED_DESTINATION"}),
    # Both refusals are definite: decided before any write, so no seal exists.
    "seal-non-start": (
        DispatchSealUnknown,
        {"DISPATCH_SEAL_DENIED", "DISPATCH_SEAL_REFUSED", "DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED"},
    ),
}
_HISTORY_CODES = frozenset({"INVALID_ARGUMENTS", "READ_FAILED", "CORRUPT_STORE"})


def _resolution_response(executable: str, action: str, args: list[str]) -> Any:
    decision = _DECISIONS.get(action)
    if decision is None and action not in ("reconciliation", "seal"):
        raise ValueError("INVALID_ARGUMENTS")

    def unknown() -> Exception:
        return decision[0]() if decision else ValueError("INVALID_NATIVE_RESPONSE")

    status, result = _recovery_envelope(
        executable, action, args, unknown, reject_constant=False, unique_keys=False
    )
    if (
        status == 0
        and result.get("operation_status") == "OK"
        and "error" in result
        and result["error"] is None
    ):
        return result.get("data")
    error = result.get("error")
    if status > 0 and type(error) is dict and type(error.get("code")) is str:
        known = _ENDPOINT_CODES | decision[1] if decision else _HISTORY_CODES
        if error["code"] in known:
            raise NativeCommandError({"error": {"code": error["code"]}})
    raise unknown()


def _inbox_selector_args(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
) -> list[str]:
    if (
        type(selector) is not InboxHoldSelector
        or type(selector.generation) is not int
        or not 0 < selector.generation < 2**63
        or type(server_uid) is not int
        or not 0 <= server_uid < 2**32
    ):
        raise ValueError("INVALID_ARGUMENTS")
    endpoint = _recovery_path(socket)
    if not os.path.isabs(endpoint):
        raise ValueError("INVALID_ARGUMENTS")
    keys = (
        selector.namespace,
        selector.incarnation,
        selector.run,
        selector.revision,
        selector.task,
        selector.attempt,
    )
    return [endpoint, str(server_uid), *map(_recovery_key, keys), str(selector.generation)]


def _confirmed(data: Any, field: str) -> bool:
    return type(data) is dict and set(data) == {field} and data[field] is True


def _resolution_history(
    action: str,
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    native_executable: str | os.PathLike[str],
) -> dict[str, Any] | None:
    invocation = {
        "run": _recovery_key(run),
        "revision": _recovery_key(revision),
        "task": _recovery_key(task),
    }
    data = _resolution_response(
        _recovery_path(native_executable), action, [_recovery_path(native_db), *invocation.values()]
    )
    if type(data) is dict and data.get("invocation") == invocation:
        if data.get("found") is True and type(data.get("record")) is dict:
            return data["record"]
        if data.get("found") is False and "record" in data and data["record"] is None:
            return None
    raise ValueError("INVALID_NATIVE_RESPONSE")


def reconcile_inbox(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
    *,
    native_executable: str | os.PathLike[str] = "rflow",
) -> None:
    """Reconcile one exact hold through the Linux service, without database access.

    The service verifies that the inbox applied the original operation and
    settles the hold with the original attempt's receipt. On
    ReconciliationUnknown, read inbox_reconciliation_history; never retry blindly.
    """
    data = _resolution_response(
        _recovery_path(native_executable),
        "reconcile-inbox",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "reconciled"):
        raise ReconciliationUnknown()


def seal_non_start(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
    *,
    native_executable: str | os.PathLike[str] = "rflow",
) -> None:
    """Seal the exact held gate without releasing exclusion or allowing repeat.

    `DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED` (non-start cannot be proven) and
    `DISPATCH_SEAL_REFUSED` are definite: nothing was written. Only
    `DispatchSealUnknown` calls for a passive `dispatch_seal_history` read.
    """
    data = _resolution_response(
        _recovery_path(native_executable),
        "seal-non-start",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "sealed_without_authorization"):
        raise DispatchSealUnknown()


def inbox_reconciliation_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "rflow",
) -> dict[str, Any] | None:
    """Read an audited reconciliation record from an authorized SQLite read path."""
    return _resolution_history("reconciliation", native_db, run, revision, task, native_executable)


def dispatch_seal_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "rflow",
) -> dict[str, Any] | None:
    """Read the retained dispatch seal through an authorized SQLite read path."""
    return _resolution_history("seal", native_db, run, revision, task, native_executable)
