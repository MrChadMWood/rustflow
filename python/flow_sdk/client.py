"""Thin literal-argv client. Native code owns compilation, execution and replay."""

from dataclasses import dataclass
from contextlib import ExitStack
import json
import os
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from .authoring import AssetKey


@dataclass(frozen=True)
class DefinitionRef:
    construction_id: str
    construction_request_digest: str
    definition_id: str
    source_id: str
    environment_id: str
    workspace: str
    incarnation: str
    profile_id: str


class NativeCommandError(RuntimeError):
    def __init__(self, result):
        self.result = result
        super().__init__(result.get("error", {}).get("code", "NATIVE_COMMAND_FAILED"))


class ReconciliationUnknown(NativeCommandError):
    """The decision may have committed. Check read-only history; do not retry blindly."""

    def __init__(self):
        super().__init__({"error": {"code": "RECONCILIATION_UNKNOWN_CHECK_HISTORY"}})


class DispatchSealUnknown(NativeCommandError):
    """The seal may have committed. Inspect history rather than retrying blindly."""

    def __init__(self):
        super().__init__({"error": {"code": "DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY"}})


class EligibilityUnknown(NativeCommandError):
    """The decision may have committed. Check passive history without retrying."""

    def __init__(self):
        super().__init__({"error": {"code": "ELIGIBILITY_UNKNOWN_CHECK_HISTORY"}})


class DeliberateRepeatUnknown(NativeCommandError):
    """The audit may have committed. Check passive history without retrying."""

    def __init__(self):
        super().__init__({"error": {"code": "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY"}})


class OnceRecoveryUnknown(NativeCommandError):
    """The audit may have committed. Inspect passive history without retrying."""

    def __init__(self):
        super().__init__({"error": {"code": "ONCE_RECOVERY_UNKNOWN_CHECK_HISTORY"}})


class CombinedReconciliationUnknown(NativeCommandError):
    """Combined reconciliation may have committed. Inspect passive history without retrying."""

    def __init__(self):
        super().__init__({"error": {"code": "DECISION_UNCONFIRMED"}})


class HeldResolutionUnknown(NativeCommandError):
    """The decision may have committed; consult passive held-resolution history."""

    def __init__(self):
        super().__init__({"error": {"code": "HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY"}})


class InboxReleaseUnknown(NativeCommandError):
    """The stop or release may have committed. Check read-only release history."""

    def __init__(self):
        super().__init__({"error": {"code": "INBOX_RELEASE_UNKNOWN_CHECK_HISTORY"}})


class ExclusionReleaseUnknown(NativeCommandError):
    """Release may have committed. Inspect the original exclusion-release history."""

    def __init__(self):
        super().__init__({"error": {"code": "EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY"}})


class InboxDeliveryWon(NativeCommandError):
    """Delivery already committed. Use a separate reconciliation grant."""

    def __init__(self):
        super().__init__({"error": {"code": "INBOX_DELIVERY_WON_RECONCILE_SEPARATELY"}})


@dataclass(frozen=True)
class InboxHoldSelector:
    namespace: str
    incarnation: str
    run: str
    revision: str
    task: str
    attempt: str
    generation: int


@dataclass(frozen=True)
class NonStartEligibilitySelector:
    """Select one sealed original hold and one exact replacement, not a grant."""

    hold: InboxHoldSelector
    replacement_run: str
    replacement_revision: str
    replacement_task: str


@dataclass(frozen=True)
class DeliberateRepeatSelector:
    """Name a held attempt and its exact replacement, not a risk acceptance."""

    hold: InboxHoldSelector
    replacement_run: str
    replacement_revision: str
    replacement_task: str


@dataclass(frozen=True)
class OnceRecoverySelector:
    """Name the exact write-once hold and replacement, not the action or evidence."""

    hold: InboxHoldSelector
    replacement_run: str
    replacement_revision: str
    replacement_task: str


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


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return obj


def _reject_json_constant(_: str) -> Any:
    raise ValueError("INVALID_NATIVE_RESPONSE")


def _recovery_response(executable: str, action: str, args: list[str]) -> Any:
    strict_mutation = action in ("record-once-recovery", "reconcile-combined", "release-without-repeat")

    def unknown() -> Exception:
        if action == "release-without-repeat":
            return ExclusionReleaseUnknown()
        if action == "reconcile-combined":
            return CombinedReconciliationUnknown()
        if action == "record-once-recovery":
            return OnceRecoveryUnknown()
        if action == "record-held-resolution":
            return HeldResolutionUnknown()
        if action == "record-deliberate-repeat":
            return DeliberateRepeatUnknown()
        if action == "record-eligibility":
            return EligibilityUnknown()
        if action == "seal-non-start":
            return DispatchSealUnknown()
        if action == "stop-and-release-inbox":
            return InboxReleaseUnknown()
        if action == "reconcile-inbox":
            return ReconciliationUnknown()
        return ValueError("INVALID_NATIVE_RESPONSE")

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
            parse_constant=(
                _reject_json_constant
                if strict_mutation or action in ("combined-reconciliation", "exclusion-release")
                else None
            ),
            object_pairs_hook=(
                _unique_json_object
                if strict_mutation or action in (
                    "list", "hold", "held-resolutions", "record-held-resolution", "once-recovery",
                    "combined-reconciliation", "exclusion-release",
                )
                else None
            ),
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
    if (
        completed.returncode == 0
        and result.get("operation_status") == "OK"
        and "error" in result
        and result["error"] is None
    ):
        return result.get("data")
    error = result.get("error")
    if completed.returncode > 0 and type(error) is dict and type(error.get("code")) is str:
        code = error["code"]
        known = {"INVALID_ARGUMENTS"}
        if action == "release-without-repeat":
            unsupported = "UNSUPPORTED_EXCLUSION_RELEASE"
            expected = (3, "UNSUPPORTED") if code == unsupported else (2, "INVALID")
            if (completed.returncode, result.get("operation_status")) != expected or (
                "data" not in result or result["data"] is not None
            ):
                raise unknown()
            known.update({"EXCLUSION_RELEASE_DENIED", unsupported})
        elif action == "reconcile-combined":
            unsupported = "UNSUPPORTED_COMBINED_RECONCILIATION"
            expected = (3, "UNSUPPORTED") if code == unsupported else (2, "INVALID")
            if (
                (completed.returncode, result.get("operation_status")) != expected
                or "data" not in result
                or result["data"] is not None
            ):
                raise unknown()
            known.update({"OPERATOR_DENIED", unsupported})
        elif action == "record-once-recovery":
            expected = (3, "UNSUPPORTED") if code == "UNSUPPORTED_ONCE_RECOVERY_RECORDING" else (2, "INVALID")
            if (
                (completed.returncode, result.get("operation_status")) != expected
                or "data" not in result
                or result["data"] is not None
            ):
                raise unknown()
            known.update({
                "ONCE_RECOVERY_DENIED",
                "ONCE_RECOVERY_STALE_SELECTION",
                "ONCE_RECOVERY_READ_REJECTED",
                "UNSUPPORTED_ONCE_RECOVERY_RECORDING",
            })
        elif action in (
            "reconcile-inbox",
            "stop-and-release-inbox",
            "seal-non-start",
            "record-eligibility",
            "record-deliberate-repeat",
            "record-held-resolution",
        ):
            known.update({
                "RECOVERY_ENDPOINT_UNAVAILABLE",
                "STALE_RECOVERY_SELECTION",
                "UNSUPPORTED_INBOX_RECOVERY",
            })
            if action == "reconcile-inbox":
                known.update({"RECONCILIATION_DENIED", "UNRESOLVED_DESTINATION"})
            elif action == "stop-and-release-inbox":
                if code == "INBOX_DELIVERY_WON_RECONCILE_SEPARATELY":
                    raise InboxDeliveryWon()
                known.add("INBOX_STOP_DENIED")
            elif action == "seal-non-start":
                known.add("DISPATCH_SEAL_DENIED")
            elif action == "record-eligibility":
                known.add("ELIGIBILITY_DENIED")
            elif action == "record-deliberate-repeat":
                known.add("DELIBERATE_REPEAT_DENIED")
            else:
                known.add("HELD_RESOLUTION_DENIED")
        else:
            known.update({"READ_FAILED", "CORRUPT_STORE"})
            if action == "combined-reconciliation":
                known.add("UNSUPPORTED_COMBINED_RECONCILIATION")
        if code in known:
            raise NativeCommandError({"error": {"code": code}})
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


def reconcile_inbox(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Reconcile one exact hold through the Linux service, without database access."""
    data = _recovery_response(
        _recovery_path(native_executable),
        "reconcile-inbox",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "reconciled"):
        raise ReconciliationUnknown()


def stop_and_release_inbox(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Stop an undelivered inbox operation and release exclusion, not repeat authority."""
    data = _recovery_response(
        _recovery_path(native_executable), "stop-and-release-inbox",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "exclusion_released"):
        raise InboxReleaseUnknown()


def inbox_release_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read an audited exclusion release from an authorized SQLite read path."""
    return _inbox_history("release", native_db, run, revision, task, native_executable)


def release_without_repeat(
    native_db: str | os.PathLike[str],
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
    """Release only native exclusion on an exact protected hold (owner-private Linux SQLite).

    No stop, non-start, or repeat is established. An exact replay returns the
    original record. On ExclusionReleaseUnknown, inspect history before acting.
    """
    path = _recovery_path(native_db)
    if not os.path.isabs(path) or type(hold_generation) is not int or not 0 < hold_generation < 2**63:
        raise ValueError("INVALID_ARGUMENTS")
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    authority = {"namespace": _recovery_key(namespace), "incarnation": _recovery_key(incarnation)}
    data = _recovery_response(
        _recovery_path(native_executable), "release-without-repeat",
        [path, *authority.values(), *invocation.values(), _recovery_key(attempt),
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


def exclusion_release_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Inspect the exact exclusion-only release, not an assessed stop or repeat audit."""
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    data = _recovery_response(
        _recovery_path(native_executable), "exclusion-release",
        [_recovery_path(native_db), *invocation.values()],
    )
    if _has_fields(data, "invocation", "found", "record") and data["invocation"] == invocation:
        if data["found"] is True and _valid_exclusion_release(data["record"], invocation):
            return data["record"]
        if data["found"] is False and data["record"] is None:
            return None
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


def inbox_reconciliation_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read an audited reconciliation record from an authorized SQLite read path."""
    return _inbox_history("reconciliation", native_db, run, revision, task, native_executable)


def seal_non_start(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Seal the exact held gate without releasing exclusion or allowing repeat."""
    data = _recovery_response(
        _recovery_path(native_executable),
        "seal-non-start",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "sealed_without_authorization"):
        raise DispatchSealUnknown()


def dispatch_seal_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the retained dispatch seal through an authorized SQLite read path."""
    return _inbox_history("seal", native_db, run, revision, task, native_executable)


def record_non_start_eligibility(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: NonStartEligibilitySelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Record an exact replacement decision through the Linux SQLite service.

    Success includes exact retention. Neither result transfers exclusion nor
    authorizes dispatch. On EligibilityUnknown consult passive history.
    """
    if type(selector) is not NonStartEligibilitySelector:
        raise ValueError("INVALID_ARGUMENTS")
    data = _recovery_response(
        _recovery_path(native_executable), "record-eligibility",
        _replacement_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "eligibility_recorded"):
        raise EligibilityUnknown()


def _replacement_selector_args(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: NonStartEligibilitySelector | DeliberateRepeatSelector | OnceRecoverySelector,
) -> list[str]:
    args = _inbox_selector_args(socket, server_uid, selector.hold)
    replacement = (
        _recovery_key(selector.replacement_run),
        _recovery_key(selector.replacement_revision),
        _recovery_key(selector.replacement_task),
    )
    if replacement == (selector.hold.run, selector.hold.revision, selector.hold.task):
        raise ValueError("INVALID_ARGUMENTS")
    return [*args, *replacement]


def non_start_eligibility_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the decision for the original invocation, not current claim authority."""
    return _inbox_history("eligibility", native_db, run, revision, task, native_executable)


def record_deliberate_repeat(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: DeliberateRepeatSelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Record or acknowledge an exact audit through the Linux SQLite service.

    The operator grant supplies risk acceptance. This does not release the
    hold or authorize dispatch. On DeliberateRepeatUnknown consult history.
    """
    if type(selector) is not DeliberateRepeatSelector:
        raise ValueError("INVALID_ARGUMENTS")
    data = _recovery_response(
        _recovery_path(native_executable), "record-deliberate-repeat",
        _replacement_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "deliberate_repeat_recorded"):
        raise DeliberateRepeatUnknown()


def record_once_recovery(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: OnceRecoverySelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> bool:
    """Record the configured Linux SQLite audit. True means retained, False fresh.

    Neither acknowledgment grants dispatch or releases the hold. On
    OnceRecoveryUnknown, inspect once_recovery_history without retrying.
    """
    if type(selector) is not OnceRecoverySelector:
        raise ValueError("INVALID_ARGUMENTS")
    args = _replacement_selector_args(socket, server_uid, selector)
    if selector.replacement_run.startswith("trigger-run-v1:"):
        raise ValueError("INVALID_ARGUMENTS")
    data = _recovery_response(_recovery_path(native_executable), "record-once-recovery", args)
    if (
        not _has_fields(data, "once_recovery_recorded", "retained")
        or data["once_recovery_recorded"] is not True
        or type(data["retained"]) is not bool
    ):
        raise OnceRecoveryUnknown()
    return data["retained"]


def deliberate_repeat_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the retained decision for the original invocation from SQLite.

    The decision acknowledges possible overlap and duplicate effects. This
    passive read does not report claimability or authorize dispatch.
    """
    return _inbox_history("deliberate-repeat", native_db, run, revision, task, native_executable)


def record_held_resolution(
    socket: str | os.PathLike[str],
    server_uid: int,
    selector: InboxHoldSelector,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Record or acknowledge the exact decision configured on the Linux endpoint.

    The grant supplies the action and operator authority. On
    HeldResolutionUnknown, inspect history separately; do not retry automatically.
    """
    data = _recovery_response(
        _recovery_path(native_executable),
        "record-held-resolution",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if not _confirmed(data, "held_resolution_recorded"):
        raise HeldResolutionUnknown()


def list_recovery_holds(
    native_db: str | os.PathLike[str],
    *,
    limit: int,
    after: str | None = None,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any]:
    """Scan a page of SQLite reservations and return its live holds.

    Continue with the decimal-string ``next`` even if ``holds`` is empty.
    A sweep is neither a snapshot nor a change watermark.
    """
    cursor = 0 if after is None else _history_generation(after)
    if type(limit) is not int or not 1 <= limit <= 256 or (after is not None and not cursor):
        raise ValueError("INVALID_ARGUMENTS")
    args = [_recovery_path(native_db), "--limit", str(limit)]
    if after is not None:
        args.extend(("--after", after))
    data = _recovery_response(_recovery_path(native_executable), "list", args)
    invalid = ValueError("INVALID_NATIVE_RESPONSE")
    if not _has_fields(data, "holds", "scanned", "next"):
        raise invalid
    holds, scanned, continuation = data["holds"], data["scanned"], data["next"]
    if type(scanned) is not int or type(holds) is not list or not len(holds) <= scanned <= limit:
        raise invalid
    previous = cursor
    seen = set()
    for summary in holds:
        generation = _hold_summary_generation(summary)
        if generation <= previous:
            raise invalid
        identity = tuple(summary["invocation"][field] for field in ("run", "revision", "task"))
        if identity in seen:
            raise invalid
        seen.add(identity)
        previous = generation
    if scanned == limit:
        next_generation = _history_generation(continuation)
        if (
            next_generation <= cursor
            or next_generation < previous
            or (len(holds) == scanned and next_generation != previous)
        ):
            raise invalid
    elif continuation is not None:
        raise invalid
    return data


def inspect_recovery_hold(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the exact live SQLite hold and full write scopes, or a confirmed miss."""
    invocation = {
        "run": _recovery_key(run),
        "revision": _recovery_key(revision),
        "task": _recovery_key(task),
    }
    data = _recovery_response(
        _recovery_path(native_executable), "hold", [_recovery_path(native_db), *invocation.values()]
    )
    if _has_fields(data, "invocation", "found", "record") and data["invocation"] == invocation:
        record = data["record"]
        if data["found"] is True and _hold_details_generation(record, invocation):
            return record
        if data["found"] is False and record is None:
            return None
    raise ValueError("INVALID_NATIVE_RESPONSE")


def reconcile_combined_consumption(
    socket: str | os.PathLike[str],
    *,
    server_uid: int,
    namespace: str,
    incarnation: str,
    run: str,
    revision: str,
    task: str,
    attempt: str,
    hold_generation: int,
    native_executable: str | os.PathLike[str] = "flow",
) -> None:
    """Submit one exact original hold to the deployment-owned Linux SQLite endpoint.

    Use a trusted native executable. The service supplies authority and evidence;
    success confirms reconciliation, not permission to repeat or dispatch.
    A definitive operator refusal raises NativeCommandError. On
    CombinedReconciliationUnknown, read combined_reconciliation_history with
    an authorized SQLite path and the original run, revision, and task; compare
    the retained namespace, incarnation, attempt, and hold generation. A miss
    does not establish non-commit or permit retry. This call never resubmits or
    looks up history automatically.
    """
    selector = InboxHoldSelector(namespace, incarnation, run, revision, task, attempt, hold_generation)
    data = _recovery_response(
        _recovery_path(native_executable), "reconcile-combined",
        _inbox_selector_args(socket, server_uid, selector),
    )
    if (
        not _has_fields(data, "schema", "confirmed")
        or type(data["schema"]) is not int
        or data["schema"] != 1
        or data["confirmed"] is not True
    ):
        raise CombinedReconciliationUnknown()


def combined_reconciliation_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read the retained Linux SQLite audit for the original invocation.

    Only a confirmed miss returns None. This lookup never replays a decision
    or checks present artifact availability or dispatch authority.
    """
    invocation = {"run": _recovery_key(run), "revision": _recovery_key(revision), "task": _recovery_key(task)}
    data = _recovery_response(
        _recovery_path(native_executable), "combined-reconciliation", [_recovery_path(native_db), *invocation.values()]
    )
    if _has_fields(data, "invocation", "found", "record") and data["invocation"] == invocation:
        if data["found"] is False and data["record"] is None:
            return None
        if data["found"] is True and _valid_combined_reconciliation(data["record"], invocation):
            return data["record"]
    raise ValueError("INVALID_NATIVE_RESPONSE")


def _recovery_digest(value: Any) -> bool:
    return (
        type(value) is str and len(value) == 71 and value.startswith("sha256:")
        and all(char in "0123456789abcdef" for char in value[7:])
    )


def _valid_combined_reconciliation(record: Any, invocation: dict[str, str]) -> bool:
    if not _has_fields(
        record, "authority", "original", "actor", "reason", "commit", "resolution_generation",
        "contract_digest", "finality_digest", "confirmation", "bundle", "outcome_digest",
    ) or not _valid_recovery_audit_actor(record):
        return False
    namespace = record["authority"]["namespace"]
    original = record["original"]
    generation = _hold_details_generation(original, invocation, namespace)
    if (
        not generation or _history_generation(record["resolution_generation"]) <= generation
        or original["summary"]["epoch"] != 1
        or original["summary"]["reason"]["kind"] == "accepted_failure"
        or any(scope["kind"] != "asset" or scope["partition"] is not None for scope in original["scopes"])
        or not _is_recovery_key(record["commit"])
        or not all(_recovery_digest(record[key]) for key in ("contract_digest", "finality_digest", "outcome_digest"))
    ):
        return False
    return _valid_combined_confirmation(record["confirmation"], namespace) and _valid_combined_bundle(
        record["bundle"], namespace, len(original["scopes"]),
    )


def _valid_combined_confirmation(confirmation: Any, namespace: str) -> bool:
    if not _has_fields(confirmation, "scope", "operation", "selection_digest", "receipt_digest", "applied", "changed_rows"):
        return False
    scope, applied = confirmation["scope"], confirmation["applied"]
    return (
        _has_fields(scope, "namespace", "consumer", "target", "target_incarnation", "generation")
        and scope["namespace"] == namespace
        and all(_is_recovery_key(scope[k]) for k in ("consumer", "target", "target_incarnation"))
        and type(scope["generation"]) is int and 0 < scope["generation"] < 2**64
        and type(confirmation["changed_rows"]) is int and 0 <= confirmation["changed_rows"] < 2**64
        and _is_recovery_key(confirmation["operation"])
        and _recovery_digest(confirmation["selection_digest"]) and _recovery_digest(confirmation["receipt_digest"])
        and type(applied) is list and 1 <= len(applied) <= 256
        and all(_native_id(item, "materialization", 64) for item in applied)
        and len(set(applied)) == len(applied)
    )


def _valid_combined_bundle(bundle: Any, namespace: str, scope_count: int) -> bool:
    if (
        not _has_fields(bundle, "format", "workspace", "status", "returned", "outputs", "checks")
        or bundle["format"] != "result-bundle-v1" or bundle["workspace"] != namespace
        or not _native_id(namespace, "workspace", 32) or bundle["status"] != "SUCCEEDED"
        or bundle["returned"] is not None or bundle["checks"] != []
        or type(bundle["outputs"]) is not list or not scope_count <= len(bundle["outputs"]) <= 64
    ):
        return False
    coordinates = set()
    for output in bundle["outputs"]:
        if (
            not _has_fields(output, "kind", "binding", "coordinate", "artifact")
            or output["kind"] != "materialized" or not _native_id(output["binding"], "asset_binding", 64)
            or not _native_id(output["coordinate"], "asset_coordinate", 64) or output["coordinate"] in coordinates
        ):
            return False
        artifact = output["artifact"]
        if (
            not _has_fields(artifact, "format", "backend", "workspace_id", "blob_digest", "byte_count")
            or artifact["format"] != "artifact-ref-v1" or artifact["backend"] != "local"
            or artifact["workspace_id"] != namespace or not _recovery_digest(artifact["blob_digest"])
            or not _unsigned(artifact["byte_count"])
        ):
            return False
        coordinates.add(output["coordinate"])
    return True


def once_recovery_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> dict[str, Any] | None:
    """Read an exact retained SQLite write-once audit, or a confirmed miss.

    History is not a claimability check or permission to retry.
    """
    invocation = {
        "run": _recovery_key(run),
        "revision": _recovery_key(revision),
        "task": _recovery_key(task),
    }
    data = _recovery_response(
        _recovery_path(native_executable), "once-recovery", [_recovery_path(native_db), *invocation.values()]
    )
    if _has_fields(data, "invocation", "found", "record") and data["invocation"] == invocation:
        record = data["record"]
        if data["found"] is False and record is None:
            return None
        if data["found"] is True and _valid_once_recovery(record, invocation):
            return record
    raise ValueError("INVALID_NATIVE_RESPONSE")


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


def _valid_recovery_audit_actor(record: dict[str, Any]) -> bool:
    authority = record["authority"]
    return (
        _has_fields(authority, "namespace", "incarnation")
        and all(_is_recovery_key(key) for key in authority.values())
        and _is_recovery_key(record["actor"])
        and _is_recovery_key(record["reason"])
    )


def held_resolution_history(
    native_db: str | os.PathLike[str],
    run: str,
    revision: str,
    task: str,
    *,
    native_executable: str | os.PathLike[str] = "flow",
) -> list[dict[str, Any]]:
    """Read keep-held and abandon audits for the original SQLite invocation.

    An empty list means no audits were found, not a failed read. The history
    neither authorizes execution nor proves that the original operation stopped.
    """
    invocation = {
        "run": _recovery_key(run),
        "revision": _recovery_key(revision),
        "task": _recovery_key(task),
    }
    data = _recovery_response(
        _recovery_path(native_executable),
        "held-resolutions",
        [_recovery_path(native_db), *invocation.values()],
    )
    invalid = ValueError("INVALID_NATIVE_RESPONSE")
    if not _has_fields(data, "invocation", "records") or data["invocation"] != invocation:
        raise invalid
    records = data["records"]
    if type(records) is not list or len(records) > 2:
        raise invalid

    previous = 0
    for index, record in enumerate(records):
        if not _has_fields(record, "authority", "hold", "action", "actor", "reason", "audit_generation"):
            raise invalid
        authority = record["authority"]
        if (
            not _valid_recovery_audit_actor(record)
            or record["action"] not in ("keep_held", "abandon")
            or (len(records) == 2 and record["action"] != ("keep_held", "abandon")[index])
        ):
            raise invalid
        held = _hold_details_generation(record["hold"], invocation, authority["namespace"])
        audit = _history_generation(record["audit_generation"])
        if held == 0 or audit <= max(previous, held):
            raise invalid
        previous = audit
    return records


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


def _inbox_history(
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
    data = _recovery_response(
        _recovery_path(native_executable),
        action,
        [_recovery_path(native_db), *invocation.values()],
    )
    if type(data) is dict and data.get("invocation") == invocation:
        if data.get("found") is True and type(data.get("record")) is dict:
            return data["record"]
        if data.get("found") is False and "record" in data and data["record"] is None:
            return None
    raise ValueError("INVALID_NATIVE_RESPONSE")


def _partition_selection(partition):
    if (
        type(partition) is not dict
        or set(partition)
        not in (
            {"space_revision_id", "member_index"},
            {"space_revision_id", "member_index", "time_axis_binding_id"},
        )
        or type(partition["space_revision_id"]) is not str
        or type(partition["member_index"]) is not int
        or not 0 <= partition["member_index"] < 2**53
    ):
        raise ValueError("INVALID_SOURCE_REQUEST")
    for field, domain in (
        ("space_revision_id", "partition_space"),
        ("time_axis_binding_id", "partition_time_axis"),
    ):
        if field not in partition:
            continue
        text = partition[field]
        prefix = domain + ":sha256:"
        if (
            type(text) is not str
            or not text.startswith(prefix)
            or len(text) != len(prefix) + 64
            or any(char not in "0123456789abcdef" for char in text[len(prefix) :])
        ):
            raise ValueError("INVALID_SOURCE_REQUEST")
    return partition


def _invoke(operation, request):
    allowed = {
        "source",
        "workspace",
        "profile",
        "interpreter",
        "trust_project",
        "candidate_profile",
        "command_id",
        "native_executable",
        "timeout",
        "cwd",
        "secret_env",
        "resources",
        "allow_resources",
        "trusted_python_results",
        "prepared_project",
        "partition",
        "task_partitions",
        "targets",
        "reuse_eligible",
        "invocation_policy_file",
    }
    if (
        type(request) is not dict
        or set(request) - allowed
        or not {"source", "workspace", "profile"} <= set(request)
    ):
        raise ValueError("INVALID_SOURCE_REQUEST")
    for flag in (
        "trust_project",
        "candidate_profile",
        "trusted_python_results",
        "prepared_project",
        "reuse_eligible",
    ):
        if flag in request and type(request[flag]) is not bool:
            raise ValueError("INVALID_SOURCE_REQUEST")
    timeout = request.get("timeout", 30)
    if type(timeout) not in (int, float) or not 0 < timeout <= 3600:
        raise ValueError("INVALID_SOURCE_REQUEST")
    intent = request.get("command_id", "command:r128:" + secrets.token_hex(16))
    argv = [
        os.fspath(request.get("native_executable", "flow")),
        operation,
        os.fspath(request["source"]),
        "--workspace",
        os.fspath(request["workspace"]),
        "--profile",
        os.fspath(request["profile"]),
        "--interpreter",
        os.fspath(request.get("interpreter", sys.executable)),
        "--intent",
        intent,
        "--json",
    ]
    if request.get("trust_project", False):
        argv.append("--trust-project")
    if request.get("candidate_profile", False):
        argv.append("--candidate-profile")
    if request.get("prepared_project", False):
        argv.append("--prepared-project")
    if "invocation_policy_file" in request:
        path = request["invocation_policy_file"]
        if operation != "run" or type(path) is not str or not path or "\0" in path:
            raise ValueError("INVALID_SOURCE_REQUEST")
        argv += ["--invocation-policy-file", path]
    if request.get("reuse_eligible", False):
        if operation != "run":
            raise ValueError("INVALID_SOURCE_REQUEST")
        argv.append("--reuse-eligible")
    if request.get("trusted_python_results", False):
        if operation != "run":
            raise ValueError("INVALID_SOURCE_REQUEST")
        argv.append("--trusted-python-results")
    if "cwd" in request:
        argv += ["--cwd", os.fspath(request["cwd"])]
    if "partition" in request:
        if operation != "run":
            raise ValueError("INVALID_SOURCE_REQUEST")
        partition = _partition_selection(request["partition"])
        argv += [
            "--partition-space",
            partition["space_revision_id"],
            "--partition-index",
            str(partition["member_index"]),
        ]
        if "time_axis_binding_id" in partition:
            argv += ["--partition-time-axis", partition["time_axis_binding_id"]]
    task_partitions = None
    if "task_partitions" in request:
        task_partitions = request["task_partitions"]
        if (
            operation != "run"
            or type(task_partitions) is not dict
            or not task_partitions
        ):
            raise ValueError("INVALID_SOURCE_REQUEST")
        for path, selection in task_partitions.items():
            if type(path) is not str or not path or "\0" in path:
                raise ValueError("INVALID_SOURCE_REQUEST")
            _partition_selection(selection)
    if "resources" in request:
        argv += ["--resources", os.fspath(request["resources"])]
    if "targets" in request:
        targets = request["targets"]
        if operation != "run" or type(targets) not in (list, tuple) or not targets:
            raise ValueError("INVALID_SOURCE_REQUEST")
        for target in targets:
            if (
                type(target) is not dict
                or set(target) != {"task_path", "output_name"}
                or type(target["task_path"]) is not str
                or not target["task_path"]
                or "\0" in target["task_path"]
                or (
                    target["output_name"] is not None
                    and (
                        type(target["output_name"]) is not str
                        or not target["output_name"]
                        or "\0" in target["output_name"]
                    )
                )
            ):
                raise ValueError("INVALID_SOURCE_REQUEST")
            if target["output_name"] is None:
                argv += ["--select-task", target["task_path"]]
            else:
                argv += ["--select-output", target["task_path"], target["output_name"]]
    resources = request.get("allow_resources", [])
    if type(resources) not in (list, tuple) or len(resources) > 1024:
        raise ValueError("INVALID_SOURCE_REQUEST")
    for resource in resources:
        if type(resource) is not str or not resource or "\0" in resource:
            raise ValueError("INVALID_SOURCE_REQUEST")
        argv += ["--allow-resource", resource]
    for option, flag, arity in (("secret_env", "--secret-env", 3),):
        entries = request.get(option, [])
        if type(entries) not in (list, tuple) or len(entries) > 1024:
            raise ValueError("INVALID_SOURCE_REQUEST")
        if option == "secret_env" and operation != "run" and entries:
            raise ValueError("INVALID_SOURCE_REQUEST")
        for entry in entries:
            if (
                type(entry) not in (list, tuple)
                or len(entry) != arity
                or any(
                    type(value) is not str or not value or "\0" in value
                    for value in entry
                )
            ):
                raise ValueError("INVALID_SOURCE_REQUEST")
            argv.extend((flag, *entry))
    with ExitStack() as cleanup:
        if task_partitions is not None:
            directory = cleanup.enter_context(
                tempfile.TemporaryDirectory(prefix="rustflow-partitions-")
            )
            path = Path(directory) / "task-partitions.json"
            with path.open("w") as stream:
                json.dump(task_partitions, stream)
            argv += ["--task-partitions", str(path)]
        completed = subprocess.run(
            argv, capture_output=True, text=True, timeout=timeout, check=False
        )
    try:
        result = json.loads(completed.stdout)
    except ValueError:
        raise ValueError("INVALID_NATIVE_RESPONSE") from None
    if (
        type(result) is not dict
        or type(result.get("schema_version")) is not int
        or result["schema_version"] != 1
        or result.get("command_id") != intent
        or result.get("operation") != operation
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return result


def compile_definition(source, trust, profile, *, workspace, **options):
    """Compile with one native invocation; never import the source in this process."""
    result = _invoke(
        "compile",
        dict(
            options,
            source=source,
            trust_project=trust,
            profile=profile,
            workspace=workspace,
        ),
    )
    if result.get("error") is not None:
        raise NativeCommandError(result)
    return DefinitionRef(**result["data"]["definition_ref"])


def run(request):
    """Return the native CommandResult, including failed domain outcomes unchanged.

    Optional invocation_policy_file is a nonempty, NUL-free string path forwarded
    to native run only. Native code loads and validates it; omission keeps existing
    defaults. This option does not extend supported recovery or bypass pending
    SOURCE guards. Client timeout is a wait limit, not an invocation policy clock.
    """
    return _invoke("run", request)


def _asset_arguments(
    action, subject, workspace, profile, executable, candidate, timeout
):
    if (
        type(candidate) is not bool
        or type(timeout) not in (int, float)
        or not 0 < timeout <= 3600
    ):
        raise ValueError("INVALID_ASSET_REQUEST")
    argv = [
        os.fspath(executable),
        "asset",
        action,
        subject,
        "--workspace",
        os.fspath(workspace),
        "--profile",
        os.fspath(profile),
        "--json",
    ]
    if candidate:
        argv.append("--candidate-profile")
    return argv


def _native_id(value, domain, width):
    prefix = domain + (":r128:" if width == 32 else ":sha256:")
    return (
        type(value) is str
        and value.startswith(prefix)
        and len(value) == len(prefix) + width
        and all(char in "0123456789abcdef" for char in value[len(prefix) :])
    )


def _unsigned(value, *, positive=False):
    return (
        type(value) is str
        and 0 < len(value) <= 20
        and all(char in "0123456789" for char in value)
        and (value == "0" or not value.startswith("0"))
        and int(value) <= 2**64 - 1
        and (not positive or value != "0")
    )


def _asset_record(value, kind):
    return (
        type(value) is dict
        and set(value) == {"schema_version", "record_type", "record_id", "payload"}
        and type(value["schema_version"]) is int
        and value["schema_version"] == 1
        and value["record_type"] == kind
        and _native_id(value["record_id"], kind, 64)
        and type(value["payload"]) is dict
    )


def _binding_record(value):
    if not _asset_record(value, "asset_binding"):
        return False
    payload = value["payload"]
    if set(payload) != {
        "asset_key_id",
        "asset_definition_id",
        "scope",
        "partition",
        "target",
    }:
        return False
    scope, partition, target = payload["scope"], payload["partition"], payload["target"]
    if (
        not _native_id(payload["asset_key_id"], "asset_key", 64)
        or not _native_id(payload["asset_definition_id"], "asset_definition", 64)
        or type(scope) is not dict
        or set(scope) != {"name", "account_scope", "resource_scope"}
        or type(scope["name"]) is not list
        or not scope["name"]
        or any(type(part) is not str or not part for part in scope["name"])
        or any(
            type(scope[field]) is not str or not scope[field]
            for field in ("account_scope", "resource_scope")
        )
        or type(target) is not dict
        or type(target.get("kind")) is not str
    ):
        return False
    if partition is not None and (
        type(partition) is not dict
        or set(partition) != {"space_revision_id", "values"}
        or not _native_id(partition["space_revision_id"], "partition_space", 64)
        or type(partition["values"]) is not dict
    ):
        return False
    reference = {
        "VIRTUAL": "virtual_definition",
        "PRODUCED": "producer_binding",
        "EXTERNAL": "external_data_ref",
    }.get(target["kind"])
    if reference is None:
        return False
    fields = {"kind", reference + "_id"}
    if target["kind"] == "PRODUCED":
        fields.add("output")
        output = target.get("output")
        if (
            type(output) is not dict
            or set(output) != {"task_path", "output_name"}
            or any(type(value) is not str or not value for value in output.values())
        ):
            return False
    return set(target) == fields and _native_id(
        target[reference + "_id"], reference, 64
    )


def _asset_error(error, status):
    if type(error) is not dict or set(error) != {
        "code",
        "category",
        "message",
        "source_spans",
        "entity_ids",
        "retry_advice",
        "cause_codes",
        "incident_id",
    }:
        return False
    code = error["code"]
    return (
        type(code) is str
        and 0 < len(code) <= 128
        and "A" <= code[0] <= "Z"
        and all(char in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for char in code)
        and error["category"] == status
        and type(error["message"]) is str
        and len(error["message"]) <= 256
        and error["source_spans"] == []
        and error["entity_ids"] == []
        and error["retry_advice"] == "NO_AUTOMATIC_RETRY"
        and error["cause_codes"] in ([], ["DIAGNOSTIC_RESOURCE_LIMIT"])
        and error["incident_id"] is None
    )


def _resolution_shape(data):
    if (
        not _native_id(data.get("workspace"), "workspace", 32)
        or not _native_id(data.get("incarnation"), "incarnation", 32)
        or not _native_id(data.get("profile_id"), "profile", 64)
        or not _unsigned(data.get("owner_generation"), positive=True)
        or not _unsigned(data.get("cut_sequence"), positive=True)
        or type(data.get("alias_chain")) is not list
        or type(data.get("terminal")) is not dict
    ):
        return False
    for hop in data["alias_chain"]:
        if (
            type(hop) is not dict
            or set(hop)
            != {"asset_binding", "virtual_definition_id", "target_binding_id"}
            or not _binding_record(hop["asset_binding"])
            or not _native_id(hop["virtual_definition_id"], "virtual_definition", 64)
            or not _native_id(hop["target_binding_id"], "asset_binding", 64)
        ):
            return False
    terminal = data["terminal"]
    if (
        set(terminal) != {"kind", "asset_binding", "declaration", "reference_strength"}
        or type(terminal["kind"]) is not str
    ):
        return False
    kinds = {
        "PRODUCED": (
            "producer_binding",
            ("PRODUCER_DECLARATION_NO_EXECUTION_SELECTED",),
        ),
        "EXTERNAL": (
            "external_data_ref",
            (
                "MUTABLE_LOCATION_ONLY",
                "DECLARED_PINNING_UNVERIFIED",
                "NATIVE_MANAGED_RESULT",
            ),
        ),
        "VIEW": ("virtual_definition", ("OPAQUE_VIEW_NOT_EVALUATED",)),
    }
    expected = kinds.get(terminal["kind"])
    return (
        expected is not None
        and _binding_record(terminal["asset_binding"])
        and _asset_record(terminal["declaration"], expected[0])
        and terminal["reference_strength"] in expected[1]
    )


def _asset_result(argv, timeout):
    completed = subprocess.run(
        argv, capture_output=True, text=True, timeout=timeout, check=False
    )
    try:
        result = json.loads(completed.stdout)
    except ValueError:
        raise ValueError("INVALID_NATIVE_RESPONSE") from None
    if (
        type(result) is not dict
        or set(result)
        != {
            "schema_version",
            "command_id",
            "operation",
            "operation_status",
            "error",
            "outcomes",
            "data",
        }
        or type(result.get("schema_version")) is not int
        or result["schema_version"] != 1
        or result.get("operation") != "asset"
        or not _native_id(result.get("command_id"), "command", 32)
        or type(result.get("outcomes")) is not dict
        or set(result["outcomes"])
        != {"execution", "required_outputs", "checks", "publication", "shutdown"}
        or any(value != "NOT_APPLICABLE" for value in result["outcomes"].values())
        or type(result["operation_status"]) is not str
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    if result["error"] is None:
        if (
            completed.returncode != 0
            or result.get("operation_status") != "OK"
            or type(result["data"]) is not dict
        ):
            raise ValueError("INVALID_NATIVE_RESPONSE")
    elif (
        completed.returncode == 0
        or result.get("operation_status")
        not in {
            "INVALID",
            "UNSUPPORTED",
            "BLOCKED",
            "FAILED",
            "UNCERTAIN",
            "CONFLICT",
            "RESOURCE_LIMIT",
            "CANCELED",
            "IO",
            "CORRUPT",
        }
        or not _asset_error(result["error"], result["operation_status"])
        or result["data"] is not None
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return result


def _declare_asset(
    action, payload, workspace, profile, command_id, executable, candidate, timeout
):
    intent = (
        "command:r128:" + secrets.token_hex(16) if command_id is None else command_id
    )
    if not _native_id(intent, "command", 32):
        raise ValueError("INVALID_ASSET_REQUEST")
    # Validate options before creating transport; native owns declaration meaning.
    argv = _asset_arguments(
        action, "", workspace, profile, executable, candidate, timeout
    )
    with tempfile.TemporaryDirectory(prefix="rustflow-asset-") as directory:
        request = Path(directory) / "request.json"
        encoded = json.dumps(payload)
        # Correlate with the actual wire submission, not caller-owned mutable
        # dictionaries that may change while the native invocation is running.
        submitted = json.loads(encoded)
        request.write_text(encoded, encoding="utf-8")
        argv[3] = str(request)
        result = _asset_result([*argv, "--intent", intent], timeout)
    if result["error"] is not None:
        return result, submitted
    data = result["data"]
    record, receipt = data.get("record"), data.get("receipt")
    if (
        data.get("commit_model") != "REGISTRY_MULTI_COMMIT"
        or not _binding_record(record)
        or type(receipt) is not dict
        or set(receipt)
        != {
            "intent_id",
            "record_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        }
        or receipt.get("intent_id") != intent
        or receipt.get("record_id") != record["record_id"]
        or not _native_id(receipt["incarnation"], "incarnation", 32)
        or not _unsigned(receipt["owner_generation"], positive=True)
        or not _unsigned(receipt["committed_sequence"], positive=True)
        or any(
            data.get(field) != value
            for field, value in {
                "declaration_status": "REGISTERED",
                "materialization": "NOT_CREATED",
                "execution": "NOT_STARTED",
                "checks": "NOT_RUN",
                "publication": "NOT_PUBLISHED",
            }.items()
        )
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return result, submitted


def declare_asset_alias(
    key: AssetKey,
    target_binding_id: str,
    *,
    workspace,
    profile,
    command_id=None,
    native_executable="flow",
    candidate_profile=False,
    timeout=30,
):
    """Return native alias registration results; never execute or retry work.

    Supply command_id to control resume after timeout. It is the durable parent
    intent in data.receipt, not the per-invocation envelope command ID. Timeout
    may leave committed metadata; removing the temporary transport is no rollback.
    """
    if (
        type(key) is not AssetKey
        or type(target_binding_id) is not str
        or not target_binding_id
        or "\0" in target_binding_id
    ):
        raise ValueError("INVALID_ASSET_REQUEST")
    result, _ = _declare_asset(
        "alias",
        dict(key=key.as_dict(), target_binding_id=target_binding_id),
        workspace,
        profile,
        command_id,
        native_executable,
        candidate_profile,
        timeout,
    )
    if result["error"] is None and (
        result["data"].get("scope") != "NATIVE_VIRTUAL_ALIAS_DECLARATION"
        or result["data"].get("target_binding_id") != target_binding_id
        or result["data"]["record"]["payload"]["target"]["kind"] != "VIRTUAL"
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return result


def declare_external_asset(
    key: AssetKey,
    reference: dict,
    *,
    scope: dict,
    partition=None,
    workspace,
    profile,
    command_id=None,
    native_executable="flow",
    candidate_profile=False,
    timeout=30,
):
    """Return native external metadata registration; never read external data.

    Reference fields are persisted metadata and must be credential-free. Native
    code validates reference/scope/partition meaning. Supply command_id for
    deliberate prefix resume after timeout; transport cleanup is not rollback.
    """
    if (
        type(key) is not AssetKey
        or type(reference) is not dict
        or type(scope) is not dict
        or (partition is not None and type(partition) is not dict)
    ):
        raise ValueError("INVALID_ASSET_REQUEST")
    result, submitted = _declare_asset(
        "external",
        dict(key=key.as_dict(), reference=reference, scope=scope, partition=partition),
        workspace,
        profile,
        command_id,
        native_executable,
        candidate_profile,
        timeout,
    )
    if result["error"] is not None:
        return result
    data = result["data"]
    binding = data["record"]["payload"]
    mode = submitted["reference"].get("read_binding")
    strengths = {
        "LOCATION_ONLY": "MUTABLE_LOCATION_ONLY",
        "DECLARED_VERSION": "DECLARED_PINNING_UNVERIFIED",
        "NATIVE_RESULT": "NATIVE_MANAGED_RESULT",
    }
    if (
        data.get("scope") != "NATIVE_EXTERNAL_ASSET_DECLARATION"
        or binding["target"]["kind"] != "EXTERNAL"
        or not _native_id(data.get("external_data_ref_id"), "external_data_ref", 64)
        or data["external_data_ref_id"] != binding["target"].get("external_data_ref_id")
        or type(mode) is not str
        or mode not in strengths
        or data.get("reference_strength") != strengths[mode]
        or binding["scope"] != submitted["scope"]
        or binding["partition"] != submitted["partition"]
        or data.get("physical_availability") != "NOT_EVALUATED"
        or data.get("expiry") != "NOT_EVALUATED"
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return result


def resolve_asset_binding(
    binding_id: str,
    *,
    workspace,
    profile,
    native_executable="flow",
    candidate_profile=False,
    timeout=30,
):
    """Return native passive binding meaning; never fetch data or evaluate views."""
    if type(binding_id) is not str or not binding_id or "\0" in binding_id:
        raise ValueError("INVALID_ASSET_REQUEST")
    argv = _asset_arguments(
        "resolve",
        binding_id,
        workspace,
        profile,
        native_executable,
        candidate_profile,
        timeout,
    )
    result = _asset_result(argv, timeout)
    if result["error"] is not None:
        return result
    data = result["data"]
    if (
        data.get("scope") != "REGISTERED_ASSET_BINDING_RESOLUTION"
        or data.get("requested_binding_id") != binding_id
        or not _resolution_shape(data)
        or any(
            data.get(field) != value
            for field, value in {
                "resolution_authority": "DECLARATION_ONLY",
                "materialization": "NOT_SELECTED",
                "physical_availability": "NOT_EVALUATED",
                "expiry": "NOT_EVALUATED",
                "partition_translation": "NOT_EVALUATED",
                "execution": "NOT_STARTED",
                "checks": "NOT_RUN",
                "publication": "NOT_PUBLISHED",
            }.items()
        )
    ):
        raise ValueError("INVALID_NATIVE_RESPONSE")
    return result
