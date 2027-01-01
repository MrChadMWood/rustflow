"""RustFlow local preview.

Every public name is loaded from its module on first use (PEP 562), so a
process that imports ``rflow`` for one part of it (a task's child process,
say) does not pay for the rest. ``from rflow import X``, ``rflow.X``,
``dir(rflow)`` and ``__all__`` behave as with eager imports.
"""

import importlib as _importlib
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Any as _Any

# Each public name and the submodule that defines it.
_EXPORTS: dict[str, str] = {
    "DispatchSealUnknown": "_inbox_resolution",
    "InboxHoldSelector": "_inbox_resolution",
    "ReconciliationUnknown": "_inbox_resolution",
    "dispatch_seal_history": "_inbox_resolution",
    "inbox_reconciliation_history": "_inbox_resolution",
    "reconcile_inbox": "_inbox_resolution",
    "seal_non_start": "_inbox_resolution",
    "ExclusionReleaseUnknown": "_protected_recovery",
    "NativeCommandError": "_protected_recovery",
    "OnceReconcileUnknown": "_protected_recovery",
    "PostgresRecoverySocket": "_protected_recovery",
    "RepeatOnceUnknown": "_protected_recovery",
    "exclusion_release_history": "_protected_recovery",
    "inspect_recovery_hold": "_protected_recovery",
    "once_reconciliation_history": "_protected_recovery",
    "reconcile_once": "_protected_recovery",
    "release_without_repeat": "_protected_recovery",
    "repeat_once": "_protected_recovery",
    "repeat_once_history": "_protected_recovery",
}


def __getattr__(name: str) -> _Any:
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(_importlib.import_module(f".{module}", __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))


if _TYPE_CHECKING:
    from ._inbox_resolution import (
        DispatchSealUnknown,
        InboxHoldSelector,
        ReconciliationUnknown,
        dispatch_seal_history,
        inbox_reconciliation_history,
        reconcile_inbox,
        seal_non_start,
    )
    from ._protected_recovery import (
        ExclusionReleaseUnknown,
        NativeCommandError,
        OnceReconcileUnknown,
        PostgresRecoverySocket,
        RepeatOnceUnknown,
        exclusion_release_history,
        inspect_recovery_hold,
        once_reconciliation_history,
        reconcile_once,
        release_without_repeat,
        repeat_once,
        repeat_once_history,
    )

__all__ = [
    "DispatchSealUnknown",
    "ExclusionReleaseUnknown",
    "InboxHoldSelector",
    "NativeCommandError",
    "PostgresRecoverySocket",
    "ReconciliationUnknown",
    "OnceReconcileUnknown",
    "RepeatOnceUnknown",
    "dispatch_seal_history",
    "exclusion_release_history",
    "inbox_reconciliation_history",
    "inspect_recovery_hold",
    "reconcile_inbox",
    "once_reconciliation_history",
    "reconcile_once",
    "release_without_repeat",
    "repeat_once",
    "repeat_once_history",
    "seal_non_start",
]
