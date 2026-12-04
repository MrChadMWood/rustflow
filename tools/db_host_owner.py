"""DB-host launch binding contract, internal to a trusted deployment owner.

There is deliberately no loader, subprocess connector, or default importer.
"""

import json
from dataclasses import dataclass
from typing import Protocol

from tools.deployment_assignment import AssignmentError, RegistrationAck


class SynchronousImport(Protocol):
    def __call__(self, scope: bytes, exact_plan: bytes, cutoff_ns: int, /) -> bytes | None:
        """In-process native import, with no startup authority after return.

        Use the original CLOCK_MONOTONIC cutoff, lower the exact plan with the
        native parser and import one guarded peer session. Return bounded
        {"invocation": ..., "worker": ...} bytes only after native commit ACK;
        None means no confirmed result. No retries or detached work.
        """


@dataclass(frozen=True, slots=True)
class DbHostTarget:
    """Independent deployment setup pins, not derived from a launch request."""

    server_run: str
    namespace: str
    incarnation: str
    system_identifier: int
    database_oid: int
    database: str
    socket_path: str
    role: str


def _unique_object(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate ACK key")
    return value


@dataclass(frozen=True, slots=True)
class DbHostRegistrationOwner:
    target: DbHostTarget
    _import: SynchronousImport

    def start_preselected(self, assignment, *, registration, plan_bytes, grant, endpoints, start,
                          decoder_sha256=None):
        """Consume only the Python owner's live debit; own all worker ends."""
        return assignment.start_registered_preselected(
            registration=registration, plan_bytes=plan_bytes, connect_once=self._connect_once,
            grant=grant, endpoints=endpoints, start=start, decoder_sha256=decoder_sha256,
        )

    def _connect_once(self, pins, exact_plan, cutoff_ns):
        # The assignment has verified the live epoch, debit and exact bytes.
        # Separately pin which service/database/principal this owner may use.
        t = self.target
        if t != DbHostTarget(
            pins.server_run, pins.namespace, pins.incarnation, pins.system_identifier,
            pins.database_oid, pins.database, pins.socket_path, pins.role,
        ):
            raise AssignmentError("DB-host registration differs from the provisioned owner target")
        scope = json.dumps({
            "plan_sha256": pins.plan_sha256, "socket_path": t.socket_path,
            "system_identifier": t.system_identifier, "database_oid": t.database_oid,
            "database": t.database, "role": t.role,
            "deployment": {"namespace": t.namespace, "incarnation": t.incarnation},
            "invocation": pins.invocation, "predecessors": pins.predecessors,
            "task_cutoff_ms": pins.task_cutoff_ms,
        }, separators=(",", ":")).encode("ascii")
        if len(scope) > 4096 or not callable(self._import):
            raise AssignmentError("DB-host native import is unavailable")
        # Not a grant or handle. The only authority is the guarded call stack.
        reply = self._import(scope, exact_plan, cutoff_ns)
        if type(reply) is not bytes or not 0 < len(reply) <= 1024:
            return None
        try:
            ack = json.loads(reply.decode("ascii"), object_pairs_hook=_unique_object)
        except (ValueError, RecursionError):
            return None
        if (type(ack) is not dict or set(ack) != {"invocation", "worker"}
                or ack["invocation"] != pins.invocation):
            return None
        # The assignment validates the worker key and rechecks the cutoff
        # before accepting this exact invocation's live response.
        return RegistrationAck(pins, ack["worker"])
