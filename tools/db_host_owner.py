"""DB-host launch binding and native-owner provisioning for trusted operators."""

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from typing import Protocol

from tools.deployment_assignment import (
    AssignmentError, DbHostRegistration, LaunchAssignment, RegistrationAck, _key, _live,
)
from tools.deployment_maintenance import ServiceRun, SqlEpochAdmission


class SynchronousImport(Protocol):
    def __call__(self, scope: bytes, exact_plan: bytes, cutoff_ns: int, /) -> bytes | None:
        """In-process native import, with no startup authority after return.

        Use the original CLOCK_MONOTONIC cutoff, lower the exact plan with the
        native parser and import one guarded peer session. Return bounded
        {"invocation": ..., "worker": ...} bytes only after native commit ACK;
        None means no confirmed result. No retries or detached work.
        """


class SynchronousRetainedImport(Protocol):
    def __call__(self, scope: bytes, exact_plan: bytes, prepared: bytes, cutoff_ns: int, /) -> bytes | None:
        """One bounded retained-plan registration, with no installation or replay write."""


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
        scope = _encode_scope(_scope(self.target, pins))
        if not callable(self._import):
            raise AssignmentError("DB-host native import is unavailable")
        # Not a grant or handle. The only authority is the guarded call stack.
        return _ack(pins, self._import(scope, exact_plan, cutoff_ns))


@dataclass(frozen=True, slots=True)
class RetainedDbHostRegistrationOwner:
    """DB-host-local operator configuration, never constructed from a consumer request."""

    target: DbHostTarget
    previous: ServiceRun
    current: ServiceRun
    registration: DbHostRegistration
    previous_postmaster_us: int
    postmaster_us: int
    role_oid: int
    logical_worker: str
    decoder_sha256: str
    deadlines: tuple[tuple[str, int], ...]
    original_binding: tuple[str, str, str, str]
    prepared: bytes
    _import: SynchronousRetainedImport

    def register(self, assignment, *, plan_bytes):
        """Spend a DB-host debit and return selection metadata only.

        `original_binding` and `prepared` come from the old durable publisher
        assignment and independently reopened prepared record; `current` is
        the confirmed service owner's run. B's compatible decoder is pinned
        from its own installation. None of these inputs is loaded from a label.
        """
        old, fresh, reg = self.previous, self.current, self.registration
        if (type(old) is not ServiceRun or type(fresh) is not ServiceRun
                or not old.valid() or not fresh.valid()
                or type(assignment) is not LaunchAssignment
                or assignment._store._service_transition != (old, fresh)
                or (old.instance, old.cluster) != (fresh.instance, fresh.cluster)
                or old.generation == fresh.generation or fresh.generation != self.target.server_run
                or type(reg) is not DbHostRegistration or reg.predecessors != 1
                or type(self.previous_postmaster_us) is not int or type(self.postmaster_us) is not int
                or not 0 < self.previous_postmaster_us < self.postmaster_us < 2**63
                or type(self.role_oid) is not int or not 0 < self.role_oid < 2**32
                or not _key(self.logical_worker)
                or type(self.decoder_sha256) is not str
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", self.decoder_sha256)
                or type(self.original_binding) is not tuple or len(self.original_binding) != 4
                or self.original_binding[:2] != (reg.namespace, reg.incarnation)
                or not all(_key(pin) for pin in self.original_binding)
                or type(self.prepared) is not bytes or not 0 < len(self.prepared) <= 4096
                or type(self.deadlines) is not tuple or len(self.deadlines) > 64
                or not callable(self._import)):
            raise AssignmentError("invalid retained DB-host owner pins")
        cutoff_pins = {}
        for pin in self.deadlines:
            if (type(pin) is not tuple or len(pin) != 2 or not _key(pin[0])
                    or type(pin[1]) is not int or not 0 < pin[1] < 2**63
                    or pin[0] in cutoff_pins):
                raise AssignmentError("invalid retained task cutoffs")
            cutoff_pins[pin[0]] = pin[1]
        if reg.task in cutoff_pins and reg.task_cutoff_ms > cutoff_pins[reg.task]:
            raise AssignmentError("replacement cutoff exceeds the retained task cutoff")

        def connect_once(pins, exact_plan, cutoff_ns):
            if pins != reg:
                raise AssignmentError("retained registration differs from its owner pin")
            scope = _encode_scope({
                "registration": _scope(self.target, pins),
                "previous_postmaster_us": self.previous_postmaster_us,
                "postmaster_us": self.postmaster_us, "role_oid": self.role_oid, "worker": self.logical_worker,
                "deadlines": cutoff_pins, "binding": self.original_binding,
            })
            return _ack(pins, self._import(scope, exact_plan, self.prepared, cutoff_ns))

        ack = assignment.start_db_host_registration(
            registration=reg, plan_bytes=plan_bytes, connect_once=connect_once, registration_only=True,
        )
        return {"plan_sha256": reg.plan_sha256, "invocation": reg.invocation, "worker": ack.worker,
                "predecessors": reg.predecessors, "decoder_sha256": self.decoder_sha256}


def stage_native_retained_registration(
    admission, *, previous, current, original_slot, target, registration,
    previous_postmaster_us, postmaster_us, role_oid, logical_worker, decoder_sha256,
    deadlines, plan_bytes, prepared, cutoff_ns,
):
    """Provision one reserved native-owner slot; do not debit or release it in Python."""
    def digest(data):
        return "sha256:" + hashlib.sha256(data).hexdigest()

    if (type(admission) is not SqlEpochAdmission or type(registration) is not DbHostRegistration
            or registration.slot != 0 or registration.predecessors != 1
            or type(plan_bytes) is not bytes or not 0 < len(plan_bytes) <= 128 * 1024
            or digest(plan_bytes) != registration.plan_sha256
            or type(prepared) is not bytes or not 0 < len(prepared) <= 4096):
        raise AssignmentError("invalid native retained registration inputs")
    _live(cutoff_ns)
    with admission._lock() as root:
        runs, closed = admission._history(root)
        if admission._epochs != 2 or runs != [previous, current] or closed:
            raise AssignmentError("native retained registration requires the confirmed successor")
        registration.validate(admission._store(1, current)._plan, 0)
        binding = admission._store(0, previous).read_binding(original_slot)
        config = _encode_scope({
            "version": 1, "previous": asdict(previous), "current": asdict(current),
            "cutoff_ns": cutoff_ns, "reserved_starts": 1, "decoder_sha256": decoder_sha256,
            "prepared_sha256": digest(prepared),
            "scope": {
                "registration": _scope(target, registration),
                "previous_postmaster_us": previous_postmaster_us, "postmaster_us": postmaster_us,
                "role_oid": role_oid, "worker": logical_worker, "deadlines": deadlines, "binding": binding,
            },
        })
        admission._root._write(root, "retained-launch-plan", plan_bytes)
        admission._root._write(root, "retained-prepared", prepared)
        admission._root._write(root, "retained-registration", config)


def _scope(target, pins):
    # The launch assignment verifies the live epoch, debit and exact bytes.
    # The independently configured owner pins the database/principal too.
    if target != DbHostTarget(
        pins.server_run, pins.namespace, pins.incarnation, pins.system_identifier,
        pins.database_oid, pins.database, pins.socket_path, pins.role,
    ):
        raise AssignmentError("DB-host registration differs from the provisioned owner target")
    return {
        "plan_sha256": pins.plan_sha256, "socket_path": target.socket_path,
        "system_identifier": target.system_identifier, "database_oid": target.database_oid,
        "database": target.database, "role": target.role,
        "deployment": {"namespace": target.namespace, "incarnation": target.incarnation},
        "invocation": pins.invocation, "predecessors": pins.predecessors,
        "task_cutoff_ms": pins.task_cutoff_ms,
    }


def _encode_scope(scope):
    encoded = json.dumps(scope, separators=(",", ":")).encode("ascii")
    if len(encoded) > 4096:
        raise AssignmentError("DB-host native import scope exceeds its bound")
    return encoded


def _ack(pins, reply):
    if type(reply) is not bytes or not 0 < len(reply) <= 1024:
        return None
    try:
        ack = json.loads(reply.decode("ascii"), object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        return None
    if (type(ack) is not dict or set(ack) != {"invocation", "worker"}
            or ack["invocation"] != pins.invocation):
        return None
    # The assignment validates the worker key and rechecks the cutoff.
    return RegistrationAck(pins, ack["worker"])
