"""Operator admission barrier for one dedicated persistent cluster (internal)."""

import fcntl
import json
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from typing import Protocol

from tools.deployment_assignment import AssignmentError, AssignmentStore, _encode, _key, _live


@dataclass(frozen=True)
class ServiceRun:
    instance: str
    cluster: str
    generation: str

    def valid(self):
        return all(_key(item) for item in (self.instance, self.cluster, self.generation))


@dataclass(frozen=True)
class CompleteStop:
    run: ServiceRun


class ServiceControl(Protocol):
    """Trusted operator adapter; each observation is bounded by cutoff_ns.

    Fence all old client starts before requesting stop; no process from the
    named run may remain at `stop` return. Restart closed to old access and
    check the authenticated persistent cluster and new service generation.
    Never implement with a client-close, catalog sample or restart request.
    """

    def fence(self, run: ServiceRun, cutoff_ns: int) -> None: ...
    def stop(self, run: ServiceRun, cutoff_ns: int) -> CompleteStop: ...
    def start(self, proof: CompleteStop, cutoff_ns: int) -> ServiceRun: ...
    def confirm_fenced(self, previous: ServiceRun, current: ServiceRun, cutoff_ns: int) -> None: ...


@dataclass(frozen=True)
class PostgresRole:
    oid: int
    name: str


@dataclass(frozen=True)
class PostgresAccess:
    endpoint: str  # Operator-assigned TCP/TLS or Unix peer route, including source binding.
    role: PostgresRole


@dataclass(frozen=True)
class PostgresDatabase:
    system_identifier: int
    oid: int
    name: str
    namespace: str
    incarnation: str


@dataclass(frozen=True)
class PublisherRetirement:
    role: PostgresRole
    binding: tuple[str, str, str, str]  # Namespace, incarnation, attempt, commit.


@dataclass(frozen=True)
class PostgresFenceScope:
    run: ServiceRun
    control: str  # Exact operator-managed service/process boundary.
    database: PostgresDatabase
    old_access: frozenset[PostgresAccess]
    old_channel_owners: frozenset[str]
    recovery: PostgresAccess
    publisher: PublisherRetirement


@dataclass(frozen=True)
class PostgresIngressFence:
    run: ServiceRun
    control: str
    blocked_starts: frozenset[PostgresAccess]
    disarmed_channel_owners: frozenset[str]


@dataclass(frozen=True)
class PostgresProcessStop:
    run: ServiceRun
    control: str
    postmaster_exited: bool
    boundary_empty: bool
    auto_restart_inhibited: bool


@dataclass(frozen=True)
class PostgresRestart:
    run: ServiceRun
    control: str
    database: PostgresDatabase


@dataclass(frozen=True)
class PostgresAccessConfirmation:
    previous: ServiceRun
    current: ServiceRun
    control: str
    database: PostgresDatabase
    denied: frozenset[PostgresAccess]
    authenticated_recovery: PostgresAccess
    retired_publisher: PublisherRetirement


class PostgresObservations(Protocol):
    """Trusted service/route owner, not a wire format; see postgres-maintenance-access.md.

    Return None or raise on uncertainty. Never echo requested identities as evidence.
    Keep ingress isolated through re-entry and obey each caller's cutoff.
    """

    def fence(self, run: ServiceRun, cutoff_ns: int) -> PostgresIngressFence | None: ...
    def stop(self, run: ServiceRun, cutoff_ns: int) -> PostgresProcessStop | None: ...
    def start(self, proof: CompleteStop, cutoff_ns: int) -> PostgresRestart | None: ...
    def confirm_fenced(
        self, previous: ServiceRun, current: ServiceRun, cutoff_ns: int
    ) -> PostgresAccessConfirmation | None: ...


class PostgresMaintenanceControl:
    """Verify one provisioned PostgreSQL transition for SqlEpochAdmission."""

    def __init__(self, scope: PostgresFenceScope, observe: PostgresObservations):
        recovery = scope.recovery.role
        if (not scope.old_access or scope.publisher.role not in {a.role for a in scope.old_access}
                or any(recovery.oid == a.role.oid or recovery.name == a.role.name
                       for a in scope.old_access)
                or scope.publisher.binding[:2] != (scope.database.namespace, scope.database.incarnation)):
            raise AssignmentError("invalid PostgreSQL maintenance principal or binding scope")
        self._scope = scope
        self._observe = observe

    def fence(self, run: ServiceRun, cutoff_ns: int) -> None:
        scope = self._scope
        if run != scope.run:
            raise AssignmentError("wrong PostgreSQL run for startup fence")
        expected = PostgresIngressFence(run, scope.control, scope.old_access, scope.old_channel_owners)
        if self._observe.fence(run, cutoff_ns) != expected:
            raise AssignmentError("PostgreSQL startup fence or channel owner disposition unconfirmed")

    def stop(self, run: ServiceRun, cutoff_ns: int) -> CompleteStop:
        evidence = self._observe.stop(run, cutoff_ns)
        if (not isinstance(evidence, PostgresProcessStop) or evidence.run != self._scope.run
                or evidence.run != run or evidence.control != self._scope.control
                or evidence.postmaster_exited is not True or evidence.boundary_empty is not True
                or evidence.auto_restart_inhibited is not True):
            raise AssignmentError("complete stop of the exact PostgreSQL process boundary unconfirmed")
        return CompleteStop(run)

    def start(self, proof: CompleteStop, cutoff_ns: int) -> ServiceRun:
        evidence = self._observe.start(proof, cutoff_ns)
        if (not isinstance(evidence, PostgresRestart) or evidence.control != self._scope.control
                or evidence.database != self._scope.database):
            raise AssignmentError("authenticated PostgreSQL restart or database identity unconfirmed")
        return evidence.run

    def confirm_fenced(self, previous: ServiceRun, current: ServiceRun, cutoff_ns: int) -> None:
        scope = self._scope
        expected = PostgresAccessConfirmation(previous, current, scope.control, scope.database,
                                              scope.old_access, scope.recovery, scope.publisher)
        if self._observe.confirm_fenced(previous, current, cutoff_ns) != expected:
            raise AssignmentError("PostgreSQL stale access, publisher retirement or recovery unconfirmed")


def _not_an_assignment():
    raise AssignmentError("maintenance root cannot issue launch grants")


class SqlEpochAdmission:
    """Append-only closed/ready transitions and disjoint prebudgeted allowances."""

    def __init__(self, path, plan, initial: ServiceRun, *, epochs: int):
        if (type(epochs) is not int or not 1 <= epochs <= 32 or not initial.valid()
                or initial.generation != plan.server_run):
            raise AssignmentError("invalid SQL epoch policy")
        self._root = AssignmentStore(path, plan, _epoch_guard=_not_an_assignment)
        self._path = path
        self._plan = plan
        self._initial = initial
        self._epochs = epochs
        self._policy = _encode({"format": 1, "initial": asdict(initial), "epochs": epochs})

    @contextmanager
    def _lock(self):
        with self._root._open() as fd:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise AssignmentError("SQL admission transition in progress") from error
            try:
                yield fd
            finally:
                # Unlock the description, not only this FD: a child spawned
                # by another thread may hold a copy until its exec.
                fcntl.flock(fd, fcntl.LOCK_UN)

    def initialize(self):
        self._root.initialize()
        with self._lock() as fd:
            self._store(0, self._initial).initialize()
            self._root._write(fd, "policy", self._policy)
            self._root._write(fd, "run-0", _encode(asdict(self._initial)))

    def _optional(self, fd, name):
        try:
            return self._root._read(fd, name, durable=True)
        except FileNotFoundError:
            return None

    def _history(self, fd):
        self._root._check_plan(fd)
        if self._root._read(fd, "policy", durable=True) != self._policy:
            raise AssignmentError("SQL epoch policy mismatch")
        runs = []
        closed = False
        for index in range(self._epochs):
            raw = self._optional(fd, f"run-{index}")
            if raw is None:
                break
            try:
                run = ServiceRun(**json.loads(raw))
            except (ValueError, TypeError) as error:
                raise AssignmentError("invalid SQL epoch record") from error
            if (not run.valid() or raw != _encode(asdict(run))
                    or (not runs and run != self._initial)
                    or (runs and (not closed or not self._fresh(run, runs)))):
                raise AssignmentError("inconsistent SQL epoch history")
            runs.append(run)
            marker = self._optional(fd, f"closed-{index}")
            if marker is not None and marker != raw:
                raise AssignmentError("invalid SQL admission close record")
            closed = marker is not None
        if not runs:
            raise AssignmentError("SQL admission has no ready epoch")
        return runs, closed

    def _fresh(self, run, runs):
        return ((run.instance, run.cluster) == (self._initial.instance, self._initial.cluster)
                and run.generation not in {past.generation for past in runs})

    def _store(self, index, run, previous=None):
        return AssignmentStore(self._path / f"assignments-{index}",
                               replace(self._plan, server_run=run.generation),
                               _epoch_guard=lambda: self._gate(run),
                               _service_transition=(previous, run))

    @contextmanager
    def _gate(self, run):
        with self._lock() as fd:
            runs, closed = self._history(fd)
            if closed or runs[-1] != run:
                raise AssignmentError("SQL admission is closed for this epoch")
            yield

    def current_assignments(self):
        with self._lock() as fd:
            runs, closed = self._history(fd)
            if closed:
                raise AssignmentError("SQL admission is closed")
            previous = runs[-2] if len(runs) > 1 else None
            return self._store(len(runs) - 1, runs[-1], previous)

    def read_binding(self, index, slot):
        with self._lock() as fd:
            runs, _ = self._history(fd)
            if type(index) is not int or not 0 <= index < len(runs):
                raise AssignmentError("unknown SQL epoch")
            return self._store(index, runs[index]).read_binding(slot)

    def maintain(self, service: ServiceControl, *, cutoff_ns):
        """Record close before effects; publish new grants only after all observations."""
        _live(cutoff_ns)
        with self._lock() as fd:
            runs, closed = self._history(fd)
            previous = runs[-1]
            if not closed:
                self._root._write(fd, f"closed-{len(runs) - 1}", _encode(asdict(previous)))
            if len(runs) == self._epochs:
                raise AssignmentError("prebudgeted lifetime assignments exhausted")
            _live(cutoff_ns)
            service.fence(previous, cutoff_ns)
            _live(cutoff_ns)
            proof = service.stop(previous, cutoff_ns)
            _live(cutoff_ns)
            if not isinstance(proof, CompleteStop) or proof.run != previous:
                raise AssignmentError("complete stop of the exact service run is unconfirmed")
            current = service.start(proof, cutoff_ns)
            _live(cutoff_ns)
            if not isinstance(current, ServiceRun) or not current.valid() or not self._fresh(current, runs):
                raise AssignmentError("persistent cluster or new service generation unconfirmed")
            service.confirm_fenced(previous, current, cutoff_ns)
            _live(cutoff_ns)
            self._store(len(runs), current).initialize()
            _live(cutoff_ns)
            self._root._write(fd, f"run-{len(runs)}", _encode(asdict(current)))
            return current
