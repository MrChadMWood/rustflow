"""Operator-local launch debits for the finite Linux shared profile (internal)."""

import hashlib
import json
import os
import re
import socket
import stat
import struct
from array import array
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import asdict, dataclass
from pathlib import Path
from time import monotonic_ns

_MAX_RECORD = 4096
_READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
_KEY = re.compile(r"[a-zA-Z0-9._:/-]{1,128}")
_MAX_LAUNCH = 128 * 1024
_ISSUER_STARTS = 3


class AssignmentError(RuntimeError):
    """Do not enable or replace a launch on this path."""


def _key(value):
    return isinstance(value, str) and _KEY.fullmatch(value) is not None


def _live(cutoff_ns):
    if type(cutoff_ns) is not int or not monotonic_ns() < cutoff_ns < 2**64:
        raise AssignmentError("assignment cutoff expired or invalid")


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


@dataclass(frozen=True)
class AssignmentPlan:
    """One trusted operator, one server run, uniform disjoint slot allowances."""

    namespace: str
    incarnation: str
    server_run: str
    slots: int
    sql_starts_per_slot: int
    stage_bytes_per_slot: int
    fds_per_slot: int

    def validate(self):
        if not all(_key(value) for value in (self.namespace, self.incarnation, self.server_run)):
            raise AssignmentError("invalid assignment scope")
        for value, maximum in (
            (self.slots, 1024), (self.sql_starts_per_slot, 65535),
            (self.stage_bytes_per_slot, 2**40), (self.fds_per_slot, 65535),
        ):
            if type(value) is not int or not 0 < value <= maximum:
                raise AssignmentError("invalid assignment allowance")


@dataclass(frozen=True, slots=True)
class DbHostRegistration:
    """Operator pins for the one optional plan/registration start; no credentials."""

    server_run: str
    namespace: str
    incarnation: str
    slot: int
    system_identifier: int
    database_oid: int
    database: str
    socket_path: str
    role: str
    plan_sha256: str
    run: str
    revision: str
    task: str
    predecessors: int
    task_cutoff_ms: int

    def validate(self, plan, slot):
        if ((self.server_run, self.namespace, self.incarnation) !=
                (plan.server_run, plan.namespace, plan.incarnation)
                or type(self.slot) is not int or self.slot != slot
                or not all(_key(value) for value in
                           (self.database, self.role, self.run, self.revision, self.task))
                or type(self.system_identifier) is not int or not 0 < self.system_identifier < 2**64
                or type(self.database_oid) is not int or not 0 < self.database_oid < 2**32
                or not isinstance(self.socket_path, str)
                or not re.fullmatch(r"/[\x21-\x7e]{1,106}", self.socket_path)
                or not re.fullmatch(r"\.s\.PGSQL\.[1-9][0-9]{0,4}", Path(self.socket_path).name)
                or int(Path(self.socket_path).suffix[1:]) > 65535
                or str(Path(self.socket_path)) != self.socket_path
                or ".." in Path(self.socket_path).parts
                or not isinstance(self.plan_sha256, str)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", self.plan_sha256)
                or type(self.predecessors) is not int or self.predecessors not in (0, 1)
                or type(self.task_cutoff_ms) is not int or not 0 < self.task_cutoff_ms < 2**63):
            raise AssignmentError("invalid DB-host plan/registration pins")

    @property
    def invocation(self):
        return {"run": self.run, "revision": self.revision, "task": self.task}


@dataclass(frozen=True, slots=True)
class RegistrationAck:
    """Trusted bounded connector's exact acknowledged selection."""

    registration: DbHostRegistration
    worker: str


class AssignmentStore:
    """No deletion, repair, refund or epoch rotation. Reopen never issues a grant."""

    def __init__(self, path: Path, plan: AssignmentPlan, *, _epoch_guard=None, _service_transition=None):
        plan.validate()
        if not path.is_absolute() or path.parent != path.parent.resolve(strict=True):
            raise AssignmentError("requires an absolute operator-local store path")
        self._path = path
        self._plan = plan
        self._epoch_guard = _epoch_guard
        self._service_transition = _service_transition
        self._manifest = _encode({"format": "rustflow-launch-assignments-v1", **asdict(plan),
                                  **({"epoch_managed": True} if _epoch_guard is not None else {})})

    def _admission(self):
        return nullcontext() if self._epoch_guard is None else self._epoch_guard()

    @contextmanager
    def _open(self):
        fd = os.open(self._path, _READ | os.O_DIRECTORY)
        try:
            info = os.fstat(fd)
            if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
                raise AssignmentError("assignment store is not private to its operator")
            yield fd
        finally:
            os.close(fd)

    def initialize(self):
        """Explicit fresh operator setup, never adopted or initialized on reopen."""
        self._path.mkdir(mode=0o700)
        parent = os.open(self._path.parent, _READ | os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        with self._open() as directory:
            self._write(directory, "plan", self._manifest)

    @staticmethod
    def _write(directory, name, data):
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                     0o400, dir_fd=directory)
        try:
            # After O_EXCL, no failure path removes or retries this name.
            if os.write(fd, data) != len(data):
                raise AssignmentError("incomplete assignment write")
            os.fsync(fd)
        finally:
            os.close(fd)
        os.fsync(directory)

    @staticmethod
    def _read(directory, name, *, durable=False):
        fd = os.open(name, _READ, dir_fd=directory)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                    or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o400
                    or not 0 < info.st_size <= _MAX_RECORD):
                raise AssignmentError("invalid or interrupted assignment record")
            with os.fdopen(fd, "rb", closefd=False) as source:
                data = source.read(_MAX_RECORD + 1)
            if len(data) != info.st_size:
                raise AssignmentError("invalid assignment extent")
            if durable:
                os.fsync(fd)
                os.fsync(directory)
            return data
        finally:
            os.close(fd)

    def _check_plan(self, directory):
        if self._read(directory, "plan", durable=True) != self._manifest:
            raise AssignmentError("assignment store plan mismatch")

    def _slot(self, slot):
        if type(slot) is not int or not 0 <= slot < self._plan.slots:
            raise AssignmentError("no such preallocated slot")
        return f"slot-{slot}"

    def _commit(self, slot):
        # Names/roles are not auth; this is the stable, non-secret operation key.
        return hashlib.sha256(_encode([
            "rustflow-launch-commit-v1", self._plan.namespace, self._plan.incarnation,
            self._plan.server_run, slot,
        ])).hexdigest()

    def debit(self, slot, *, cutoff_ns, registration=None):
        """Consume the entire slot before any launch; refusal leaves no grant."""
        name = self._slot(slot)
        _live(cutoff_ns)
        if registration is not None:
            if type(registration) is not DbHostRegistration or self._epoch_guard is None:
                raise AssignmentError("DB-host registration requires a current epoch assignment")
            registration.validate(self._plan, slot)
        commit = self._commit(slot)
        try:
            with self._admission(), self._open() as directory:
                self._check_plan(directory)
                _live(cutoff_ns)
                self._write(directory, name, self._debit_record(commit, cutoff_ns, registration))
        except FileExistsError as error:
            raise AssignmentError("launch slot already spent or interrupted") from error
        _live(cutoff_ns)
        return LaunchAssignment._from_fresh_debit(self, slot, commit, cutoff_ns, registration)

    @staticmethod
    def _debit_record(commit, cutoff_ns, registration):
        data = {"commit": commit, "cutoff_ns": cutoff_ns}
        if registration is not None:
            data["registration"] = asdict(registration)
        return _encode(data)

    def _check_debit(self, directory, slot, grant=None):
        raw = self._read(directory, self._slot(slot))
        try:
            data = json.loads(raw)
            cutoff = data["cutoff_ns"]
            registration = DbHostRegistration(**data["registration"]) if "registration" in data else None
            if registration is not None:
                registration.validate(self._plan, slot)
        except (ValueError, TypeError, KeyError) as error:
            raise AssignmentError("invalid or interrupted debit") from error
        commit = self._commit(slot)
        if (type(cutoff) is not int or not 0 < cutoff < 2**64
                or raw != self._debit_record(commit, cutoff, registration)):
            raise AssignmentError("invalid or interrupted debit")
        if grant is not None and raw != self._debit_record(grant.commit, grant.cutoff_ns, grant._registration):
            raise AssignmentError("launch debit mismatch")

    def _require_debit(self, grant):
        with self._open() as directory:
            self._check_plan(directory)
            self._check_debit(directory, grant.slot, grant)

    def _bind(self, grant, namespace, incarnation, attempt, commit):
        if ((namespace, incarnation, commit) != (self._plan.namespace, self._plan.incarnation,
                                                  grant.commit) or not _key(attempt)):
            raise AssignmentError("acknowledged operation does not match its launch assignment")
        data = _encode({"attempt": attempt, "commit": commit})
        with self._open() as directory:
            self._check_plan(directory)
            self._check_debit(directory, grant.slot, grant)
            _live(grant.cutoff_ns)
            self._write(directory, self._slot(grant.slot) + "-binding", data)
        _live(grant.cutoff_ns)

    def read_binding(self, slot):
        """Read exact retirement scope only; missing/corrupt is not rollback."""
        with self._open() as directory:
            self._check_plan(directory)
            self._check_debit(directory, slot)
            # Do not expose a concurrent or interrupted, not-yet-durable write
            # as an operator recovery record. Promote only this exact record.
            # An interrupted bind could precede allocation; this never enables it.
            raw = self._read(directory, self._slot(slot) + "-binding", durable=True)
        try:
            attempt = json.loads(raw)["attempt"]
        except (ValueError, TypeError, KeyError) as error:
            raise AssignmentError("invalid assignment binding") from error
        commit = self._commit(slot)
        if not _key(attempt) or raw != _encode({"attempt": attempt, "commit": commit}):
            raise AssignmentError("invalid assignment binding")
        return self._plan.namespace, self._plan.incarnation, attempt, commit


@dataclass(frozen=True, slots=True, init=False)
class LaunchAssignment:
    """Process-local, single-owner launch gate. Never serialized or reopened."""

    _store: AssignmentStore
    slot: int
    commit: str
    cutoff_ns: int
    _pid: int
    _spent: set
    _binding: list
    _selection: list
    _registration: DbHostRegistration | None
    _registration_ack: list

    def __init__(self):
        raise TypeError("a launch assignment requires a fresh durable debit")

    @classmethod
    def _from_fresh_debit(cls, store, slot, commit, cutoff_ns, registration):
        grant = object.__new__(cls)
        for name, value in (("_store", store), ("slot", slot), ("commit", commit),
                            ("cutoff_ns", cutoff_ns), ("_pid", os.getpid()), ("_spent", set()),
                            ("_binding", []), ("_selection", []), ("_registration", registration),
                            ("_registration_ack", [])):
            object.__setattr__(grant, name, value)
        return grant

    def __reduce__(self):
        raise TypeError("a launch assignment cannot be copied or serialized")

    @property
    def sql_starts(self):
        return self._store._plan.sql_starts_per_slot

    def _take(self, lane, *, caller_required=True):
        _live(self.cutoff_ns)
        if (os.getpid() != self._pid or lane in self._spent
                or (caller_required and "caller-started" not in self._spent)):
            raise AssignmentError("launch assignment is not available for this operation")
        self._spent.add(lane)

    def start_caller(self, start):
        """Start the fixed trusted caller with deployment-owned endpoints."""
        with self._store._admission():
            if self._registration is not None:
                raise AssignmentError("DB-host registration requires a preselected caller")
            self._take("caller", caller_required=False)
            caller = start()
            self._spent.add("caller-started")
        # Do not lose the process handle to a late spawn. Downstream release
        # still checks the original cutoff; the caller has that same cutoff.
        return caller

    def preselected_startup_budget(self, predecessors):
        """Describe the exact worker suballocation; this does not release a start."""
        if type(predecessors) is not int or predecessors not in (0, 1):
            raise AssignmentError("unsupported preselected predecessor count")
        budget = {"renewal": 1, "claim": 1, "discovery": predecessors,
                  "replay": predecessors, "acceptance": 1}
        if sum(budget.values()) + _ISSUER_STARTS + (self._registration is not None) > self.sql_starts:
            raise AssignmentError("preselected startup allowance unavailable")
        # The whole slot stays debited, including any unused worker capacity.
        return budget

    def start_db_host_registration(self, *, registration, plan_bytes, connect_once, registration_only=False):
        """Delegate one bounded start to the trusted DB-host connector.

        Its synchronous adapter imports one guarded peer start and returns an
        exact ACK only after native plan/registration commits. It must validate
        the authenticated database and deployment before writing, and never
        reconnect. A registration-only slot reserves exactly one start and
        cannot start a worker. There is no wire grant or refund.
        """
        with self._store._admission():
            self._take("registration", caller_required=False)
            pinned = self._registration
            if pinned is None or type(registration) is not DbHostRegistration or "caller" in self._spent:
                raise AssignmentError("DB-host registration does not match its launch debit")
            registration.validate(self._store._plan, self.slot)
            if registration != pinned:
                raise AssignmentError("DB-host registration does not match its launch debit")
            if registration_only:
                if self.sql_starts != 1:
                    raise AssignmentError("registration-only slot requires exactly one startup allowance")
            else:
                self.preselected_startup_budget(pinned.predecessors)
            self._store._require_debit(self)
            if (type(plan_bytes) is not bytes or not 0 < len(plan_bytes) <= _MAX_LAUNCH
                    or "sha256:" + hashlib.sha256(plan_bytes).hexdigest() != pinned.plan_sha256):
                raise AssignmentError("DB-host registration plan bytes mismatch")
            if not callable(connect_once):
                raise AssignmentError("no deployment-owned DB-host registration connector")
            _live(self.cutoff_ns)
            ack = connect_once(pinned, plan_bytes, self.cutoff_ns)
            _live(self.cutoff_ns)
            if (type(ack) is not RegistrationAck or type(ack.registration) is not DbHostRegistration
                    or ack.registration != pinned or not _key(ack.worker)):
                raise AssignmentError("DB-host plan/registration acknowledgement unconfirmed")
            ack.registration.validate(self._store._plan, self.slot)
            self._registration_ack.append(ack)
            return ack

    def start_registered_preselected(self, *, registration, plan_bytes, connect_once, grant, endpoints, start,
                                     decoder_sha256=None):
        """DB-host launcher only: feed this debit's live registration ACK into one launch.

        `connect_once` is the trusted synchronous adapter, not a transport
        supplied by the caller. The operator supplies the usual private worker
        grant except for `worker`, which must come from this call's ACK. Take
        ownership of the worker endpoints even if registration fails.
        """
        with ExitStack() as owned:
            ports = tuple(owned.enter_context(endpoint) for endpoint in endpoints)
            if type(grant) is not dict or "worker" in grant:
                raise AssignmentError("registered launch requires an unbound worker grant")
            ack = self.start_db_host_registration(
                registration=registration, plan_bytes=plan_bytes, connect_once=connect_once,
            )
            pins = ack.registration
            return self._start_preselected(
                pins.plan_sha256, pins.invocation, ack.worker, pins.predecessors,
                {**grant, "worker": ack.worker}, ports, start, decoder_sha256,
            )

    def start_preselected(self, *, plan_digest, invocation, worker, predecessors, grant, endpoints, start,
                          decoder_sha256=None):
        """Sync and queue one exact launch; start receives only the private stdin socket.

        Takes ownership of the three worker-side endpoints. The trusted caller
        supplies fresh pairs without aliases; it retains only their peer ends.
        It supplies the selected predecessor count independently of the grant;
        the worker checks it against the retained graph. No delivery/reconnect
        handle is exposed, even on interruption.
        """
        with ExitStack() as owned:
            ports = tuple(owned.enter_context(endpoint) for endpoint in endpoints)
            return self._start_preselected(plan_digest, invocation, worker, predecessors, grant, ports, start,
                                           decoder_sha256)

    def _start_preselected(self, plan_digest, invocation, worker, predecessors, grant, ports, start, decoder_sha256):
        with self._store._admission():
            self._take("caller", caller_required=False)
            if (not isinstance(invocation, dict) or set(invocation) != {"run", "revision", "task"}
                    or not all(_key(value) for value in invocation.values()) or not _key(worker)
                    or not isinstance(plan_digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", plan_digest)):
                raise AssignmentError("invalid preselected invocation")
            selection = _encode({"plan_sha256": plan_digest, "invocation": invocation, "worker": worker})
            if self._registration is not None and (
                not self._registration_ack
                or plan_digest != self._registration.plan_sha256
                or invocation != self._registration.invocation
                or worker != self._registration_ack[0].worker
                or predecessors != self._registration.predecessors
            ):
                raise AssignmentError("preselected caller requires the exact DB-host registration ACK")
            policy = self._store._plan
            expected = {**json.loads(selection), "commit": self.commit, "cutoff_ns": self.cutoff_ns,
                        "deployment": {"namespace": policy.namespace, "incarnation": policy.incarnation},
                        "startup_budget": self.preselected_startup_budget(predecessors),
                        "stage_bytes": policy.stage_bytes_per_slot, "fds": policy.fds_per_slot}
            if decoder_sha256 is not None:
                if not isinstance(decoder_sha256, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", decoder_sha256):
                    raise AssignmentError("invalid provisioned decoder identity")
                expected["decoder_sha256"] = decoder_sha256
            # Snapshot exactly once. The persisted selection and sent bytes
            # are checked against this same snapshot, not against mutable input
            # after the spawn callback (or after a second encoding).
            try:
                frame = _encode(grant)
                if len(frame) > _MAX_LAUNCH:
                    raise AssignmentError("oversize preselected grant")
                frozen = json.loads(frame)
                if "starts" in frozen:
                    raise AssignmentError("aggregate startup grant is not supported")
                if ("decoder_sha256" in frozen) != (decoder_sha256 is not None):
                    raise AssignmentError("decoder identity missing from selection or grant")
                delivered = _encode({key: frozen[key] for key in expected})
                actual_digest = "sha256:" + hashlib.sha256(frozen["plan"].encode("utf-8")).hexdigest()
            except (TypeError, ValueError, KeyError, AttributeError) as error:
                raise AssignmentError("invalid preselected grant") from error
            if delivered != _encode(expected) or actual_digest != plan_digest:
                raise AssignmentError("preselected grant does not match durable selection")
            _check_launch_ports(ports)
            with self._store._open() as directory:
                self._store._check_plan(directory)
                self._store._check_debit(directory, self.slot, self)
                name = self._store._slot(self.slot) + "-selection"
                self._store._write(directory, name, delivered)
                if self._store._read(directory, name) != delivered:
                    raise AssignmentError("durable launch selection mismatch")
            sender, stdin = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            with sender, stdin:
                _live(self.cutoff_ns)
                sender.setblocking(False)
                rights = array("i", [port.fileno() for port in ports])
                try:
                    sent = sender.sendmsg([frame], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)])
                except OSError as error:
                    raise AssignmentError("preselected delivery unconfirmed") from error
                if sent != len(frame):
                    raise AssignmentError("preselected delivery unconfirmed")
                sender.close()
                for port in ports:
                    port.close()
                _live(self.cutoff_ns)
                caller = start(stdin)
            self._selection.append(selection)
            self._spent.add("caller-started")
        return caller

    def start_task_launcher(self, start):
        """Start the preassigned PID-namespace launcher, never a direct task."""
        with self._store._admission():
            self._take("task")
            return start()

    def take_provider_handoff(self, cutoff_ns):
        if cutoff_ns != self.cutoff_ns:
            raise AssignmentError("provider handoff cutoff differs from launch assignment")
        with self._store._admission():
            self._take("provider")

    def bind_acknowledged(self, *, namespace, incarnation, attempt, commit, invocation=None, worker=None):
        """For the trusted live claim owner only, before publisher allocation.

        This persists scope, not a proof of claim ACK or fresh publisher authority.
        No serialized admission from an arbitrary request is an allowed input.
        """
        with self._store._admission():
            self._take("binding")
            if self._selection:
                selected = json.loads(self._selection[0])
                if (invocation, worker) != (selected["invocation"], selected["worker"]):
                    raise AssignmentError("acknowledged claim differs from launch selection")
            self._store._bind(self, namespace, incarnation, attempt, commit)
            self._binding.append((namespace, incarnation, attempt, commit))

    def allocate_publisher(self, allocate):
        """Call the fixed trusted issuer only after this launch's durable bind."""
        with self._store._admission():
            self._take("allocation")
            if not self._binding:
                raise AssignmentError("publisher allocation requires a confirmed durable binding")
            return allocate(self._binding[0])


def _check_launch_ports(ports):
    kinds = (socket.SOCK_SEQPACKET, socket.SOCK_SEQPACKET, socket.SOCK_DGRAM)
    if len(ports) != len(kinds):
        raise AssignmentError("wrong number of launch endpoints")
    identities = set()
    for port, kind in zip(ports, kinds, strict=True):
        if (port.family != socket.AF_UNIX or port.get_inheritable()
                or port.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != kind):
            raise AssignmentError("invalid launch endpoint")
        port.getpeername()
        _, uid, gid = struct.unpack("=iII", port.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        if (uid, gid) != (os.geteuid(), os.getegid()):
            raise AssignmentError("wrong launch endpoint peer")
        stat_info = os.fstat(port.fileno())
        identities.add((stat_info.st_dev, stat_info.st_ino))
    if len(identities) != len(kinds):
        raise AssignmentError("duplicate launch endpoints")
