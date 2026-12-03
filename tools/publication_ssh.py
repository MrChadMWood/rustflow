"""Launcher-side one-shot publication port over an already managed SSH endpoint."""

import ipaddress
import json
import math
import os
import re
import select
import struct
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path
from time import monotonic

from tools.deployment_assignment import AssignmentStore, _encode, _key
from tools.provider_provisioning import _cutoff

_HEADER = struct.Struct("!I")
_REQUEST = 8192
_RECORD = 4096
_ACK = b"RFP2:F"


class PublicationUnknown(RuntimeError):
    """No timely fresh acknowledgement. Do not send acceptance or retry."""


@dataclass(frozen=True)
class Scope:
    cluster: str
    database: str
    namespace: str
    incarnation: str
    attempt: str
    commit: str

    def check(self, request):
        if not all(map(_key, asdict(self).values())) or set(request) != {
            "scope", "admission", "confirmed_until_ms", "record",
        } or request["scope"] != asdict(self):
            raise ValueError("wrong publication scope")
        fence = request["admission"]["fence"]
        window = request["confirmed_until_ms"]
        record = request["record"]
        if (fence["deployment"] != {"namespace": self.namespace, "incarnation": self.incarnation}
                or fence["attempt"] != self.attempt
                or type(window) is not int or not 0 < window < 2**63
                or not isinstance(record, str) or not 0 < len(record.encode("utf-8")) <= _RECORD):
            raise ValueError("wrong publication request")
        # The existing issuer must additionally decode the exact canonical
        # envelope, compare its full fence/key and check the live SQL window.


@dataclass(frozen=True)
class SshEndpoint:
    executable: Path
    address: str
    port: int
    user: str
    identity: Path
    host_keys: Path

    def argv(self):
        address = ipaddress.ip_address(self.address)
        if (str(address) != self.address or type(self.port) is not int or not 0 < self.port < 65536
                or not re.fullmatch(r"[a-z_][a-z0-9_-]{0,31}", self.user)
                or not all(p.is_absolute() and re.fullmatch(r"/[a-zA-Z0-9_./-]+", str(p))
                           for p in (self.executable, self.identity, self.host_keys))):
            raise ValueError("invalid provisioned SSH endpoint")
        # No ambient SSH config, auth sources, proxies, connection reuse or
        # remote command selection. The managed endpoint sets the only command.
        return [str(self.executable), "-F", "/dev/null", "-T", "-p", str(self.port),
                "-i", str(self.identity),
                "-oBatchMode=yes", "-oIdentitiesOnly=yes", "-oIdentityAgent=none",
                "-oPreferredAuthentications=publickey", "-oPasswordAuthentication=no",
                "-oKbdInteractiveAuthentication=no", "-oGSSAPIAuthentication=no",
                "-oHostbasedAuthentication=no", "-oControlMaster=no", "-oControlPath=none",
                "-oProxyCommand=none", "-oProxyJump=none", "-oClearAllForwardings=yes",
                "-oForwardAgent=no", "-oForwardX11=no", "-oPermitLocalCommand=no",
                "-oStrictHostKeyChecking=yes", "-oUpdateHostKeys=no", "-oVerifyHostKeyDNS=no",
                "-oGlobalKnownHostsFile=/dev/null", f"-oUserKnownHostsFile={self.host_keys}",
                "-oConnectionAttempts=1", "-oHostKeyAlgorithms=ssh-ed25519",
                "-oPubkeyAcceptedAlgorithms=ssh-ed25519", "-oCertificateFile=none",
                "-l", self.user, "--", self.address]


def _left(until):
    left = until - monotonic()
    if not math.isfinite(left) or left <= 0:
        raise TimeoutError("local publication deadline")
    return left


def _write(fd, data, until):
    os.set_blocking(fd, False)
    while data:
        if not select.select([], [fd], [], _left(until))[1]:
            raise TimeoutError("publication write blocked")
        try:
            data = data[os.write(fd, data):]
        except BlockingIOError:
            pass
    _left(until)


def _read(fd, maximum, until):
    os.set_blocking(fd, False)
    data = bytearray()
    while len(data) <= maximum:
        if not select.select([fd], [], [], _left(until))[0]:
            raise TimeoutError("publication read blocked")
        try:
            chunk = os.read(fd, maximum - len(data) + 1)
        except BlockingIOError:
            continue
        if not chunk:
            _left(until)
            return bytes(data)
        data.extend(chunk)
    raise ValueError("oversize publication frame")


class PublicationPort:
    """One trusted launcher-side call, with the already confirmed local cutoff."""

    def __init__(self, endpoint, scope, *, stop_at=math.inf):
        self._endpoint = endpoint
        self._scope = scope
        self._stop_at = stop_at
        self._spent = False

    @classmethod
    def from_assignment(cls, assignment, endpoint, scope):
        """Spend the launcher gate for the exact durably bound operation."""
        def bind(bound):
            if bound != (scope.namespace, scope.incarnation, scope.attempt, scope.commit):
                raise PublicationUnknown("publication endpoint scope does not match assignment")
            return cls(endpoint, scope, stop_at=_cutoff(assignment.cutoff_ns))

        return assignment.allocate_publisher(bind)

    def publish(self, admission, confirmed_until_ms, record, *, until):
        if self._spent:
            raise PublicationUnknown("publication port already spent")
        self._spent = True
        process = None
        try:
            until = min(until, self._stop_at, monotonic() + 5)
            _left(until)
            request = {"scope": asdict(self._scope), "admission": admission,
                       "confirmed_until_ms": confirmed_until_ms, "record": record}
            self._scope.check(request)
            data = _encode(request)
            if len(data) > _REQUEST:
                raise ValueError("oversize publication request")
            process = subprocess.Popen(self._endpoint.argv(), cwd="/", env={"LC_ALL": "C"},
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=subprocess.DEVNULL, close_fds=True)
            _write(process.stdin.fileno(), _HEADER.pack(len(data)) + data, until)
            process.stdin.close()
            reply = _read(process.stdout.fileno(), len(_ACK), until)
            if reply != _ACK or process.wait(timeout=_left(until)) != 0:
                raise ValueError("no fresh publication response")
            _left(until)
            # True authorizes only the original live caller's single send.
            return True
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            raise PublicationUnknown("publication acknowledgement unconfirmed") from None
        finally:
            if process is not None:
                process.stdin.close()
                process.stdout.close()
                if process.poll() is None:
                    try:
                        process.kill()
                        process.wait(timeout=0.1)
                    except (ProcessLookupError, subprocess.TimeoutExpired):
                        pass  # not a process, SQL, or slot cleanup receipt


def serve_preassigned(scope, expected_fence, private_spend_dir, infile, outfile, issue, *, until):
    """Forced-command side; `issue` is the local issuer adapter, not a wire selector.

    `issue(scope, admission, window, record, until)` must validate and stage
    the exact envelope with the existing inventory implementation and return
    True *only* for fresh publication with its required ACK. It receives only
    the DB host's local deadline. The operator preassigns the original scope,
    local DB/role, a distinct authenticated key and one private spend dir.
    """
    if os.environ.get("SSH_ORIGINAL_COMMAND"):
        raise ValueError("publication endpoint accepts no remote command")
    until = min(until, monotonic() + 5)
    _left(until)
    fd = os.open(private_spend_dir, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or info.st_mode & 0o777 != 0o700:
            raise ValueError("untrusted publication spend directory")
        AssignmentStore._write(fd, "ssh-spent", _encode(asdict(scope)))
    finally:
        os.close(fd)
    data = _read(infile, _HEADER.size + _REQUEST, until)
    if len(data) <= _HEADER.size or _HEADER.unpack_from(data)[0] != len(data) - _HEADER.size:
        raise ValueError("invalid publication frame")
    body = data[_HEADER.size:]
    request = json.loads(body)
    if _encode(request) != body:
        raise ValueError("noncanonical publication frame")
    scope.check(request)
    if request["admission"]["fence"] != expected_fence:
        raise ValueError("wrong acknowledged fence")
    _left(until)
    fresh = issue(scope, request["admission"], request["confirmed_until_ms"], request["record"], until)
    if fresh is True:
        _write(outfile, _ACK, until)
