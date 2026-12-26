"""Root-free independent-host emulation for installed PostgreSQL journeys.

The runner re-executes itself in a private user, network, mount and PID
namespace (the *lab*). The lab network namespace is only an Ethernet switch:
a bridge with no address of its own. Every emulated host is a separate child
namespace set (network, mount, PID with its own /proc, UTS hostname and IPC)
with one veth port on that bridge:

* the database host relays TCP 5432 on its declared address, byte for byte,
  to one Unix socket: ``postgres_bridge`` (started before the lab) connects it
  to the verified-TLS loopback port of the shared deployment fixture
  (``tests/postgres_shared_deployment_fixture.sh``, run with
  ``RUSTFLOW_SHARED_FIXTURE_SAN=IP:10.77.0.10``), so TLS runs end to end
  between each worker and PostgreSQL;
* each worker host gets its own private directory as ``/run/host``, its own
  tmpfs ``/tmp``, ``/run``, ``/var/tmp`` and ``/dev/shm``, and hides the lab
  root, the fixture directory and ``/home``. Its workers connect to the
  declared address with a ``postgresql://`` profile (``profile_env``). Worker
  bridge ports are isolated from each other, so the only shared channel is
  the declared database endpoint.

``worker_host(..., socket_relay=True)`` adds the one exception: a host-local
relay that exposes the declared address as a Unix socket, for the legacy
capture commands of ``automation_independent_hosts.py`` (R32-E), which only
reach PostgreSQL through a socket DSN (``socket_env``). It is removed with
those commands (stage 7).

Link latency: ``delay(one_way_ms)`` adds a netem qdisc to both directions of
a host's switch link (the lab-side port and the host's own ``eth0``), so the
host's round trip to the database grows by twice that delay. The lab and host
network namespaces are owned by the lab's user namespace, so this needs no
real root and changes nothing outside the lab.

Faults: ``kill`` sends SIGKILL to a host's PID 1, which the kernel turns into
SIGKILL for every process in that host. ``partition``/``heal`` take the host's
switch port down and up: packets are silently dropped and established TCP
connections are neither reset nor closed while partitioned. ``freeze``/``thaw``
SIGSTOP/SIGCONT every process of a host. Processes started with
``clock_env`` read CLOCK_MONOTONIC/BOOTTIME and CLOCK_REALTIME through a small
LD_PRELOAD shim built for this run; ``set_clock`` shifts them for that host
only (it does not change any real clock).

Optional S3 service: ``s3_bridge`` runs *before* ``reexec_in_lab`` in the
real network namespace and relays a private Unix socket to one loopback TCP
port, where a disposable MinIO container is published later from inside the
lab (no lane uses it yet: object exchange across hosts belongs to stage 3). The bridge dies with the lab (parent-death signal). ``Lab.s3_host`` then
starts an S3 host that relays TCP 9000 on its declared address to that socket,
so worker hosts reach the bucket only through the declared S3 endpoint, as
they reach the database only through the declared database endpoint.

Nothing outside the lab changes except the disposable PostgreSQL (and, when
used, MinIO) containers.
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep


def require(condition, message):
    if not condition:
        raise AssertionError(message)


CHECKOUT = Path(__file__).resolve().parents[2]
SUBNET = "10.77.0"
DB_ADDRESS = f"{SUBNET}.10"
PORT = 5432
S3_ADDRESS = f"{SUBNET}.11"
S3_PORT = 9000
S3_ENDPOINT = f"http://{S3_ADDRESS}:{S3_PORT}"
S3_SOCKET = "s3.sock"
PG_SOCKET = f".s.PGSQL.{PORT}"
UNSHARE_LAB = (
    "unshare", "--user", "--map-root-user", "--net", "--mount", "--propagation", "private",
    "--pid", "--fork", "--kill-child", "--mount-proc",
)
UNSHARE_HOST = (
    "unshare", "--net", "--uts", "--ipc", "--mount", "--propagation", "private",
    "--pid", "--fork", "--kill-child", "--mount-proc",
)
HIDDEN = ("/home", "/root", "/var/lib/docker", "/mnt", "/media", "/srv", "/opt")

CLOCK_SHIM = r"""
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>
/* Two little-endian int64 offsets in ns: [0] monotonic/boottime, [1] realtime.
   The lab rewrites them in place; processes read them on every clock call. */
static volatile int64_t *offsets;
static int (*real_clock)(clockid_t, struct timespec *);
static void init(void) {
    if (!real_clock) real_clock = dlsym(RTLD_NEXT, "clock_gettime");
    if (!offsets) {
        const char *path = getenv("RF_LAB_CLOCK_FILE");
        int fd = path ? open(path, O_RDONLY | O_CLOEXEC) : -1;
        if (fd >= 0) {
            void *map = mmap(0, 16, PROT_READ, MAP_SHARED, fd, 0);
            if (map != MAP_FAILED) offsets = map;
            close(fd);
        }
    }
}
static void shift(struct timespec *ts, int64_t delta) {
    int64_t ns = (int64_t)ts->tv_sec * 1000000000LL + ts->tv_nsec + delta;
    ts->tv_sec = ns / 1000000000LL;
    ts->tv_nsec = ns % 1000000000LL;
}
int clock_gettime(clockid_t id, struct timespec *ts) {
    init();
    int rc = real_clock(id, ts);
    if (rc || !offsets) return rc;
    switch (id) {
    case CLOCK_MONOTONIC: case CLOCK_MONOTONIC_RAW: case CLOCK_MONOTONIC_COARSE: case CLOCK_BOOTTIME:
        shift(ts, __atomic_load_n(&offsets[0], __ATOMIC_SEQ_CST)); break;
    case CLOCK_REALTIME: case CLOCK_REALTIME_COARSE:
        shift(ts, __atomic_load_n(&offsets[1], __ATOMIC_SEQ_CST)); break;
    default: break;
    }
    return rc;
}
int gettimeofday(struct timeval *tv, void *tz) {
    struct timespec ts;
    int rc = clock_gettime(CLOCK_REALTIME, &ts);
    if (rc == 0 && tv) { tv->tv_sec = ts.tv_sec; tv->tv_usec = ts.tv_nsec / 1000; }
    (void)tz;
    return rc;
}
time_t time(time_t *out) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    if (out) *out = ts.tv_sec;
    return ts.tv_sec;
}
"""


def in_lab():
    return os.environ.get("RF_ISOLATED_LAB") == "1"


def reexec_in_lab():
    """Run this script again as root of a fresh private lab namespace."""
    if in_lab():
        require(os.getuid() == 0, "lab must run as mapped root of its user namespace")
        return
    require(sys.platform == "linux", "independent-host emulation requires Linux")
    require(os.getuid() != 0, "run as an unprivileged user; the lab maps it to namespace root")
    for tool in ("unshare", "nsenter", "ip", "tc", "socat", "mount", "cc"):
        require(shutil.which(tool) is not None, f"{tool} is required")
    env = {**os.environ, "RF_ISOLATED_LAB": "1"}
    # Keep the interpreter options (for example -E -s -B) of the original call.
    options = sys.orig_argv[1:len(sys.orig_argv) - len(sys.argv)]
    os.execvpe(UNSHARE_LAB[0], [*UNSHARE_LAB, sys.executable, *options,
                                os.path.abspath(sys.argv[0]), *sys.argv[1:]], env)


def s3_bridge(directory):
    """Before entering the lab: relay ``directory/s3.sock`` to a reserved loopback port.

    Returns the port to publish MinIO on from inside the lab. The relay
    connects per accepted connection, so MinIO may start later. It receives
    SIGKILL when this process (which becomes the lab's ``unshare``) exits.
    """
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    _bridge(directory, S3_SOCKET, port)
    return port


def postgres_bridge(directory, port):
    """Before entering the lab: relay ``directory/.s.PGSQL.5432`` to the
    fixture's loopback TLS port. ``Lab.database_host(directory)`` serves it
    at the declared database address; the relay never sees plaintext."""
    _bridge(directory, PG_SOCKET, port)


def _bridge(directory, name, port):
    require(not in_lab(), "start a bridge before entering the lab")
    require(shutil.which("socat") is not None, "socat is required")
    import ctypes

    directory = Path(directory)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    libc = ctypes.CDLL(None, use_errno=True)

    def die_with_parent():
        libc.prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG

    bridge = subprocess.Popen(
        ["socat", f"UNIX-LISTEN:{directory / name},fork,mode=0600,unlink-early",
         f"TCP:127.0.0.1:{port},connect-timeout=3,nodelay"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        preexec_fn=die_with_parent, env={"PATH": os.defpath},
    )
    while not (directory / name).exists():  # bounded by the bridge, not the wall clock
        require(bridge.poll() is None, f"{name} bridge did not start")
        sleep(0.02)


def run(args, **kwargs):
    kwargs.setdefault("check", True)
    kwargs.setdefault("capture_output", True)
    kwargs.setdefault("text", True)
    kwargs.setdefault("timeout", 30)
    check = kwargs.pop("check")
    result = subprocess.run([str(arg) for arg in args], **kwargs)
    if check and result.returncode:
        raise AssertionError(f"{' '.join(map(str, args))}: exit {result.returncode}: {result.stderr}")
    return result


def private_root():
    """Give this host its own root directory, owned by its (mapped) root.

    In an unprivileged user namespace the real ``/`` belongs to the overflow
    user, unlike the root-owned ``/`` of a real machine. Some installed commands
    verify that every ancestor of a private directory is owned by root or by
    themselves. Recursively bind the visible top-level entries (keeping the
    hidden overlays above) into a fresh tmpfs and chroot into it. Commands
    entered with ``nsenter --root`` use this root.
    """
    new = "/tmp/.root"
    os.mkdir(new, 0o755)
    run(["mount", "-t", "tmpfs", "-o", "mode=0755", "tmpfs", new])
    for entry in sorted(os.listdir("/")):
        source, target = f"/{entry}", f"{new}/{entry}"
        if entry in ("tmp", "lost+found") or entry.startswith("."):
            continue
        if os.path.islink(source):
            os.symlink(os.readlink(source), target)
        elif os.path.isdir(source):
            os.mkdir(target)
            run(["mount", "--rbind", source, target])
    os.mkdir(f"{new}/tmp")
    run(["mount", "-t", "tmpfs", "-o", "mode=1777,nosuid,nodev", "tmpfs", f"{new}/tmp"])
    os.chroot(new)
    os.chdir("/")


def host_init(name, own, hide, relay, own_root=False):
    """PID 1 of one emulated host. Runs inside its fresh namespaces."""
    socket.sethostname(name)
    # Bind the host's own directory before /tmp (its lab-side parent) is hidden.
    run(["mount", "-t", "tmpfs", "-o", "mode=0755,nosuid,nodev", "tmpfs", "/run"])
    os.mkdir("/run/host", 0o700)
    run(["mount", "--bind", own, "/run/host"])
    # The interpreter installation is part of the host image (read-only), even
    # when it lives under a hidden directory such as /home.
    interpreter = os.path.realpath(sys.base_prefix)
    os.mkdir("/run/.image")
    run(["mount", "--bind", "-o", "ro", interpreter, "/run/.image"])
    for target in ("/tmp", "/var/tmp", "/dev/shm"):
        run(["mount", "-t", "tmpfs", "-o", "mode=0755,nosuid,nodev", "tmpfs", target])
    os.chmod("/tmp", 0o1777)
    for path in hide:
        if os.path.isdir(path):
            run(["mount", "-t", "tmpfs", "-o", "mode=0755", "tmpfs", path])
            if interpreter.startswith(path.rstrip("/") + "/"):
                os.makedirs(interpreter)
                run(["mount", "--bind", "-o", "ro", "/run/.image", interpreter])
            run(["mount", "--options-source", "disable", "-o", "remount,ro", path])
    run(["umount", "/run/.image"])
    os.rmdir("/run/.image")
    if own_root:
        private_root()
    print("mounted", flush=True)
    # Wait until the lab has plugged the host into the switch.
    require(sys.stdin.readline().strip() == "net", "lab closed before networking")
    if relay == "db":
        args = [
            "socat", f"TCP-LISTEN:{PORT},bind={DB_ADDRESS},fork,reuseaddr,nodelay",
            f"UNIX-CONNECT:/run/host/{PG_SOCKET}",
        ]
    elif relay == "s3":
        args = [
            "socat", f"TCP-LISTEN:{S3_PORT},bind={S3_ADDRESS},fork,reuseaddr,nodelay",
            f"UNIX-CONNECT:/run/host/{S3_SOCKET}",
        ]
    elif relay == "socket-worker":
        # Legacy capture commands only (see the module docstring).
        os.makedirs("/run/host/pg", 0o700, exist_ok=True)
        args = [
            "socat", f"UNIX-LISTEN:/run/host/pg/{PG_SOCKET},fork,mode=0600,unlink-early",
            f"TCP:{DB_ADDRESS}:{PORT},connect-timeout=3,nodelay",
        ]
    else:
        args = None
    relay_proc = subprocess.Popen(args, stdin=subprocess.DEVNULL) if args else None
    probe = f"/run/host/pg/{PG_SOCKET}" if relay == "socket-worker" else None
    while probe and not os.path.exists(probe):  # bounded by the relay, not the wall clock
        require(relay_proc.poll() is None, "host relay did not start")
        sleep(0.02)
    if relay in ("db", "s3"):
        sleep(0.2)
        require(relay_proc.poll() is None, "database relay did not start")
    print("ready", flush=True)
    # Reap orphans (nsenter'd commands are reparented here) until killed.
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    while True:
        try:
            os.wait()
        except ChildProcessError:
            sleep(0.2)


class Host:
    def __init__(self, lab, name, address, relay, own_root=False):
        self.lab, self.name, self.address = lab, name, address
        if relay == "db":
            # The database host's only private file view is the socket directory.
            self.dir = lab.socket_dir
        elif relay == "s3":
            # Likewise the S3 host sees only the bridge socket directory.
            self.dir = lab.s3_dir
        else:
            self.dir = lab.root / "hosts" / name
            self.dir.mkdir(parents=True, mode=0o700)
        self.port = f"v-{name}"[:15]
        self.launched = []
        hide = [str(lab.root), *HIDDEN]
        self.proc = subprocess.Popen(
            [*UNSHARE_HOST, sys.executable, "-I", "-B", Path(__file__).resolve(), "--host-init",
             name, str(self.dir), relay, json.dumps(hide), "own-root" if own_root else ""],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
            env={"PATH": os.defpath, "LANG": "C.UTF-8"}, cwd="/",
        )
        require(self.proc.stdout.readline().strip() == "mounted", f"{name}: host mounts failed")
        children = Path(f"/proc/{self.proc.pid}/task/{self.proc.pid}/children").read_text().split()
        require(len(children) == 1, f"{name}: expected one host init process")
        self.pid = int(children[0])
        run(["ip", "link", "add", self.port, "type", "veth", "peer", "name", "eth0",
             "netns", f"/proc/{self.pid}/ns/net"])
        run(["ip", "link", "set", self.port, "master", "br0", "up"])
        if relay in ("worker", "socket-worker"):
            # Workers cannot reach each other, only the non-isolated service ports.
            run(["bridge", "link", "set", "dev", self.port, "isolated", "on"])
        self.nsenter(["sh", "-ec",
                      f"ip link set lo up; ip addr add {address}/24 dev eth0; ip link set eth0 up"],
                     capture=True)
        self.proc.stdin.write("net\n")
        self.proc.stdin.flush()
        require(self.proc.stdout.readline().strip() == "ready", f"{name}: host relay failed")
        self.alive = True
        self.one_way_ms = 0

    def prefix(self, cwd=None, env=None):
        # The environment is applied inside the host, so host paths such as an
        # LD_PRELOAD shim never affect the lab-side nsenter process.
        env = {"PATH": os.defpath} if env is None else env
        return ["nsenter", f"--target={self.pid}", "--net", "--mount", "--uts", "--ipc", "--pid",
                "--root", "--", "/usr/bin/env", "-i", "-C", cwd or "/run/host",
                *(f"{key}={value}" for key, value in env.items())]

    def nsenter(self, args, *, cwd=None, env=None, capture=False, timeout=120, check=True):
        return run([*self.prefix(cwd, env), *args], env={"PATH": os.defpath},
                   capture_output=capture, timeout=timeout, check=check)

    def popen(self, args, *, cwd=None, env=None, **kwargs):
        proc = subprocess.Popen([*self.prefix(cwd, env), *map(str, args)],
                                env={"PATH": os.defpath}, **kwargs)
        self.launched.append(proc)
        return proc

    def path(self, inner):
        """Lab-side view of a path under this host's private /run/host."""
        inner = Path(inner)
        require(inner.is_relative_to("/run/host"), "not a host-private path")
        return self.dir / inner.relative_to("/run/host")

    def delay(self, one_way_ms):
        """Delay every packet on this host's switch link by one_way_ms in each direction."""
        require(0 <= one_way_ms <= 1000, "link delay out of range")
        for prefix, device in (([], self.port), (self.prefix(), "eth0")):
            run([*prefix, "tc", "qdisc", "del", "dev", device, "root"], check=False)
            if one_way_ms:
                run([*prefix, "tc", "qdisc", "add", "dev", device, "root", "netem",
                     "delay", f"{one_way_ms}ms", "limit", "100000"])
        self.one_way_ms = one_way_ms

    def partition(self):
        run(["ip", "link", "set", self.port, "down"])

    def heal(self):
        run(["ip", "link", "set", self.port, "up"])

    def kill(self):
        """Lose the whole host: SIGKILL its PID 1 and thus every process in it."""
        if self.alive:
            os.kill(self.pid, signal.SIGKILL)
            self.proc.wait(timeout=15)
            self.alive = False
            until = monotonic() + 10
            while Path(f"/proc/{self.pid}").exists():
                require(monotonic() < until, f"{self.name}: host PID 1 survived SIGKILL")
                sleep(0.05)

    def install(self, wheel):
        """Install ``rflow[all]`` from the exact wheels into this host's own fresh virtual environment.

        The core wheel and the ``rflow-ui`` wheel next to it are staged in a
        private wheelhouse, the only place pip looks.
        """
        wheel = Path(wheel)
        house = self.dir / "wheelhouse"
        house.mkdir(mode=0o700)
        for path in (wheel, *wheel.parent.glob("rflow_ui-*.whl")):
            shutil.copyfile(path, house / path.name)
        self.nsenter([os.path.realpath(sys.executable), "-I", "-m", "venv", "/run/host/venv"], capture=True)
        self.nsenter(["/run/host/venv/bin/python", "-I", "-m", "pip", "--isolated",
                      "--disable-pip-version-check", "install", "--no-index",
                      "--find-links", "/run/host/wheelhouse", f"/run/host/wheelhouse/{wheel.name}[all]"],
                     capture=True, timeout=300)
        shutil.rmtree(house)
        # The TMPDIR of profile_env and socket_env.
        (self.dir / "tmp").mkdir(mode=0o700, exist_ok=True)
        return "/run/host/venv/bin/rflow"

    def profile_env(self, extra=None):
        """Environment of the installed ``rflow`` with this host's own
        deployment profiles (``/run/host/profiles``, see ``write_profile``)."""
        return {
            "PATH": os.pathsep.join(("/run/host/venv/bin", os.defpath)),
            "HOME": "/run/host",
            "TMPDIR": "/run/host/tmp",
            "LANG": "C.UTF-8",
            "RUSTFLOW_PROFILE_DIR": "/run/host/profiles",
            **(extra or {}),
        }

    def write_profile(self, name, root_cert, password_file, **fields):
        """A verified-TLS profile for the declared database address. The
        fixture's root certificate and password file are copied into the
        host (they are the host's own credentials)."""
        profiles = self.dir / "profiles"
        profiles.mkdir(mode=0o700, exist_ok=True)
        for source, target in ((root_cert, "root.crt"), (password_file, "password")):
            shutil.copyfile(source, self.dir / target)
            (self.dir / target).chmod(0o600)
        url = (f"postgresql://rf_shared@{DB_ADDRESS}:{PORT}/rf_shared"
               "?sslmode=verify-full&sslrootcert=/run/host/root.crt")
        path = profiles / f"{name}.json"
        path.write_text(json.dumps({"version": 1, "backend": "postgres", "url": url,
                                    "password_file": "/run/host/password", **fields}))
        path.chmod(0o600)

    def socket_env(self, db, secret, extra=None):
        """Legacy socket DSN of a ``socket_relay`` host (capture commands only)."""
        return {
            **self.profile_env(extra),
            "RUSTFLOW_POSTGRES_DSN": f"host='/run/host/pg' dbname={db} user=postgres password={secret}",
        }

    def clock_env(self):
        """Environment for processes whose clocks follow this host's offsets.

        Offsets start at zero. ``set_clock`` changes them for every such process
        at once, emulating a host whose clocks did not advance while frozen
        (CLOCK_MONOTONIC excludes suspended time) and whose wall clock has not
        yet been corrected.
        """
        return {"LD_PRELOAD": str(self.lab.ensure_shim(self)), "RF_LAB_CLOCK_FILE": "/run/host/lib/clock"}

    def set_clock(self, monotonic_ns, realtime_ns):
        self.lab.ensure_shim(self)
        data = int(monotonic_ns).to_bytes(8, "little", signed=True) + int(realtime_ns).to_bytes(
            8, "little", signed=True)
        with open(self.dir / "lib" / "clock", "r+b") as stream:
            stream.write(data)

    def processes(self):
        """Lab PIDs of every process in this host's PID namespace except its init."""
        target = os.readlink(f"/proc/{self.pid}/ns/pid")
        found = []
        for entry in os.listdir("/proc"):
            if entry.isdigit() and int(entry) != self.pid:
                try:
                    if os.readlink(f"/proc/{entry}/ns/pid") == target:
                        found.append(int(entry))
                except OSError:
                    pass
        return found

    def freeze(self):
        """Pause every process on this host (SIGSTOP), as a host or VM pause."""
        frozen = self.processes()
        for pid in frozen:
            os.kill(pid, signal.SIGSTOP)
        return frozen

    def thaw(self):
        for pid in self.processes():
            os.kill(pid, signal.SIGCONT)
        # nsenter propagates a stopped child by stopping itself; continue it too.
        for proc in self.launched:
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGCONT)

    def preloaded(self, executable, library):
        """True when a running process of this host maps the given library."""
        for pid in self.processes():
            try:
                if os.path.basename(os.readlink(f"/proc/{pid}/exe")) == executable:
                    return library in Path(f"/proc/{pid}/maps").read_text()
            except OSError:
                pass
        return False

    def stop(self):
        if self.alive:
            self.kill()


class Lab:
    """Switch, PostgreSQL host and worker hosts inside one private lab namespace."""

    def __init__(self, root):
        require(in_lab(), "construct Lab inside reexec_in_lab()")
        self.root = Path(root)
        self.hosts = {}
        self.socket_dir = None
        self.s3_dir = None
        self.shim = None
        run(["ip", "link", "set", "lo", "up"])
        run(["ip", "link", "add", "br0", "type", "bridge"])
        run(["ip", "link", "set", "br0", "up"])

    def database_host(self, socket_dir):
        """Serve ``socket_dir/.s.PGSQL.5432`` (a PostgreSQL socket, or the
        ``postgres_bridge`` to the fixture's TLS port) at ``DB_ADDRESS``."""
        self.socket_dir = Path(socket_dir)
        host = Host(self, "db-host", DB_ADDRESS, "db")
        self.hosts[host.name] = host
        return host

    def s3_host(self, bridge_dir):
        """Serve the pre-lab S3 bridge (see ``s3_bridge``) at ``S3_ENDPOINT``."""
        self.s3_dir = Path(bridge_dir)
        host = Host(self, "s3-host", S3_ADDRESS, "s3")
        self.hosts[host.name] = host
        return host

    def worker_host(self, name, index, own_root=False, socket_relay=False):
        """Start a worker host; ``own_root`` gives it a root-owned ``/`` (see
        private_root), ``socket_relay`` the legacy socket relay."""
        require(self.socket_dir is not None, "start the database host first")
        host = Host(self, name, f"{SUBNET}.{20 + index}",
                    "socket-worker" if socket_relay else "worker", own_root)
        self.hosts[name] = host
        return host

    def ensure_shim(self, host):
        lib = host.dir / "lib"
        target = lib / "rf-clock.so"
        if not target.exists():
            lib.mkdir(exist_ok=True)
            source = lib / "clock.c"
            source.write_text(CLOCK_SHIM)
            run(["cc", "-shared", "-fPIC", "-O2", "-o", target, source, "-ldl"])
            source.unlink()
            (lib / "clock").write_bytes(bytes(16))
        return Path("/run/host/lib/rf-clock.so")

    def isolation_report(self):
        """Observe, from inside every worker host, what it can and cannot reach."""
        probe = r"""
import json, os, socket, sys, time
peers, hidden, lab_root = json.loads(sys.argv[1]), json.loads(sys.argv[2]), sys.argv[3]
def ns(kind): return os.readlink(f"/proc/self/ns/{kind}")
def reach(address):
    try:
        with socket.create_connection((address, 5432), timeout=1.5):
            return True
    except OSError:
        return False
def connect_ms(address):
    started = time.monotonic()
    with socket.create_connection((address, 5432), timeout=3):
        return (time.monotonic() - started) * 1000
db = socket.create_connection((hidden, 5432), timeout=3)
db.sendall(b"\x00\x00\x00\x08\x04\xd2\x16\x2f")  # SSLRequest
db_reply = db.recv(1).decode("latin-1")
db.close()
print(json.dumps({
    "hostname": socket.gethostname(),
    "ns": {kind: ns(kind) for kind in ("net", "mnt", "pid", "uts", "ipc")},
    "visible_pids": sorted(int(p) for p in os.listdir("/proc") if p.isdigit()),
    "lab_root_entries": sorted(os.listdir(lab_root)) if os.path.isdir(lab_root) else None,
    "home_entries": sorted(os.listdir("/home")),
    "checkout_visible": os.path.exists(sys.argv[4]),
    "docker_socket": os.path.exists("/var/run/docker.sock"),
    "system_postgres": os.path.exists("/run/rustflow"),
    "db_ssl_reply": db_reply,
    "peer_tcp": {peer: reach(peer) for peer in peers},
    "declared_db_tcp": reach(hidden),
    "db_connect_ms": sorted(connect_ms(hidden) for _ in range(5)),
    "own_files": sorted(os.listdir("/run/host")),
}))
"""
        workers = [h for h in self.hosts.values() if h.name not in ("db-host", "s3-host")]
        report = {"lab": {"ns": {k: os.readlink(f"/proc/self/ns/{k}") for k in ("net", "mnt", "pid", "user")}}}
        for host in workers:
            peers = [p.address for p in workers if p is not host]
            out = host.nsenter([os.path.realpath(sys.executable), "-I", "-c", probe, json.dumps(peers),
                                json.dumps(DB_ADDRESS), str(self.root), str(CHECKOUT)],
                               capture=True).stdout
            report[host.name] = json.loads(out)
        image = Path(os.path.realpath(sys.base_prefix)).parts
        # Only the read-only interpreter image may appear under /home.
        allowed_home = {image[2]} if len(image) > 2 and image[1] == "home" else set()
        namespaces = [tuple(sorted(report[h.name]["ns"].items())) for h in workers]
        for host in workers:
            row = report[host.name]
            require(row["hostname"] == host.name, f"{host.name}: hostname not private")
            require(row["lab_root_entries"] in (None, []), f"{host.name}: lab root visible")
            require(set(row["home_entries"]) <= allowed_home and not row["checkout_visible"],
                    f"{host.name}: /home or the source checkout is visible")
            require(not row["docker_socket"] and not row["system_postgres"], f"{host.name}: host sockets visible")
            require(row["db_ssl_reply"] in ("S", "N"), f"{host.name}: declared database unreachable")
            require(row["declared_db_tcp"], f"{host.name}: declared database address unreachable")
            require(not any(row["peer_tcp"].values()), f"{host.name}: reached another worker host")
            require(len(row["visible_pids"]) <= 8, f"{host.name}: PID namespace not private")
            # A TCP connect takes one round trip (SYN, SYN-ACK).
            rtt = row["db_connect_ms"][len(row["db_connect_ms"]) // 2]
            require(rtt >= 2 * host.one_way_ms * 0.9, f"{host.name}: injected link delay not observed")
        for index, current in enumerate(namespaces):
            for other in namespaces[index + 1:]:
                require(all(a != b for a, b in zip(current, other)), "hosts share a namespace")
        return report

    def close(self):
        for host in reversed(list(self.hosts.values())):
            try:
                host.stop()
            except Exception:  # noqa: BLE001 - best-effort teardown
                pass


@contextmanager
def lab(root):
    current = Lab(root)
    try:
        yield current
    finally:
        current.close()


if __name__ == "__main__" and len(sys.argv) > 1 and sys.argv[1] == "--host-init":
    host_init(sys.argv[2], sys.argv[3], json.loads(sys.argv[5]), sys.argv[4],
              len(sys.argv) > 6 and sys.argv[6] == "own-root")
