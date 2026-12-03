"""Fixture-only transport wiring; both TCP listeners stay on isolated loopback."""

import json
import os
import re
import secrets
import shutil
import socket
import subprocess
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep

ROLES = ("rf_native", "rf_renew", "rf_accept", "rf_discovery", "rf_oracle")
SERVER_NAME = "db.fixture.invalid"


def fixture_certificate(directory):
    directory.mkdir(mode=0o700)

    def openssl(*args):
        subprocess.run(["openssl", *args], check=True, timeout=5, cwd=directory,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=FixtureCA",
            "-keyout", "ca.key", "-out", "ca.pem")
    openssl("x509", "-in", "ca.pem", "-outform", "DER", "-out", "ca.der")
    openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={SERVER_NAME}",
            "-keyout", "server.key", "-out", "server.csr")
    (directory / "extensions").write_text(f"subjectAltName=DNS:{SERVER_NAME}\nextendedKeyUsage=serverAuth\n")
    openssl("x509", "-req", "-days", "1", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
             "-CAcreateserial", "-extfile", "extensions", "-out", "server.pem")


def configure(journey, *, native_reserve=False):
    logins = ROLES
    if native_reserve:
        from tools.tests.native_recovery_reserve import PROBE_ROLES

        logins += PROBE_ROLES
    directory = journey.socket / "tls-fixture"
    fixture_certificate(directory)
    passwords = {role: secrets.token_hex(24) for role in ROLES}
    (directory / "credentials.json").write_text(json.dumps(passwords))
    socat = shutil.which("socat")
    if socat is None:
        raise RuntimeError("offline fixture requires provisioned socat")
    shutil.copyfile(socat, directory / "socat")
    (directory / "socat").chmod(0o755)
    ldd = subprocess.check_output(["ldd", socat], text=True, timeout=5)
    loader = None
    for line in ldd.splitlines():
        match = re.search(r"(/[^\s]+) \(0x", line)
        if match:
            path = Path(match.group(1))
            shutil.copyfile(path, directory / path.name)
            (directory / path.name).chmod(0o755)
            if line.lstrip().startswith("/"):
                loader = path.name
    assert loader is not None
    docker = [*journey.docker, "exec", journey.name]
    installed = "/run/rustflow/tls-fixture"
    journey.command("configure disposable TLS and socket relay", [*docker, "sh", "-ec", f'''
        install -o postgres -g postgres -m 0600 {installed}/server.key "$PGDATA/server.key"
        install -o postgres -g postgres -m 0644 {installed}/server.pem "$PGDATA/server.crt"
        printf '\nssl=on\n' >> "$PGDATA/postgresql.conf"
        printf 'hostssl fenced_0 {','.join(logins)} 127.0.0.1/32 scram-sha-256\nhost all all 0.0.0.0/0 reject\n' >> "$PGDATA/pg_hba.conf"
        gosu postgres pg_ctl -D "$PGDATA" reload
    '''], timeout=5)
    limit = monotonic() + 4
    while journey.sql("postgres", "SHOW ssl").strip() != "on":
        if monotonic() >= limit:
            raise RuntimeError("disposable PostgreSQL did not enable TLS")
        sleep(.03)
    (directory / "relay-loader").write_text(loader)
    container_relay(journey, directory, "relay", 5432)
    return directory


def container_relay(journey, directory, name, port):
    installed = "/run/rustflow/tls-fixture"
    loader = (directory / "relay-loader").read_text()
    journey.command("start isolated container TLS relay", [*journey.docker, "exec", "-d", "--user",
        str(os.getuid()), journey.name, f"{installed}/{loader}", "--library-path", installed,
        f"{installed}/socat", f"UNIX-LISTEN:{installed}/{name},mode=0600,fork,max-children=8",
        f"TCP:127.0.0.1:{port},connect-timeout=2"], timeout=5)
    until = monotonic() + 4
    while not (directory / name).exists():
        if monotonic() >= until:
            raise RuntimeError("disposable container TLS relay did not start")
        sleep(.03)


@contextmanager
def mapped(directory, scratch, caller):
    with mapped_relay(directory / "relay") as (port, relay):
        work = credentials(directory, scratch / "native-tls", caller, ROLES[:3])
        yield work, port, relay


@contextmanager
def mapped_relay(unix_path):
    # The existing SSH fixture initialized the worker's isolated loopback.
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    relay = subprocess.Popen([shutil.which("socat"),
        f"TCP-LISTEN:{port},bind=127.0.0.1,reuseaddr,fork,max-children=8",
        f"UNIX-CONNECT:{unix_path}"], stdin=subprocess.DEVNULL)
    try:
        until = monotonic() + 2
        while monotonic() < until:
            if relay.poll() is not None:
                raise RuntimeError("mapped TLS relay exited")
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    break
            sleep(.03)
        else:
            raise RuntimeError("mapped TLS relay did not start")
        yield port, relay
    finally:
        relay.terminate()
        relay.wait(timeout=3)


def credentials(directory, private, uid, roles):
    all_keys = json.loads((directory / "credentials.json").read_text())
    private.mkdir(mode=0o700)
    shutil.copyfile(directory / "ca.der", private / "ca.der")
    (private / "credentials.json").write_text(json.dumps({role: all_keys[role] for role in roles}))
    for path in private.iterdir():
        path.chmod(0o400)
        os.chown(path, uid, uid)
    os.chown(private, uid, uid)
    return private
