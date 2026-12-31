"""A loopback TCP front for a disposable PostgreSQL cluster's private Unix
socket, which can refuse connections, drop a COMMIT reply after the
transaction is durable, or park a COMMIT until the test releases it. The
installed journeys import it (``shared_deployment_workers``,
``ordinary_postgres_named_json``)."""

import socket
import threading


def _exact(stream, size):
    data = b""
    while len(data) < size:
        chunk = stream.recv(size - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


class Proxy:
    """Loopback TCP front for the destination's private Unix socket."""

    def __init__(self, target):
        self.target = str(target)
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.mode = "pass"
        self.connections = 0
        self.commits = 0
        self.dropped = 0
        self.parked = threading.Event()
        self.release = threading.Event()
        self.committed = threading.Event()
        self.lock = threading.Lock()
        self.threads = []
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self):
        self.listener.close()

    def counts(self):
        with self.lock:
            return self.connections, self.commits

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            with self.lock:
                self.connections += 1
                mode = self.mode
            if mode == "refuse":
                client.close()
                continue
            # Replies are forwarded one protocol message per write: without
            # TCP_NODELAY, Nagle and delayed ACKs add ~40 ms to every round
            # trip (a reconnect's statement preparation then takes seconds).
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.connect(self.target)
            session = [
                threading.Thread(target=self._upstream, args=(client, server, mode), daemon=True),
                threading.Thread(target=self._downstream, args=(client, server, mode), daemon=True),
            ]
            self.threads.extend(session)
            for thread in session:
                thread.start()

    def session_ended(self):
        """Why no proxied destination session can still commit, or None."""
        if any(thread.is_alive() for thread in self.threads):
            return None
        return "the proxied destination session ended"

    def _upstream(self, client, server, mode):
        try:
            size = int.from_bytes(_exact(client, 4), "big")
            server.sendall(size.to_bytes(4, "big") + _exact(client, size - 4))
            while True:
                header = _exact(client, 5)
                body = _exact(client, int.from_bytes(header[1:], "big") - 4)
                if mode == "stall_commit" and header[:1] == b"Q" and body == b"COMMIT\0":
                    # The destination session is still alive and will commit
                    # after native recovery has already held the attempt.
                    self.parked.set()
                    # Parked until the test releases it (always, in its
                    # cleanup), never for a fixed time.
                    self.release.wait()
                    server.sendall(header + body)
                    self.committed.wait()
                    continue
                server.sendall(header + body)
        except (EOFError, OSError):
            pass
        finally:
            for end in (client, server):
                try:
                    end.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def _downstream(self, client, server, mode):
        alive = True
        try:
            while True:
                header = _exact(server, 5)
                body = _exact(server, int.from_bytes(header[1:], "big") - 4)
                if header[:1] == b"C" and body == b"COMMIT\0":
                    with self.lock:
                        self.commits += 1
                    self.committed.set()
                    if mode == "drop_commit":
                        # Durable at the destination; the reply is lost.
                        with self.lock:
                            self.dropped += 1
                        break
                if alive:
                    try:
                        client.sendall(header + body)
                    except OSError:
                        alive = False
        except (EOFError, OSError):
            pass
        finally:
            for end in (client, server):
                try:
                    end.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
