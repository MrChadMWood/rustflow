"""Byte framing shared by the embedded builder and task bootstrap.

Protocol grammar, error selection and encoding stay with the role. The native
launcher prepends this source; no ambient module import is needed to obtain it.

Waits for parent frames are not bounded by a worker timer. The parent owns the
task, owner and invocation deadlines and stops the worker when one passes;
parent loss reaches a waiting worker as end of file on this socket.
"""


def _unique_json_pairs(items, require):
    result = {}
    for key, item in items:
        require(key not in result)
        result[key] = item
    return result


class _FramedChannel:
    def __init__(self, total):
        import socket

        self.socket = socket.socket(fileno=0)
        # Blocking mode, whatever O_NONBLOCK the inherited description carries.
        self.socket.settimeout(None)
        self.remaining = total

    def _read_exact(self, count, require):
        data = bytearray()
        while len(data) < count:
            part = self.socket.recv(count - len(data))
            require(bool(part))
            data.extend(part)
        return data

    def _receive_admitted(self, frame_limit, require):
        import struct

        require(self.remaining >= 4)
        self.remaining -= 4
        (size,) = struct.unpack(">I", self._read_exact(4, require))
        require(0 < size <= min(frame_limit, self.remaining))
        self.remaining -= size
        return self._read_exact(size, require)

    def _send_admitted(self, frame):
        self.remaining -= len(frame)
        self.socket.sendall(frame)
