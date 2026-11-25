"""Byte framing shared by the embedded builder and task bootstrap.

Protocol grammar, error selection, encoding and final deadline checks stay with
the role. The native launcher prepends this source; no ambient module import is
needed to obtain it.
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
        self.remaining = total

    def _read_exact(self, count, deadline, require):
        import time

        data = bytearray()
        while len(data) < count:
            left = deadline - time.monotonic()
            require(left > 0)
            self.socket.settimeout(left)
            part = self.socket.recv(count - len(data))
            require(bool(part))
            data.extend(part)
        return data

    def _receive_admitted(self, frame_limit, deadline, require):
        import struct

        require(self.remaining >= 4)
        self.remaining -= 4
        (size,) = struct.unpack(">I", self._read_exact(4, deadline, require))
        require(0 < size <= min(frame_limit, self.remaining))
        self.remaining -= size
        return self._read_exact(size, deadline, require)

    def _send_admitted(self, frame, timeout):
        self.remaining -= len(frame)
        self.socket.settimeout(timeout)
        self.socket.sendall(frame)
