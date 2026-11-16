"""Finite HTTP version-metadata operation; native permission/delivery is external.

No redirects, proxies, arbitrary response fields or response-body diagnostics.
This artifact does not select credentials, confer trust or publish data.
"""

import http.client
import json
import ssl
from urllib.parse import urlsplit


class _BoundedReader:
    def __init__(self, stream):
        self.stream, self.remaining, self.calls = stream, 32768, 16384

    def _read(self, method, size):
        if self.calls == 0 or self.remaining < 0:
            raise ValueError()
        self.calls -= 1
        size = min(size if size >= 0 else self.remaining + 1, self.remaining + 1)
        data = getattr(self.stream, method)(size)
        self.remaining -= len(data)
        if self.remaining < 0:
            raise ValueError()
        return data

    def read(self, size=-1):
        return self._read("read", size)

    def readline(self, size=-1):
        return self._read("readline", size)

    def readinto(self, buffer):
        data = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def close(self):
        self.stream.close()

    @property
    def closed(self):
        return self.stream.closed


class _BoundedResponse(http.client.HTTPResponse):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # HTTPResponse annotates its duck-typed stream as a concrete buffered
        # reader; this finite wrapper supplies the consumed stream interface.
        self.fp = _BoundedReader(self.fp)  # type: ignore[assignment]


def _token(value):
    return (
        type(value) is str
        and 0 < len(value) <= 256
        and value.isascii()
        and all(char.isalnum() or char in "._:-" for char in value)
    )


def _unsigned(value):
    return (
        type(value) is str
        and 0 < len(value) <= 20
        and value.isascii()
        and value.isdecimal()
        and (value == "0" or not value.startswith("0"))
        and int(value) <= 2**64 - 1
    )


def _endpoint(value):
    if type(value) is not str or len(value) > 2048 or not value.isascii():
        raise ValueError()
    parsed = urlsplit(value)
    if (
        parsed.scheme not in ("https", "http")
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or "?" in value
        or "#" in value
        or "@" in value
        or not parsed.hostname
        or not parsed.path.startswith("/")
        or any(
            char
            not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._~/-"
            for char in parsed.path
        )
        or any(part in (".", "..") for part in parsed.path.split("/"))
    ):
        raise ValueError()
    labels = parsed.hostname.split(".")
    _, separator, authority_port = parsed.netloc.partition(":")
    if (
        len(parsed.hostname) > 253
        or any(
            not 0 < len(label) <= 63
            or not label[0].isalnum()
            or not label[-1].isalnum()
            or any(not (char.isalnum() or char == "-") for char in label)
            for label in labels
        )
        or (parsed.port is not None and not 1 <= parsed.port <= 65535)
        or (
            separator
            and (
                not authority_port
                or not authority_port.isascii()
                or not authority_port.isdecimal()
            )
        )
        or (parsed.scheme == "http" and parsed.hostname != "127.0.0.1")
        or value != parsed.scheme + "://" + parsed.netloc + parsed.path
    ):
        raise ValueError()
    return parsed


def _object(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError()
        result[name] = value
    return result


def read_version(request, credential):
    """Return declared metadata only. Caller owns grant, timeout and exit proof."""
    connection: http.client.HTTPConnection | None = None
    try:
        if (
            type(request) is not dict
            or set(request)
            != {
                "driver_id",
                "operation",
                "account_scope",
                "resource_scope",
                "subject_id",
                "endpoint",
            }
            or request["driver_id"] != "rustflow.http-version.v1"
            or request["operation"] != "read_version"
            or any(
                not _token(request[key])
                for key in ("account_scope", "resource_scope", "subject_id")
            )
            or type(credential) is not str
            or not 0 < len(credential) <= 1024
            or any(not 33 <= ord(char) <= 126 for char in credential)
        ):
            raise ValueError()
        endpoint = _endpoint(request["endpoint"])
        if endpoint.scheme == "https":
            connection = http.client.HTTPSConnection(
                endpoint.hostname,
                endpoint.port,
                timeout=1.0,
                context=ssl.create_default_context(),
            )
        else:
            connection = http.client.HTTPConnection(
                endpoint.hostname, endpoint.port, timeout=1.0
            )
        connection.response_class = _BoundedResponse
        connection.request(
            "GET", endpoint.path, headers={"Authorization": "Bearer " + credential}
        )
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError()
        raw = response.read(8193)
        if len(raw) > 8192:
            raise ValueError()
        metadata = json.loads(raw.decode("utf-8"), object_pairs_hook=_object)
        if (
            type(metadata) is not dict
            or set(metadata) != {"version_id", "byte_count", "rows", "check_status"}
            or not _token(metadata["version_id"])
            or not _unsigned(metadata["byte_count"])
            or not _unsigned(metadata["rows"])
            or metadata["check_status"] not in ("PASS", "FAIL", "ERROR")
        ):
            raise ValueError()
        subject = request["subject_id"]
        # Local literal rejection is supplemented by the delivery-bound native
        # streaming scanner before report hashing. No expanded pattern set here.
        if (
            credential.encode("ascii") in raw
            or credential in subject
            or any(credential in value for value in metadata.values())
        ):
            raise ValueError()
        return dict(
            data=dict(
                subject_id=subject,
                version_id=metadata["version_id"],
                byte_count=metadata["byte_count"],
            ),
            check=dict(
                subject_id=subject,
                version_id=metadata["version_id"],
                status=metadata["check_status"],
            ),
            metrics=dict(subject_id=subject, values=dict(rows=metadata["rows"])),
        )
    except Exception:
        raise RuntimeError("HTTP_VERSION_FAILED") from None
    finally:
        if connection is not None:
            connection.close()
