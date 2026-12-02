"""Unwired deployment-side S3 primitive; see docs/development/artifact-references.md."""

import re
from base64 import b64encode
from contextlib import suppress
from dataclasses import dataclass
from enum import Enum
from hashlib import sha256
from io import SEEK_CUR, SEEK_END, SEEK_SET
from typing import BinaryIO

from botocore import __version__ as _BOTOCORE_VERSION
from botocore.client import BaseClient
from botocore.exceptions import ClientError

_CHUNK = 64 * 1024
_MAX_PUT = 5_000_000_000  # conservative single PutObject ceiling; no multipart
_BUCKET_PREFIXES = ("xn--", "sthree-", "amzn-s3-demo-")
_BUCKET_SUFFIXES = ("-s3alias", "--ol-s3", "--x-s3", "--table-s3", "-an")
_WORKSPACE_PREFIX = "workspace:r128:"
_DIGEST_PREFIX = "sha256:"


def _matches(value: object, pattern: str, limit: int) -> bool:
    return (
        type(value) is str
        and len(value) <= limit
        and re.fullmatch(pattern, value) is not None
    )


def _valid_version(value: object) -> bool:
    return _matches(value, r"[A-Za-z0-9_.~+/=\-]+", 1024) and value != "null"


def _valid_bucket(value: str) -> bool:
    return (
        _matches(value, r"[a-z0-9][a-z0-9-]+[a-z0-9]", 63)
        and not value.startswith(_BUCKET_PREFIXES)
        and not value.endswith(_BUCKET_SUFFIXES)
    )


def _key(workspace_id: str, digest: str) -> str:
    workspace = workspace_id.removeprefix(_WORKSPACE_PREFIX)
    return f"rustflow/artifacts/{workspace}/blob-{digest.removeprefix(_DIGEST_PREFIX)}"


@dataclass(frozen=True)
class StorageBinding:
    workspace_id: str
    bucket: str
    expected_owner: str
    region: str
    partition: str
    byte_limit: int


@dataclass(frozen=True)
class S3ArtifactRef:
    """Typed fields of native artifact-ref-v1 / s3, not a raw wire decoder."""

    workspace_id: str
    blob_digest: str
    byte_count: int
    bucket: str
    version_id: str


class UploadFailure(Enum):
    INVALID_SOURCE = "invalid_source"  # no put
    VERSIONING_NOT_ENABLED = "versioning_not_enabled"  # no put
    VERSIONING_UNVERIFIED = "versioning_unverified"  # no put
    OUTCOME_UNKNOWN = "outcome_unknown"  # don't infer non-write or repeat


class ReadStatus(Enum):
    INVALID_REFERENCE = "invalid_reference"
    MISSING_VERSION = "missing_version"
    UNVERIFIED = "unverified"
    VERIFIED = "verified"


@dataclass(frozen=True)
class OpenedVersion:
    version_id: str
    body: BinaryIO


def _status(response: dict) -> int | None:
    metadata = response.get("ResponseMetadata")
    status = metadata.get("HTTPStatusCode") if type(metadata) is dict else None
    return status if type(status) is int else None


def _ok(response: object) -> bool:
    return (
        type(response) is dict and _status(response) == 200 and "Error" not in response
    )


def _missing_version(response: dict) -> bool:
    error = response.get("Error")
    return (
        _status(response) == 404
        and type(error) is dict
        and error.get("Code") == "NoSuchVersion"
    )


class _RequestStopped(Exception):
    pass


class _MissingVersion(_RequestStopped):
    pass


def _no_retry(response, **_):
    # Botocore 1.44.10 runs this operation-specific event before its generic
    # S3 redirector (which can run HeadBucket even with total_max_attempts=1).
    # Returning False alone does NOT prevent later handlers from running.
    if response is None:
        raise _RequestStopped
    http, parsed = response
    if http.status_code == 200 and _ok(parsed):
        return False
    _close_body(parsed.get("Body"))
    if http.status_code == 404 and _missing_version(parsed):
        raise _MissingVersion
    raise _RequestStopped


def _close_body(body):
    if body is not None:
        with suppress(Exception):
            body.close()


class _UploadBody:
    """A seekable SDK body confined to the declared span of a frozen source."""

    def __init__(self, source: BinaryIO, count: int):
        self._source = source
        self._count = count

    def tell(self) -> int:
        return self._source.tell()

    def seek(self, offset: int, whence: int = SEEK_SET) -> int:
        if whence == SEEK_SET:
            base = 0
        elif whence == SEEK_CUR:
            base = self.tell()
        elif whence == SEEK_END:
            base = self._count
        else:
            raise OSError("invalid body seek")
        position = base + offset
        if not 0 <= position <= self._count:
            raise OSError("invalid body seek")
        return self._source.seek(position)

    def read(self, size: int) -> bytes:
        remaining = self._count - self.tell()
        if size < 0 or remaining < 0:
            raise OSError("unbounded body read")
        cap = min(size, _CHUNK, remaining)
        if cap == 0:
            return b""
        chunk = self._source.read(cap)
        if type(chunk) is not bytes or not 0 < len(chunk) <= cap:
            raise OSError("invalid body read")
        return chunk


class S3Provider:
    """Requires an exclusive, deployment-owned Botocore client and trusted I/O.

    Does not authenticate callers, establish a deadline, or publish artifacts.
    """

    def __init__(self, client: BaseClient, binding: StorageBinding):
        if not (
            _matches(binding.workspace_id, r"workspace:r128:[0-9a-f]{32}", 47)
            and _valid_bucket(binding.bucket)
            and _matches(binding.expected_owner, r"[0-9]{12}", 12)
            and _matches(binding.region, r"[a-z]+(?:-[a-z0-9]+)+-[0-9]+", 64)
            and _matches(binding.partition, r"aws(?:-[a-z0-9]+)*", 64)
            and type(binding.byte_limit) is int
            and 0 <= binding.byte_limit <= _MAX_PUT
        ):
            raise ValueError("invalid S3 storage binding")
        if not (
            _BOTOCORE_VERSION == "1.44.10"
            and isinstance(client, BaseClient)
            and client.meta.service_model.service_name == "s3"
            and client.meta.region_name == binding.region
            and client.meta.partition == binding.partition
            and client.meta.endpoint_url.startswith("https://")
            and client.meta.config.signature_version == "s3v4"
            and (client.meta.config.retries or {}).get("total_max_attempts") == 1
        ):
            raise ValueError("unsupported S3 client configuration")
        for operation in ("GetBucketVersioning", "PutObject", "GetObject"):
            client.meta.events.register_first(
                f"needs-retry.s3.{operation}",
                _no_retry,
                unique_id=f"rustflow-no-retry-{operation}",
            )
        self._client = client
        self._binding = binding

    def _valid_content(self, digest: str, count: int) -> bool:
        return (
            _matches(digest, r"sha256:[0-9a-f]{64}", 71)
            and type(count) is int
            and 0 <= count <= self._binding.byte_limit
        )

    def _bucket_args(self) -> dict[str, str]:
        return {
            "Bucket": self._binding.bucket,
            "ExpectedBucketOwner": self._binding.expected_owner,
        }

    def put(self, source: BinaryIO, digest: str, count: int) -> str | UploadFailure:
        """Return only the actual VersionId on success; caller owns the source.

        Source must be exclusively held, immutable, seekable, and pre-hashed
        from offset zero by trusted staging code. No path is accepted here.
        """
        if not self._valid_content(digest, count):
            return UploadFailure.INVALID_SOURCE
        try:
            if source.seek(0, SEEK_END) != count or source.seek(0) != 0:
                return UploadFailure.INVALID_SOURCE
        except Exception:
            return UploadFailure.INVALID_SOURCE
        try:
            versioning = self._client.get_bucket_versioning(**self._bucket_args())
        except Exception:
            return UploadFailure.VERSIONING_UNVERIFIED
        if not _ok(versioning):
            return UploadFailure.VERSIONING_UNVERIFIED
        if versioning.get("Status") != "Enabled":
            return UploadFailure.VERSIONING_NOT_ENABLED
        checksum = b64encode(bytes.fromhex(digest.removeprefix(_DIGEST_PREFIX))).decode(
            "ascii"
        )
        try:
            response = self._client.put_object(
                **self._bucket_args(),
                Key=_key(self._binding.workspace_id, digest),
                Body=_UploadBody(source, count),
                ContentLength=count,
                ChecksumSHA256=checksum,
            )
        except Exception:
            return UploadFailure.OUTCOME_UNKNOWN
        if _ok(response) and _valid_version(response.get("VersionId")):
            return response["VersionId"]
        return UploadFailure.OUTCOME_UNKNOWN

    def open_exact(self, reference: S3ArtifactRef) -> OpenedVersion | ReadStatus:
        """Validate the selected version and response metadata, not the body bytes.

        The recipient owns the opened stream and must close it. Use only where
        the recipient routes the exact body through a separate byte verifier.
        """
        if not (
            type(reference) is S3ArtifactRef
            and _matches(reference.workspace_id, r"workspace:r128:[0-9a-f]{32}", 47)
            and reference.workspace_id == self._binding.workspace_id
            and _valid_bucket(reference.bucket)
            and reference.bucket == self._binding.bucket
            and self._valid_content(reference.blob_digest, reference.byte_count)
            and _valid_version(reference.version_id)
        ):
            return ReadStatus.INVALID_REFERENCE
        try:
            response = self._client.get_object(
                **self._bucket_args(),
                Key=_key(reference.workspace_id, reference.blob_digest),
                VersionId=reference.version_id,
            )
        except _MissingVersion:
            return ReadStatus.MISSING_VERSION
        except ClientError as exc:
            if _missing_version(exc.response):
                return ReadStatus.MISSING_VERSION
            return ReadStatus.UNVERIFIED
        except Exception:
            return ReadStatus.UNVERIFIED
        if type(response) is not dict:
            return ReadStatus.UNVERIFIED
        body = response.get("Body")
        try:
            version = response.get("VersionId")
            length = response.get("ContentLength")
            if not (
                _ok(response)
                and _valid_version(version)
                and version == reference.version_id
                and type(length) is int
                and length == reference.byte_count
                and "ContentRange" not in response
                and response.get("DeleteMarker", False) is False
                and body is not None
            ):
                return ReadStatus.UNVERIFIED
            opened = OpenedVersion(version, body)
            body = None  # transfer ownership only after all metadata checks
            return opened
        except Exception:
            return ReadStatus.UNVERIFIED
        finally:
            _close_body(body)

    def get_into(self, reference: S3ArtifactRef, private_sink: BinaryIO) -> ReadStatus:
        """Read and verify once. Discard the entire private sink on any failure."""
        result = self.open_exact(reference)
        if not isinstance(result, OpenedVersion):
            return result
        try:
            if not _verify_into(result.body, reference, private_sink):
                return ReadStatus.UNVERIFIED
            private_sink.flush()
            return ReadStatus.VERIFIED
        except Exception:
            return ReadStatus.UNVERIFIED
        finally:
            _close_body(result.body)


def _verify_into(body: BinaryIO, reference: S3ArtifactRef, sink: BinaryIO) -> bool:
    remaining = reference.byte_count
    digest = sha256()
    while True:
        cap = min(_CHUNK, remaining) if remaining else 1
        chunk = body.read(cap)
        if type(chunk) is not bytes or len(chunk) > min(cap, remaining):
            return False
        if not chunk:
            return (
                remaining == 0
                and f"{_DIGEST_PREFIX}{digest.hexdigest()}" == reference.blob_digest
            )
        remaining -= len(chunk)
        digest.update(chunk)
        view = memoryview(chunk)
        while view:
            n = sink.write(view)
            if type(n) is not int or not 0 < n <= len(view):
                return False
            view = view[n:]
