"""Producer-owned completed local files; never a native receipt or task result.

The caller explicitly authorizes nonsecret retention and owns this directory.
No secret scanning, schema download, plugin or resident service is provided.
"""

import hashlib
import json
import os
import uuid

WIRE = "rf-local-files-single-event-dev/1"
POLICY = "EXACT_NONSECRET_OBSERVATION_V1"


def _canonical(value):
    if isinstance(value, dict):
        return "{" + ",".join(
            _canonical(key) + ":" + _canonical(value[key])
            for key in sorted(value, key=lambda key: key.encode("utf-16-be"))
        ) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_canonical(item) for item in value) + "]"
    if value is None or type(value) in (bool, str):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if type(value) is int and abs(value) <= 9007199254740991:
        return str(value)
    raise ValueError("INVALID_OBSERVATION_DOCUMENT")


def _basename(value):
    if not isinstance(value, str) or not value or len(value.encode()) > 255:
        raise ValueError("INVALID_OBSERVATION_LOCATOR")
    if value in (".", "..") or any(c in "/\\" or ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError("INVALID_OBSERVATION_LOCATOR")
    return value


def _publish(directory_fd, name, raw):
    temporary = ".rf-pending-" + uuid.uuid4().hex
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory_fd)
    try:
        view = memoryview(raw)
        while view:
            written = os.write(fd, view)
            if not written:
                raise OSError("OBSERVATION_WRITE_FAILED")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    # Link is exclusive: never replace another immutable producer object.
    # The brief nlink=2 interval is ineligible to the native reader.
    os.link(temporary, name, src_dir_fd=directory_fd, dst_dir_fd=directory_fd, follow_symlinks=False)
    os.unlink(temporary, dir_fd=directory_fd)
    os.fsync(directory_fd)


def publish_completed_event(directory, registration, event_bytes, *, locator,
                            list_locator, immutable_version=None, event_id=None,
                            producer_order=None, maximum_bytes=1024):
    """Publish one exact event then its canonical completed-list seal, no clobber.

    Only explicitly permitted nonsecret bytes are valid inputs. Native replay
    independently validates schema, source registration and raw integrity.
    Failed temporary/final objects remain producer-owned, without a false seal.
    """
    if registration.get("capture_policy") != POLICY or registration.get("wire") != WIRE:
        raise ValueError("OBSERVATION_CAPTURE_NOT_AUTHORIZED")
    if type(event_bytes) is not bytes or not 0 < len(event_bytes) <= maximum_bytes:
        raise ValueError("RESOURCE_LIMIT")
    _basename(locator)
    _basename(list_locator)
    if not list_locator.endswith(".rf-list.json") or locator == list_locator:
        raise ValueError("INVALID_OBSERVATION_LOCATOR")
    version = uuid.uuid4().hex if immutable_version is None else immutable_version
    if type(version) is not str or len(version) != 32 or any(c not in "0123456789abcdef" for c in version):
        raise ValueError("INVALID_OBSERVATION_VERSION")
    if event_id is not None and (type(event_id) is not str or not event_id or len(event_id.encode()) > 256):
        raise ValueError("INVALID_OBSERVATION_EVENT_KEY")
    if producer_order is not None and (type(producer_order) is not int or not 0 <= producer_order < 2**64):
        raise ValueError("INVALID_OBSERVATION_ORDER")
    entry = dict(locator=locator, immutable_version=version, byte_count=str(len(event_bytes)),
                 source_digest="sha256:" + hashlib.sha256(event_bytes).hexdigest(),
                 frame_count="1", event_id=event_id,
                 producer_order=None if producer_order is None else str(producer_order))
    document, raw = _sealed_list(registration, [entry], maximum_bytes)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _publish(fd, locator, event_bytes)
        _publish(fd, list_locator, raw)
    finally:
        os.close(fd)
    return document


def _sealed_list(registration, entries, maximum_bytes):
    payload = dict(kind="FILES_COMPAT_COMPLETED_LIST_V1", profile="FILES_COMPAT/1",
                   source_id=registration["source_id"], producer_id=registration["producer_id"],
                   generation_id=registration["generation_id"],
                   event_schema_bundle_digest=registration["event_schema_bundle_digest"],
                   objects=entries, seal=True)
    canonical = _canonical(payload).encode("utf-8")
    preimage = b"localflow\0\0\1\0\10contract" + len(canonical).to_bytes(8, "big") + canonical
    document = dict(schema_version=1, wire=WIRE,
                    document_id="contract:sha256:" + hashlib.sha256(preimage).hexdigest(), payload=payload)
    raw = _canonical(document).encode("utf-8")
    if len(raw) > maximum_bytes:
        raise ValueError("RESOURCE_LIMIT")
    return document, raw


def publish_empty_list(directory, registration, *, list_locator, maximum_bytes=1024):
    """Seal one empty producer list; never assert directory/generation closure."""
    if registration.get("capture_policy") != POLICY or registration.get("wire") != WIRE:
        raise ValueError("OBSERVATION_CAPTURE_NOT_AUTHORIZED")
    _basename(list_locator)
    if not list_locator.endswith(".rf-list.json"):
        raise ValueError("INVALID_OBSERVATION_LOCATOR")
    document, raw = _sealed_list(registration, [], maximum_bytes)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _publish(fd, list_locator, raw)
    finally:
        os.close(fd)
    return document
