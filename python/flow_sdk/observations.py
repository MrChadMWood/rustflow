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


def _canonical_size_bounded(value, maximum):
    """Measure the existing canonical encoding without materializing large strings."""
    size = 0

    def add(count):
        nonlocal size
        size += count
        if size > maximum:
            raise ValueError("RESOURCE_LIMIT")

    def visit(item):
        if isinstance(item, dict):
            add(2)
            for index, (key, member) in enumerate(item.items()):
                if index:
                    add(1)
                visit(key)
                add(1)
                visit(member)
        elif isinstance(item, list):
            add(2)
            for index, member in enumerate(item):
                if index:
                    add(1)
                visit(member)
        elif type(item) is str:
            add(2)
            for start in range(0, len(item), 256):
                encoded = json.dumps(item[start:start + 256], ensure_ascii=False,
                                     separators=(",", ":"))[1:-1].encode("utf-8")
                add(len(encoded))
        elif item is None or type(item) is bool:
            add(len(json.dumps(item)))
        elif type(item) is int and abs(item) <= 9007199254740991:
            add(len(str(item)))
        else:
            raise ValueError("INVALID_OBSERVATION_DOCUMENT")

    visit(value)
    return size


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
    # The digest has fixed width. Replacing the payload's null in this envelope
    # by its canonical bytes gives the exact final length, without a wire limit
    # on registration fields or a large intermediate encoding before admission.
    envelope = dict(schema_version=1, wire=WIRE,
                    document_id="contract:sha256:" + "0" * 64, payload=None)
    overhead = len(_canonical(envelope).encode("utf-8")) - len(b"null")
    _canonical_size_bounded(payload, maximum_bytes - overhead)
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


def publish_indexed_segment(directory, registration, events, *, locator,
                            previous_head=None, seal=False, maximum_bytes=1024):
    """Publish bounded frames, immutable Manifest, then conditional owned head.

    This is ordinary producer-side code, not a receipt or native projector.
    Each events member is (exact_event_bytes, optional_event_id, optional_u64_order).
    An interrupted owner lock is deliberately not stolen automatically. Corrections
    after closure require a newly registered generation. No COMPLETE-event sealing.
    """
    profile = _indexed_profile(registration)
    if type(maximum_bytes) is not int or maximum_bytes <= 0 or type(seal) is not bool:
        raise ValueError("RESOURCE_LIMIT")
    if registration.get("framing", "u32be-envelope-event/1") not in (
        "u32be-envelope-event/1", "openlineage-2-0-2-envelope/1"
    ):
        raise ValueError("UNSUPPORTED_OBSERVATION_CONTRACT")
    raw = bytearray()
    count = 0
    for event_bytes, event_id, order in events:
        if type(event_bytes) is not bytes or not event_bytes:
            raise ValueError("INVALID_OBSERVATION_EVENT")
        if event_id is not None and (type(event_id) is not str or not event_id or len(event_id.encode()) > 256):
            raise ValueError("INVALID_OBSERVATION_EVENT_KEY")
        if order is not None and (type(order) is not int or not 0 <= order < 2**64):
            raise ValueError("INVALID_OBSERVATION_ORDER")
        envelope = _canonical(dict(event_id=event_id, producer_order=None if order is None else str(order),
                                   event_byte_count=str(len(event_bytes)))).encode()
        if len(envelope) >= 2**32 or len(raw) + 4 + len(envelope) + len(event_bytes) > maximum_bytes:
            raise ValueError("RESOURCE_LIMIT")
        raw.extend(len(envelope).to_bytes(4, "big"))
        raw.extend(envelope)
        raw.extend(event_bytes)
        count += 1
    return _publish_indexed(directory, registration, profile, raw, count, locator, previous_head, seal, maximum_bytes)


def publish_openlineage_segment(directory, registration, raw, *, locator,
                                previous_head=None, seal=False, maximum_bytes=1024):
    """Seal a complete standard JSON or LF-terminated JSONL segment verbatim.

    The caller selects a completed nonsecret snapshot, not a live file tail.
    Native acceptance independently validates all frames before any progress.
    """
    profile = _indexed_profile(registration)
    if type(maximum_bytes) is not int or type(raw) is not bytes or not 0 < len(raw) <= maximum_bytes:
        raise ValueError("RESOURCE_LIMIT")
    framing = registration.get("framing")
    if framing == "openlineage-2-0-2-json/1":
        count = 1
    elif framing == "openlineage-2-0-2-jsonl/1":
        if not raw.endswith(b"\n"):
            raise ValueError("OBSERVATION_TRUNCATED_FRAME")
        count = raw.count(b"\n")
    else:
        raise ValueError("UNSUPPORTED_OBSERVATION_CONTRACT")
    return _publish_indexed(directory, registration, profile, raw, count, locator, previous_head, seal, maximum_bytes)


def _indexed_profile(registration):
    if (registration.get("wire") != "rf-local-indexed-observation-dev/1"
            or registration.get("source", {}).get("privacy_policy_id") != POLICY
            or registration.get("head_policy") != "exclusive-owner-replace/1"):
        raise ValueError("OBSERVATION_CAPTURE_NOT_AUTHORIZED")
    profile = registration["source"]["profile"]
    if profile not in ("INDEXED_BATCHES/1", "SEALED_ATTEMPT/1"):
        raise ValueError("UNSUPPORTED_OBSERVATION_CONTRACT")
    return profile


def _publish_indexed(directory, registration, profile, raw, count, locator, previous_head, seal, maximum_bytes):
    if type(seal) is not bool:
        raise ValueError("RESOURCE_LIMIT")
    if profile == "SEALED_ATTEMPT/1" and (previous_head is not None or not seal):
        raise ValueError("INVALID_OBSERVATION_SEAL")
    _basename(locator)
    head_name = _basename(registration["head_locator"])
    if locator == head_name:
        raise ValueError("INVALID_OBSERVATION_LOCATOR")
    if not count:
        raise ValueError("INVALID_OBSERVATION_SEAL")
    registration_raw = _canonical(registration).encode()
    preimage = b"localflow\0\0\1\0\5scope" + len(registration_raw).to_bytes(8, "big") + registration_raw
    registration_id = "scope:sha256:" + hashlib.sha256(preimage).hexdigest()
    sequence = 0 if previous_head is None else int(previous_head["publication_sequence"]) + 1
    if sequence >= 2**64:
        raise ValueError("INVALID_OBSERVATION_ORDER")
    manifest = dict(profile=profile, source_id=registration["source"]["source_id"],
                    producer_id=registration["producer_id"], generation_id=registration["generation_id"],
                    publication_sequence=str(sequence), previous_manifest_digest=None if previous_head is None else previous_head["manifest_digest"],
                    segments=[dict(locator=locator, immutable_version=uuid.uuid4().hex,
                                   byte_count=str(len(raw)), frame_count=str(count),
                                   source_digest="sha256:" + hashlib.sha256(raw).hexdigest())], seal=seal)
    manifest_raw = _canonical(manifest).encode()
    if len(manifest_raw) > maximum_bytes:
        raise ValueError("RESOURCE_LIMIT")
    manifest_digest = "sha256:" + hashlib.sha256(manifest_raw).hexdigest()
    head = dict(registration_id=registration_id, producer_id=registration["producer_id"],
                generation_id=registration["generation_id"], publication_sequence=str(sequence),
                manifest_digest=manifest_digest)
    head_raw = _canonical(head).encode()
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    lock = "." + head_name + ".owner"
    locked = False
    try:
        owner = os.open(lock, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
        os.close(owner)
        locked = True
        try:
            current_fd = os.open(head_name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
        except FileNotFoundError:
            current = None
        else:
            with os.fdopen(current_fd, "rb") as stream:
                current = stream.read(maximum_bytes + 1)
        expected = None if previous_head is None else _canonical(previous_head).encode()
        if current != expected:
            raise ValueError("OBSERVATION_HEAD_CONFLICT")
        if previous_head is not None:
            if (previous_head["registration_id"] != registration_id
                    or previous_head["producer_id"] != registration["producer_id"]
                    or previous_head["generation_id"] != registration["generation_id"]):
                raise ValueError("OBSERVATION_REGISTRATION_MISMATCH")
            old_fd = os.open(previous_head["manifest_digest"][7:] + ".manifest.json", os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
            with os.fdopen(old_fd, "rb") as stream:
                old_raw = stream.read(maximum_bytes + 1)
            if "sha256:" + hashlib.sha256(old_raw).hexdigest() != previous_head["manifest_digest"]:
                raise ValueError("OBSERVATION_SOURCE_CORRUPT")
            if json.loads(old_raw)["seal"]:
                raise ValueError("OBSERVATION_GENERATION_CLOSED")
        _publish(fd, locator, raw)
        _publish(fd, manifest_digest[7:] + ".manifest.json", manifest_raw)
        temporary_head = ".rf-head-" + uuid.uuid4().hex
        _publish(fd, temporary_head, head_raw)
        os.replace(temporary_head, head_name, src_dir_fd=fd, dst_dir_fd=fd)
        os.fsync(fd)
    finally:
        if locked:
            os.unlink(lock, dir_fd=fd)
            os.fsync(fd)
        os.close(fd)
    return head
