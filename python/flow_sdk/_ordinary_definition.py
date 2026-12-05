"""Source-side projection probe; not an installed Definition submission API."""

import json
from hashlib import sha256
from types import CodeType, FunctionType

from . import authoring, local
from ._local_object import descriptor
from .local_config import _lower

_MODULE = "ordinary_config"
_FOOTER = "# RustFlow ordinary config Definition v1: "
_DOMAIN = b"rustflow/local/ordinary-config-definition/v1\0"


def _digest(data):
    return f"sha256:{sha256(data).hexdigest()}"


def _candidate(source, snapshot):
    if type(source) is not str or len(source) > local._SOURCE_LIMIT or _FOOTER in source:
        raise ValueError("expected original ordinary config implementation source")
    lowered = _lower(snapshot, source)
    code, tasks = local._plan(lowered, allow_assets=False)
    json_v1 = descriptor("json")
    if tasks != {
        "configuration": {"inputs": {}, "output_codec": json_v1},
        "consume": {"inputs": {"config": "configuration"}, "output_codec": json_v1},
    }:
        raise ValueError("expected only configuration.result → consume.config, both default JSON v1")
    return lowered, code, tasks


def _context(lowered):
    return {
        "module_name": _MODULE,
        "implementation_identity": _digest(lowered.encode("utf-8")),
        # Proposal labels, not assertions about an actual worker or policy.
        "environment_id": "environment:ordinary-config-proposal",
        "policy_id": "policy:ordinary-config-proposal",
        "resources": {},
    }


def _canonical(definition):
    return json.dumps(
        definition, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False,
    ).encode("ascii")


def _prepare(source, snapshot, proposal_json):
    """Check the entire passive proposal and return canonical Definition and worker source bytes.

    No import/evaluation of the implementation and no recovery or store access.
    The ordinary run must use the returned source as-is, without another config
    lowering. Preserve these bytes for exact resume, not the factory invocation.
    """
    lowered, code, tasks = _candidate(source, snapshot)
    context = _context(lowered)
    # Use the same DAG emitter for the reference; don't maintain a copy of its
    # schema or evaluate module imports, declarations or task bodies.
    functions = {
        body.co_name: FunctionType(body, {"__name__": _MODULE})
        for body in code.co_consts
        if isinstance(body, CodeType) and body.co_name in tasks
    }
    with authoring.DAG(_MODULE, parameters={"snapshot_identity": snapshot.identity}) as graph:
        configuration = authoring.task(functions["configuration"])()
        authoring.task(functions["consume"])(config=configuration)
    canonical = _canonical(graph.definition(context))

    if type(proposal_json) is not bytes or len(proposal_json) > local._WIRE_LIMIT:
        raise ValueError("expected a bounded JSON Definition proposal")
    try:
        matches = _canonical(local._decode(proposal_json)) == canonical
    except (ValueError, RecursionError):
        matches = False
    if not matches:
        raise ValueError("Definition does not match the ordinary config plan")

    # Native retains the ordinary plan revision, which covers this marker as
    # part of the exact worker source. This is not a native Definition record.
    worker_source = f"{lowered}\n{_FOOTER}{_digest(_DOMAIN + canonical)}\n"
    _, worker_tasks = local._plan(worker_source, allow_assets=False)
    if worker_tasks != tasks:
        raise ValueError("Definition provenance changed the ordinary plan declarations")
    local._encode({
        "version": 1, "source": worker_source,
        "tasks": local._task_entries(tasks), "artifacts": True,
    })
    return canonical, worker_source.encode("utf-8")
