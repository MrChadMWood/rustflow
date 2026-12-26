"""Local bounded-invocation conformance operation; no credential or external job."""


def summarize(request, credential):
    if credential is not None or set(request) != {
        "driver_id",
        "operation",
        "account_scope",
        "resource_scope",
        "subject_id",
        "text",
    }:
        raise ValueError("TEXT_SUMMARY_FAILED")
    text = request["text"]
    if type(text) is not str or len(text.encode("utf-8")) > 4096:
        raise ValueError("TEXT_SUMMARY_FAILED")
    rows = len(text.splitlines())
    return {
        "metrics": {"subject_id": request["subject_id"], "values": {"rows": str(rows)}}
    }
