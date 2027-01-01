import json
import time
from pathlib import Path

from rflow.local import Throttled, limit, task


# The vendor's API. Replace this stand-in with your client: it logs the
# time of each call, and answers "429 Too Many Requests" to the first
# call of /refunds while a file named busy exists.
def call_vendor(path):
    with open("calls.log", "a", encoding="utf-8") as log:
        log.write(f"{time.time():.3f} {path}\n")
    if path == "/refunds" and Path("busy").exists():
        Path("busy").unlink()
        return 429, {"Retry-After": "1"}, None
    return 200, {}, json.dumps({"path": path, "orders": [1250, 830]})


@task
def fetch():
    pages = []
    for page in range(3):
        limit("vendor-api")  # wait for the next call the rate allows
        status, headers, body = call_vendor(f"/orders?page={page}")
        pages.append(json.loads(body))
    return sum(len(p["orders"]) for p in pages)


@task(inputs={"count": "fetch"})
def refunds(count):
    status, headers, body = call_vendor("/refunds")
    if status == 429:
        raise Throttled("the vendor answered 429", retry_after=headers.get("Retry-After"))
    return json.loads(body)["orders"]
