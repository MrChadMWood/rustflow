"""Ordinary prepared SDK/client calls; no RustFlow integration declarations."""

from flow_sdk import task


@task
def http_rows(endpoint, credential):
    import json
    import urllib.request

    request = urllib.request.Request(
        endpoint, headers={"Authorization": "Bearer " + credential.reveal_text()}
    )
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with client.open(request, timeout=1) as response:
        return int(json.load(response)["rows"])


@task
def sql_total(database_uri, statement):
    import sqlite3

    with sqlite3.connect(database_uri, uri=True, timeout=1) as connection:
        row = connection.execute(statement).fetchone()
    if row is None:
        raise ValueError("query did not return a row")
    return int(row[0])
