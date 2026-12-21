from contextlib import closing
from io import StringIO

from flow_sdk.local import resource, task


@resource
def buffer():
    return closing(StringIO("one\ntwo\n"))


@task(resources={"stream": "buffer"})
def count_rows(stream):
    return len(stream.readlines())
