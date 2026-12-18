"""One interior task raises; its dependent cannot run, but a peer can."""

import sys
from pathlib import Path

from flow_sdk.local import task


@task
def upstream():
    return 7


@task(inputs={"number": "upstream"})
def fails(number):
    with Path("effects.txt").open("a", encoding="utf-8") as effects:
        effects.write(f"fails:{number}\n")
    # Assemble these at runtime so persisting source alone cannot trip the leak check.
    print("".join(("G1_SENTINEL_STDOUT_", "4B5B14")), flush=True)
    print("".join(("G1_SENTINEL_STDERR_", "08CDC7")), file=sys.stderr, flush=True)
    # A plain part kept only in the redacted failure message, plus a password
    # value and a 40-character key that must only be retained as [REDACTED].
    # The class is named after the key too, so its name must not be retained.
    key = "G1KEY" + "7c4e9a2f1b8d6e3a5c0f9b2d4e7a1c8f3b6"
    raise type(key, (RuntimeError,), {})(" ".join((
        "G1_FAILURE_" + "MESSAGE_81C2E9",
        "password=" + "G1_SENTINEL_EXCEPTION_" + "81C2E9",
        "key",
        key,
    )))


@task(inputs={"number": "fails"})
def blocked(number):
    Path("blocked.effect").touch()
    return number


@task
def independent():
    with Path("effects.txt").open("a", encoding="utf-8") as effects:
        effects.write("independent\n")
    return -9
