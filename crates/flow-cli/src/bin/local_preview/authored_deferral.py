from pathlib import Path
from flow_sdk.local import RetryTask, task
from flow_sdk._local_deferral import defer


@task(
    deferral="checkpoint_v1",
    deadline_at_ms=PINNED_CUTOFF,
    retry={"delay_ms": 1200, "max_retries": 1, "backoff": "exponential"},
)
def poll(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=2000, checkpoint=b'{"cursor":7,"poll":"pending"}')
    if checkpoint != b'{"cursor":7,"poll":"pending"}':
        raise RuntimeError("checkpoint changed")
    # Read-only test stimulus, flipped by the driver after observing retry.
    if not Path(RETRY_GATE).exists():
        raise RetryTask()
    return 42


@task(inputs={"answer": "poll"})
def dependent(answer):
    return answer + 1


@task
def independent():
    return False
