from flow_sdk import DAG, Output, task


@task(outputs={"left": Output(codec="json"), "right": Output(codec="json")})
def producer():
    raise AssertionError("construction must not run the producer")


@task
def consumer(payload):
    raise AssertionError("construction must not run the consumer")


# The checked SDK compile witnesses the exact graph and callables. Only the
# separately reviewed Definition may change the selected port's codec.
with DAG("reviewed_mixed") as workflow:
    consumer(payload=producer()["right"])
