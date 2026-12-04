from flow_sdk import DAG, Output, task


@task(outputs={"left": Output(codec="json"), "right": Output(codec="json")})
def producer():
    raise AssertionError("construction must not run the producer")


@task
def consumer(payload):
    raise AssertionError("construction must not run the consumer")


# The compiler witnesses these callables and declarations, not the YAML graph.
with DAG("python_witness") as workflow:
    consumer(payload=producer()["left"])
