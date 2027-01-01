import time
from pathlib import Path

from rflow.local import Recovery, recovery, run_context, task

LEDGER = Path("ledger.txt")


@task
def total():
    return 20.0


@task(inputs={"amount": "total"})
def post_invoice(amount):
    run = run_context().run
    Path("started").write_text(run)
    time.sleep(5)  # the ledger is slow to answer
    with LEDGER.open("a") as ledger:
        ledger.write(f"{run} {amount}\n")
    return run


@recovery(flow="orders", task="post_invoice", reason="prior_dispatch_unresolved")
def unlock(hold):
    posted = LEDGER.exists() and any(
        line.split()[0] == hold.run for line in LEDGER.read_text().splitlines())
    if posted:
        return Recovery.no_action("the ledger has this invoice; an operator decides")
    return Recovery.established_non_start("the ledger has no invoice for this run",
                                          evidence=f"{LEDGER} has no line for {hold.run}")
