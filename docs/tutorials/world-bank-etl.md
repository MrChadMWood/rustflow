# Download World Bank data and write a CSV

Build a small extract–transform–load workflow: fetch four annual US population
estimates from the [World Bank Indicators API](https://data.worldbank.org/indicator/SP.POP.TOTL?locations=US),
keep only the year and population, then write a CSV. The API is public and
requires no key. The extract needs internet access; the other two tasks run
locally.

Use the [preview installation steps](first-workflow.md#install-the-preview),
then work in a fresh directory with that virtual environment active. This
example uses only the Python standard library and RustFlow.

## Write three Python tasks

Save this as `population.py`:

```python
from csv import writer
from json import load
from pathlib import Path
from urllib.request import urlopen

from flow_sdk.local import task


@task(output_codec="json")
def extract():
    url = (
        "https://api.worldbank.org/v2/country/USA/indicator/SP.POP.TOTL"
        "?date=2020:2023&format=json&per_page=4"
    )
    with urlopen(url, timeout=10) as response:
        _, records = load(response)
    return records


@task(inputs={"records": "extract"}, output_codec="json")
def transform(records):
    rows = [
        {"year": int(record["date"]), "population": record["value"]}
        for record in records
        if record["value"] is not None
    ]
    return sorted(rows, key=lambda row: row["year"])


@task(inputs={"rows": "transform"})
def load_csv(rows):
    temporary = Path("population.csv.tmp")
    with temporary.open("w", newline="", encoding="utf-8") as output:
        csv = writer(output)
        csv.writerow(["year", "population"])
        csv.writerows((row["year"], row["population"]) for row in rows)
    temporary.replace("population.csv")
    return len(rows)
```

RustFlow stores each JSON result and passes it to the downstream function. The
last task writes a CSV in the working directory and returns the number of rows.

## Run the workflow

```sh
mkdir -m 700 artifacts
flow run population.py --db population.sqlite --artifact-root "$PWD/artifacts"
cat population.csv
```

Expect a header of `year,population` and one row per available year, ordered from
2020 to 2023. The World Bank can revise its estimates, so the population values
aren't fixed here. The run report shows the number of rows under `load_csv`.
If the API is unavailable, check `flow inspect --db population.sqlite` to see
where the workflow stopped.

## Try a stop after the network request

Use a fresh database and artifact directory for this second run:

```sh
mkdir -m 700 paused-artifacts
flow run population.py --db paused.sqlite --artifact-root "$PWD/paused-artifacts" --max-attempts 1
```

The command deliberately exits `1` with `extract` accepted and the other tasks
pending. Inspect that state, then resume:

```sh
flow inspect --db paused.sqlite
flow resume population.py --db paused.sqlite --artifact-root "$PWD/paused-artifacts"
```

Resume uses the saved API response; it doesn't call the World Bank again. This
run writes the same `population.csv` filename, replacing the previous report.
Keep the source file and the matching database and artifact directory for an
exact resume.
