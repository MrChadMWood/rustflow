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
