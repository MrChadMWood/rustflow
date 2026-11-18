"""Independent Python Gregorian reference, never a product timezone resolver."""
from datetime import datetime, timezone
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    vectors = []
    for year in (1, 4, 100, 400, 1600, 1700, 1800, 1900, 1969, 1970, 2000, 2023, 2024, 2100, 2400):
        for month in range(1, 13):
            at = datetime(year, month, 1, tzinfo=timezone.utc)
            index = (year - 1) * 12 + month - 1
            end_year, end_month = divmod(index + 1, 12)
            end = datetime(end_year + 1, end_month + 1, 1, tzinfo=timezone.utc)
            for preceding in (0, 1, 2, 14):
                if index < preceding:
                    continue
                start_year, start_month = divmod(index - preceding, 12)
                start = datetime(start_year + 1, start_month + 1, 1, tzinfo=timezone.utc)
                for anchor in (int(at.timestamp()), int(at.timestamp()) + 15 * 86400, int(end.timestamp()) - 1):
                    vectors.append(dict(anchor=anchor, preceding=preceding,
                                        start=int(start.timestamp()), end=int(end.timestamp())))
    destination = ROOT / "tests/fixtures/calendar/monthly/gregorian-vectors.json"
    with destination.open("x") as stream:
        json.dump(dict(oracle="Python datetime proleptic Gregorian UTC date arithmetic; no native civil helper or timezone database", vectors=vectors), stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
