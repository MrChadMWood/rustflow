"""Independent libc rule oracle; retain pinned-zoneinfo disagreements as evidence."""

import io
import json
import os
from pathlib import Path
import platform
import struct
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
DESTINATION = ROOT / "tests/fixtures/partitions/posix-calendar-libc-v2.json"


def tzif(rule):
    header = b"TZif3" + bytes(15) + struct.pack(">6I", 0, 0, 0, 0, 1, 4)
    block = struct.pack(">iBB", 0, 0, 0) + b"UTC\0"
    return header + block + header + block + b"\n" + rule.encode("ascii") + b"\n"


def intervals(offset, start, end):
    # These fixed rules have at least months between transitions. Bracket each
    # change with six-hour probes, then independently locate the exact second.
    intervals = []
    cursor, current = start, offset(start)
    probe = start
    while probe < end:
        next_probe = min(probe + 21600, end)
        selected = offset(next_probe - 1)
        if selected != current:
            low, high = probe, next_probe - 1
            while low < high:
                mid = low + (high - low) // 2
                if offset(mid) == current:
                    low = mid + 1
                else:
                    high = mid
            intervals.append(
                dict(start_utc=cursor, end_utc=low, offset_seconds=current)
            )
            cursor, current = low, selected
        probe = next_probe
    intervals.append(dict(start_utc=cursor, end_utc=end, offset_seconds=current))
    return intervals


def case(rule, first, last):
    raw = tzif(rule)
    zone = ZoneInfo.from_file(io.BytesIO(raw))
    start = int(datetime(first, 1, 1, tzinfo=timezone.utc).timestamp())
    end = int(datetime(last, 1, 1, tzinfo=timezone.utc).timestamp())
    original = {key: os.environ.get(key) for key in ("TZ", "TZDIR")}
    try:
        # Only this verification process uses libc's TZ API. Fixed supplied POSIX
        # strings all specify DST dates; no system zone database/default rules.
        os.environ["TZ"] = rule
        os.environ["TZDIR"] = "/nonexistent"
        time.tzset()
        expected = intervals(lambda at: time.localtime(at).tm_gmtoff, start, end)
    finally:
        for key, value in original.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        time.tzset()
    python = intervals(
        lambda at: int(
            datetime.fromtimestamp(at, timezone.utc)
            .astimezone(zone)
            .utcoffset()
            .total_seconds()
        ),
        start,
        end,
    )
    return dict(
        rule=rule,
        tzif_hex=raw.hex(),
        start_utc=start,
        end_utc=end,
        intervals=expected,
        zoneinfo_agrees=python == expected,
        zoneinfo_intervals=python,
    )


def main():
    rules = [
        "UTC0",
        "<+03>-3",
        "EST5EDT,M3.2.0,M11.1.0",
        "AEST-10AEDT-11,M10.1.0/2,M4.1.0/3",
        "IST-1GMT0,M10.5.0,M3.5.0/1",
        "XST-10:30XDT-11,M10.1.0,M4.1.0/2",
        "AAA0BBB-1,J60/0,J300/0",
        "AAA0BBB-1,J59/0,J300/0",
        "AAA0BBB-1,59/0,300/0",
        "AAA0BBB-1,M3.5.0/-2,M10.5.0/26",
    ]
    payload = dict(
        scope="PORTABLE_RULE_ORACLE_NOT_NATIVE_ACTIVATION",
        oracle="libc tzset/localtime with supplied POSIX rule, no ambient timezone database; Python ZoneInfo.from_file comparison retained including disagreements",
        libc=platform.libc_ver(),
        day_number_specification="https://man7.org/linux/man-pages/man3/tzset.3.html: Jn is one-based excluding leap day; n is zero-based including leap day",
        cases=[case(rule, 1999, 2005) for rule in rules],
    )
    DESTINATION.parent.mkdir(parents=True, exist_ok=True)
    with DESTINATION.open("x") as stream:
        json.dump(payload, stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
