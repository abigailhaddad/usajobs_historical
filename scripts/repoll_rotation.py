#!/usr/bin/env python3
"""
Which years the repoll does next: the group that has waited longest.

The year used to come from the day of the year at the moment the run started.
GitHub starts scheduled runs hours late, and a run that slipped past midnight
UTC took the next day's group, so one was skipped for another 12 days (2025 on
2026-11-30, 2020 on 2026-12-07). Now each run records the years it did in R2,
and the next one picks from that record.

A run that did not finish cleanly puts its group first in line once. If the
retry fails too, the group waits its turn, so one bad date cannot hold up the
other years.

    python scripts/repoll_rotation.py pick              # prints e.g. "2020"
    python scripts/repoll_rotation.py record --ok --years 2020
    python scripts/repoll_rotation.py record --failed --years 2020
"""

import argparse
import json
import os
from datetime import datetime, timezone

BUCKET = "usajobs-data"
STATE_KEY = "state/repoll_rotation.json"

# Last run of each year before the record existed, read from the workflow logs.
# Used only for a year the record does not have yet.
SEED = {
    2013: "2026-12-02", 2014: "2026-12-02", 2015: "2026-12-02",
    2016: "2026-12-03", 2017: "2026-12-04", 2018: "2026-12-05",
    2019: "2026-12-06", 2020: "2026-12-08", 2021: "2026-12-08",
    2022: "2026-11-27", 2023: "2026-11-28", 2024: "2026-11-29",
    2025: "2026-11-18", 2026: "2026-12-01",
}


def groups(current_year):
    # 2013-2015 hold very few open dates, so they share one turn.
    return [[2013, 2014, 2015]] + [[y] for y in range(2016, current_year + 1)]


def _entry(state, year):
    # A year with no record and no seed (each new January) sorts first.
    return state.get(str(year)) or {"last_run": SEED.get(year, ""), "retry": False}


def pick(state, current_year):
    def waiting(group):
        entries = [_entry(state, y) for y in group]
        retry = any(e["retry"] for e in entries)
        return (not retry, min(e["last_run"] for e in entries), group[0])
    return min(groups(current_year), key=waiting)


def record(state, years, ok, now):
    new = dict(state)
    for y in years:
        retry = not ok and not _entry(state, y)["retry"]
        new[str(y)] = {"last_run": now, "retry": retry}
    return new


def _client():
    import boto3
    return boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT_URL"],
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    )


def read_state(client):
    # Only a missing file means "no record yet"; any other error must stop the
    # run rather than overwrite the record with an empty one.
    try:
        body = client.get_object(Bucket=BUCKET, Key=STATE_KEY)["Body"].read()
    except client.exceptions.NoSuchKey:
        return {}
    return json.loads(body)


def main():
    parser = argparse.ArgumentParser(description="Pick or record the repoll rotation")
    parser.add_argument("action", choices=["pick", "record"])
    parser.add_argument("--years", nargs="+", type=int)
    outcome = parser.add_mutually_exclusive_group()
    outcome.add_argument("--ok", action="store_true")
    outcome.add_argument("--failed", action="store_true")
    args = parser.parse_args()

    client = _client()
    state = read_state(client)
    now = datetime.now(timezone.utc)
    if args.action == "pick":
        print(" ".join(map(str, pick(state, now.year))))
        return
    if not args.years or not (args.ok or args.failed):
        parser.error("record needs --years and --ok or --failed")
    state = record(state, args.years, args.ok, now.isoformat(timespec="seconds"))
    client.put_object(Bucket=BUCKET, Key=STATE_KEY,
                      Body=json.dumps(state, indent=1, sort_keys=True).encode(),
                      ContentType="application/json")
    print(f"Recorded {args.years} as {'ok' if args.ok else 'failed'}")


if __name__ == "__main__":
    main()
