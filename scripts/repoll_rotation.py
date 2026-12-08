#!/usr/bin/env python3
"""
Which years the repoll does next, and when a bad run is worth an issue.

The year used to come from the day of the year at the moment the run started.
GitHub starts scheduled runs hours late, and a run that slipped past midnight
UTC took the next day's group, so one was skipped for another 12 days (2025 on
2026-11-30, 2020 on 2026-12-07). Now each run records the years it did in R2,
and the next one picks from that record.

Recent years change far more than old ones (5,666 listings changed in 2026 in
one run, 0-14 for 2013-2023), so each group has its own interval and the run
takes whichever is furthest through its interval.

A run that did not finish cleanly puts its group first in line once. If the
retry fails too, the group waits its turn, so one bad date cannot hold up the
other years.

An issue is raised only when the same thing goes wrong on two runs of a group
in a row: a date that fails both times, or a run cut short both times.

    python scripts/repoll_rotation.py pick              # prints e.g. "2020"
    python scripts/repoll_rotation.py record --synced success --years 2020
"""

import argparse
import json
import os
import re
from datetime import date, datetime, timezone

BUCKET = "usajobs-data"
STATE_KEY = "state/repoll_rotation.json"

# Days between repolls, by how many years back: this year, last year, the one
# before. Everything older gets OLDEST_INTERVAL. Together these ask for under
# one run a day.
INTERVAL_DAYS = {0: 3, 1: 7, 2: 14}
OLDEST_INTERVAL = 30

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


def pick(state, today):
    def priority(group):
        entries = [_entry(state, y) for y in group]
        retry = any(e["retry"] for e in entries)
        last = min(e["last_run"] for e in entries)
        interval = INTERVAL_DAYS.get(today.year - group[-1], OLDEST_INTERVAL)
        overdue = ((today - date.fromisoformat(last[:10])).days / interval
                   if last else float("inf"))
        return (retry, overdue, today.year - group[0])
    return max(groups(today.year), key=priority)


def record(state, years, ok, now, failed_dates=(), incomplete=False):
    new = dict(state)
    for y in years:
        retry = not ok and not _entry(state, y)["retry"]
        new[str(y)] = {
            "last_run": now, "retry": retry, "incomplete": incomplete,
            "failed_dates": [d for d in failed_dates if d.startswith(str(y))],
        }
    return new


def repeated_problems(state, years, failed_dates, incomplete):
    """What went wrong both last time and this time. `state` is from before
    this run was recorded."""
    before = [_entry(state, y) for y in years]
    seen = {d for e in before for d in e.get("failed_dates", [])}
    lines = [f"{d} could not be fetched on two runs in a row."
             for d in sorted(failed_dates) if d in seen]
    if incomplete and any(e.get("incomplete") for e in before):
        lines.append("Two runs in a row hit the time budget before finishing.")
    return lines


def read_markers(log_dir):
    """(dates that could not be fetched, ran out of time, all clean)"""
    def path(name):
        return os.path.join(log_dir, name)
    failed = []
    if os.path.exists(path("REPOLL_DATE_ERRORS.txt")):
        with open(path("REPOLL_DATE_ERRORS.txt")) as f:
            failed = re.findall(r"^(\d{4}-\d{2}-\d{2}):", f.read(), re.M)
    incomplete = os.path.exists(path("REPOLL_INCOMPLETE.txt"))
    short = os.path.exists(path("PAGINATION_UNDER_COLLECTION.txt"))
    return failed, incomplete, not (failed or incomplete or short)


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
    parser.add_argument("--synced", help="outcome of the R2 sync step")
    parser.add_argument("--log-dir", default="logs")
    args = parser.parse_args()

    client = _client()
    state = read_state(client)
    now = datetime.now(timezone.utc)
    if args.action == "pick":
        print(" ".join(map(str, pick(state, now.date()))))
        return
    if not args.years or not args.synced:
        parser.error("record needs --years and --synced")

    failed, incomplete, clean = read_markers(args.log_dir)
    ok = clean and args.synced == "success"
    problems = repeated_problems(state, args.years, failed, incomplete)
    state = record(state, args.years, ok, now.isoformat(timespec="seconds"),
                   failed, incomplete)
    client.put_object(Bucket=BUCKET, Key=STATE_KEY,
                      Body=json.dumps(state, indent=1, sort_keys=True).encode(),
                      ContentType="application/json")
    print(f"Recorded {args.years} as {'ok' if ok else 'failed'}: "
          f"{len(failed)} failed date(s), incomplete={incomplete}")

    # For the workflow step that opens, adds to or closes the issue.
    os.makedirs(args.log_dir, exist_ok=True)
    with open(os.path.join(args.log_dir, "REPOLL_ALERT.json"), "w") as f:
        json.dump({"title": "Repoll problem: " + " ".join(map(str, args.years)),
                   "problems": problems, "ok": ok}, f)


if __name__ == "__main__":
    main()
