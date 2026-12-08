#!/usr/bin/env python3
"""
Re-poll positionOpeningStatus for historical jobs that don't have a final status.

Since 2026-11-01 it also refreshes the listing's dates (open, close, expire).
It used to write the status alone, so an extended or re-opened posting carried
the new listing's status beside the old listing's dates -- 835811200 said it
closed 2026-06-30 while the API said 2026-10-30. A changed open date means a
re-open; the earlier listing goes into priorListings (see listings.py), and a
posting re-opened into another year is retired from the old year's file at the
end of the run.

Queries the USAJobs Historical API by date range for all jobs currently marked as
'Accepting applications', 'Applications under review', or NULL status, then updates
statuses and inserts any new jobs not already in the parquet files.

Features:
  - Starts with most recent non-final dates first
  - Writes updates to parquet every 10 dates (incremental saves)
  - Parallel API fetching with ThreadPoolExecutor
  - Inserts newly discovered jobs (upsert behavior)
  - Skips recent dates already covered by daily collection
  - Flushed stdout for real-time progress visibility

Usage:
    caffeinate python scripts/repoll_status.py
    caffeinate python scripts/repoll_status.py --years 2024 2025 2026
    caffeinate python scripts/repoll_status.py --workers 4
    caffeinate python scripts/repoll_status.py --skip-recent-days 14
"""

import argparse
import calendar
import json
import time
import os
import sys
import requests
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set

from cap_alert import check_cap
from parquet_utils import write_parquet_atomic
from listings import (PRIOR_COL, carry_listing, collapse_across_years,
                      write_moves_csv)

DATA_DIR = os.path.join(os.path.dirname(__file__), '..', 'data')

FINAL_STATUSES = {'Candidate selected', 'Job canceled', 'Job closed'}

SAVE_EVERY = 10  # Write to parquet every N dates


def log(msg):
    """Print with flush so output is visible even when piped."""
    print(msg, flush=True)


# Seconds added per attempt when waiting out a 503 (15, 30, 45, 60 across five
# attempts). The API's gateway gives up at ~30s and answers with a 503 apology
# page, and it did the same to a whole batch of 15 concurrent requests at once
# (#765: 2026-05-23..06-06 all failed together; fetched one at a time, 14 of
# those 15 dates worked minutes later). Waiting 5-20s between tries was too
# short for it to recover.
RETRY_503_STEP = 15


def get_page(params: Optional[Dict] = None, next_url: Optional[str] = None, retries: int = 5) -> Dict:
    base_url = "https://data.usajobs.gov"
    for attempt in range(retries):
        try:
            if next_url:
                resp = requests.get(next_url, timeout=120)
            else:
                resp = requests.get(f"{base_url}/api/historicjoa", params=params, timeout=120)

            if resp.status_code == 503:
                if attempt < retries - 1:
                    time.sleep((attempt + 1) * RETRY_503_STEP)
                    continue
                # The last 503 used to `continue` too, falling out of the loop
                # and returning None. The caller's data.get(...) then died with
                # "'NoneType' object has no attribute 'get'", which the worker
                # swallowed into a per-date error string — so a sustained API
                # outage read as a mystery AttributeError. Say what happened.
                raise requests.HTTPError(
                    f"503 Service Unavailable after {retries} attempts", response=resp)

            resp.raise_for_status()

            # The end of the results arrives either as the text "204 No
            # Content" or as a real HTTP 204 with an empty body. A date with
            # exactly 500 postings gets the second: a full first page still
            # carries a `next` link and the follow-up is empty.
            if resp.status_code == 204 or resp.text.strip() in ("", "204 No Content"):
                return {"data": []}

            return resp.json()

        except requests.RequestException as e:
            if attempt < retries - 1:
                wait = (attempt + 1) * 5
                time.sleep(wait)
            else:
                raise

    # Unreachable — every exit path above either returns or raises. Here so a
    # future edit to the loop can never resurrect the silent `return None`.
    raise requests.HTTPError(f"exhausted {retries} attempts with no response")


# How long to wait before re-fetching a date that came up short. The one known
# case cleared on its own: see fetch_all_for_date.
SHORT_RETRY_WAIT = 30


def fetch_all_for_date(date_str: str) -> List[Dict]:
    """Fetch all jobs from the Historical API for a single date.

    A date that comes up short of the API's own totalCount is fetched once more
    before anything is alerted. 2026-11-01 (#705): the API answered 2026-01-01
    with totalCount 612, 500 rows and no `next` link; the same query minutes
    later returned all 97 rows the date really has, and every stored status
    already matched. One bad response, and it opened an issue. A second short
    fetch still alerts, so a real pagination break is caught on the same run.
    """
    all_jobs, expected_total, page_num = _fetch_date_once(date_str)
    if expected_total is not None and len(all_jobs) < expected_total:
        log(f"  repoll date {date_str}: API reported {expected_total}, got "
            f"{len(all_jobs)} in {page_num} page(s); fetching it again")
        time.sleep(SHORT_RETRY_WAIT)
        all_jobs, expected_total, page_num = _fetch_date_once(date_str)

    under_collected = expected_total is not None and len(all_jobs) < expected_total
    if under_collected:
        msg = (f"🚨 PAGINATION UNDER-COLLECTION: repoll date {date_str} — API reported "
               f"{expected_total} total jobs but only collected {len(all_jobs)} after "
               f"{page_num} page(s), twice. Statuses for the rows we never saw are stale.")
        log(msg)
        log_dir = os.path.join(os.path.dirname(__file__), '..', 'logs')
        os.makedirs(log_dir, exist_ok=True)
        with open(os.path.join(log_dir, 'PAGINATION_UNDER_COLLECTION.txt'), 'a') as f:
            f.write(f"repoll date {date_str}: expected {expected_total}, "
                    f"got {len(all_jobs)} ({page_num} pages), on two fetches\n")

    # Cap tripwire: a single date returning exactly 500 (page size) or 10,000
    # may mean pagination silently stopped instead of reaching the true end.
    # Skipped when the count already came up short — the tripwire is for
    # truncation that is otherwise *silent*, and firing both just opens two
    # issues about one event (see #531/#532 on the daily collection).
    # Also skipped when the API's own total says this is all there is: a date
    # with exactly 500 postings is a coincidence then, not a cut-off.
    if not under_collected and expected_total != len(all_jobs):
        check_cap(len(all_jobs), f"repoll date {date_str}")

    return all_jobs


def _fetch_date_once(date_str: str):
    """One pass over a date's pages: (jobs, the API's totalCount, pages read)."""
    params = {"StartPositionOpenDate": date_str, "EndPositionOpenDate": date_str}
    all_jobs = []
    next_url = None
    page_num = 1
    expected_total = None

    while True:
        data = get_page(params=params, next_url=next_url)
        jobs = data.get("data", [])
        all_jobs.extend(jobs)

        # The API tells us up front how many rows this date has. Reading it is
        # the difference between catching under-collection and guessing at it
        # from a suspicious round number.
        if page_num == 1:
            expected_total = data.get("paging", {}).get("metadata", {}).get("totalCount")

        next_path = data.get("paging", {}).get("next")
        if next_path and next_path.strip():
            if next_path.startswith("http"):
                next_url = next_path
            else:
                next_url = f"https://data.usajobs.gov{next_path}"
            params = None
            page_num += 1
        else:
            break

    return all_jobs, expected_total, page_num


# How far behind the API a date may sit before the coverage check calls it a
# gap worth re-collecting.
#
# Being a few rows behind is the normal resting state, not a fault: the historic
# API keeps attaching late announcements to a date for months afterwards. On
# 2025-11-14 we hold 647 against 651; on 2026-08-07 the API grew by 8 overnight.
# Treating those as gaps means re-collecting almost every date in a year on every
# rotation, forever, for a handful of rows — and the next trickle puts them right
# back on the list. Nothing converges.
#
# Real truncation does not look like that. 2025-11-17 held 4 rows against 659.
MIN_GAP_ROWS = 10
MIN_GAP_FRACTION = 0.02


def _material_gap(held: int, total: Optional[int]) -> bool:
    """True when a shortfall is bigger than the API's normal late-arrival drift."""
    if total is None:
        return False
    short = total - held
    return short >= MIN_GAP_ROWS and short >= MIN_GAP_FRACTION * total


def api_total(start_date: str, end_date: str) -> Optional[int]:
    """The API's own row count for a date range, or None if it wouldn't answer.

    Only the first page's metadata is needed, so this is one request however
    many rows the range holds.
    """
    try:
        data = get_page(params={"StartPositionOpenDate": start_date,
                                "EndPositionOpenDate": end_date})
        return data.get("paging", {}).get("metadata", {}).get("totalCount")
    except Exception as e:
        log(f"  ⚠️  coverage check: {start_date}..{end_date} unavailable ({e})")
        return None


def get_coverage_gap_dates(parquet_path: str, year: int, cutoff_date: str,
                           workers: int = 6) -> List[str]:
    """Dates where the API holds more rows than we do.

    The other two selectors both miss truncated dates. get_gap_dates only
    catches a date with NO rows, and the status sweep only revisits a date
    still holding a non-final job. 2025-11-17 held 4 rows against the API's
    659, all of them final — so it matched neither and sat there for nine
    months. Nothing in the pipeline was capable of noticing it.

    Comparing row counts to their neighbours cannot work either: federal
    holidays produce exactly the same shape. Christmas 2025 holds 2 rows and
    the API agrees it should. The API's totalCount is the only ground truth.

    Month totals first — 12 requests to clear a year — drilling into a month
    only when it is materially short. Dates where we hold MORE are ignored: the
    archive deliberately keeps announcements the API has since retired.

    "Materially" matters, see MIN_GAP_ROWS. Only shortfalls beyond the API's
    normal late-arrival drift count, so a date we have already re-collected
    does not come straight back onto the list because two more announcements
    turned up. The cost is that a small truncation inside a busy month can
    hide under the threshold — a 300-row hole in a 30,000-row month is 1%.
    Recent truncation is covered anyway: the daily collection re-fetches 14
    days, and fetch_all_for_date now alerts on under-collection at the moment
    it happens. This check is the backstop for old, large holes.
    """
    df = pd.read_parquet(parquet_path, columns=['positionOpenDate'])
    dates = df['positionOpenDate'].dropna().apply(lambda x: str(x)[:10])
    by_date = dates.value_counts().to_dict()
    by_month = dates.str[:7].value_counts().to_dict()

    months = []
    for m in range(1, 13):
        start = f"{year}-{m:02d}-01"
        if start > cutoff_date:
            break
        last = calendar.monthrange(year, m)[1]
        months.append((f"{year}-{m:02d}", start, min(f"{year}-{m:02d}-{last}", cutoff_date)))

    if not months:
        return []

    with ThreadPoolExecutor(max_workers=workers) as ex:
        totals = list(ex.map(lambda t: (t[0], api_total(t[1], t[2])), months))

    # Same materiality rule at month level. Without it a month sitting a few
    # rows behind on every date costs 31 probes per rotation to discover there
    # is nothing to do.
    short_months = [(ym, s, e) for (ym, s, e), (_, total) in zip(months, totals)
                    if _material_gap(by_month.get(ym, 0), total)]
    if not short_months:
        return []

    # Drill only the months that came up short.
    candidates = []
    for ym, start, end in short_months:
        d = datetime.strptime(start, '%Y-%m-%d')
        end_dt = datetime.strptime(end, '%Y-%m-%d')
        while d <= end_dt:
            candidates.append(d.strftime('%Y-%m-%d'))
            d += timedelta(days=1)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        day_totals = list(ex.map(lambda d: (d, api_total(d, d)), candidates))

    gaps = []
    for d, total in day_totals:
        held = by_date.get(d, 0)
        if _material_gap(held, total):
            gaps.append(d)
            # Capped: a year that has never been coverage-checked can come back
            # with hundreds of dates a few rows short, and one line each buries
            # the run log. The big shortfalls are what matter and they sort first.
            if len(gaps) <= 20:
                log(f"  📉 coverage gap {d}: API has {total:,}, we hold {held:,}")
            elif len(gaps) == 21:
                log(f"  📉 ...further coverage gaps not listed individually")

    if gaps:
        log(f"{year}: coverage check found {len(gaps)} date(s) short of the API "
            f"across {len(short_months)} month(s)")
    return gaps


def _day(value) -> Optional[str]:
    """First ten characters of a date, or None. The parquet holds dates as
    'YYYY-MM-DDT00:00:00' strings and the API as 'YYYY-MM-DD'; compare days."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return str(value)[:10]


def get_nonfinal_dates(parquet_path: str) -> List[str]:
    """Get sorted list of distinct positionOpenDate values for non-final jobs."""
    df = pd.read_parquet(parquet_path)
    mask = ~df['positionOpeningStatus'].isin(FINAL_STATUSES) | df['positionOpeningStatus'].isna()
    nonfinal = df[mask]
    dates = nonfinal['positionOpenDate'].dropna().apply(lambda x: str(x)[:10]).unique()
    return sorted(dates)


def get_gap_dates(parquet_path: str, year: int, cutoff_date: str, lookback_months: int = 13) -> List[str]:
    """Find calendar dates within `year` that have NO records at all.

    Only looks within the last `lookback_months` window so we don't spam the API
    for ancient years that are genuinely sparse.  Dates with zero records are
    pipeline gaps (API outage, collection failure) that the repoll should fill.
    """
    lookback_start = (datetime.now() - timedelta(days=lookback_months * 30)).strftime('%Y-%m-%d')
    range_start = max(f"{year}-01-01", lookback_start)
    range_end   = min(f"{year}-12-31", cutoff_date)

    if range_end < range_start:
        return []

    df = pd.read_parquet(parquet_path)
    existing = set(df['positionOpenDate'].dropna().apply(lambda x: str(x)[:10]).unique())

    all_cal_dates = pd.date_range(range_start, range_end, freq='D')
    return [d.strftime('%Y-%m-%d') for d in all_cal_dates if d.strftime('%Y-%m-%d') not in existing]


# What the repoll refreshes on a row it already has. Status alone is how rows
# ended up with one listing's status and another listing's dates; the dates
# come with it. Everything else stays as first collected (the daily collector
# replaces whole rows for the dates it re-fetches).
REFRESHED_FIELDS = ('positionOpeningStatus', 'positionOpenDate',
                    'positionCloseDate', 'positionExpireDate')


def listing_fields(job: Dict) -> Dict:
    """The parts of an API record the repoll writes back, plus what
    carry_listing needs to describe it."""
    return {f: job.get(f) for f in REFRESHED_FIELDS + (
        'announcementNumber', 'positionTitle')}


def update_and_insert(parquet_path: str, status_map: Dict[str, Dict],
                      new_jobs: List[Dict]) -> tuple:
    """Refresh the listing (status and dates) of existing jobs, insert new ones.

    status_map: control number -> listing_fields() of the API's record.
    Returns (changed_count, inserted_count, status_transitions).
    status_transitions is a list of (control_number, old_status, new_status, ...);
    a row counts as changed when its status or any of its dates did."""
    if not status_map and not new_jobs:
        return 0, 0, []

    df = pd.read_parquet(parquet_path)

    # Sanitize columns that may have mixed list/string types (fixes ArrowInvalid on save)
    for col in ['hiringpaths', 'HiringPaths', 'jobcategories', 'JobCategories',
                'positionlocations', 'PositionLocations']:
        if col in df.columns and df[col].dtype == object:
            has_lists = df[col].apply(lambda x: isinstance(x, (list, dict))).any()
            if has_lists:
                df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, (list, dict)) else x)

    # Build lookup key column
    if 'usajobsControlNumber' in df.columns:
        key_col = 'usajobsControlNumber'
    elif 'usajobs_control_number' in df.columns:
        key_col = 'usajobs_control_number'
    else:
        return 0, 0, []

    keys = df[key_col].astype(str)

    # Update statuses for existing records
    changed = 0
    transitions = []
    now = datetime.now().isoformat()
    for idx, key in keys.items():
        if key in status_map:
            listing = status_map[key]
            old = df.at[idx, 'positionOpeningStatus']
            new = listing['positionOpeningStatus']
            old_row = {f: df.at[idx, f] for f in listing if f in df.columns}
            old_row[PRIOR_COL] = df.at[idx, PRIOR_COL] if PRIOR_COL in df.columns else None
            dates_moved = any(
                f in df.columns and _day(df.at[idx, f]) != _day(listing.get(f))
                for f in REFRESHED_FIELDS[1:])
            if dates_moved:
                prior = carry_listing(old_row, listing)
                if prior is not None or PRIOR_COL in df.columns:
                    if PRIOR_COL not in df.columns:
                        df[PRIOR_COL] = None
                    df.at[idx, PRIOR_COL] = prior
                for f in REFRESHED_FIELDS[1:]:
                    if f in df.columns:
                        df.at[idx, f] = listing.get(f)
                df.at[idx, 'last_seen'] = now
                if old == new:
                    changed += 1
            if old != new:
                df.at[idx, 'positionOpeningStatus'] = new
                df.at[idx, 'last_seen'] = now
                ann = df.at[idx, 'announcementNumber'] if 'announcementNumber' in df.columns else ''
                title = df.at[idx, 'positionTitle'] if 'positionTitle' in df.columns else ''
                agency = df.at[idx, 'hiringAgencyName'] if 'hiringAgencyName' in df.columns else ''
                odate = df.at[idx, 'positionOpenDate'] if 'positionOpenDate' in df.columns else ''
                transitions.append((key, str(old), str(new), str(ann), str(title),
                                    str(agency), str(odate)))
                changed += 1

    # Insert new jobs
    inserted = 0
    if new_jobs:
        new_rows = []
        for job in new_jobs:
            row = {}
            for field in ['usajobsControlNumber', 'hiringAgencyCode', 'hiringAgencyName',
                          'hiringDepartmentCode', 'hiringDepartmentName', 'agencyLevel',
                          'agencyLevelSort', 'appointmentType', 'workSchedule', 'payScale',
                          'salaryType', 'vendor', 'travelRequirement', 'teleworkEligible',
                          'serviceType', 'securityClearanceRequired', 'securityClearance',
                          'whoMayApply', 'announcementClosingTypeCode',
                          'announcementClosingTypeDescription', 'positionOpenDate',
                          'positionCloseDate', 'positionExpireDate', 'announcementNumber',
                          'hiringSubelementName', 'positionTitle', 'minimumGrade',
                          'maximumGrade', 'promotionPotential', 'minimumSalary',
                          'maximumSalary', 'supervisoryStatus', 'drugTestRequired',
                          'relocationExpensesReimbursed', 'totalOpenings',
                          'disableApplyOnline', 'positionOpeningStatus']:
                if field in job:
                    row[field] = job[field]
                elif field == 'disableApplyOnline' and 'disableAppyOnline' in job:
                    row[field] = job['disableAppyOnline']
            # Convert list/dict fields to JSON strings
            for field in ['hiringpaths', 'jobcategories', 'positionlocations',
                          'HiringPaths', 'JobCategories', 'PositionLocations']:
                if field in job and isinstance(job[field], (list, dict)):
                    row[field] = json.dumps(job[field])
                elif field in job:
                    row[field] = job[field]
            row['inserted_at'] = now
            row['last_seen'] = now
            new_rows.append(row)

        if new_rows:
            new_df = pd.DataFrame(new_rows)
            # Ensure all list/dict values are JSON strings to avoid mixed types
            for col in new_df.columns:
                if new_df[col].apply(lambda x: isinstance(x, (list, dict))).any():
                    new_df[col] = new_df[col].apply(
                        lambda x: json.dumps(x) if isinstance(x, (list, dict)) else x
                    )
            df = pd.concat([df, new_df], ignore_index=True)
            inserted = len(new_rows)

    if changed > 0 or inserted > 0:
        import numpy as np
        # Nuclear fix: force known list-type columns to plain strings.
        # pyarrow reads parquet list columns into ArrowDtype. After
        # .astype(object), these become numpy ndarrays (not Python lists)
        # and pyarrow NA (not None). Must handle both.
        LIST_PRONE_COLS = ['hiringpaths', 'HiringPaths', 'jobcategories', 'JobCategories',
                           'positionlocations', 'PositionLocations']

        def _to_json_str(x):
            if x is None or (isinstance(x, float) and pd.isna(x)):
                return None
            try:
                if pd.isna(x):
                    return None
            except (ValueError, TypeError):
                pass
            if isinstance(x, np.ndarray):
                return json.dumps(x.tolist())
            if isinstance(x, (list, dict)):
                return json.dumps(x)
            return x

        for col in LIST_PRONE_COLS:
            if col in df.columns:
                df[col] = df[col].astype(object).apply(_to_json_str)
        write_parquet_atomic(df, parquet_path)

    return changed, inserted, transitions


def write_date_error_marker(failed_dates: Dict[str, str], years: List[int],
                            log_dir: str) -> Optional[str]:
    """Write logs/REPOLL_DATE_ERRORS.txt listing the dates that failed, or
    nothing when none did. Returns the path written."""
    if not failed_dates:
        return None
    os.makedirs(log_dir, exist_ok=True)
    path = os.path.join(log_dir, 'REPOLL_DATE_ERRORS.txt')
    with open(path, 'w') as f:
        f.write(f"The repoll could not fetch {len(failed_dates)} date(s) "
                f"(years this run: {years}).\n"
                f"Statuses on these dates stay as they were until a run succeeds.\n\n")
        for date, error in sorted(failed_dates.items()):
            f.write(f"{date}: {error}\n")
    return path


# How long to wait before giving the failed dates a second try at the end of a
# run. The 503s come in bursts: on 2026-11-27 (#787) twelve dates failed inside
# six minutes, the run went on for another half hour, and fetched by hand later
# all of them worked. Each date's own five attempts span only ~2.5 minutes.
RETRY_PASS_WAIT = 120
# Stop the second pass after this many failures in a row: the API is still down,
# and the next run will pick the dates up.
RETRY_PASS_MAX_CONSECUTIVE_FAILURES = 2
# Once a date has failed, the main pass stops this much before --max-minutes so
# the second try has time to run (a share of the budget, capped). On 2026-12-08
# (#814/#815) the main pass used all 100 minutes and 41 dates got no second try.
RETRY_RESERVE_MINUTES = 15
RETRY_RESERVE_SHARE = 0.15


# When a whole batch comes back 503 the API is down, and carrying on spends the
# budget failing date after date (41 of them on 2026-12-08). Wait instead; the
# failed dates get their second try at the end.
OUTAGE_PAUSE_SECONDS = 600
OUTAGE_MAX_PAUSES = 3


def is_outage(batch_errors: List[Optional[str]], workers: int) -> bool:
    return (len(batch_errors) == workers > 1
            and all(e and e.startswith("503 ") for e in batch_errors))


def main_pass_minutes(max_minutes: float, any_failed: bool) -> float:
    if not any_failed:
        return max_minutes
    return max_minutes - min(RETRY_RESERVE_MINUTES, max_minutes * RETRY_RESERVE_SHARE)


def retry_failed_dates(failed_dates: Dict[str, str], wait_seconds: float = RETRY_PASS_WAIT,
                       time_left=lambda: float("inf"), fetch=None,
                       sleep=None) -> List[tuple]:
    """Fetch each failed date once more, one at a time, after a pause.

    Returns [(date, jobs)] for the dates that worked and removes them from
    failed_dates. A date that fails again keeps its newest error. Stops early
    when time_left() (seconds) runs out or after
    RETRY_PASS_MAX_CONSECUTIVE_FAILURES failures in a row; the dates not tried
    stay in failed_dates with their first error.
    """
    fetch = fetch or fetch_date_worker
    sleep = sleep or time.sleep
    recovered = []
    if not failed_dates or time_left() <= wait_seconds:
        return recovered
    log(f"\n--- Second try for {len(failed_dates)} failed date(s), "
        f"after {wait_seconds:.0f}s ---")
    sleep(wait_seconds)
    in_a_row = 0
    for date_str in sorted(failed_dates, reverse=True):
        if time_left() <= 0:
            log("  Time budget reached; the rest wait for the next run.")
            break
        if in_a_row >= RETRY_PASS_MAX_CONSECUTIVE_FAILURES:
            log(f"  {in_a_row} failures in a row; the API is still down, "
                f"the rest wait for the next run.")
            break
        _, jobs, error = fetch(date_str)
        if error:
            failed_dates[date_str] = error
            in_a_row += 1
            log(f"  ERROR again {date_str}: {error}")
        else:
            del failed_dates[date_str]
            in_a_row = 0
            recovered.append((date_str, jobs))
            log(f"  Recovered {date_str}: {len(jobs)} jobs")
    return recovered


def fetch_date_worker(date_str: str) -> tuple:
    """Worker function for parallel fetching. Returns (date_str, jobs_list)."""
    try:
        jobs = fetch_all_for_date(date_str)
        return (date_str, jobs, None)
    except Exception as e:
        return (date_str, [], str(e))


def main():
    parser = argparse.ArgumentParser(description="Re-poll status for non-final historical jobs")
    parser.add_argument("--years", nargs="*", type=int, help="Specific years to re-poll (default: all)")
    parser.add_argument("--dry-run", action="store_true", help="Just count dates, don't query API")
    parser.add_argument("--workers", type=int, default=4, help="Parallel API workers (default: 4; 15 got a whole batch 503'd in #765)")
    parser.add_argument("--skip-recent-days", type=int, default=14,
                        help="Skip dates within this many days of today (default: 14, covered by daily collection)")
    parser.add_argument("--skip-coverage-check", action="store_true",
                        help="Skip comparing our per-month row counts against the API's "
                             "totalCount (that check costs ~12 requests per year)")
    parser.add_argument("--max-minutes", type=float, default=None,
                        help="Stop cleanly after this many minutes, saving partial progress and "
                             "writing logs/REPOLL_INCOMPLETE.txt (default: no limit)")
    args = parser.parse_args()

    # Find all historical parquet files
    files = {}
    for f in sorted(os.listdir(DATA_DIR)):
        if f.startswith('historical_jobs_') and f.endswith('.parquet') and 'backup' not in f:
            year = int(f.replace('historical_jobs_', '').replace('.parquet', ''))
            if args.years and year not in args.years:
                continue
            files[year] = os.path.join(DATA_DIR, f)

    # Load existing control numbers per year for detecting new jobs
    existing_ids: Dict[int, Set[str]] = {}
    for year, path in sorted(files.items()):
        df = pd.read_parquet(path)
        if 'usajobsControlNumber' in df.columns:
            existing_ids[year] = set(df['usajobsControlNumber'].astype(str))
        elif 'usajobs_control_number' in df.columns:
            existing_ids[year] = set(df['usajobs_control_number'].astype(str))
        else:
            existing_ids[year] = set()

    # Collect all dates that need re-polling
    cutoff_date = (datetime.now() - timedelta(days=args.skip_recent_days)).strftime('%Y-%m-%d')
    dates_by_year = {}  # year -> [dates]
    date_to_year = {}   # date -> year
    skipped = 0
    for year, path in sorted(files.items()):
        dates = get_nonfinal_dates(path)
        filtered = [d for d in dates if d <= cutoff_date]
        skipped += len(dates) - len(filtered)

        # Also include dates within the last 13 months that have NO records at all
        # so pipeline gaps (API outages, collection failures) get back-filled here.
        gaps = get_gap_dates(path, year, cutoff_date)

        # ...and dates that DO hold rows but fewer than the API reports. Those
        # are invisible to both selectors above; see get_coverage_gap_dates.
        coverage = [] if args.skip_coverage_check else get_coverage_gap_dates(
            path, year, cutoff_date, workers=args.workers)

        combined = sorted(set(filtered) | set(gaps) | set(coverage))

        dates_by_year[year] = combined
        for d in combined:
            date_to_year[d] = year
        gap_msg = f", {len(gaps)} gap dates to fill" if gaps else ""
        cov_msg = f", {len(coverage)} short of the API" if coverage else ""
        log(f"{year}: {len(filtered)} dates with non-final jobs{gap_msg}{cov_msg}" +
            (f" (skipped {len(dates) - len(filtered)} recent)" if len(dates) != len(filtered) else ""))

    # Sort all dates DESCENDING (most recent first)
    all_dates = sorted(date_to_year.keys(), reverse=True)
    total_dates = len(all_dates)

    log(f"\nTotal dates to query: {total_dates}" +
        (f" (skipped {skipped} within last {args.skip_recent_days} days)" if skipped else ""))
    log(f"Workers: {args.workers}")
    log(f"Will save every {SAVE_EVERY} dates\n")

    if args.dry_run:
        return

    start_time = time.time()
    year_status_maps: Dict[int, Dict[str, str]] = {}
    year_new_jobs: Dict[int, List[Dict]] = {}  # new jobs to insert per year
    dates_queried = 0
    api_jobs_seen = 0
    total_changed = 0
    total_inserted = 0
    all_transitions = []
    all_new_jobs_details = []  # list of (year, date, control_number, title, agency, status)
    inserts_by_year = {}   # year -> count
    changes_by_year = {}   # year -> count

    # Snapshot file sizes before repoll
    file_sizes_before = {}
    for year, path in files.items():
        file_sizes_before[year] = os.path.getsize(path)

    # Snapshot row counts before repoll
    row_counts_before = {year: len(ids) for year, ids in existing_ids.items()}
    dates_since_save = 0
    errors = 0
    failed_dates: Dict[str, str] = {}  # date -> error text, for the alert

    def absorb(date_str: str, jobs: List[Dict]) -> None:
        """File one date's API rows as status updates or new jobs, by year."""
        nonlocal api_jobs_seen
        year = date_to_year[date_str]
        api_jobs_seen += len(jobs)
        year_status_maps.setdefault(year, {})
        year_new_jobs.setdefault(year, [])
        for job in jobs:
            cn = str(job.get('usajobsControlNumber', ''))
            status = job.get('positionOpeningStatus')
            if cn and status:
                if cn in existing_ids.get(year, set()):
                    year_status_maps[year][cn] = listing_fields(job)
                else:
                    year_new_jobs[year].append(job)
                    existing_ids.setdefault(year, set()).add(cn)
                    title = job.get('positionTitle', 'Unknown')
                    agency = job.get('hiringAgencyName', 'Unknown')
                    open_date = job.get('positionOpenDate', 'Unknown')
                    log(f"  🆕 New job: {cn} — {title} ({agency}) opened {open_date} [{status}]")
                    all_new_jobs_details.append((year, open_date, cn, title, agency, status))

    # Process in batches for parallel fetching
    batch_size = args.workers
    i = 0
    stopped_early = False
    pauses = 0

    while i < total_dates:
        # Honor a wall-clock budget so the workflow always leaves time to
        # save, prep and sync. Partial progress is preserved (incremental
        # saves already happened) and the final save below flushes the rest.
        if args.max_minutes and (time.time() - start_time) > main_pass_minutes(
                args.max_minutes, bool(failed_dates)) * 60:
            stopped_early = True
            log(f"\n⏱️  Time budget of {args.max_minutes:.0f} min reached — "
                f"stopping at {dates_queried}/{total_dates} dates. "
                f"Remaining dates will be picked up on the next run.")
            break

        batch = all_dates[i:i + batch_size]
        batch_errors: List[Optional[str]] = []

        # Fetch batch in parallel
        with ThreadPoolExecutor(max_workers=args.workers) as executor:
            futures = {executor.submit(fetch_date_worker, d): d for d in batch}
            for future in as_completed(futures):
                date_str, jobs, error = future.result()
                batch_errors.append(error)

                if error:
                    log(f"  ERROR {date_str}: {error}")
                    errors += 1
                    failed_dates[date_str] = error
                    dates_queried += 1
                    continue

                absorb(date_str, jobs)
                dates_queried += 1
                dates_since_save += 1

        # Progress update every batch
        elapsed = time.time() - start_time
        rate = dates_queried / elapsed * 60 if elapsed > 0 else 0
        remaining = (total_dates - dates_queried) / rate if rate > 0 else 0
        new_pending = sum(len(v) for v in year_new_jobs.values())
        log(f"[{dates_queried}/{total_dates}] {batch[0]} | "
            f"{api_jobs_seen:,} jobs seen | "
            f"{rate:.0f} dates/min | ~{remaining:.0f} min left | "
            f"{total_changed:,} changed, {total_inserted:,} inserted"
            + (f" (+{new_pending} pending)" if new_pending else ""))

        # Incremental save every SAVE_EVERY dates
        if dates_since_save >= SAVE_EVERY:
            for year, path in sorted(files.items()):
                sm = year_status_maps.get(year, {})
                nj = year_new_jobs.get(year, [])
                if sm or nj:
                    changed, inserted, trans = update_and_insert(path, sm, nj)
                    total_changed += changed
                    total_inserted += inserted
                    all_transitions.extend(trans)
                    inserts_by_year[year] = inserts_by_year.get(year, 0) + inserted
                    changes_by_year[year] = changes_by_year.get(year, 0) + changed
                    parts = []
                    if changed:
                        parts.append(f"{changed:,} listings updated")
                    if inserted:
                        parts.append(f"{inserted:,} new jobs inserted")
                    if parts:
                        log(f"  Saved {year}: {', '.join(parts)}")
            # Clear maps after saving
            year_status_maps = {}
            year_new_jobs = {}
            dates_since_save = 0

        i += batch_size

        if (is_outage(batch_errors, args.workers) and i < total_dates
                and pauses < OUTAGE_MAX_PAUSES):
            pauses += 1
            log(f"  Whole batch got 503; pausing {OUTAGE_PAUSE_SECONDS / 60:.0f} min "
                f"({pauses} of {OUTAGE_MAX_PAUSES})")
            time.sleep(OUTAGE_PAUSE_SECONDS)

    # Give the dates that errored one more try before the final save.
    if failed_dates:
        def time_left():
            if not args.max_minutes:
                return float("inf")
            return args.max_minutes * 60 - (time.time() - start_time)
        for date_str, jobs in retry_failed_dates(failed_dates, time_left=time_left):
            absorb(date_str, jobs)
        errors = len(failed_dates)   # count only the dates still failing

    # Final save for any remaining updates
    if year_status_maps or year_new_jobs:
        log(f"\n--- Final save ---")
        for year, path in sorted(files.items()):
            sm = year_status_maps.get(year, {})
            nj = year_new_jobs.get(year, [])
            if sm or nj:
                changed, inserted, trans = update_and_insert(path, sm, nj)
                total_changed += changed
                total_inserted += inserted
                all_transitions.extend(trans)
                inserts_by_year[year] = inserts_by_year.get(year, 0) + inserted
                changes_by_year[year] = changes_by_year.get(year, 0) + changed
                parts = []
                if changed:
                    parts.append(f"{changed:,} listings updated")
                if inserted:
                    parts.append(f"{inserted:,} new jobs inserted")
                if parts:
                    log(f"{year}: {', '.join(parts)}")

    # A posting the API now lists on a date in another year was inserted into
    # that year above as if it were new; retire its copy in the old year's
    # file, keeping that listing in priorListings. See listings.py.
    moves = collapse_across_years(DATA_DIR, log=log)
    if moves:
        path = write_moves_csv(
            moves, os.path.join(os.path.dirname(__file__), '..', 'logs'),
            datetime.now().strftime('%Y%m%d_%H%M%S'))
        log(f"  Moves: {path}")

    elapsed_total = time.time() - start_time
    from collections import Counter

    log(f"\n{'='*60}")
    log(f"REPOLL SUMMARY")
    log(f"{'='*60}")
    log(f"Runtime: {elapsed_total/60:.1f} min | {dates_queried} dates | {api_jobs_seen:,} API jobs seen | {errors} errors")
    log(f"Totals: {total_changed:,} listings changed (status or dates), "
        f"{total_inserted:,} new jobs inserted, {len(moves):,} re-opened "
        f"posting(s) moved to their latest year")

    # Per-year breakdown
    log(f"\nPer-year breakdown:")
    log(f"  {'Year':<6} {'Dates':>6} {'Before':>10} {'Inserted':>10} {'Changed':>10} {'After':>10} {'Size MB':>10}")
    log(f"  {'-'*6} {'-'*6} {'-'*10} {'-'*10} {'-'*10} {'-'*10} {'-'*10}")
    for year in sorted(files.keys()):
        n_dates = len(dates_by_year.get(year, []))
        before = row_counts_before.get(year, 0)
        ins = inserts_by_year.get(year, 0)
        chg = changes_by_year.get(year, 0)
        after = before + ins
        size_mb = os.path.getsize(files[year]) / 1_048_576
        log(f"  {year:<6} {n_dates:>6} {before:>10,} {ins:>10,} {chg:>10,} {after:>10,} {size_mb:>10.1f}")

    # Flag anything unusual
    warnings = []
    if total_inserted > 1000:
        big_years = [f"{y}: {c:,}" for y, c in sorted(inserts_by_year.items()) if c > 100]
        warnings.append(f"Large number of new insertions ({total_inserted:,}): {', '.join(big_years)}")
    if errors > 5:
        warnings.append(f"High error count: {errors}")
    for year, count in inserts_by_year.items():
        before = row_counts_before.get(year, 0)
        if before > 0 and count / before > 0.05:
            warnings.append(f"{year}: inserted {count:,} jobs ({100*count/before:.1f}% of existing {before:,}) — is R2 data stale?")

    if warnings:
        log(f"\n⚠️  WARNINGS:")
        for w in warnings:
            log(f"  - {w}")

    # New jobs discovered
    if all_new_jobs_details:
        log(f"\nNew jobs discovered ({len(all_new_jobs_details)}):")
        for year, open_date, cn, title, agency, status in sorted(all_new_jobs_details):
            log(f"  {year} | {open_date} | {cn} | {title} | {agency} | {status}")

    # Status transitions
    if all_transitions:
        transition_counts = Counter((t[1], t[2]) for t in all_transitions)
        log(f"\nStatus transitions:")
        for (old, new), count in transition_counts.most_common():
            log(f"  {old} -> {new}: {count:,}")

        # Highlight "reopens": a supposedly-final status going back to non-final.
        # These are the anomalies worth eyeballing, so print each with enough to
        # locate the job (control + announcement number + best-effort URL).
        reopens = [t for t in all_transitions
                   if t[1] in FINAL_STATUSES and t[2] not in FINAL_STATUSES]
        if reopens:
            log(f"\n⚠️  {len(reopens)} reopened job(s) (final -> non-final):")
            for cn, old, new, ann, title, agency, odate in reopens:
                log(f"  {cn} | ann {ann} | {old} -> {new} | {title} | {agency} | "
                    f"opened {odate} | https://www.usajobs.gov/job/{cn}")

        # Write detailed transitions to CSV (enough to locate each job)
        def _q(s):
            s = str(s)
            return '"' + s.replace('"', '""') + '"' if (',' in s or '"' in s) else s

        summary_path = os.path.join(os.path.dirname(__file__), '..', 'logs',
                                     f'status_transitions_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv')
        os.makedirs(os.path.dirname(summary_path), exist_ok=True)
        with open(summary_path, 'w') as f:
            f.write('control_number,old_status,new_status,announcement_number,'
                    'position_title,hiring_agency,position_open_date\n')
            for cn, old, new, ann, title, agency, odate in all_transitions:
                f.write(f'{_q(cn)},{_q(old)},{_q(new)},{_q(ann)},{_q(title)},'
                        f'{_q(agency)},{_q(odate)}\n')
        log(f"  Detailed transitions: {summary_path}")

    # Loud, non-fatal signal that this run did not cover all assigned dates.
    # The workflow turns this marker into a GitHub issue, and the remaining
    # dates get retried on the next scheduled run.
    if stopped_early or dates_queried < total_dates:
        marker_path = os.path.join(os.path.dirname(__file__), '..', 'logs',
                                   'REPOLL_INCOMPLETE.txt')
        os.makedirs(os.path.dirname(marker_path), exist_ok=True)
        reason = (f"Hit --max-minutes budget of {args.max_minutes:.0f} min"
                  if stopped_early else "Loop ended before all dates were queried")
        with open(marker_path, 'w') as f:
            f.write(f"Repoll did not finish all assigned dates.\n"
                    f"Reason: {reason}\n"
                    f"Progress: {dates_queried}/{total_dates} dates queried "
                    f"({total_dates - dates_queried} remaining)\n"
                    f"Years this run: {sorted(files.keys())}\n"
                    f"Partial progress WAS saved and synced. "
                    f"Remaining dates will be retried on the next scheduled run.\n")
        log(f"\n⚠️  Wrote {marker_path} (workflow will open an issue).")

    # Any date that could not be fetched keeps its stale statuses until it
    # works again. On 2026-10-13 four dates failed on an empty HTTP 204 in a
    # run that finished green, and nothing said so. The workflow turns this
    # marker into a GitHub issue.
    marker = write_date_error_marker(
        failed_dates, sorted(files.keys()),
        os.path.join(os.path.dirname(__file__), '..', 'logs'))
    if marker:
        log(f"\n⚠️  {len(failed_dates)} date(s) could not be fetched; wrote {marker} "
            f"(workflow will open an issue).")

    log(f"{'='*60}")


if __name__ == "__main__":
    main()
