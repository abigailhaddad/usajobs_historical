#!/usr/bin/env python3
"""
Test script to verify data integrity after daily updates.
Ensures parquet files are valid and contain expected data.

Usage: python test_data_integrity.py
"""

import csv
import glob
import os
import re
import sys
import pandas as pd
import pyarrow.parquet as pq
from datetime import datetime, timedelta
import json

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'scripts'))
from parquet_utils import last_required_year

class Colors:
    GREEN = '\033[92m'
    RED = '\033[91m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    RESET = '\033[0m'

def print_header(text):
    print(f"\n{Colors.BLUE}{'=' * 60}{Colors.RESET}")
    print(f"{Colors.BLUE}{text}{Colors.RESET}")
    print(f"{Colors.BLUE}{'=' * 60}{Colors.RESET}")

def check_parquet_file(filepath, min_rows, required_columns, description):
    """Check if parquet file is valid and has required columns"""
    if not os.path.exists(filepath):
        print(f"{Colors.RED}❌ FAIL{Colors.RESET} {description} - File not found")
        return False

    try:
        # Check if file is valid parquet. Row count and column names both come
        # from the footer — these files are gigabytes of announcement text and
        # don't need to be loaded into pandas to be checked.
        pq_file = pq.ParquetFile(filepath)
        n_rows = pq_file.metadata.num_rows
        columns = pq_file.schema_arrow.names

        # Check row count
        if n_rows < min_rows:
            print(f"{Colors.RED}❌ FAIL{Colors.RESET} {description}")
            print(f"     Expected at least {min_rows} rows, found {n_rows}")
            return False

        # Check columns
        missing_cols = [col for col in required_columns if col not in columns]
        if missing_cols:
            print(f"{Colors.RED}❌ FAIL{Colors.RESET} {description} - Missing columns: {missing_cols}")
            return False

        print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {description} ({n_rows:,} rows)")
        return True

    except Exception as e:
        print(f"{Colors.RED}❌ FAIL{Colors.RESET} {description} - Error reading parquet")
        print(f"     Error: {e}")
        return False

def check_data_recency(filepath, max_days_old, description):
    """Check if data is recent enough"""
    try:
        # Pick the date column from the schema, then load only that column.
        available = pq.ParquetFile(filepath).schema_arrow.names

        date_columns = ['DatePosted', 'date_posted', 'PositionOpenDate', 'ApplicationCloseDate', 'applicationCloseDate', 'positionOpenDate']
        date_col = None
        for col in date_columns:
            if col in available:
                date_col = col
                break

        df = pd.read_parquet(filepath, columns=[date_col]) if date_col else None

        if not date_col:
            print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} {description} - No date column found")
            return True

        # Convert to datetime and find most recent
        df[date_col] = pd.to_datetime(df[date_col], errors='coerce')
        most_recent = df[date_col].max()

        if pd.isna(most_recent):
            print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} {description} - Could not parse dates")
            return True

        days_old = (datetime.now() - most_recent).days

        if days_old > max_days_old:
            print(f"{Colors.RED}❌ FAIL{Colors.RESET} {description}")
            print(f"     Most recent data is {days_old} days old (max allowed: {max_days_old})")
            return False
        else:
            print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {description} - Most recent data is {days_old} days old")
            return True

    except Exception as e:
        print(f"{Colors.RED}❌ FAIL{Colors.RESET} {description} - Error checking dates: {e}")
        return False

ID_COLUMNS = ('usajobsControlNumber', 'usajobs_control_number', 'PositionID')


def _job_ids(filepath):
    """Distinct job ids in a parquet, or None if it has no recognisable id column.

    Coalesces the two spellings the historical files carry: rows written before
    `usajobs_control_number` existed have it as NULL while `usajobsControlNumber`
    is set, so reading either column alone under-counts.
    """
    names = pq.ParquetFile(filepath).schema.names
    cols = [c for c in ID_COLUMNS if c in names]
    if not cols:
        return None

    df = pd.read_parquet(filepath, columns=cols)
    ids = pd.Series('', index=df.index, dtype=object)
    for col in cols:
        vals = df[col]
        if pd.api.types.is_integer_dtype(vals) or pd.api.types.is_float_dtype(vals):
            text = vals.astype('Int64').astype(str)
        else:
            text = vals.astype(str)
        ids = ids.mask((ids == '') & vals.notna(), text)
    return set(ids) - {''}


def _distinct_job_count(filepath):
    ids = _job_ids(filepath)
    return None if ids is None else len(ids)


def check_no_duplicate_control_numbers():
    """Fail if a parquet gained duplicate control numbers since the baseline.

    One job should be one row. Duplicates arrived through a merge bug in
    save_jobs_to_parquet (see _control_numbers there) that left 2,124 duplicate
    pairs in 2025 and 698 in 2026 — each a row whose `usajobs_control_number`
    was NULL, twinned with its own replacement.

    This is a ratchet, not a clean-room assertion: the write path now collapses
    duplicates whenever it rewrites a file, but a file is only rewritten when a
    date inside it is collected, so the known ones clear out gradually. The
    recorded allowance therefore only ever moves down — any INCREASE fails.
    """
    baseline_file = 'data_baseline.json'
    if not os.path.exists(baseline_file):
        print(f"{Colors.YELLOW}⚠️  No baseline yet — skipping duplicate check{Colors.RESET}")
        return True

    with open(baseline_file, 'r') as f:
        baseline = json.load(f)

    allowance = baseline.get('duplicate_counts')
    recording = allowance is None
    if recording:
        allowance = {}
        print(f"{Colors.YELLOW}⚠️  Recording first duplicate-count baseline{Colors.RESET}")

    all_good = True
    updated = {}

    for filename in sorted(os.listdir('../data')):
        if not filename.endswith('.parquet'):
            continue
        filepath = os.path.join('../data', filename)
        try:
            ids = _job_ids(filepath)
            if ids is None:
                continue
            rows = pq.ParquetFile(filepath).metadata.num_rows
            dupes = rows - len(ids)
        except Exception as e:
            print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} Could not check {filename}: {e}")
            continue

        # On the recording run every file sets its own allowance, so nothing
        # fails — this is establishing where the ratchet starts, not judging it.
        allowed = dupes if recording else allowance.get(filename, 0)
        updated[filename] = dupes if recording else min(dupes, allowed)

        if dupes > allowed:
            print(f"{Colors.RED}❌ FAIL{Colors.RESET} {filename} gained duplicates: "
                  f"{allowed} allowed → {dupes} present ({rows:,} rows, {len(ids):,} jobs)")
            all_good = False
        elif dupes > 0:
            print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} {filename} still carries {dupes:,} "
                  f"known duplicate row(s) — clears when the file is next rewritten")
        else:
            print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {filename} one row per job ({len(ids):,})")

    # Ratchet: never let the allowance grow, and bank any improvement.
    if updated != allowance:
        baseline['duplicate_counts'] = updated
        with open(baseline_file, 'w') as f:
            json.dump(baseline, f, indent=2)

    return all_good


MOVES_FILE = re.compile(r'^listing_moves_(\d{8}_\d{6})(?:_[a-z]+)?\.csv$')


def _moved_out(log_dir='../logs', data_dir='../data', since=None):
    """{filename: control numbers legitimately moved out of it}, plus whether
    every logged move checked out.

    A re-opened posting is kept only in its latest listing's year file
    (scripts/listings.py), so the file it was first filed in shrinks. That is
    the one way a file may shrink: listings.collapse_across_years writes every
    removal to logs/listing_moves_*.csv, and a removal only counts here if the
    control number is really in the file it says it moved to. Anything else
    missing is still lost.

    The logs come from this run and, via R2 (scripts/sync_to_r2.py uploads
    them, the workflows download them), from any other run that synced data
    since. `since` is when the baseline was taken: a move logged before it is
    already in the baseline's counts, so it must not excuse a shrink again.
    Issue #739: re-poll moved one posting out of historical_jobs_2025 on
    2026-11-10, its log died with its runner, and the next daily run failed on
    "168197 -> 168196".
    """
    out, unverified = {}, []
    targets = {}
    for path in sorted(glob.glob(os.path.join(log_dir, 'listing_moves_*.csv'))):
        m = MOVES_FILE.match(os.path.basename(path))
        if not m:
            raise ValueError(f"Cannot tell when {path} was written: expected "
                             f"listing_moves_YYYYmmdd_HHMMSS[_tag].csv")
        if since is not None and datetime.strptime(m.group(1), '%Y%m%d_%H%M%S') < since:
            continue
        with open(path, newline='') as f:
            for row in csv.DictReader(f):
                cn, src, dst = row['control_number'], row['from_file'], row['to_file']
                if dst not in targets:
                    dst_path = os.path.join(data_dir, dst)
                    targets[dst] = (_job_ids(dst_path) or set()) \
                        if os.path.exists(dst_path) else set()
                if cn in targets[dst]:
                    out.setdefault(src, set()).add(cn)
                else:
                    unverified.append((cn, src, dst))
    if unverified:
        print(f"{Colors.RED}❌ FAIL{Colors.RESET} {len(unverified)} logged move(s) "
              f"whose control number is not in the file it moved to, e.g. "
              f"{unverified[:3]}")
    return out, not unverified


def _baseline_time(baseline):
    """When the baseline was taken (runner clock, UTC, like the move logs)."""
    return datetime.fromisoformat(baseline['created_at'])


YEAR_FILE = re.compile(r'^(historical_jobs|scraped_jobs)_(\d{4})\.parquet$')
_ids_cache = {}


def _cached_job_ids(path):
    if path not in _ids_cache:
        _ids_cache[path] = _job_ids(path) or set()
    return _ids_cache[path]


def _in_later_year(filename, missing, data_dir='../data'):
    """The ids in `missing` that now sit in a later year file of the same family.

    The move logs above only exist on the runner that made the moves. The
    re-poll workflow collapses re-opened postings too, and its logs and updated
    baseline die with its runner, so the next daily run saw its 308 moves of
    2026-11-01 as 22 lost job ids (issue #707). This checks the data instead:
    a posting gone from historical_jobs_2024 but present in historical_jobs_2025
    moved. An id gone from every year file is still lost. Backups and
    current_jobs files never match YEAR_FILE, so they get no allowance.
    """
    m = YEAR_FILE.match(filename)
    if not m or not missing:
        return set()
    prefix, year = m.group(1), int(m.group(2))
    found = set()
    for path in sorted(glob.glob(os.path.join(data_dir, f'{prefix}_*.parquet'))):
        other = YEAR_FILE.match(os.path.basename(path))
        if other and other.group(1) == prefix and int(other.group(2)) > year:
            found |= missing & _cached_job_ids(path)
    return found


def check_no_data_loss():
    """Ensure historical data hasn't been lost"""
    baseline_file = 'data_baseline.json'  # Store in update directory

    # If baseline doesn't exist, create it
    if not os.path.exists(baseline_file):
        print(f"{Colors.YELLOW}⚠️  Creating baseline file...{Colors.RESET}")
        create_baseline(baseline_file)
        print(f"{Colors.GREEN}✅ Baseline created.{Colors.RESET} Run tests again to check for regressions.")
        return True

    # Load baseline
    with open(baseline_file, 'r') as f:
        baseline = json.load(f)

    all_good = True
    moved, moves_ok = _moved_out(since=_baseline_time(baseline))
    if not moves_ok:
        all_good = False

    # Check each parquet file hasn't shrunk.
    #
    # NB: create_baseline() stores len(unique ids) under the name "row_counts",
    # so this must count DISTINCT ids too. Comparing it against
    # metadata.num_rows (as this did) compares jobs to rows, and the two differ
    # whenever a file carries duplicates: historical_jobs_2026 held 159,854
    # distinct ids in 160,552 rows, so the check reported a comfortable "grew"
    # and would have kept doing so while up to 698 real jobs went missing.
    for filename, baseline_count in baseline.get('row_counts', {}).items():
        filepath = f"../data/{filename}"
        if os.path.exists(filepath):
            try:
                current_count = _distinct_job_count(filepath)
                if current_count is None:
                    current_count = pq.ParquetFile(filepath).metadata.num_rows

                allowed = len(moved.get(filename, ()))
                base_ids = set(baseline.get('job_ids', {}).get(filename) or ())
                if current_count < baseline_count - allowed and base_ids:
                    gone = base_ids - _cached_job_ids(filepath) - moved.get(filename, set())
                    allowed += len(_in_later_year(filename, gone))
                if current_count < baseline_count - allowed:
                    print(f"{Colors.RED}❌ FAIL{Colors.RESET} {filename} shrunk: {baseline_count} → {current_count}"
                          + (f" (only {allowed} moved to a later year)" if allowed else ""))
                    all_good = False
                elif current_count < baseline_count:
                    print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {filename} {baseline_count} → {current_count}: "
                          f"{allowed} re-opened posting(s) moved to their latest year")
                elif current_count > baseline_count:
                    print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {filename} grew: {baseline_count} → {current_count}")
                else:
                    print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {filename} unchanged: {current_count} rows")
            except Exception as e:
                print(f"{Colors.RED}❌ FAIL{Colors.RESET} Could not check {filename}: {e}")
                all_good = False

    return all_good

def check_no_job_id_loss():
    """CRITICAL: Ensure no job IDs have been lost from any file.

    Reads only the control-number column to avoid OOM on large parquets.
    Warns loudly if a baseline-tracked file is missing from disk (not silently skipped).
    """
    baseline_file = 'data_baseline.json'

    if not os.path.exists(baseline_file):
        print(f"{Colors.YELLOW}⚠️  No baseline for job ID tracking yet{Colors.RESET}")
        return True

    with open(baseline_file, 'r') as f:
        baseline = json.load(f)

    if 'job_ids' not in baseline:
        print(f"{Colors.YELLOW}⚠️  Old baseline format - job IDs not tracked{Colors.RESET}")
        create_baseline(baseline_file)
        return True

    all_good = True
    total_lost_jobs = 0
    moved, _ = _moved_out(since=_baseline_time(baseline))

    print(f"\n{Colors.BLUE}Checking for lost job IDs...{Colors.RESET}")

    for filename, baseline_ids in baseline.get('job_ids', {}).items():
        filepath = f"../data/{filename}"

        if not os.path.exists(filepath):
            if baseline_ids:
                print(f"{Colors.RED}❌ FAIL{Colors.RESET} {filename} is in baseline but missing from disk — file may have been lost from R2")
                all_good = False
            continue

        if not baseline_ids:
            continue

        try:
            # Read only the ID column to avoid loading the full (potentially GB-sized) parquet
            current_ids = None
            for col in ('usajobsControlNumber', 'usajobs_control_number', 'PositionID'):
                try:
                    s = pd.read_parquet(filepath, columns=[col])[col]
                    current_ids = set(s.dropna().astype(str).unique())
                    break
                except Exception:
                    continue

            if current_ids is None:
                print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} {filename} - no known ID column found")
                continue

            baseline_set = set(baseline_ids)
            relocated = (baseline_set - current_ids) & moved.get(filename, set())
            relocated |= _in_later_year(filename, baseline_set - current_ids - relocated)
            lost_ids = baseline_set - current_ids - relocated
            if relocated:
                print(f"{Colors.GREEN}✅{Colors.RESET} {filename}: {len(relocated)} tracked "
                      f"ID(s) moved to a later year file (re-opened)")

            if lost_ids:
                print(f"{Colors.RED}❌ CRITICAL FAIL{Colors.RESET} {filename} LOST {len(lost_ids)} job IDs!")
                print(f"     First 10 lost IDs: {list(lost_ids)[:10]}")
                total_lost_jobs += len(lost_ids)
                all_good = False
            else:
                new_ids = current_ids - baseline_set
                if new_ids:
                    print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {filename} - No jobs lost (+{len(new_ids):,} new)")
                else:
                    print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {filename} - No jobs lost (unchanged)")

        except Exception as e:
            print(f"{Colors.RED}❌ FAIL{Colors.RESET} Could not check job IDs in {filename}: {e}")
            all_good = False

    if total_lost_jobs > 0:
        print(f"\n{Colors.RED}⚠️  CRITICAL: {total_lost_jobs} total job IDs lost across all files!{Colors.RESET}")
        print(f"{Colors.RED}This should NEVER happen with historical data!{Colors.RESET}")

    return all_good

def create_baseline(filepath):
    """Create baseline snapshot of current data.

    Stores only row counts (not full job ID lists) to keep the file small.
    The no-data-loss check uses row counts; the no-job-ID-loss check uses a
    small sentinel sample so we can detect corruption without a 70 MB JSON.
    """
    # The duplicate allowance is a ratchet — carry the old one forward so a
    # rewrite here can never hand back headroom the data no longer needs.
    prior_dupes = {}
    if os.path.exists(filepath):
        try:
            with open(filepath) as f:
                prior_dupes = json.load(f).get('duplicate_counts', {}) or {}
        except Exception:
            pass

    baseline = {
        'created_at': datetime.now().isoformat(),
        'row_counts': {},
        'duplicate_counts': {},
        'job_ids': {}  # Sentinel sample only — first 500 IDs per file
    }

    data_dir = '../data'
    for filename in os.listdir(data_dir):
        if filename.endswith('.parquet'):
            try:
                path = os.path.join(data_dir, filename)
                ids = _job_ids(path)  # coalesces both id spellings

                if ids is None:
                    df = pd.read_parquet(path)
                    baseline['row_counts'][filename] = len(df)
                    continue

                baseline['row_counts'][filename] = len(ids)
                baseline['job_ids'][filename] = sorted(ids)[:500]  # sentinel sample

                dupes = pq.ParquetFile(path).metadata.num_rows - len(ids)
                baseline['duplicate_counts'][filename] = min(
                    dupes, prior_dupes.get(filename, dupes))

            except Exception as e:
                print(f"Could not read {filename}: {e}")

    with open(filepath, 'w') as f:
        json.dump(baseline, f, indent=2)

def check_data_consistency():
    """Check for data consistency issues"""
    try:
        # Check current year files - use dynamic year
        current_year = datetime.now().year
        current_file = f'../data/current_jobs_{current_year}.parquet'
        historical_file = f'../data/historical_jobs_{current_year}.parquet'

        # Fall back to previous year if current year files don't exist
        if not os.path.exists(current_file):
            current_file = f'../data/current_jobs_{current_year - 1}.parquet'
        if not os.path.exists(historical_file):
            historical_file = f'../data/historical_jobs_{current_year - 1}.parquet'

        def load_ids(path):
            """Load just the ID column, preferring PositionID, then control
            number — loading the full file here is what OOM'd the runner."""
            available = pq.ParquetFile(path).schema_arrow.names
            ids = set()
            if 'PositionID' in available:
                ids = set(pd.read_parquet(path, columns=['PositionID'])['PositionID'].unique())
            # Check for control numbers if PositionID doesn't exist
            if not ids and 'usajobsControlNumber' in available:
                ids = set(pd.read_parquet(path, columns=['usajobsControlNumber'])['usajobsControlNumber'].unique())
            return ids

        # Current should be subset of or equal to historical for same year
        current_ids = load_ids(current_file)
        historical_ids = load_ids(historical_file)

        if current_ids and historical_ids:
            missing_in_historical = current_ids - historical_ids
            overlap = len(current_ids & historical_ids)
            print(f"{Colors.GREEN}✅ PASS{Colors.RESET} Data consistency check")
            print(f"     {len(missing_in_historical):,} current jobs not yet in historical (normal)")
            print(f"     {overlap:,} jobs appear in both files")
        else:
            print(f"{Colors.GREEN}✅ PASS{Colors.RESET} Could not check ID overlap (different schemas OK)")

        return True

    except Exception as e:
        print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} Could not check consistency: {e}")
        return True

def check_historical_monthly_coverage(min_jobs_per_month=2000):
    """Fail if any complete month in the last 13 months has suspiciously few historical records.

    A full month should have tens of thousands of jobs.  Fewer than min_jobs_per_month
    almost certainly means a collection gap, not a quiet month.

    The most recent complete month gets a WARN instead of FAIL (gives the pipeline
    one extra cycle to backfill before blocking R2 sync).
    """
    today = datetime.now()
    all_good = True

    # Load every year the 13-month window below reaches. In January that is
    # two calendar years back: January 2027 still checks December 2025.
    oldest_checked = pd.Period(today, freq='M') - 13
    years_needed = range(oldest_checked.year, today.year + 1)
    dfs = {}
    for yr in years_needed:
        path = f'../data/historical_jobs_{yr}.parquet'
        if os.path.exists(path):
            try:
                df = pd.read_parquet(path, columns=['positionOpenDate'])
                df['positionOpenDate'] = pd.to_datetime(df['positionOpenDate'], errors='coerce')
                df['month'] = df['positionOpenDate'].dt.to_period('M')
                dfs[yr] = df
            except Exception as e:
                print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} Could not load historical_{yr} for coverage check: {e}")

    if not dfs:
        print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} No historical parquets found for monthly coverage check")
        return True

    combined = pd.concat(dfs.values(), ignore_index=True)

    # Check each complete month from 2 months ago back to 13 months ago
    # (skip month 1 = last complete month → warn only; skip month 0 = current partial month)
    for months_ago in range(1, 14):
        # Compute target month
        target_month = today.month - months_ago
        target_year  = today.year
        while target_month <= 0:
            target_month += 12
            target_year  -= 1

        period = pd.Period(f'{target_year}-{target_month:02d}', freq='M')
        count  = (combined['month'] == period).sum()
        label  = f'Historical coverage {target_year}-{target_month:02d}'

        if count >= min_jobs_per_month:
            print(f"{Colors.GREEN}✅ PASS{Colors.RESET} {label} ({count:,} jobs)")
        elif months_ago == 1:
            # Most-recent complete month: warn only (still filling)
            print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} {label} only {count:,} jobs (threshold {min_jobs_per_month:,}) — may still be backfilling")
        else:
            print(f"{Colors.RED}❌ FAIL{Colors.RESET} {label} only {count:,} jobs (threshold {min_jobs_per_month:,}) — likely a collection gap")
            all_good = False

    return all_good

def run_tests():
    """Run all data integrity tests"""
    print(f"{Colors.BLUE}DATA INTEGRITY TESTS{Colors.RESET}")
    print(f"{Colors.BLUE}Run Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}{Colors.RESET}")

    all_passed = True

    current_year = datetime.now().year
    required_year = last_required_year(datetime.now().date())

    def not_due_yet(year, filename):
        """A just-started year with no file: nothing to check yet."""
        if year <= required_year or os.path.exists(f'../data/{filename}'):
            return False
        print(f"{Colors.YELLOW}⚠️  WARN{Colors.RESET} {filename} not there yet — {year} has only just started")
        return True

    # Test 1: Current data files exist and are valid
    print_header("1. CURRENT DATA FILES")

    current_files = [
        ('current_jobs_2024.parquet', 100, ['positionTitle'], 'Current jobs 2024'),
        ('current_jobs_2025.parquet', 100, ['positionTitle'], 'Current jobs 2025'),
    ]
    for year in range(2026, current_year + 1):
        filename = f'current_jobs_{year}.parquet'
        if not not_due_yet(year, filename):
            current_files.append((filename, 1, ['positionTitle'], f'Current jobs {year}'))

    for filename, min_rows, cols, desc in current_files:
        if not check_parquet_file(f'../data/{filename}', min_rows, cols, desc):
            all_passed = False

    # Test 2: Historical data files exist
    print_header("2. HISTORICAL DATA FILES")

    for year in range(2013, current_year + 1):
        filename = f'historical_jobs_{year}.parquet'
        if not_due_yet(year, filename):
            continue
        min_rows = 5 if year < 2015 else 10 if year < 2017 else 1000  # Early years have less data
        if year > required_year:
            min_rows = 1  # still filling
        if not check_parquet_file(f'../data/{filename}', min_rows,
                                   ['positionTitle'], f'Historical jobs {year}'):
            all_passed = False

    # Test 3: Data recency
    print_header("3. DATA RECENCY")

    # Current data should be no more than 7 days old
    current_year_file = f'../data/current_jobs_{current_year}.parquet'
    if os.path.exists(current_year_file):
        if not check_data_recency(current_year_file, 7, f'Current {current_year} data recency'):
            all_passed = False
    else:
        if not check_data_recency(f'../data/current_jobs_{current_year - 1}.parquet', 7, f'Current {current_year - 1} data recency'):
            all_passed = False

    # Historical data should also be recent
    hist_year_file = f'../data/historical_jobs_{current_year}.parquet'
    if os.path.exists(hist_year_file):
        if not check_data_recency(hist_year_file, 7, f'Historical {current_year} data recency'):
            all_passed = False

    # Test 4: No data loss
    print_header("4. REGRESSION TEST - NO DATA LOSS")
    if not check_no_data_loss():
        all_passed = False

    # Test 5: CRITICAL - No job ID loss
    print_header("5. CRITICAL TEST - NO JOB ID LOSS")
    if not check_no_job_id_loss():
        all_passed = False
        print(f"{Colors.RED}CRITICAL: Job IDs were lost! This must be fixed immediately!{Colors.RESET}")

    # Test 6: Data consistency
    print_header("6. DATA CONSISTENCY")
    if not check_data_consistency():
        all_passed = False

    # Test 7: Historical monthly coverage (catches collection gaps)
    print_header("7. HISTORICAL MONTHLY COVERAGE")
    if not check_historical_monthly_coverage():
        all_passed = False

    # Test 8: One row per job
    print_header("8. NO DUPLICATE CONTROL NUMBERS")
    if not check_no_duplicate_control_numbers():
        all_passed = False

    # Summary
    print_header("TEST SUMMARY")
    if all_passed:
        print(f"{Colors.GREEN}✅ ALL TESTS PASSED!{Colors.RESET}")
        print("Data integrity verified.")

        # Update baseline with new data (including job IDs)
        print(f"\n{Colors.BLUE}Updating baseline with current data...{Colors.RESET}")
        create_baseline('data_baseline.json')
        print(f"{Colors.GREEN}✅ Baseline updated for next run{Colors.RESET}")

        return 0
    else:
        print(f"{Colors.RED}❌ SOME TESTS FAILED!{Colors.RESET}")
        print("Please check the data update process.")
        return 1

if __name__ == "__main__":
    # Change to script directory
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    sys.exit(run_tests())
