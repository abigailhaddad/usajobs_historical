"""The repoll's year rotation, and the time it keeps back for a second try."""
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import repoll_rotation as rot
import repoll_status


def test_every_group_gets_a_turn_whenever_the_runs_actually_start():
    # Start times drift past midnight and some days have no run at all; the
    # day-of-year rotation skipped a group each time that happened.
    state, done = {}, []
    for i, day in enumerate([9, 10, 12, 13, 15, 16, 17, 19, 20, 22, 23, 25]):
        years = rot.pick(state, 2026)
        state = rot.record(state, years, True, f"2027-01-{day:02d}T0{i % 4}:00:00+00:00")
        done.append(tuple(years))
    assert sorted(done) == sorted(tuple(g) for g in rot.groups(2026))


def test_the_years_the_late_starts_skipped_go_first():
    assert rot.pick({}, 2026) == [2025]


def test_a_new_year_goes_first():
    assert rot.pick({}, 2027) == [2027]


def test_a_failed_run_is_retried_next_but_only_once():
    state = rot.record({}, [2021], False, "2026-12-10T00:00:00+00:00")
    assert rot.pick(state, 2026) == [2021]
    state = rot.record(state, [2021], False, "2026-12-11T00:00:00+00:00")
    assert rot.pick(state, 2026) == [2025]


def test_a_successful_retry_clears_the_flag():
    state = rot.record({}, [2021], False, "2026-12-10T00:00:00+00:00")
    state = rot.record(state, [2021], True, "2026-12-11T00:00:00+00:00")
    assert rot.pick(state, 2026) == [2025]


def test_main_pass_keeps_time_back_only_after_a_failure():
    assert repoll_status.main_pass_minutes(100, False) == 100
    assert repoll_status.main_pass_minutes(100, True) == 85
    assert repoll_status.main_pass_minutes(20, True) == 17


def test_a_run_that_hits_its_budget_still_retries_the_failed_dates(tmp_path, monkeypatch):
    dates = [f"2021-01-{d:02d}" for d in range(1, 11)]
    data = tmp_path / "data"
    data.mkdir()
    pd.DataFrame({"usajobsControlNumber": [1]}).to_parquet(data / "historical_jobs_2021.parquet")
    clock, calls = [0.0], []

    def fetch(date_str):
        calls.append(date_str)
        clock[0] += 30 * 60  # half an hour per date
        first_try_of_newest = date_str == dates[-1] and calls.count(date_str) == 1
        return (date_str, [], "503" if first_try_of_newest else None)

    monkeypatch.setattr(repoll_status, "DATA_DIR", str(data))
    monkeypatch.setattr(repoll_status, "__file__", str(tmp_path / "scripts" / "x.py"))
    monkeypatch.setattr(repoll_status, "get_nonfinal_dates", lambda p: dates)
    monkeypatch.setattr(repoll_status, "get_gap_dates", lambda *a, **k: [])
    monkeypatch.setattr(repoll_status, "fetch_date_worker", fetch)
    monkeypatch.setattr(repoll_status, "collapse_across_years", lambda *a, **k: [])
    monkeypatch.setattr(repoll_status.time, "time", lambda: clock[0])
    monkeypatch.setattr(repoll_status.time, "sleep", lambda s: None)
    monkeypatch.setattr(sys, "argv", ["x", "--years", "2021", "--workers", "1",
                                      "--skip-coverage-check", "--max-minutes", "100"])
    repoll_status.main()

    assert calls == [dates[-1], dates[-2], dates[-3], dates[-1]]
    assert (tmp_path / "logs" / "REPOLL_INCOMPLETE.txt").exists()
    assert not (tmp_path / "logs" / "REPOLL_DATE_ERRORS.txt").exists()
