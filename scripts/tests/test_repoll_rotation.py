"""The repoll's year rotation, and the time it keeps back for a second try."""
import os
import sys
from datetime import date, timedelta

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import repoll_rotation as rot
import repoll_status


TODAY = date(2026, 12, 9)


def test_no_group_waits_much_past_its_interval_over_a_year():
    # One run a day, with every 5th day missed.
    state, last, worst = {}, {}, {}
    day = date(2027, 1, 1)
    for i in range(500):
        day += timedelta(days=1)
        if i % 5 == 0:
            continue
        years = tuple(rot.pick(state, day))
        if years in last and i > 120:  # after the backlog from the seed
            worst[years] = max(worst.get(years, 0), (day - last[years]).days)
        last[years] = day
        state = rot.record(state, years, True, day.isoformat())
    assert set(worst) == {tuple(g) for g in rot.groups(day.year)}
    assert max(worst.values()) <= 40, worst
    assert worst[(day.year,)] <= 6, worst
    assert worst[(day.year - 1,)] <= 11, worst


def test_the_most_overdue_group_goes_first():
    assert rot.pick({}, TODAY) == [2025]  # 21 days into a 7-day interval


def test_a_new_year_goes_first():
    assert rot.pick({}, date(2027, 1, 2)) == [2027]


def test_a_failed_run_is_retried_next_but_only_once():
    state = rot.record({}, [2021], False, "2026-12-09T00:00:00+00:00")
    assert rot.pick(state, TODAY) == [2021]
    state = rot.record(state, [2021], False, "2026-12-09T01:00:00+00:00")
    assert rot.pick(state, TODAY) == [2025]


def test_a_successful_retry_clears_the_flag():
    state = rot.record({}, [2021], False, "2026-12-09T00:00:00+00:00")
    state = rot.record(state, [2021], True, "2026-12-09T01:00:00+00:00")
    assert rot.pick(state, TODAY) == [2025]


def test_only_a_problem_seen_twice_is_worth_an_issue():
    first = ["2021-02-01", "2021-02-02"]
    assert rot.repeated_problems({}, [2021], first, True) == []
    state = rot.record({}, [2021], False, "2026-12-09", first, True)
    assert rot.repeated_problems(state, [2021], ["2021-03-01"], False) == []
    lines = rot.repeated_problems(state, [2021], ["2021-02-02", "2021-03-01"], True)
    assert len(lines) == 2 and "2021-02-02" in lines[0]


def test_markers_are_read_as_the_repoll_writes_them(tmp_path):
    assert rot.read_markers(str(tmp_path)) == ([], False, True)
    repoll_status.write_date_error_marker(
        {"2021-02-08": "503 Service Unavailable after 5 attempts"}, [2021], str(tmp_path))
    assert rot.read_markers(str(tmp_path)) == (["2021-02-08"], False, False)


def test_a_whole_batch_of_503s_is_an_outage():
    down = "503 Service Unavailable after 5 attempts"
    assert repoll_status.is_outage([down] * 4, 4)
    assert not repoll_status.is_outage([down] * 3 + [None], 4)
    assert not repoll_status.is_outage([down] * 2, 4)  # short last batch
    assert not repoll_status.is_outage(["boom"] * 4, 4)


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


def test_the_run_pauses_after_a_batch_of_503s_then_recovers(tmp_path, monkeypatch):
    dates = [f"2021-01-{d:02d}" for d in range(1, 5)]
    data = tmp_path / "data"
    data.mkdir()
    pd.DataFrame({"usajobsControlNumber": [1]}).to_parquet(data / "historical_jobs_2021.parquet")
    waits = []

    def fetch(date_str):
        down = date_str in dates[-2:] and not waits  # first batch, before any wait
        return (date_str, [], "503 Service Unavailable after 5 attempts" if down else None)

    monkeypatch.setattr(repoll_status, "DATA_DIR", str(data))
    monkeypatch.setattr(repoll_status, "__file__", str(tmp_path / "scripts" / "x.py"))
    monkeypatch.setattr(repoll_status, "get_nonfinal_dates", lambda p: dates)
    monkeypatch.setattr(repoll_status, "get_gap_dates", lambda *a, **k: [])
    monkeypatch.setattr(repoll_status, "fetch_date_worker", fetch)
    monkeypatch.setattr(repoll_status, "collapse_across_years", lambda *a, **k: [])
    monkeypatch.setattr(repoll_status.time, "sleep", waits.append)
    monkeypatch.setattr(sys, "argv", ["x", "--years", "2021", "--workers", "2",
                                      "--skip-coverage-check"])
    repoll_status.main()

    assert waits[0] == repoll_status.OUTAGE_PAUSE_SECONDS
    assert not (tmp_path / "logs" / "REPOLL_DATE_ERRORS.txt").exists()
