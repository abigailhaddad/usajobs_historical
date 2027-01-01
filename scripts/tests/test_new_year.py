"""A new year's files are not required until the year has had time to fill."""

import os
import sys
from datetime import date, datetime

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from parquet_utils import last_required_year

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "update"))

import test_data_integrity as integrity


def test_new_year_files_not_required_in_the_first_two_weeks():
    assert last_required_year(date(2027, 1, 1)) == 2026
    assert last_required_year(date(2027, 1, 14)) == 2026


def test_new_year_files_required_from_january_15():
    assert last_required_year(date(2027, 1, 15)) == 2027
    assert last_required_year(date(2027, 12, 31)) == 2027


@pytest.mark.parametrize("today", [datetime(2027, 1, 1), datetime(2027, 2, 1),
                                   datetime(2027, 12, 31)])
def test_monthly_coverage_loads_every_year_its_window_reaches(today, tmp_path, monkeypatch):
    months = pd.period_range(end=pd.Period(today, freq="M") - 1, periods=13, freq="M")
    (tmp_path / "data").mkdir()
    (tmp_path / "update").mkdir()
    for year in sorted({m.year for m in months}):
        dates = [f"{m}-15" for m in months if m.year == year for _ in range(3)]
        pd.DataFrame({"positionOpenDate": dates}).to_parquet(
            tmp_path / "data" / f"historical_jobs_{year}.parquet")

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return today

    monkeypatch.setattr(integrity, "datetime", Frozen)
    monkeypatch.chdir(tmp_path / "update")
    assert integrity.check_historical_monthly_coverage(min_jobs_per_month=3)
