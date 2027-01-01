"""A new year's files are not required until the year has had time to fill."""

import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from parquet_utils import last_required_year


def test_new_year_files_not_required_in_the_first_two_weeks():
    assert last_required_year(date(2027, 1, 1)) == 2026
    assert last_required_year(date(2027, 1, 14)) == 2026


def test_new_year_files_required_from_january_15():
    assert last_required_year(date(2027, 1, 15)) == 2027
    assert last_required_year(date(2027, 12, 31)) == 2027
