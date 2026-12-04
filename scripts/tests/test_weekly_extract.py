"""Tests for weekly_extract.py, the small file the weekly newsletter reads instead of the month files.

What has to hold: the extract is exactly the month files' rows opened on or after a cutoff, restricted to the
newsletter's columns; replacing one month from an earlier extract gives the same files as building everything again;
and a difference of even one row, or one non-null value, refuses to produce an extract.
"""
import datetime as dt
import os
import sys
from types import SimpleNamespace

import duckdb
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import publish_to_huggingface as pth
import weekly_extract as wx

AS_OF = dt.date(2026, 12, 4)


def month_file(tmp_path, month, rows, drop_columns=()):
    """A month file with every WEEK_COLUMN plus two the extract must leave out. rows: (cn, open date, text)."""
    con = duckdb.connect()
    values = ", ".join(
        f"('{cn}', 'Title {cn}', 'Agency', 'Dept', 'Sub', 'GS', '07', '09', 50000.5, 90000.0, 'PA', 'Public', "
        f"'[2210]', 'Open', {f"'{od}'" if od else 'NULL'}, '2026-12-31', NULL, 'Open until', 'Here', "
        f"{f"'{text}'" if text else 'NULL'}, 'not wanted', 7)" for cn, od, text in rows)
    path = tmp_path / f"{month}.parquet"
    con.execute(f"""COPY (SELECT * FROM (VALUES {values}) t(usajobsControlNumber, positionTitle, hiringAgencyName,
        hiringDepartmentName, hiringSubelementName, payScale, minimumGrade, maximumGrade, minimumSalary,
        maximumSalary, salaryType, hiringPaths, jobCategories, positionOpeningStatus, positionOpenDate,
        positionCloseDate, positionExpireDate, announcementClosingTypeDescription, positionLocations, text,
        announcementNumber, agencyLevel)) TO '{path}' (FORMAT parquet)""")
    if drop_columns:
        keep = [c for c in wx.WEEK_COLUMNS + ["announcementNumber", "agencyLevel"] if c not in drop_columns]
        out = tmp_path / f"{month}_cut.parquet"
        con.execute(f"COPY (SELECT {', '.join(keep)} FROM read_parquet('{path}')) TO '{out}' (FORMAT parquet)")
        return str(out)
    return str(path)


def read(path, columns="*"):
    return duckdb.connect().execute(f"SELECT {columns} FROM read_parquet('{path}')").fetchall()


@pytest.fixture
def months(tmp_path):
    return {
        # opened 2025-01-01 is before both cutoffs (400 and 28 days before AS_OF)
        "2025_01": month_file(tmp_path, "2025_01", [("1", "2025-01-01", "old text"), ("2", None, "no date")]),
        # an old month file holding a posting whose open date moved to 2026-11-30 (inside both windows)
        "2025_12": month_file(tmp_path, "2025_12", [("3", "2026-11-30", "moved"), ("4", "2025-12-30", "x")]),
        "2026_11": month_file(tmp_path, "2026_11", [("5", "2026-11-02", "november"), ("6", "2026-11-20T00:00:00", "t")]),
        "2026_12": month_file(tmp_path, "2026_12", [("7", "2026-12-01", "dec"), ("8", "2026-12-03", None)]),
    }


def test_the_extract_is_the_month_files_rows_in_the_window_and_only_the_newsletters_columns(tmp_path, months):
    out = tmp_path / "out"
    info = wx.build(duckdb.connect(), out, sorted(months), AS_OF, month_paths=months)
    recent = read(out / wx.RECENT, "usajobsControlNumber, sourceMonth, text")
    # 28 days before 2026-12-04 is 2026-11-06: posting 5 (11-02) is out of the recent file, in the history file
    assert recent == [("3", "2025_12", "moved"), ("6", "2026_11", "t"), ("7", "2026_12", "dec"), ("8", "2026_12", None)]
    assert [r[0] for r in read(out / wx.HISTORY, "usajobsControlNumber")] == ["3", "4", "5", "6", "7", "8"]
    cols = [r[0] for r in duckdb.connect().execute(f"DESCRIBE SELECT * FROM read_parquet('{out / wx.RECENT}')").fetchall()]
    assert cols == wx.WEEK_COLUMNS + ["sourceMonth"]          # not announcementNumber or agencyLevel
    hist = [r[0] for r in duckdb.connect().execute(f"DESCRIBE SELECT * FROM read_parquet('{out / wx.HISTORY}')").fetchall()]
    assert hist == wx.HISTORY_COLUMNS + ["sourceMonth"]
    assert info["parts"]["recent"]["rows"] == 4 and info["parts"]["history"]["rows"] == 6
    assert info["months"] == sorted(months)
    assert info["parts"]["recent"]["open_date_from"] == "2026-11-06"
    assert info["parts"]["history"]["open_date_from"] == "2025-10-30"


def test_a_row_with_no_open_date_is_never_kept(tmp_path, months):
    out = tmp_path / "out"
    wx.build(duckdb.connect(), out, sorted(months), AS_OF, month_paths=months)
    assert "2" not in [r[0] for r in read(out / wx.HISTORY, "usajobsControlNumber")]


def test_a_column_a_month_file_lacks_is_null(tmp_path, months):
    months["2026_12"] = month_file(tmp_path, "2026_12", [("7", "2026-12-01", "dec")],
                                   drop_columns={"positionExpireDate", "hiringSubelementName"})
    out = tmp_path / "out"
    wx.build(duckdb.connect(), out, sorted(months), AS_OF, month_paths=months)
    assert read(out / wx.RECENT, "hiringSubelementName, positionExpireDate, minimumSalary")[-1] == (None, None, 50000.5)


def test_replacing_one_month_from_the_earlier_extract_equals_building_everything_again(tmp_path, months):
    first = tmp_path / "first"
    first_info = wx.build(duckdb.connect(), first, sorted(months), AS_OF, month_paths=months)
    # December gains a posting and loses another, and a day passes (the windows move)
    months["2026_12"] = month_file(tmp_path, "2026_12b", [("7", "2026-12-01", "dec"), ("9", "2026-12-04", "new")])
    later = AS_OF + dt.timedelta(days=3)
    prior = {wx.RECENT: str(first / wx.RECENT), wx.HISTORY: str(first / wx.HISTORY)}
    carried, full = tmp_path / "carried", tmp_path / "full"
    got = wx.build(duckdb.connect(), carried, sorted(months), later, month_paths={"2026_12": months["2026_12"]},
                   prior=prior, prior_info=first_info)
    want = wx.build(duckdb.connect(), full, sorted(months), later, month_paths=months)
    for rel in (wx.RECENT, wx.HISTORY):
        assert read(carried / rel) == read(full / rel)       # same rows in the same order
    assert got["month_sha256"] == want["month_sha256"]       # carried months keep the hash they were built from
    assert got["month_sha256"]["2026_12"] == wx.sha256_of(months["2026_12"]) != first_info["month_sha256"]["2026_12"]


def test_a_carried_month_whose_file_changed_since_the_extract_was_built_is_found(tmp_path, months):
    info = wx.build(duckdb.connect(), tmp_path / "out", sorted(months), AS_OF, month_paths=months)
    current = dict(info["month_sha256"])
    assert wx.changed_months(info, current, ["2025_12", "2026_11"]) == []
    current["2026_11"] = "0" * 64                          # rewritten on the dataset by something else
    assert wx.changed_months(info, current, ["2025_12", "2026_11"]) == ["2026_11"]
    assert wx.changed_months({"month_sha256": {}}, current, ["2025_12"]) == ["2025_12"]    # never hashed: not trusted


def test_a_changed_carried_month_is_read_again_and_the_rest_carried(tmp_path, months):
    first = tmp_path / "first"
    info = wx.build(duckdb.connect(), first, sorted(months), AS_OF, month_paths=months)
    prior = {wx.RECENT: str(first / wx.RECENT), wx.HISTORY: str(first / wx.HISTORY)}
    months["2026_11"] = month_file(tmp_path, "2026_11c", [("5", "2026-11-02", "n"), ("6", "2026-11-20", "REFETCHED")])
    fetched = []
    out = tmp_path / "out"
    new = wx.build(duckdb.connect(), out, sorted(months), AS_OF, prior=prior, prior_info=info, refetch=["2026_11"],
                   fetch=lambda m: (fetched.append(m), months[m])[1])
    assert fetched == ["2026_11"]
    assert ("6", "REFETCHED") in read(out / wx.RECENT, "usajobsControlNumber, text")
    assert new["month_sha256"]["2026_11"] == wx.sha256_of(months["2026_11"])
    assert new["month_sha256"]["2025_12"] == info["month_sha256"]["2025_12"]


def test_a_month_with_neither_a_file_nor_an_earlier_extract_is_refused(tmp_path, months):
    with pytest.raises(wx.ExtractMismatch, match="2025_01"):
        wx.build(duckdb.connect(), tmp_path / "out", sorted(months), AS_OF, month_paths={m: p for m, p in months.items() if m != "2025_01"})


def test_one_dropped_row_refuses(tmp_path, months, monkeypatch):
    real = wx._select
    monkeypatch.setattr(wx, "_select", lambda *a: real(*a) + " AND usajobsControlNumber <> '7'")
    with pytest.raises(wx.ExtractMismatch, match="2026_12"):
        wx.build(duckdb.connect(), tmp_path / "out", sorted(months), AS_OF, month_paths=months)


def test_one_changed_value_refuses(tmp_path, months, monkeypatch):
    real = wx._select
    # same rows, but a title blanked: only the non-null counts can see it
    monkeypatch.setattr(wx, "_select", lambda p, cols, *a: real(p, cols, *a).replace("CAST(positionTitle AS VARCHAR) AS positionTitle", "CAST(NULL AS VARCHAR) AS positionTitle"))
    with pytest.raises(wx.ExtractMismatch, match="non-null"):
        wx.build(duckdb.connect(), tmp_path / "out", sorted(months), AS_OF, month_paths=months)


def test_a_full_build_fetches_each_month_file_and_releases_it_before_the_next(tmp_path, months):
    log = []
    wx.build(duckdb.connect(), tmp_path / "out", sorted(months), AS_OF,
             fetch=lambda m: (log.append(("fetch", m)), months[m])[1], release=lambda p: log.append(("release", p)))
    assert [e[0] for e in log] == ["fetch", "release"] * 4
    assert [e[1] for e in log if e[0] == "fetch"] == sorted(months)


def test_the_audit_passes_on_the_same_month_files_and_names_a_changed_month(tmp_path, months):
    out = tmp_path / "out"
    info = wx.build(duckdb.connect(), out, sorted(months), AS_OF, month_paths=months)
    files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
    assert wx.audit(duckdb.connect(), files, info, sorted(months), fetch=lambda m: months[m]) == []
    months["2026_11"] = month_file(tmp_path, "2026_11b", [("5", "2026-11-02", "november")])    # lost posting 6
    problems = wx.audit(duckdb.connect(), files, info, sorted(months), fetch=lambda m: months[m])
    assert problems and all("2026_11" in p for p in problems)


def test_the_audit_finds_rows_for_a_month_that_is_not_a_month_file(tmp_path, months):
    out = tmp_path / "out"
    info = wx.build(duckdb.connect(), out, sorted(months), AS_OF, month_paths=months)
    files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
    problems = wx.audit(duckdb.connect(), files, info, [m for m in sorted(months) if m != "2026_12"], fetch=lambda m: months[m])
    assert any("2026_12" in p and "not a month file" in p for p in problems)


def test_an_extract_whose_sidecar_misses_a_month_file_is_reported():
    assert wx.check_sidecar_covers({"months": ["2026_10", "2026_11"]}, {"2026_10", "2026_11", "2026_12"}) == ["2026_12"]


def test_the_columns_are_the_newsletters():
    # usajobs-weekly src/usajobs_weekly/data.py WEEK_COLUMNS / HISTORY_COLUMNS; change both repos together
    assert len(wx.WEEK_COLUMNS) == 20 and wx.WEEK_COLUMNS[0] == "usajobsControlNumber" and wx.WEEK_COLUMNS[-1] == "text"
    assert wx.HISTORY_COLUMNS == ["usajobsControlNumber", "positionOpenDate", "jobCategories"]
    assert set(wx.HISTORY_COLUMNS) <= set(wx.WEEK_COLUMNS)


class TestPrepareExtract:
    """The publisher's step: which months come from where, and what a failure does."""

    def args(self, **kw):
        return SimpleNamespace(repo="r/x", rebuild_extract=kw.get("rebuild", False))

    @pytest.fixture(autouse=True)
    def sandbox(self, tmp_path, monkeypatch):
        monkeypatch.setattr(pth, "BUILD_DIR", tmp_path / "build")
        monkeypatch.setattr(pth, "WARNING_FILE", tmp_path / "warn.txt")
        (tmp_path / "build" / "data").mkdir(parents=True)

    def written(self, tmp_path, month, rows):
        built = month_file(tmp_path, f"w{month}", rows)
        dest = pth.BUILD_DIR / pth.month_file(month)
        dest.write_bytes(open(built, "rb").read())

    def test_no_extract_on_the_dataset_and_no_rebuild_flag_warns_and_builds_none(self, tmp_path, monkeypatch):
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (None, None))
        self.written(tmp_path, "2026-12", [("7", "2026-12-01", "dec")])
        ops, info = pth.prepare_extract(self.args(), None, {"2026-11"}, ["2026-12"], today=AS_OF)
        assert ops == [] and info is None
        assert "--rebuild-extract" in (tmp_path / "warn.txt").read_text()

    def test_a_dataset_month_the_earlier_extract_does_not_cover_warns_and_builds_none(self, tmp_path, monkeypatch):
        out = tmp_path / "prev"
        m = {"2026_11": month_file(tmp_path, "p11", [("5", "2026-11-10", "n")])}
        info = wx.build(duckdb.connect(), out, ["2026_11"], AS_OF, month_paths=m)
        files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (files, info))
        self.written(tmp_path, "2026-12", [("7", "2026-12-01", "dec")])
        ops, got = pth.prepare_extract(self.args(), None, {"2026-10", "2026-11"}, ["2026-12"], today=AS_OF)
        assert ops == [] and got is None
        assert "2026_10" in (tmp_path / "warn.txt").read_text()

    def test_a_daily_update_replaces_the_written_month_and_carries_the_rest(self, tmp_path, monkeypatch):
        out = tmp_path / "prev"
        m = {"2026_11": month_file(tmp_path, "p11", [("5", "2026-11-10", "n")]),
             "2026_12": month_file(tmp_path, "p12", [("7", "2026-12-01", "dec")])}
        info = wx.build(duckdb.connect(), out, sorted(m), AS_OF, month_paths=m)
        files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (files, info))
        monkeypatch.setattr(pth, "month_hashes", lambda repo, token: info["month_sha256"])
        self.written(tmp_path, "2026-12", [("7", "2026-12-01", "dec"), ("9", "2026-12-04", "new")])
        ops, got = pth.prepare_extract(self.args(), None, {"2026-11", "2026-12"}, ["2026-12"], today=AS_OF)
        assert sorted(o.path_in_repo for o in ops) == sorted([wx.RECENT, wx.HISTORY, wx.SIDECAR])
        assert got["parts"]["recent"]["rows"] == 3
        assert [r[0] for r in read(pth.BUILD_DIR / wx.RECENT, "usajobsControlNumber")] == ["5", "7", "9"]

    def test_nothing_written_and_a_covering_extract_uploads_nothing(self, tmp_path, monkeypatch):
        out = tmp_path / "prev"
        m = {"2026_11": month_file(tmp_path, "p11", [("5", "2026-11-10", "n")])}
        info = wx.build(duckdb.connect(), out, ["2026_11"], AS_OF, month_paths=m)
        files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (files, info))
        monkeypatch.setattr(pth, "month_hashes", lambda repo, token: info["month_sha256"])
        assert pth.prepare_extract(self.args(), None, {"2026-11"}, [], today=AS_OF) == ([], None)
        assert not (tmp_path / "warn.txt").exists()

    def test_a_month_file_changed_behind_the_extracts_back_is_read_again_even_when_nothing_was_written(
            self, tmp_path, monkeypatch):
        out = tmp_path / "prev"
        m = {"2026_11": month_file(tmp_path, "p11", [("5", "2026-11-10", "old text")])}
        info = wx.build(duckdb.connect(), out, ["2026_11"], AS_OF, month_paths=m)
        files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (files, info))
        monkeypatch.setattr(pth, "month_hashes", lambda repo, token: {"2026_11": "f" * 64})
        refetched = month_file(tmp_path, "r11", [("5", "2026-11-10", "new text")])
        monkeypatch.setattr(pth, "download_month", lambda repo, month, token: refetched)
        ops, got = pth.prepare_extract(self.args(), None, {"2026-11"}, [], today=AS_OF)
        assert ops and got["month_sha256"]["2026_11"] == wx.sha256_of(refetched)
        assert read(pth.BUILD_DIR / wx.RECENT, "text") == [("new text",)]

    def test_a_mismatch_uploads_no_extract_and_warns(self, tmp_path, monkeypatch):
        monkeypatch.setattr(wx, "build", lambda *a, **k: (_ for _ in ()).throw(wx.ExtractMismatch("recent 2026_12: 1 vs 2")))
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: ({}, {"months": ["2026_12"]}))
        monkeypatch.setattr(pth, "month_hashes", lambda repo, token: {})
        self.written(tmp_path, "2026-12", [("7", "2026-12-01", "dec")])
        ops, info = pth.prepare_extract(self.args(), None, {"2026-12"}, ["2026-12"], today=AS_OF)
        assert ops == [] and info is None
        assert "REFUSED the weekly extract" in (tmp_path / "warn.txt").read_text()


class TestCheckExtract:
    def setup(self, tmp_path, monkeypatch, months, change=False):
        out = tmp_path / "out"
        info = wx.build(duckdb.connect(), out, sorted(months), AS_OF, month_paths=months)
        files = {wx.RECENT: str(out / wx.RECENT), wx.HISTORY: str(out / wx.HISTORY)}
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (files, info))
        monkeypatch.setattr(pth, "dataset_months", lambda repo, token: {m.replace("_", "-") for m in months})
        if change:
            months = {**months, "2026_12": month_file(tmp_path, "chg", [("7", "2026-12-01", "dec")])}
        monkeypatch.setattr(pth, "download_month", lambda repo, month, token: months[month.replace("-", "_")])
        monkeypatch.setattr(pth, "BUILD_DIR", tmp_path / "build")
        return SimpleNamespace(repo="r/x")

    def test_identical_exits_zero(self, tmp_path, monkeypatch, months):
        assert pth.check_extract(self.setup(tmp_path, monkeypatch, months), None) == 0

    def test_a_changed_month_file_exits_one(self, tmp_path, monkeypatch, months, capsys):
        assert pth.check_extract(self.setup(tmp_path, monkeypatch, months, change=True), None) == 1
        assert "MISMATCH" in capsys.readouterr().out

    def test_no_extract_exits_one(self, monkeypatch):
        monkeypatch.setattr(pth, "download_extract", lambda repo, token: (None, None))
        assert pth.check_extract(SimpleNamespace(repo="r/x"), None) == 1
