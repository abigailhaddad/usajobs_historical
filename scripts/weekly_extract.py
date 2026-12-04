"""The small extract the weekly newsletter (abigailhaddad/usajobs-weekly) reads instead of the month files.

The newsletter used to read all 155 month files (11.5 GB) on every run to get one week of postings and the year of
open dates before it. What it needs is far less, so the publisher writes it beside the month files, in the same commit:

  weekly/recent.parquet   WEEK_COLUMNS (with the announcement text) of every posting opened in the last TEXT_DAYS
  weekly/history.parquet  HISTORY_COLUMNS of every posting opened in the last ROW_DAYS
  weekly/extract.json     what the two files cover (see `sidecar`), which the newsletter checks before it uses them

Each row also carries `sourceMonth`, the month file it was read from. That is what lets a day's publish replace only
the months it rebuilt and carry the rest over from the extract already on the dataset, and what lets the newsletter
read rows in month-file order (it keeps the first row of a control number that sits in two month files).

WEEK_COLUMNS and HISTORY_COLUMNS must equal usajobs-weekly's src/usajobs_weekly/data.py; that repo has a test that
pins its copy. The extract is a projection of the month files and nothing else: no value is computed or fixed here.

The newsletter's filter is `left(positionOpenDate, 10) >= start AND < end`, on the month files' own text dates, so
the extract keeps rows by the same expression.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import shutil
from pathlib import Path

VERSION = 1
PREFIX = "weekly"
RECENT = f"{PREFIX}/recent.parquet"
HISTORY = f"{PREFIX}/history.parquet"
SIDECAR = f"{PREFIX}/extract.json"

WEEK_COLUMNS = [
    "usajobsControlNumber", "positionTitle", "hiringAgencyName", "hiringDepartmentName", "hiringSubelementName",
    "payScale", "minimumGrade", "maximumGrade", "minimumSalary", "maximumSalary", "salaryType", "hiringPaths",
    "jobCategories", "positionOpeningStatus", "positionOpenDate", "positionCloseDate", "positionExpireDate",
    "announcementClosingTypeDescription", "positionLocations", "text",
]
HISTORY_COLUMNS = ["usajobsControlNumber", "positionOpenDate", "jobCategories"]

# The newsletter's history is the 365 days before its week; the week and its history need rows from
# (week_start - 365) on, and the newsletter runs for the last full week, so 400 days leaves a month of reruns.
ROW_DAYS = 400
# The week's text is most of the size (about 3 KB a posting compressed, ~5,500 postings a week). The newsletter
# builds the last full week on Tuesday; 28 days lets it be rebuilt for a few weeks, and no further.
TEXT_DAYS = 28

PARTS = {"recent": (RECENT, WEEK_COLUMNS, TEXT_DAYS), "history": (HISTORY, HISTORY_COLUMNS, ROW_DAYS)}
DOUBLE_COLUMNS = {"minimumSalary", "maximumSalary"}


class ExtractMismatch(RuntimeError):
    """The extract is not the same query over the month files. Nothing is uploaded."""


def cutoffs(as_of: dt.date) -> dict[str, str]:
    """{part: first open date kept}, as the YYYY-MM-DD the month files' dates compare against."""
    return {part: (as_of - dt.timedelta(days=days)).isoformat() for part, (_, _, days) in PARTS.items()}


def _type(column: str) -> str:
    return "DOUBLE" if column in DOUBLE_COLUMNS else "VARCHAR"


def _select(path: str, columns: list[str], cutoff: str, month: str, have: set[str]) -> str:
    """One month file's rows opened on or after cutoff, as the declared columns plus sourceMonth.

    A column the file lacks is NULL, as union_by_name reads it. Every column is cast to the type the publisher
    guarantees (check_types: VARCHAR, and DOUBLE for the two salaries), so a file's own type cannot change the
    union."""
    cast = [f"CAST({c} AS {_type(c)}) AS {c}" if c in have else f"CAST(NULL AS {_type(c)}) AS {c}" for c in columns]
    return (f"SELECT {', '.join(cast)}, '{month}' AS sourceMonth FROM read_parquet('{path}') "
            f"WHERE left(positionOpenDate, 10) >= '{cutoff}'")


def sha256_of(path) -> str:
    """The file's SHA-256, which is the `lfs.oid` the Hub lists for it: how the newsletter knows a month file is
    the one the extract was built from."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def changed_months(prior_info: dict, current: dict[str, str], carried: list[str]) -> list[str]:
    """Carried-over months whose month file on the dataset is no longer the one the earlier extract was built from
    (something else rewrote it: the re-fetch scripts), or that the earlier extract has no hash for. `current` is
    {month: sha256 the Hub lists}."""
    built = prior_info.get("month_sha256", {})
    return sorted(m for m in carried if built.get(m) is None or current.get(m) != built[m])


def _have(con, path: str) -> set[str]:
    return {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()}


def _stitch(parts: list[Path], dest: Path) -> None:
    """Concatenate pieces, in the order given, a batch at a time."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    writer = None
    try:
        for part in parts:
            pf = pq.ParquetFile(part)
            if writer is None:
                writer = pq.ParquetWriter(dest, pf.schema_arrow, compression="zstd", compression_level=12)
            for batch in pf.iter_batches(batch_size=2000):
                writer.write_table(pa.Table.from_batches([batch]).cast(writer.schema))
    finally:
        if writer is not None:
            writer.close()


def counts_sql(source: str, columns: list[str]) -> str:
    """rows and each column's non-null count, by sourceMonth, over a `source` that has a sourceMonth column."""
    nonnull = ", ".join(f"count({c}) AS n_{i}" for i, c in enumerate(columns))
    return f"SELECT sourceMonth, count(*) AS n, {nonnull} FROM {source} GROUP BY sourceMonth"


def _counts(con, sql: str, columns: list[str]) -> dict[str, list[int]]:
    return {r[0]: [int(x) for x in r[1:]] for r in con.execute(sql).fetchall()}


def _direct(con, source: str, columns: list[str], where: str, have: set[str] | None = None) -> list[int]:
    """[rows, non-null count of each column] over `source` rows matching `where`, counted straight off the source.
    A column the source lacks (`have` is its column set) counts 0, which is what NULL-filling it makes it."""
    nonnull = ", ".join(f"count({c})" if have is None or c in have else "0" for c in columns)
    return [int(x) for x in con.execute(f"SELECT count(*), {nonnull} FROM {source} WHERE {where}").fetchone()]


def build(con, out_dir: Path, months: list[str], as_of: dt.date, month_paths: dict[str, str] | None = None,
          fetch=None, release=None, prior: dict[str, str] | None = None, prior_info: dict | None = None,
          refetch=()) -> dict:
    """Write recent.parquet and history.parquet under out_dir/weekly covering every month in `months` (YYYY_MM).

    A month is read from its month file when `month_paths` has it (rebuilt this run) or, with no `prior` or when the
    month is in `refetch`, `fetch(month)` returns one (each file is fetched, projected and handed to `release(path)`
    before the next, so the dataset is never on disk at once). Otherwise it is carried over from `prior`, {part
    path: local copy of the extract on the dataset}, with the new cutoff applied, and `prior_info` (its sidecar)
    supplies the month file's hash. A month with no source is an error, not an empty month.

    Every month is checked as it is projected: rows opened on or after the cutoff, and the non-null count of each
    column, counted straight off the month file (or the earlier extract) must equal the same counts over the
    piece written. Then the stitched files are counted again, by month, against the pieces. Any difference raises
    ExtractMismatch and nothing is returned for upload. Pieces are written in sorted month order, so the files are
    in month-file order. Returns the sidecar."""
    month_paths = month_paths or {}
    refetch = set(refetch)
    nothing = [m for m in months if m not in month_paths and (not prior or m in refetch) and fetch is None]
    if nothing:
        raise ExtractMismatch(f"no month file and no earlier extract for {', '.join(nothing)}")
    cut = cutoffs(as_of)
    out_dir = Path(out_dir)
    (out_dir / PREFIX).mkdir(parents=True, exist_ok=True)
    tmp = out_dir / "extract_parts"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    pieces = {part: [] for part in PARTS}
    expected = {part: {} for part in PARTS}
    shas = {}
    try:
        for m in sorted(months):
            path = month_paths.get(m)
            fetched = False
            if path is None and fetch is not None and (not prior or m in refetch):
                path, fetched = fetch(m), True
            if path is not None:
                shas[m] = sha256_of(path)
            else:
                shas[m] = (prior_info or {}).get("month_sha256", {}).get(m)
            try:
                for part, (rel, columns, _) in PARTS.items():
                    where = f"left(positionOpenDate, 10) >= '{cut[part]}'"
                    piece = tmp / f"{part}_{m}.parquet"
                    if path is not None:
                        sql = _select(path, columns, cut[part], m, _have(con, path))
                        want = _direct(con, f"read_parquet('{path}')", columns, where, _have(con, path))
                        src = f"month file {m}"
                    else:
                        source = f"read_parquet('{prior[rel]}')"
                        sql = (f"SELECT {', '.join(columns)}, sourceMonth FROM {source} "
                               f"WHERE sourceMonth = '{m}' AND {where}")
                        want = _direct(con, source, columns, f"sourceMonth = '{m}' AND {where}")
                        src = f"the earlier extract for {m}"
                    con.execute(f"COPY ({sql}) TO '{piece}' (FORMAT parquet, COMPRESSION zstd)")
                    got = _direct(con, f"read_parquet('{piece}')", columns, "true")
                    if got != want:
                        raise ExtractMismatch(f"{part} {m}: {got[0]:,} rows written, {src} has {want[0]:,}; non-null "
                                              f"counts {got[1:]} vs {want[1:]}")
                    pieces[part].append(piece)
                    expected[part][m] = want
            finally:
                if fetched and release is not None:
                    release(path)
        for part, (rel, columns, _) in PARTS.items():
            _stitch(pieces[part], out_dir / rel)
            final = _counts(con, counts_sql(f"read_parquet('{out_dir / rel}')", columns), columns)
            want = {m: v for m, v in expected[part].items() if v[0]}
            if final != want:
                bad = sorted(m for m in set(final) | set(want) if final.get(m) != want.get(m))
                raise ExtractMismatch(f"{part}: the stitched file differs from its pieces for {', '.join(bad[:10])}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return sidecar(con, out_dir, months, as_of, shas=shas)


def sidecar(con, out_dir: Path, months: list[str], as_of: dt.date, shas: dict[str, str | None],
            now: dt.datetime | None = None) -> dict:
    """What the files cover. The newsletter refuses an extract that misses a month file, was built from a month
    file the dataset no longer has (month_sha256 against the Hub's listing), starts after the dates it needs, or
    has a different number of rows than recorded here."""
    cut = cutoffs(as_of)
    info = {"version": VERSION, "built_at": (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds"),
            "as_of": as_of.isoformat(), "months": sorted(months),
            "month_sha256": {m: shas[m] for m in sorted(months)},      # of each month file the extract was built from
            "parts": {}}
    for part, (rel, columns, days) in PARTS.items():
        by_month = _counts(con, counts_sql(f"read_parquet('{Path(out_dir) / rel}')", columns), columns)
        info["parts"][part] = {
            "file": rel, "columns": columns + ["sourceMonth"], "days": days, "open_date_from": cut[part],
            "rows": sum(v[0] for v in by_month.values()),
            "by_month": {m: v for m, v in sorted(by_month.items())},   # [rows, non-null count of each column]
        }
    return info


def write_sidecar(info: dict, out_dir: Path) -> Path:
    path = Path(out_dir) / SIDECAR
    path.write_text(json.dumps(info, indent=1) + "\n")
    return path


def audit(con, files: dict[str, str], info: dict, months: list[str], fetch, release=None) -> list[str]:
    """Problems found comparing a published extract (`files`: {part file: local path}, sidecar `info`) with the month
    files, one at a time (`fetch(month)` returns a local path; `release(path)` deletes it). Empty list: for every
    month file, the rows opened on or after each part's `open_date_from` and the non-null count of every column
    equal the extract's, and the extract has no rows for any other month. Used by --check-extract."""
    problems = []
    got = {}
    for part, (rel, columns, _) in PARTS.items():
        got[part] = _counts(con, counts_sql(f"read_parquet('{files[rel]}')", columns), columns)
        problems += [f"{part}: {got[part][m][0]:,} rows for {m}, not a month file" for m in sorted(set(got[part]) - set(months))]
    for m in sorted(months):
        path = fetch(m)
        try:
            for part, (rel, columns, _) in PARTS.items():
                where = f"left(positionOpenDate, 10) >= '{info['parts'][part]['open_date_from']}'"
                want = _direct(con, f"read_parquet('{path}')", columns, where, _have(con, path))
                have = got[part].get(m, [0] * len(want))
                if have != want:
                    problems.append(f"{part} {m}: extract {have[0]:,} rows vs month file {want[0]:,}; non-null "
                                    f"{have[1:]} vs {want[1:]}")
        finally:
            if release is not None:
                release(path)
    return problems


def check_sidecar_covers(info: dict, months_on_dataset: set[str]) -> list[str]:
    """Months with a file on the dataset that an earlier extract's sidecar does not cover."""
    return sorted(m for m in months_on_dataset if m not in set(info.get("months", [])))
