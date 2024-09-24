"""Brute-force as-of oracle for the account dimension.

For every account and every calendar day the oracle scans the visible change events and takes
the one with the greatest effective date, breaking ties by recorded_at (the last entry wins).
It shares no logic with the SQL models, so agreement between the two is evidence, not tautology.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl

Attrs = tuple[str, str, str]
BATCH_FILE = re.compile(r"batch_(\d+)\.parquet$")


@dataclass(frozen=True)
class Event:
    change_id: str
    account_id: str
    effective_date: date
    recorded_at: datetime
    attrs: Attrs
    batch_id: int = 0


def batch_files(data_dir: Path, max_batch: int | None = None) -> list[Path]:
    files = []
    for path in sorted((Path(data_dir) / "changes").glob("batch_*.parquet")):
        match = BATCH_FILE.search(path.name)
        if match and (max_batch is None or int(match.group(1)) <= max_batch):
            files.append(path)
    return files


def load_events(data_dir: Path, max_batch: int | None = None) -> list[Event]:
    files = batch_files(data_dir, max_batch)
    if not files:
        raise FileNotFoundError(f"no change batches under {Path(data_dir) / 'changes'}")
    frame = pl.concat([pl.read_parquet(f) for f in files])
    if max_batch is not None:
        frame = frame.filter(pl.col("batch_id") <= max_batch)
    return [
        Event(
            r["change_id"],
            r["account_id"],
            r["effective_date"],
            r["recorded_at"],
            (r["territory_id"], r["rep_id"], r["segment"]),
            r["batch_id"],
        )
        for r in frame.iter_rows(named=True)
    ]


def as_of(events: list[Event], day: date) -> Attrs | None:
    """Attributes in force on ``day`` for one account's events, or None before the first one."""
    best: Event | None = None
    for event in events:
        if event.effective_date > day:
            continue
        key = (event.effective_date, event.recorded_at, event.change_id)
        if best is None or key > (best.effective_date, best.recorded_at, best.change_id):
            best = event
    return best.attrs if best else None


def oracle_days(events: list[Event], start: date, end: date) -> dict[tuple[str, date], Attrs]:
    by_account: dict[str, list[Event]] = defaultdict(list)
    for event in events:
        by_account[event.account_id].append(event)
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    truth: dict[tuple[str, date], Attrs] = {}
    for account_id, account_events in by_account.items():
        for day in days:
            attrs = as_of(account_events, day)
            if attrs is not None:
                truth[(account_id, day)] = attrs
    return truth


def expand_dimension(
    con: duckdb.DuckDBPyConnection, table: str, start: date, end: date
) -> tuple[list[tuple[str, date, Attrs]], int]:
    """Expand a type 2 table to one row per account and day; also return the row count."""
    rows = con.execute(
        f"""
        select d.account_id, cast(g.day as date), d.territory_id, d.rep_id, d.segment
        from {table} as d
        inner join generate_series(?::date, ?::date, interval 1 day) as g(day)
            on cast(g.day as date) >= d.valid_from and cast(g.day as date) < d.valid_to
        where d.account_id <> 'unknown'
        """,
        [start, end],
    ).fetchall()
    return [(r[0], r[1], (r[2], r[3], r[4])) for r in rows], len(rows)


@dataclass
class OracleReport:
    table: str
    accounts: int
    account_days: int  # account-days with a known state that were compared with the dimension
    mismatches: int
    examples: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.mismatches == 0


def compare(
    table: str,
    expanded: list[tuple[str, date, Attrs]],
    truth: dict[tuple[str, date], Attrs],
    n_accounts: int,
) -> OracleReport:
    seen: dict[tuple[str, date], list[Attrs]] = defaultdict(list)
    for account_id, day, attrs in expanded:
        seen[(account_id, day)].append(attrs)
    mismatched: list[str] = []
    for key in seen.keys() | truth.keys():
        got = seen.get(key, [])
        want = truth.get(key)
        if want is None or len(got) != 1 or got[0] != want:
            mismatched.append(f"{key[0]} {key[1]}: dimension={got or None} oracle={want}")
    mismatched.sort()
    return OracleReport(table, n_accounts, len(truth), len(mismatched), mismatched[:5])


def date_range(data_dir: Path, events: list[Event]) -> tuple[date, date]:
    start = min(e.effective_date for e in events)
    end = max(e.effective_date for e in events)
    invoices = Path(data_dir) / "invoices.parquet"
    if invoices.exists():
        last_invoice = pl.read_parquet(invoices)["invoice_date"].max()
        if last_invoice is not None:
            end = max(end, last_invoice)
    return start, end


def check_dimension(
    db_file: Path,
    data_dir: Path,
    table: str = "dim_account_scd2",
    max_batch: int | None = None,
    events: list[Event] | None = None,
) -> OracleReport:
    """Compare ``table`` expanded day by day with the brute-force oracle."""
    events = events if events is not None else load_events(data_dir, max_batch)
    start, end = date_range(data_dir, events)
    truth = oracle_days(events, start, end)
    con = duckdb.connect(str(db_file), read_only=True)
    try:
        expanded, _ = expand_dimension(con, table, start, end)
    finally:
        con.close()
    n_accounts = len({e.account_id for e in events})
    return compare(table, expanded, truth, n_accounts)
