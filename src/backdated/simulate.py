"""Batch-by-batch simulation of the incremental dimension.

Batches are released one at a time through the ``max_batch`` variable. After each batch the
simulation checks that

* ``dim_account_scd2_incr`` equals the full-refresh ``dim_account_scd2`` (EXCEPT both ways),
* both equal the brute-force as-of oracle, day by day,
* exactly the accounts with events in that batch carry the new ``last_batch_id``, and
* every other account's rows are untouched.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb
import polars as pl

from . import oracle
from .dbt_run import DbtError, db_path, run_dbt

DIM_SELECT = [
    "stg_account_changes",
    "stg_territories",
    "stg_reps",
    "int_account_change_events",
    "dim_account_scd2",
    "dim_account_scd2_incr",
]
OPEN_END = "9999-12-31"
Row = tuple


@dataclass
class BatchResult:
    batch: int
    touched: int
    re_split: int
    rows_rewritten: int
    except_incr_minus_full: int
    except_full_minus_incr: int
    oracle_mismatches_incr: int
    oracle_mismatches_full: int
    last_batch_ok: bool
    untouched_unchanged: bool
    dbt_ok: bool

    @property
    def incr_equals_full(self) -> bool:
        return self.except_incr_minus_full == 0 and self.except_full_minus_incr == 0

    @property
    def oracle_mismatches(self) -> int:
        return self.oracle_mismatches_incr + self.oracle_mismatches_full

    @property
    def ok(self) -> bool:
        return (
            self.dbt_ok
            and self.incr_equals_full
            and self.oracle_mismatches == 0
            and self.last_batch_ok
            and self.untouched_unchanged
        )


def _rows_by_account(con: duckdb.DuckDBPyConnection, table: str) -> dict[str, set[Row]]:
    out: dict[str, set[Row]] = {}
    sql = f"""
        select account_id, account_sk, territory_id, rep_id, segment, valid_from, valid_to,
               version_no, is_current, last_batch_id
        from {table}
    """
    for row in con.execute(sql).fetchall():
        out.setdefault(row[0], set()).add(tuple(row))
    return out


def _re_split(before: set[Row], after: set[Row], backdated: set[date]) -> bool:
    """True when history that was already loaded gets cut differently.

    ``backdated`` holds the effective dates of this batch's events for the account that took
    effect before the day they were recorded. An account is re-split when a version it already
    had disappears or changes attributes, or when one of those backdated events opened a new
    version, so days that earlier loads attributed to one version now belong to another. A change
    recorded on its effective date merely extends history.
    """
    if not before:
        return False

    def key(row: Row) -> tuple:
        return (row[5], row[2], row[3], row[4])

    before_keys = {key(r) for r in before}
    after_keys = {key(r) for r in after}
    if not before_keys <= after_keys:
        return True
    return any(k[0] in backdated for k in after_keys - before_keys)


def batch_accounts(data_dir: Path, batch: int) -> set[str]:
    frame = pl.read_parquet(Path(data_dir) / "changes" / f"batch_{batch:03d}.parquet")
    return set(frame["account_id"].to_list())


def simulate(
    data_dir: Path,
    workdir: Path,
    batches: int,
    verbose: bool = False,
) -> list[BatchResult]:
    workdir = Path(workdir)
    for stale in (db_path(workdir), db_path(workdir).with_name(db_path(workdir).name + ".wal")):
        stale.unlink(missing_ok=True)  # every simulation starts from an empty warehouse
    results: list[BatchResult] = []
    previous: dict[str, set[Row]] = {}
    for batch in range(1, batches + 1):
        outcome = run_dbt(
            "build",
            workdir,
            data_dir,
            max_batch=batch,
            select=DIM_SELECT,
            verbose=verbose,
            extra=["--indirect-selection", "cautious"],
        )
        if outcome.error or not outcome.success:
            detail = outcome.error or ", ".join(f"{n}: {s}" for n, s in outcome.failures)
            raise DbtError(f"batch {batch}: {detail}")
        con = duckdb.connect(str(db_path(workdir)), read_only=True)
        try:
            incr_minus_full = con.execute(
                "select count(*) from (select * from dim_account_scd2_incr "
                "except select * from dim_account_scd2)"
            ).fetchone()[0]
            full_minus_incr = con.execute(
                "select count(*) from (select * from dim_account_scd2 "
                "except select * from dim_account_scd2_incr)"
            ).fetchone()[0]
            current = _rows_by_account(con, "dim_account_scd2_incr")
            last_batch_accounts = {
                r[0]
                for r in con.execute(
                    "select distinct account_id from dim_account_scd2_incr "
                    "where last_batch_id = ? and account_id <> 'unknown'",
                    [batch],
                ).fetchall()
            }
        finally:
            con.close()

        events = oracle.load_events(data_dir, batch)
        report_incr = oracle.check_dimension(
            db_path(workdir), data_dir, "dim_account_scd2_incr", batch, events
        )
        report_full = oracle.check_dimension(
            db_path(workdir), data_dir, "dim_account_scd2", batch, events
        )

        touched = batch_accounts(data_dir, batch)
        rewritten = sum(1 for a in touched if previous.get(a) != current.get(a))
        backdated: dict[str, set[date]] = {}
        for e in events:
            if e.batch_id == batch and e.effective_date < e.recorded_at.date():
                backdated.setdefault(e.account_id, set()).add(e.effective_date)
        re_split = sum(
            1
            for a in touched
            if _re_split(previous.get(a, set()), current[a], backdated.get(a, set()))
        )
        untouched_unchanged = all(
            previous.get(a) == rows
            for a, rows in current.items()
            if a not in touched and a != "unknown"
        ) and all(a in current for a in previous)
        results.append(
            BatchResult(
                batch=batch,
                touched=len(touched),
                re_split=re_split,
                rows_rewritten=rewritten,
                except_incr_minus_full=incr_minus_full,
                except_full_minus_incr=full_minus_incr,
                oracle_mismatches_incr=report_incr.mismatches,
                oracle_mismatches_full=report_full.mismatches,
                last_batch_ok=last_batch_accounts == touched,
                untouched_unchanged=untouched_unchanged,
                dbt_ok=outcome.success,
            )
        )
        previous = current
    return results


def format_log(results: list[BatchResult]) -> str:
    header = (
        f"{'batch':>5} {'touched':>8} {'re-split':>9} {'incr == full':>13} "
        f"{'oracle mismatches':>18} {'others untouched':>17}"
    )
    lines = [header, "-" * len(header)]
    for r in results:
        lines.append(
            f"{r.batch:>5} {r.touched:>8} {r.re_split:>9} "
            f"{'yes' if r.incr_equals_full else 'NO':>13} "
            f"{r.oracle_mismatches:>18} "
            f"{'yes' if r.untouched_unchanged and r.last_batch_ok else 'NO':>17}"
        )
    return "\n".join(lines)
