"""Read the restatement bridge and the naive-snapshot comparison from a built warehouse."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class BridgeRow:
    territory_id: str
    as_was_cents: int
    as_is_cents: int
    difference_cents: int
    accounts_moved_count: int
    accounts_moved: tuple[str, ...]


@dataclass(frozen=True)
class NaiveSummary:
    misattributed_cents: int
    misattributed_invoices: int
    accounts_affected: int
    total_cents: int


def read_bridge(db_file: Path, territories: list[str] | None = None) -> list[BridgeRow]:
    con = duckdb.connect(str(db_file), read_only=True)
    try:
        rows = con.execute(
            """
            select territory_id, as_was_cents, as_is_cents, difference_cents,
                   accounts_moved_count, accounts_moved
            from mart_restatement_bridge
            order by territory_id
            """
        ).fetchall()
    finally:
        con.close()
    out = [BridgeRow(r[0], r[1], r[2], r[3], r[4], tuple(r[5])) for r in rows]
    if territories:
        out = [r for r in out if r.territory_id in set(territories)]
    else:
        out = [r for r in out if r.accounts_moved_count > 0]
    return out


def read_naive(db_file: Path) -> NaiveSummary:
    con = duckdb.connect(str(db_file), read_only=True)
    try:
        mis = con.execute(
            "select coalesce(sum(revenue_cents), 0), coalesce(sum(invoice_count), 0), "
            "count(distinct account_id) from mart_naive_misattribution"
        ).fetchone()
        total = con.execute("select sum(net_amount_cents) from fct_invoices").fetchone()[0]
    finally:
        con.close()
    return NaiveSummary(int(mis[0]), int(mis[1]), int(mis[2]), int(total))


def naive_credited(db_file: Path, from_territory: str, to_territory: str) -> int:
    """Revenue the naive snapshot credits to ``from_territory`` that really belongs to ``to``."""
    con = duckdb.connect(str(db_file), read_only=True)
    try:
        value = con.execute(
            "select coalesce(sum(revenue_cents), 0) from mart_naive_misattribution "
            "where naive_territory_id = ? and correct_territory_id = ?",
            [from_territory, to_territory],
        ).fetchone()[0]
    finally:
        con.close()
    return int(value)


def dollars(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    return f"{sign}{abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def format_bridge(rows: list[BridgeRow]) -> str:
    header = f"{'territory':<10}{'as-was':>16}{'as-is':>16}{'difference':>16}{'accounts moved':>16}"
    lines = [header, "-" * len(header)]
    for r in rows:
        lines.append(
            f"{r.territory_id:<10}{dollars(r.as_was_cents):>16}{dollars(r.as_is_cents):>16}"
            f"{dollars(r.difference_cents):>16}{r.accounts_moved_count:>16}"
        )
    return "\n".join(lines)
