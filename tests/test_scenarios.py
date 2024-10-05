"""End-to-end runs on hand-built datasets with exact expected outputs."""

from __future__ import annotations

from datetime import date

import duckdb
import pytest

from backdated import oracle
from backdated.dbt_run import db_path, run_dbt

from .scenarios import write_dataset

OPEN = date(9999, 12, 31)


def e(account, territory, effective, recorded, rep="R-1"):
    return (account, territory, rep, "restaurant", effective, recorded)


@pytest.fixture(scope="module")
def scenario(tmp_path_factory):
    root = tmp_path_factory.mktemp("scenario")
    batch1 = [
        # A -> B -> A
        e("ABA", "T-1", "2025-01-01", "2025-01-01 09:00"),
        e("ABA", "T-2", "2025-02-01", "2025-02-01 09:00"),
        e("ABA", "T-1", "2025-03-01", "2025-03-01 09:00"),
        # a same-date correction: the 02-01 entry is re-entered four days later
        e("COR", "T-1", "2025-01-01", "2025-01-01 09:00"),
        e("COR", "T-2", "2025-02-01", "2025-02-01 09:00"),
        e("COR", "T-3", "2025-02-01", "2025-02-05 09:00"),
        # a no-op: same attributes as the state already in force
        e("NOP", "T-1", "2025-01-01", "2025-01-01 09:00"),
        e("NOP", "T-1", "2025-03-01", "2025-03-01 09:00"),
        # A(d1) and C(d3); B(d2) arrives in batch 2
        e("BCK", "T-1", "2025-01-01", "2025-01-01 09:00"),
        e("BCK", "T-3", "2025-03-01", "2025-03-01 09:00"),
        # never touched again
        e("UNT", "T-4", "2025-01-01", "2025-01-01 09:00"),
    ]
    batch2 = [e("BCK", "T-2", "2025-02-01", "2025-04-10 09:00")]
    invoices = [
        ("i1", "BCK", "2024-12-31", 100),  # before the first effective date
        ("i2", "BCK", "2025-01-31", 200),  # last day of A
        ("i3", "BCK", "2025-02-01", 400),  # first day of B (valid_from is inclusive)
        ("i4", "BCK", "2025-02-28", 800),  # last day of B
        ("i5", "BCK", "2025-03-01", 1600),  # first day of C (valid_to is exclusive)
        ("i6", "UNT", "2025-06-01", 3200),
    ]
    data = write_dataset(root / "data", [batch1, batch2], invoices)
    work = root / "work"
    snapshots = {}
    for batch in (1, 2):
        outcome = run_dbt("build", work, data, max_batch=batch)
        assert outcome.success, outcome.failures
        con = duckdb.connect(str(db_path(work)), read_only=True)
        snapshots[batch] = {
            table: con.execute(
                f"select account_id, territory_id, valid_from, valid_to, version_no, is_current, "
                f"last_batch_id from {table} where account_id <> 'unknown' "
                f"order by account_id, valid_from"
            ).fetchall()
            for table in ("dim_account_scd2", "dim_account_scd2_incr")
        }
        if batch == 2:
            snapshots["fct"] = con.execute(
                "select f.invoice_id, d.territory_id from fct_invoices f "
                "join dim_account_scd2 d on d.account_sk = f.account_sk_as_was order by 1"
            ).fetchall()
            snapshots["as_is"] = con.execute(
                "select territory_id, sum(revenue_cents) from mart_revenue_as_is "
                "group by 1 order by 1"
            ).fetchall()
            snapshots["as_was"] = con.execute(
                "select territory_id, sum(revenue_cents) from mart_revenue_as_was "
                "group by 1 order by 1"
            ).fetchall()
        con.close()
    snapshots["work"] = work
    snapshots["data"] = data
    return snapshots


def versions(snapshot, table, account):
    return [r[1:] for r in snapshot[table] if r[0] == account]


@pytest.mark.parametrize("table", ["dim_account_scd2", "dim_account_scd2_incr"])
def test_revert_a_to_b_to_a_gives_three_versions(scenario, table):
    assert versions(scenario[2], table, "ABA") == [
        ("T-1", date(2025, 1, 1), date(2025, 2, 1), 1, False, 1),
        ("T-2", date(2025, 2, 1), date(2025, 3, 1), 2, False, 1),
        ("T-1", date(2025, 3, 1), OPEN, 3, True, 1),
    ]


@pytest.mark.parametrize("table", ["dim_account_scd2", "dim_account_scd2_incr"])
def test_same_date_correction_leaves_one_version_with_the_corrected_territory(scenario, table):
    assert versions(scenario[2], table, "COR") == [
        ("T-1", date(2025, 1, 1), date(2025, 2, 1), 1, False, 1),
        ("T-3", date(2025, 2, 1), OPEN, 2, True, 1),
    ]


@pytest.mark.parametrize("table", ["dim_account_scd2", "dim_account_scd2_incr"])
def test_no_op_change_creates_no_new_version_but_still_marks_the_account_touched(scenario, table):
    assert versions(scenario[2], table, "NOP") == [("T-1", date(2025, 1, 1), OPEN, 1, True, 1)]


def test_backdated_change_before_it_arrives_leaves_a_two_version_history(scenario):
    for table in ("dim_account_scd2", "dim_account_scd2_incr"):
        assert versions(scenario[1], table, "BCK") == [
            ("T-1", date(2025, 1, 1), date(2025, 3, 1), 1, False, 1),
            ("T-3", date(2025, 3, 1), OPEN, 2, True, 1),
        ]


@pytest.mark.parametrize("table", ["dim_account_scd2", "dim_account_scd2_incr"])
def test_backdated_change_between_two_versions_re_splits_the_account(scenario, table):
    assert versions(scenario[2], table, "BCK") == [
        ("T-1", date(2025, 1, 1), date(2025, 2, 1), 1, False, 2),
        ("T-2", date(2025, 2, 1), date(2025, 3, 1), 2, False, 2),
        ("T-3", date(2025, 3, 1), OPEN, 3, True, 2),
    ]


def test_incremental_only_rewrites_the_account_the_batch_touched(scenario):
    for account in ("ABA", "COR", "NOP", "UNT"):
        assert versions(scenario[1], "dim_account_scd2_incr", account) == versions(
            scenario[2], "dim_account_scd2_incr", account
        )
    assert {r[6] for r in scenario[2]["dim_account_scd2_incr"] if r[0] == "UNT"} == {1}
    assert scenario[2]["dim_account_scd2_incr"] == scenario[2]["dim_account_scd2"]


def test_invoices_land_on_the_version_valid_that_day(scenario):
    assert scenario["fct"] == [
        ("i1", "unknown"),
        ("i2", "T-1"),
        ("i3", "T-2"),
        ("i4", "T-2"),
        ("i5", "T-3"),
        ("i6", "T-4"),
    ]
    assert dict(scenario["as_was"]) == {
        "T-1": 200,
        "T-2": 1200,
        "T-3": 1600,
        "T-4": 3200,
        "unknown": 100,
    }
    assert dict(scenario["as_is"]) == {"T-3": 3100, "T-4": 3200}
    assert sum(dict(scenario["as_was"]).values()) == sum(dict(scenario["as_is"]).values()) == 6300


def test_oracle_agrees_on_the_scenario(scenario):
    for table in ("dim_account_scd2", "dim_account_scd2_incr"):
        report = oracle.check_dimension(db_path(scenario["work"]), scenario["data"], table)
        assert report.mismatches == 0 and report.accounts == 5


def test_releasing_the_database_degrades_when_the_adapter_internals_change(monkeypatch):
    from dbt.adapters.duckdb.connections import DuckDBConnectionManager

    from backdated.dbt_run import _release_database

    monkeypatch.delattr(DuckDBConnectionManager, "_ENV", raising=False)
    _release_database()  # no private cache attribute: nothing to close, no error

    class Broken:
        def close(self):
            raise RuntimeError("already closed")

    monkeypatch.setattr(DuckDBConnectionManager, "_ENV", Broken(), raising=False)
    _release_database()  # a failing close is swallowed, the public hook still runs
    assert DuckDBConnectionManager._ENV is None  # the public hook still ran

    monkeypatch.delattr(DuckDBConnectionManager, "close_all_connections")
    monkeypatch.setattr(DuckDBConnectionManager, "_ENV", None, raising=False)
    _release_database()  # neither hook available: still no error
