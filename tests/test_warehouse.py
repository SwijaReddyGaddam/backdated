"""dbt build on the seeded data, and the numbers the pipeline has to recover from it."""

from __future__ import annotations

import shutil

import duckdb
import pytest

from backdated import bridge
from backdated.dbt_run import run_dbt

from .conftest import Built

UNIT_TESTS = {
    "backdated_change_lands_between_two_versions",
    "revert_a_to_b_to_a_gives_three_versions",
    "same_date_correction_keeps_the_last_recorded_entry",
    "no_op_change_is_dropped",
}


def q(built: Built, sql: str, params=None):
    con = duckdb.connect(str(built.db), read_only=True)
    try:
        return con.execute(sql, params or []).fetchall()
    finally:
        con.close()


def test_dbt_build_passes_every_model_data_test_and_unit_test(full_built: Built):
    outcome = full_built.outcome
    assert outcome.success and not outcome.failures
    assert outcome.count("success") == 14  # 5 views, 8 tables, 1 incremental model
    assert outcome.count("pass") == 65  # 61 data tests and 4 unit tests
    names = {name for name, _ in outcome.results}
    assert UNIT_TESTS <= names
    assert {"revenue_ties_out", "bridge_explains_difference"} <= names
    assert any(n.startswith("no_overlapping_validity_dim_account_scd2_incr") for n in names)
    assert any(n.startswith("no_gaps_in_validity_dim_account_scd2_") for n in names)
    assert any(n.startswith("one_current_row_dim_account_scd2_") for n in names)


@pytest.mark.parametrize("table", ["dim_account_scd2", "dim_account_scd2_incr"])
def test_dimension_invariants_hold_independently_of_dbt_tests(full_built: Built, table):
    overlaps = q(
        full_built,
        f"""
        select count(*) from (
            select valid_from, valid_to,
                   lag(valid_to) over (partition by account_id order by valid_from) as prev_to
            from {table}
        ) where prev_to > valid_from or valid_to <= valid_from
        """,
    )[0][0]
    gaps = q(
        full_built,
        f"""
        select count(*) from (
            select valid_from,
                   lag(valid_to) over (partition by account_id order by valid_from) as prev_to
            from {table}
        ) where prev_to < valid_from
        """,
    )[0][0]
    bad_current = q(
        full_built,
        f"""
        select count(*) from (
            select account_id, count(*) filter (where is_current) as n from {table}
            group by 1
        ) where n <> 1
        """,
    )[0][0]
    assert (overlaps, gaps, bad_current) == (0, 0, 0)


def test_incremental_dimension_equals_the_full_refresh_row_for_row(full_built: Built):
    forward = q(
        full_built,
        "select count(*) from (select * from dim_account_scd2_incr "
        "except select * from dim_account_scd2)",
    )[0][0]
    backward = q(
        full_built,
        "select count(*) from (select * from dim_account_scd2 "
        "except select * from dim_account_scd2_incr)",
    )[0][0]
    assert (forward, backward) == (0, 0)
    assert q(full_built, "select count(*) from dim_account_scd2")[0][0] == 1101  # 600 + 500 + 1


def test_surrogate_key_and_unknown_member(full_built: Built):
    sk_bad = q(
        full_built,
        "select count(*) from dim_account_scd2 where account_id <> 'unknown' "
        "and account_sk <> md5(account_id || cast(valid_from as varchar))",
    )[0][0]
    assert sk_bad == 0
    unknown = q(
        full_built,
        "select account_sk, territory_id, valid_from, valid_to, is_current "
        "from dim_account_scd2 where account_id = 'unknown'",
    )
    assert len(unknown) == 1
    assert unknown[0][0] == q(full_built, "select md5('unknown')")[0][0]
    assert unknown[0][1] == "unknown" and str(unknown[0][3]) == "9999-12-31"


def test_revenue_ties_out_to_the_cent(full_built: Built):
    was, is_, invoices = q(
        full_built,
        "select (select sum(revenue_cents) from mart_revenue_as_was),"
        "       (select sum(revenue_cents) from mart_revenue_as_is),"
        "       (select sum(net_amount_cents) from fct_invoices)",
    )[0]
    assert was == is_ == invoices == full_built.truth["invoice_total_cents"]


def test_early_invoices_map_to_the_unknown_member(full_built: Built):
    rows = q(
        full_built,
        "select invoice_id from fct_invoices where account_sk_as_was = md5('unknown') order by 1",
    )
    assert [r[0] for r in rows] == sorted(full_built.truth["early_invoice_ids"])
    unknown_revenue = q(
        full_built,
        "select sum(revenue_cents) from mart_revenue_as_was where territory_id = 'unknown'",
    )[0][0]
    assert unknown_revenue > 0
    # the same invoices are attributed to the account's current territory as-is
    assert (
        q(
            full_built,
            "select count(*) from mart_restatement_bridge where territory_id = 'unknown' "
            "and as_is_cents = 0 and as_was_cents = difference_cents * -1",
        )[0][0]
        == 1
    )


def test_restatement_bridge_lists_exactly_the_moved_accounts(full_built: Built):
    truth = full_built.truth
    rows = {r.territory_id: r for r in bridge.read_bridge(full_built.db, ["T-07", "T-26"])}
    moved = tuple(sorted(truth["moved_accounts"]))
    assert rows["T-07"].accounts_moved == moved
    assert rows["T-26"].accounts_moved == moved
    assert len(moved) == 40
    assert rows["T-26"].difference_cents == truth["pre_split_revenue_cents"]
    assert rows["T-07"].difference_cents == -truth["pre_split_revenue_cents"]
    # as-was T-26 holds only what was earned from the split date on
    assert rows["T-26"].as_was_cents == truth["post_split_revenue_cents"]


def test_bridge_differences_sum_to_zero_and_are_explained_by_accounts(full_built: Built):
    total, explained = q(
        full_built,
        "select sum(difference_cents), sum(explained_cents) from mart_restatement_bridge",
    )[0]
    assert total == 0 and explained == 0
    unexplained = q(
        full_built,
        "select count(*) from mart_restatement_bridge where difference_cents <> explained_cents",
    )[0][0]
    assert unexplained == 0
    assert (
        q(full_built, "select count(*) from mart_restatement_bridge where difference_cents <> 0")[
            0
        ][0]
        > 2
    )  # other territories were restated too, not only the split pair


def test_naive_snapshot_credits_the_backdated_window_to_t07(full_built: Built):
    truth = full_built.truth
    credited = bridge.naive_credited(full_built.db, "T-07", "T-26")
    assert credited == truth["backdated_window_revenue_cents"] > 0
    naive = bridge.read_naive(full_built.db)
    assert naive.misattributed_cents > credited  # other backdated changes are misattributed too
    assert naive.misattributed_cents < naive.total_cents
    only_moved = q(
        full_built,
        "select count(distinct account_id) from mart_naive_misattribution "
        "where naive_territory_id = 'T-07' and correct_territory_id = 'T-26'",
    )[0][0]
    assert only_moved == 40


def test_max_batch_limits_which_change_files_are_visible(small_built: Built, tmp_path):
    outcome = run_dbt(
        "build",
        tmp_path / "w",
        small_built.data,
        max_batch=1,
        select=["stg_account_changes"],
        extra=["--indirect-selection", "cautious"],
    )
    assert outcome.success
    con = duckdb.connect(str(tmp_path / "w" / "backdated.duckdb"), read_only=True)
    rows, max_batch = con.execute(
        "select count(*), max(batch_id) from stg_account_changes"
    ).fetchone()
    con.close()
    assert max_batch == 1
    assert rows == small_built.truth["stats"]["events_per_batch"][0]


@pytest.mark.parametrize(
    ("mutation", "failing"),
    [
        (
            "update dim_account_scd2 set valid_to = valid_to + 5 "
            "where version_no = 1 and account_id = (select account_id from dim_account_scd2 "
            "where version_no = 2 limit 1)",
            "no_overlapping_validity",
        ),
        (
            "update dim_account_scd2 set valid_to = valid_to - 5 "
            "where version_no = 1 and account_id = (select account_id from dim_account_scd2 "
            "where version_no = 2 limit 1)",
            "no_gaps_in_validity",
        ),
        (
            "update dim_account_scd2 set is_current = true "
            "where version_no = 1 and account_id = (select account_id from dim_account_scd2 "
            "where version_no = 2 limit 1)",
            "one_current_row",
        ),
    ],
)
def test_the_custom_generic_tests_catch_a_broken_dimension(
    small_built: Built, tmp_path, mutation, failing
):
    work = tmp_path / "w"
    work.mkdir()
    shutil.copy(small_built.db, work / "backdated.duckdb")
    con = duckdb.connect(str(work / "backdated.duckdb"))
    con.execute(mutation)
    con.close()
    outcome = run_dbt(
        "test",
        work,
        small_built.data,
        select=["dim_account_scd2"],
        extra=["--indirect-selection", "cautious"],
    )
    failed = {name.split("_dim_account")[0] for name, status in outcome.failures}
    assert failing in failed
