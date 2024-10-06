from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from backdated.oracle import batch_files
from backdated.synth import SynthConfig, generate

from .conftest import Built


def _changes(data) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(f) for f in batch_files(data)])


def test_generation_is_deterministic(tmp_path):
    cfg = SynthConfig.tests()
    a = generate(cfg, tmp_path / "a")
    b = generate(cfg, tmp_path / "b")
    c = generate(cfg.with_seed(7), tmp_path / "c")
    assert a == b
    assert a != c
    assert _changes(tmp_path / "a").equals(_changes(tmp_path / "b"))
    assert pl.read_parquet(tmp_path / "a" / "invoices.parquet").equals(
        pl.read_parquet(tmp_path / "b" / "invoices.parquet")
    )


def test_full_size_matches_the_documented_shape(full_built: Built):
    stats = full_built.truth["stats"]
    assert stats["accounts"] == 600
    assert stats["territories"] == 26  # 25 plus T-26, created by the split
    assert stats["reps"] == 40
    assert 28_000 <= stats["invoices"] <= 32_000
    assert 1_050 <= stats["change_events"] <= 1_200
    assert len(stats["events_per_batch"]) == 6 and min(stats["events_per_batch"]) > 0
    assert len(batch_files(full_built.data)) == 6
    invoices = pl.read_parquet(full_built.data / "invoices.parquet")
    assert invoices["net_amount_cents"].dtype == pl.Int64
    assert invoices["net_amount_cents"].min() >= 500
    assert invoices["invoice_date"].min() >= date(2025, 1, 1)
    assert invoices["invoice_date"].max() <= date(2026, 6, 30)


def test_tests_config_is_small(small_built: Built):
    stats = small_built.truth["stats"]
    assert stats["accounts"] == 150
    assert len(stats["events_per_batch"]) == 3
    assert len(small_built.truth["moved_accounts"]) == 10


def test_random_change_mix_follows_the_documented_split(full_built: Built):
    mix = full_built.truth["stats"]["random_change_mix"]
    total = sum(mix.values())
    assert total > 400
    assert 0.62 <= mix["on_date"] / total <= 0.78
    assert 0.18 <= mix["backdated"] / total <= 0.32
    assert mix["correction"] > 0 and mix["revert"] > 0
    assert full_built.truth["stats"]["noop_events"] == 12


def test_backdated_events_are_recorded_one_to_sixty_days_late(full_built: Built):
    changes = _changes(full_built.data).with_columns(
        (pl.col("recorded_at").dt.date() - pl.col("effective_date")).dt.total_days().alias("lag")
    )
    late = changes.filter(pl.col("lag") > 0)
    assert late.height > 100
    assert late["lag"].min() >= 1
    assert late["lag"].max() <= 60
    assert changes.filter(pl.col("lag") < 0).height == 0  # nothing is recorded before it applies
    # batches follow the recorded date, never the effective date
    span = (date(2026, 6, 30) - date(2025, 1, 1)).days + 1
    for row in changes.iter_rows(named=True):
        offset = (row["recorded_at"].date() - date(2025, 1, 1)).days
        assert row["batch_id"] == min(6, 1 + offset * 6 // span)


def test_split_of_t07_is_recorded_thirty_days_late(full_built: Built):
    truth = full_built.truth
    moved = set(truth["moved_accounts"])
    assert len(moved) == 40
    changes = _changes(full_built.data)
    split = changes.filter(pl.col("territory_id") == "T-26")
    assert set(split["account_id"].to_list()) == moved
    assert split["effective_date"].unique().to_list() == [date(2025, 10, 15)]
    assert split["recorded_at"].dt.date().unique().to_list() == [date(2025, 11, 14)]
    assert split["batch_id"].unique().to_list() == [4]
    # each moved account has its onboarding event in T-07 and nothing else
    for account, rows in changes.filter(pl.col("account_id").is_in(moved)).group_by("account_id"):
        assert rows.height == 2, account
        assert sorted(rows["territory_id"].to_list()) == ["T-07", "T-26"]


def test_no_other_event_moves_an_account_into_or_out_of_t07_or_t26(full_built: Built):
    changes = _changes(full_built.data)
    moved = set(full_built.truth["moved_accounts"])
    first = changes.sort("effective_date").group_by("account_id").first()
    t07_accounts = set(first.filter(pl.col("territory_id") == "T-07")["account_id"].to_list())
    assert moved <= t07_accounts and len(t07_accounts) == 60
    reserved = changes.filter(pl.col("territory_id").is_in(["T-07", "T-26"]))
    for row in reserved.iter_rows(named=True):
        assert row["account_id"] in t07_accounts
        if row["territory_id"] == "T-26":
            assert row["account_id"] in moved
    for account in t07_accounts - moved:
        rows = changes.filter(pl.col("account_id") == account)
        assert set(rows["territory_id"].to_list()) == {"T-07"}


def test_ten_invoices_precede_their_accounts_first_effective_date(full_built: Built):
    changes = _changes(full_built.data)
    first = dict(changes.group_by("account_id").agg(pl.col("effective_date").min()).iter_rows())
    invoices = pl.read_parquet(full_built.data / "invoices.parquet")
    early = [
        r["invoice_id"]
        for r in invoices.iter_rows(named=True)
        if r["invoice_date"] < first[r["account_id"]]
    ]
    assert sorted(early) == sorted(full_built.truth["early_invoice_ids"])
    assert len(early) == 10


def test_truth_revenue_matches_the_invoices(full_built: Built):
    truth = full_built.truth
    invoices = pl.read_parquet(full_built.data / "invoices.parquet").filter(
        pl.col("account_id").is_in(truth["moved_accounts"])
    )
    split = date(2025, 10, 15)
    pre = invoices.filter(pl.col("invoice_date") < split)["net_amount_cents"].sum()
    window = invoices.filter(
        (pl.col("invoice_date") >= split) & (pl.col("invoice_date") < split + timedelta(days=30))
    )["net_amount_cents"].sum()
    assert pre == truth["pre_split_revenue_cents"] > 0
    assert window == truth["backdated_window_revenue_cents"] > 0
    assert (
        truth["pre_split_revenue_cents"] + truth["post_split_revenue_cents"]
        == invoices["net_amount_cents"].sum()
    )


@pytest.mark.parametrize("seed", [1, 2])
def test_injection_holds_for_other_seeds(tmp_path, seed):
    truth = generate(SynthConfig.tests(seed), tmp_path)
    assert len(truth["moved_accounts"]) == 10
    assert len(truth["early_invoice_ids"]) == 10
    assert truth["backdated_window_revenue_cents"] > 0
