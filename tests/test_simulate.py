from __future__ import annotations

from datetime import date

import pytest

from backdated import simulate as sim
from backdated.simulate import BatchResult


def _row(account, sk, territory, start, end, batch=1, version=1):
    return (
        account,
        sk,
        territory,
        "R-1",
        "s",
        start,
        end,
        version,
        end == date(9999, 12, 31),
        batch,
    )


OPEN = date(9999, 12, 31)


def test_re_split_ignores_a_change_that_simply_extends_history():
    before = {_row("A", "a", "T-1", date(2025, 1, 1), OPEN)}
    after = {
        _row("A", "a", "T-1", date(2025, 1, 1), date(2025, 3, 1), 2),
        _row("A", "b", "T-2", date(2025, 3, 1), OPEN, 2, 2),
    }
    assert sim._re_split(before, after, backdated=set()) is False


def test_re_split_flags_a_backdated_version_and_a_lost_version():
    before = {_row("A", "a", "T-1", date(2025, 1, 1), OPEN)}
    after = {
        _row("A", "a", "T-1", date(2025, 1, 1), date(2025, 2, 1), 2),
        _row("A", "b", "T-2", date(2025, 2, 1), OPEN, 2, 2),
    }
    assert sim._re_split(before, after, backdated={date(2025, 2, 1)}) is True
    assert sim._re_split(before, set(), backdated=set()) is True
    assert sim._re_split(set(), after, backdated={date(2025, 2, 1)}) is False


def test_batch_result_requires_every_check():
    ok = BatchResult(1, 5, 0, 5, 0, 0, 0, 0, True, True, True)
    assert ok.ok and ok.incr_equals_full and ok.oracle_mismatches == 0
    for field, value in [
        ("except_incr_minus_full", 1),
        ("except_full_minus_incr", 2),
        ("oracle_mismatches_incr", 1),
        ("oracle_mismatches_full", 1),
        ("last_batch_ok", False),
        ("untouched_unchanged", False),
        ("dbt_ok", False),
    ]:
        broken = BatchResult(**{**ok.__dict__, field: value})
        assert not broken.ok, field


def test_three_batch_simulation_on_the_tests_config(small_built, tmp_path):
    results = sim.simulate(small_built.data, tmp_path / "sim", batches=3)
    assert [r.batch for r in results] == [1, 2, 3]
    for r in results:
        assert r.except_incr_minus_full == 0 and r.except_full_minus_incr == 0
        assert r.oracle_mismatches == 0
        assert r.last_batch_ok and r.untouched_unchanged
        assert r.ok
    for r in results:
        assert r.touched == len(sim.batch_accounts(small_built.data, r.batch))
    assert results[0].re_split == 0  # nothing existed before batch 1
    assert results[1].re_split > 0  # backdated entries land in history that was already loaded
    text = sim.format_log(results)
    assert "incr == full" in text and text.count("yes") == 2 * len(results)


@pytest.mark.slow
def test_six_batch_simulation_re_splits_the_forty_moved_accounts(full_built, tmp_path):
    results = sim.simulate(full_built.data, tmp_path / "sim", batches=6)
    assert all(r.ok for r in results)
    assert [r.re_split for r in results][3] >= 40  # batch 4 carries the late T-07 split
    assert results[0].touched + results[1].touched > 0
    assert sum(r.touched for r in results) > 600
