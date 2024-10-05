from __future__ import annotations

from datetime import date, datetime

import duckdb
import pytest

from backdated import oracle
from backdated.oracle import Event, as_of, compare, expand_dimension, oracle_days

from .conftest import Built


def ev(cid, eff, rec, territory, account="A"):
    return Event(
        cid,
        account,
        date.fromisoformat(eff),
        datetime.fromisoformat(rec),
        (territory, "R-1", "restaurant"),
    )


def test_as_of_is_none_before_the_first_event_and_open_ended_after_the_last():
    events = [ev("c1", "2025-01-10", "2025-01-10 09:00", "T-1")]
    assert as_of(events, date(2025, 1, 9)) is None
    assert as_of(events, date(2025, 1, 10)) == ("T-1", "R-1", "restaurant")
    assert as_of(events, date(2030, 1, 1)) == ("T-1", "R-1", "restaurant")


def test_as_of_uses_effective_date_not_recorded_order():
    events = [
        ev("c1", "2025-01-01", "2025-01-01 09:00", "T-1"),
        ev("c2", "2025-03-01", "2025-03-01 09:00", "T-3"),
        ev("c3", "2025-02-01", "2025-04-10 09:00", "T-2"),  # backdated, recorded last
    ]
    assert as_of(events, date(2025, 1, 31))[0] == "T-1"
    assert as_of(events, date(2025, 2, 1))[0] == "T-2"
    assert as_of(events, date(2025, 2, 28))[0] == "T-2"
    assert as_of(events, date(2025, 3, 1))[0] == "T-3"


def test_as_of_same_effective_date_keeps_the_last_recorded_entry():
    events = [
        ev("c2", "2025-02-01", "2025-02-05 09:00", "T-fixed"),
        ev("c1", "2025-02-01", "2025-02-01 09:00", "T-wrong"),
    ]
    assert as_of(events, date(2025, 2, 1))[0] == "T-fixed"


def test_oracle_days_counts_only_days_with_a_known_state():
    events = [ev("c1", "2025-01-03", "2025-01-03 09:00", "T-1")]
    days = oracle_days(events, date(2025, 1, 1), date(2025, 1, 10))
    assert len(days) == 8
    assert ("A", date(2025, 1, 2)) not in days


def test_compare_flags_missing_wrong_and_duplicated_days():
    truth = {("A", date(2025, 1, d)): ("T-1", "R-1", "s") for d in (1, 2, 3)}
    good = [("A", date(2025, 1, d), ("T-1", "R-1", "s")) for d in (1, 2, 3)]
    assert compare("t", good, truth, 1).mismatches == 0
    wrong = [*good[:2], ("A", date(2025, 1, 3), ("T-9", "R-1", "s"))]
    assert compare("t", wrong, truth, 1).mismatches == 1
    missing = good[:2]
    assert compare("t", missing, truth, 1).mismatches == 1
    duplicated = [*good, good[0]]
    assert compare("t", duplicated, truth, 1).mismatches == 1
    extra = [*good, ("A", date(2025, 1, 4), ("T-1", "R-1", "s"))]
    assert compare("t", extra, truth, 1).mismatches == 1


def test_expand_dimension_is_inclusive_exclusive():
    con = duckdb.connect()
    con.execute(
        "create table d as select * from (values "
        "('A','T-1','R-1','s',date '2025-01-01',date '2025-01-03'),"
        "('A','T-2','R-1','s',date '2025-01-03',date '9999-12-31'),"
        "('unknown','unknown','unknown','unknown',date '1900-01-01',date '9999-12-31')"
        ") t(account_id, territory_id, rep_id, segment, valid_from, valid_to)"
    )
    rows, n = expand_dimension(con, "d", date(2025, 1, 1), date(2025, 1, 5))
    assert n == 5
    by_day = {r[1].day: r[2][0] for r in rows}
    assert by_day == {1: "T-1", 2: "T-1", 3: "T-2", 4: "T-2", 5: "T-2"}


def test_dimension_expansion_equals_oracle_for_every_account_day(full_built: Built):
    for table in ("dim_account_scd2", "dim_account_scd2_incr"):
        report = oracle.check_dimension(full_built.db, full_built.data, table)
        assert report.accounts == 600
        events = oracle.load_events(full_built.data)
        start, end = oracle.date_range(full_built.data, events)
        compared = len(oracle.oracle_days(events, start, end))
        assert report.account_days == compared
        assert 0 < compared < 600 * ((end - start).days + 1)  # days before onboarding are unknown
        assert report.mismatches == 0, report.examples


def test_oracle_catches_a_corrupted_dimension(small_built: Built, tmp_path):
    work = tmp_path / "copy.duckdb"
    work.write_bytes(small_built.db.read_bytes())
    con = duckdb.connect(str(work))
    # shift one boundary by a day: exactly one account-day changes hands
    con.execute(
        """
        update dim_account_scd2 set valid_to = valid_to - 1
        where account_id = (select account_id from dim_account_scd2 where version_no = 2 limit 1)
          and version_no = 1
        """
    )
    con.close()
    report = oracle.check_dimension(work, small_built.data, "dim_account_scd2")
    assert report.mismatches == 1
    assert "dimension=None" in report.examples[0]


def test_load_events_respects_max_batch(small_built: Built):
    all_events = oracle.load_events(small_built.data)
    first = oracle.load_events(small_built.data, max_batch=1)
    assert len(first) == small_built.truth["stats"]["events_per_batch"][0]
    assert len(all_events) == small_built.truth["stats"]["change_events"]
    with pytest.raises(FileNotFoundError):
        oracle.load_events(small_built.data / "nowhere")
