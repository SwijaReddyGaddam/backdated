"""Seeded synthetic data for the account-dimension pipeline.

The generator writes Parquet sources (change batches, invoices, territories, reps) and a
``truth.json`` that records the injected patterns the pipeline has to recover:

* territory ``T-07`` is split on ``split_date``; ``n_moved`` of its accounts move to the new
  territory ``T-26``, and the move is recorded ``record_lag_days`` days late;
* ``n_early_invoices`` invoices are dated before their account's first effective date;
* the random change events follow a documented mix: on the effective date, backdated 1-60 days,
  same-effective-date corrections, reverts to an earlier value, plus a few no-op re-sends.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import asdict, dataclass, replace
from datetime import date, datetime, time, timedelta
from pathlib import Path

import polars as pl

SEGMENTS = ["restaurant", "hospital", "school", "hotel", "caterer", "care_home"]
SEGMENT_WEIGHTS = [38, 12, 18, 14, 12, 6]
REGIONS = ["north", "south", "east", "west", "central"]
SOURCE_TERRITORY = "T-07"
TARGET_TERRITORY = "T-26"
RESERVED = {SOURCE_TERRITORY, TARGET_TERRITORY}


@dataclass(frozen=True)
class SynthConfig:
    seed: int = 42
    n_accounts: int = 600
    n_territories: int = 25
    n_reps: int = 40
    n_batches: int = 6
    start: date = date(2025, 1, 1)
    end: date = date(2026, 6, 30)
    invoices_per_active_day: float = 0.137
    n_random_changes: int = 460
    n_noops: int = 12
    t07_size: int = 60
    n_moved: int = 40
    n_early_invoices: int = 10
    split_date: date = date(2025, 10, 15)
    record_lag_days: int = 30

    @classmethod
    def tests(cls, seed: int = 42) -> SynthConfig:
        """The small configuration used by the test-suite: 150 accounts, 3 batches."""
        return cls(
            seed=seed,
            n_accounts=150,
            n_batches=3,
            n_random_changes=115,
            n_noops=4,
            t07_size=16,
            n_moved=10,
        )

    def with_seed(self, seed: int) -> SynthConfig:
        return replace(self, seed=seed)


@dataclass
class _Account:
    account_id: str
    onboard: date
    # (effective_date, (territory, rep, segment)) in effective-date order, first = onboarding
    timeline: list[tuple[date, tuple[str, str, str]]]
    in_t07: bool = False
    moved: bool = False
    early: bool = False

    def state_at(self, day: date) -> tuple[str, str, str]:
        state = self.timeline[0][1]
        for eff, attrs in self.timeline:
            if eff <= day:
                state = attrs
        return state


def _stamp(day: date, rng: random.Random, hour_lo: int = 8, hour_hi: int = 17) -> datetime:
    return datetime.combine(
        day, time(rng.randint(hour_lo, hour_hi), rng.randint(0, 59), rng.randint(0, 59))
    )


def _pick_other(rng: random.Random, pool: list[str], current: str) -> str:
    return rng.choice([p for p in pool if p != current])


def generate(config: SynthConfig, out_dir: Path) -> dict:
    """Write the Parquet sources and ``truth.json`` under ``out_dir``; return the truth."""
    rng = random.Random(config.seed)
    out_dir = Path(out_dir)
    (out_dir / "changes").mkdir(parents=True, exist_ok=True)
    for stale in (out_dir / "changes").glob("batch_*.parquet"):
        stale.unlink()

    territories = [f"T-{i:02d}" for i in range(1, config.n_territories + 1)]
    reps = [f"R-{i:02d}" for i in range(1, config.n_reps + 1)]
    pool_territories = [t for t in territories if t not in RESERVED]
    total_days = (config.end - config.start).days + 1

    ids = [f"A{i:04d}" for i in range(1, config.n_accounts + 1)]
    shuffled = ids[:]
    rng.shuffle(shuffled)
    t07_ids = set(shuffled[: config.t07_size])
    moved_ids = set(rng.sample(sorted(t07_ids), config.n_moved))
    early_ids = set(rng.sample(sorted(set(ids) - t07_ids), config.n_early_invoices))

    accounts: dict[str, _Account] = {}
    for account_id in ids:
        if account_id in t07_ids:
            onboard = config.start + timedelta(days=rng.randint(0, 150))
        elif account_id in early_ids:
            onboard = config.start + timedelta(days=rng.randint(60, 330))
        else:
            onboard = config.start + timedelta(days=rng.randint(0, 364))
        territory = SOURCE_TERRITORY if account_id in t07_ids else rng.choice(pool_territories)
        attrs = (
            territory,
            rng.choice(reps),
            rng.choices(SEGMENTS, SEGMENT_WEIGHTS)[0],
        )
        accounts[account_id] = _Account(
            account_id,
            onboard,
            [(onboard, attrs)],
            in_t07=account_id in t07_ids,
            moved=account_id in moved_ids,
            early=account_id in early_ids,
        )

    # (account_id, effective_date, attrs, recorded_at, category)
    events: list[tuple[str, date, tuple[str, str, str], datetime, str]] = []
    for acc in accounts.values():
        events.append(
            (
                acc.account_id,
                acc.onboard,
                acc.timeline[0][1],
                _stamp(acc.onboard, rng),
                "onboarding",
            )
        )

    # --- random change transitions --------------------------------------------------------
    eligible = [a for a in accounts.values() if not a.moved]
    per_account: dict[str, int] = {}
    for _ in range(config.n_random_changes):
        acc = rng.choice(eligible)
        per_account[acc.account_id] = per_account.get(acc.account_id, 0) + 1

    categories = ["on_date", "backdated", "correction", "revert"]
    weights = [70, 25, 3, 2]
    category_counts = {c: 0 for c in categories}
    last_day = config.end - timedelta(days=1)
    for account_id in sorted(per_account):
        acc = accounts[account_id]
        lo = acc.onboard + timedelta(days=3)
        span = (last_day - lo).days
        if span < 1:
            continue
        k = min(per_account[account_id], span)
        dates = sorted(lo + timedelta(days=d) for d in rng.sample(range(span + 1), k))
        states = [acc.timeline[0][1]]
        for eff in dates:
            current = states[-1]
            category = rng.choices(categories, weights)[0]
            if category == "revert" and (len(states) < 2 or states[-2] == current):
                category = "on_date"
            if category == "revert":
                new = states[-2]
                changed = None
            else:
                kind = rng.choices(["territory", "rep", "segment"], [65, 25, 10])[0]
                if kind == "territory" and acc.in_t07:
                    kind = "rep"
                t, r, s = current
                if kind == "territory":
                    t = _pick_other(rng, pool_territories, t)
                elif kind == "rep":
                    r = _pick_other(rng, reps, r)
                else:
                    s = _pick_other(rng, SEGMENTS, s)
                new = (t, r, s)
                changed = kind
            states.append(new)
            acc.timeline.append((eff, new))
            category_counts[category] += 1
            if category == "backdated":
                recorded = min(eff + timedelta(days=rng.randint(1, 60)), config.end)
                events.append((account_id, eff, new, _stamp(recorded, rng), category))
            elif category == "correction":
                t, r, s = new
                if changed == "territory":
                    wrong = (_pick_other(rng, pool_territories, t), r, s)
                elif changed == "rep":
                    wrong = (t, _pick_other(rng, reps, r), s)
                else:
                    wrong = (t, r, _pick_other(rng, SEGMENTS, s))
                fix_day = min(eff + timedelta(days=rng.randint(1, 10)), config.end)
                events.append((account_id, eff, wrong, _stamp(eff, rng, 8, 11), "correction_wrong"))
                events.append((account_id, eff, new, _stamp(fix_day, rng, 12, 17), category))
            else:
                events.append((account_id, eff, new, _stamp(eff, rng), category))

    # --- no-op re-sends: same attributes as the state already in effect ----------------------
    noops = 0
    attempts = 0
    while noops < config.n_noops and attempts < 1000:
        attempts += 1
        acc = rng.choice(eligible)
        day = acc.onboard + timedelta(days=rng.randint(1, max(1, (last_day - acc.onboard).days)))
        if day > last_day or any(eff == day for eff, _ in acc.timeline):
            continue
        events.append((acc.account_id, day, acc.state_at(day), _stamp(day, rng), "noop"))
        noops += 1

    # --- the injected split: T-07 -> T-26 for the moved accounts, recorded late --------------
    recorded_day = config.split_date + timedelta(days=config.record_lag_days)
    for i, account_id in enumerate(sorted(moved_ids)):
        acc = accounts[account_id]
        _, rep, segment = acc.timeline[0][1]
        new = (TARGET_TERRITORY, rep, segment)
        acc.timeline.append((config.split_date, new))
        stamp = datetime.combine(recorded_day, time(10, 0, 0)) + timedelta(seconds=i)
        events.append((account_id, config.split_date, new, stamp, "split"))

    # --- invoices -----------------------------------------------------------------------------
    invoices: list[tuple[date, str, int]] = []
    for acc in accounts.values():
        days = (config.end - acc.onboard).days + 1
        mean = config.invoices_per_active_day * days
        n = max(1, round(rng.gauss(mean, math.sqrt(mean))))
        size = rng.lognormvariate(math.log(900), 0.6)
        for _ in range(n):
            day = acc.onboard + timedelta(days=rng.randrange(days))
            invoices.append((day, acc.account_id, _cents(rng, size)))
    early_invoice_dates: dict[str, date] = {}
    for account_id in sorted(early_ids):
        acc = accounts[account_id]
        day = max(config.start, acc.onboard - timedelta(days=rng.randint(5, 40)))
        early_invoice_dates[account_id] = day
        invoices.append((day, account_id, _cents(rng, 900.0)))
    invoices.sort(key=lambda x: (x[0], x[1], x[2]))
    invoice_rows = [
        {
            "invoice_id": f"INV-{i:06d}",
            "account_id": account_id,
            "invoice_date": day,
            "net_amount_cents": cents,
        }
        for i, (day, account_id, cents) in enumerate(invoices, start=1)
    ]
    early_ids_out = [
        r["invoice_id"]
        for r in invoice_rows
        if r["account_id"] in early_invoice_dates
        and r["invoice_date"] == early_invoice_dates[r["account_id"]]
        and r["invoice_date"] < accounts[r["account_id"]].onboard
    ]

    # --- change files, split into batches by recorded date ------------------------------------
    events.sort(key=lambda e: (e[3], e[0], e[1]))

    def batch_of(stamp: datetime) -> int:
        offset = (stamp.date() - config.start).days
        return min(config.n_batches, 1 + offset * config.n_batches // total_days)

    change_rows = [
        {
            "change_id": f"C{i:06d}",
            "account_id": account_id,
            "territory_id": attrs[0],
            "rep_id": attrs[1],
            "segment": attrs[2],
            "effective_date": eff,
            "recorded_at": stamp,
            "batch_id": batch_of(stamp),
        }
        for i, (account_id, eff, attrs, stamp, _cat) in enumerate(events, start=1)
    ]
    change_schema = {
        "change_id": pl.String,
        "account_id": pl.String,
        "territory_id": pl.String,
        "rep_id": pl.String,
        "segment": pl.String,
        "effective_date": pl.Date,
        "recorded_at": pl.Datetime("us"),
        "batch_id": pl.Int32,
    }
    changes = pl.DataFrame(change_rows, schema=change_schema)
    for batch in range(1, config.n_batches + 1):
        changes.filter(pl.col("batch_id") == batch).write_parquet(
            out_dir / "changes" / f"batch_{batch:03d}.parquet"
        )

    pl.DataFrame(
        invoice_rows,
        schema={
            "invoice_id": pl.String,
            "account_id": pl.String,
            "invoice_date": pl.Date,
            "net_amount_cents": pl.Int64,
        },
    ).write_parquet(out_dir / "invoices.parquet")

    territory_rows = [
        {
            "territory_id": t,
            "territory_name": f"Territory {t[2:]}",
            "region": REGIONS[(int(t[2:]) - 1) % len(REGIONS)],
        }
        for t in territories + [TARGET_TERRITORY]
    ]
    pl.DataFrame(territory_rows).write_parquet(out_dir / "territories.parquet")
    pl.DataFrame(
        [
            {"rep_id": r, "rep_name": f"Rep {r[2:]}", "hire_year": 2012 + i % 13}
            for i, r in enumerate(reps)
        ]
    ).write_parquet(out_dir / "reps.parquet")

    # --- truth ----------------------------------------------------------------------------------
    window_end = recorded_day
    pre = post = window = 0
    for row in invoice_rows:
        if row["account_id"] not in moved_ids:
            continue
        if row["invoice_date"] < config.split_date:
            pre += row["net_amount_cents"]
        else:
            post += row["net_amount_cents"]
            if row["invoice_date"] < window_end:
                window += row["net_amount_cents"]
    truth = {
        "config": {
            k: (v.isoformat() if isinstance(v, date) else v) for k, v in asdict(config).items()
        },
        "source_territory": SOURCE_TERRITORY,
        "target_territory": TARGET_TERRITORY,
        "split_date": config.split_date.isoformat(),
        "recorded_date": recorded_day.isoformat(),
        "moved_accounts": sorted(moved_ids),
        "pre_split_revenue_cents": pre,
        "post_split_revenue_cents": post,
        "backdated_window_revenue_cents": window,
        "early_invoice_ids": early_ids_out,
        "invoice_total_cents": sum(r["net_amount_cents"] for r in invoice_rows),
        "stats": {
            "accounts": config.n_accounts,
            "territories": len(territory_rows),
            "reps": config.n_reps,
            "invoices": len(invoice_rows),
            "change_events": len(change_rows),
            "events_per_batch": [
                int(changes.filter(pl.col("batch_id") == b).height)
                for b in range(1, config.n_batches + 1)
            ],
            "random_change_mix": category_counts,
            "noop_events": noops,
        },
    }
    (out_dir / "truth.json").write_text(json.dumps(truth, indent=2, sort_keys=True) + "\n")
    return truth


def _cents(rng: random.Random, size: float) -> int:
    return max(500, int(round(size * rng.lognormvariate(0, 0.45) * 100)))


def load_truth(data_dir: Path) -> dict:
    return json.loads((Path(data_dir) / "truth.json").read_text())
