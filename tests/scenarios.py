"""Hand-built datasets with known answers, written as the same Parquet layout the generator uses."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import polars as pl

Event = tuple[str, str, str, str, str, str]  # account, territory, rep, segment, effective, recorded


def write_dataset(
    root: Path,
    batches: list[list[Event]],
    invoices: list[tuple[str, str, str, int]],
    territories: list[str] | None = None,
) -> Path:
    """Write changes/batch_NNN.parquet, invoices, territories and reps under ``root``."""
    (root / "changes").mkdir(parents=True, exist_ok=True)
    counter = 0
    for number, events in enumerate(batches, start=1):
        rows = []
        for account, territory, rep, segment, effective, recorded in events:
            counter += 1
            rows.append(
                {
                    "change_id": f"c{counter:04d}",
                    "account_id": account,
                    "territory_id": territory,
                    "rep_id": rep,
                    "segment": segment,
                    "effective_date": date.fromisoformat(effective),
                    "recorded_at": datetime.fromisoformat(recorded),
                    "batch_id": number,
                }
            )
        pl.DataFrame(
            rows,
            schema={
                "change_id": pl.String,
                "account_id": pl.String,
                "territory_id": pl.String,
                "rep_id": pl.String,
                "segment": pl.String,
                "effective_date": pl.Date,
                "recorded_at": pl.Datetime("us"),
                "batch_id": pl.Int32,
            },
        ).write_parquet(root / "changes" / f"batch_{number:03d}.parquet")
    pl.DataFrame(
        [
            {
                "invoice_id": inv,
                "account_id": account,
                "invoice_date": date.fromisoformat(day),
                "net_amount_cents": cents,
            }
            for inv, account, day, cents in invoices
        ],
        schema={
            "invoice_id": pl.String,
            "account_id": pl.String,
            "invoice_date": pl.Date,
            "net_amount_cents": pl.Int64,
        },
    ).write_parquet(root / "invoices.parquet")
    names = territories or ["T-1", "T-2", "T-3", "T-4"]
    pl.DataFrame(
        [{"territory_id": t, "territory_name": t, "region": "north"} for t in names]
    ).write_parquet(root / "territories.parquet")
    pl.DataFrame([{"rep_id": "R-1", "rep_name": "Rep 1", "hire_year": 2020}]).write_parquet(
        root / "reps.parquet"
    )
    return root
