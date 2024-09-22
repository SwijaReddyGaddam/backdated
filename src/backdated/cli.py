"""Command line interface: generate, build, simulate, oracle-check, bridge."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from . import bridge as bridge_mod
from . import oracle as oracle_mod
from . import simulate as simulate_mod
from .dbt_run import DbtError, db_path, run_dbt
from .synth import SynthConfig, generate, load_truth

app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="Type 2 account dimensions that re-split history when a change is backdated.",
)

DataOpt = Annotated[Path, typer.Option("--data", help="Directory with the Parquet sources.")]
WorkOpt = Annotated[
    Path, typer.Option("--workdir", help="Directory for the DuckDB file and dbt output.")
]


@app.command("generate")
def generate_cmd(
    out: Annotated[Path, typer.Option("--out", help="Output directory.")] = Path("data"),
    seed: Annotated[int, typer.Option(help="Random seed.")] = 42,
    size: Annotated[
        str, typer.Option(help="'full' (600 accounts) or 'tests' (150 accounts).")
    ] = "full",
) -> None:
    """Write the seeded synthetic sources and truth.json."""
    if size not in {"full", "tests"}:
        raise typer.BadParameter("size must be 'full' or 'tests'")
    config = SynthConfig() if size == "full" else SynthConfig.tests()
    truth = generate(config.with_seed(seed), out)
    stats = truth["stats"]
    typer.echo(
        f"wrote {stats['accounts']} accounts, {stats['invoices']} invoices and "
        f"{stats['change_events']} change events in {config.n_batches} batches to {out}"
    )


@app.command()
def build(
    data: DataOpt = Path("data"),
    workdir: WorkOpt = Path("work"),
    max_batch: Annotated[int | None, typer.Option(help="Highest visible change batch.")] = None,
    select: Annotated[list[str] | None, typer.Option(help="dbt node selection.")] = None,
    verbose: Annotated[bool, typer.Option(help="Show dbt's own log.")] = False,
) -> None:
    """Run `dbt build` (models, data tests and unit tests) against DuckDB."""
    outcome = run_dbt("build", workdir, data, max_batch, select, verbose)
    if outcome.error:
        typer.echo(f"dbt failed: {outcome.error}", err=True)
        raise typer.Exit(1)
    typer.echo(
        f"dbt build: {outcome.count('success')} models built, "
        f"{outcome.count('pass')} data and unit tests passed, "
        f"{len(outcome.failures)} failed"
    )
    for name, status in outcome.failures:
        typer.echo(f"  {status}: {name}", err=True)
    if not outcome.success:
        raise typer.Exit(1)
    typer.echo(f"warehouse: {db_path(workdir)}")


@app.command()
def simulate(
    data: DataOpt = Path("data"),
    workdir: WorkOpt = Path("work"),
    batches: Annotated[int, typer.Option(help="Number of batches to release.")] = 6,
    verbose: Annotated[bool, typer.Option(help="Show dbt's own log.")] = False,
) -> None:
    """Release batches one by one; check incremental == full refresh == oracle after each."""
    try:
        results = simulate_mod.simulate(data, workdir, batches, verbose)
    except DbtError as exc:
        typer.echo(f"dbt failed: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(simulate_mod.format_log(results))
    if not all(r.ok for r in results):
        typer.echo("simulation FAILED", err=True)
        raise typer.Exit(1)
    typer.echo(f"all {len(results)} batches: incremental == full refresh == oracle")


@app.command("oracle-check")
def oracle_check(
    data: DataOpt = Path("data"),
    workdir: WorkOpt = Path("work"),
    max_batch: Annotated[int | None, typer.Option(help="Highest visible change batch.")] = None,
) -> None:
    """Compare both dimensions, expanded day by day, with the brute-force oracle."""
    failed = False
    for table in ("dim_account_scd2", "dim_account_scd2_incr"):
        report = oracle_mod.check_dimension(db_path(workdir), data, table, max_batch)
        typer.echo(
            f"{table}: {report.accounts} accounts, {report.account_days} account-days compared, "
            f"{report.mismatches} mismatched"
        )
        for line in report.examples:
            typer.echo(f"  {line}", err=True)
        failed = failed or not report.ok
    if failed:
        raise typer.Exit(1)


@app.command()
def bridge(
    workdir: WorkOpt = Path("work"),
    data: Annotated[
        Path | None, typer.Option("--data", help="If given, check against truth.json.")
    ] = None,
    territory: Annotated[list[str] | None, typer.Option(help="Only these territories.")] = None,
    accounts: Annotated[bool, typer.Option(help="List the accounts that moved.")] = False,
) -> None:
    """Print the restatement bridge and the naive-snapshot misattribution."""
    rows = bridge_mod.read_bridge(db_path(workdir), territory)
    typer.echo(bridge_mod.format_bridge(rows))
    if accounts:
        for r in rows:
            typer.echo(f"{r.territory_id}: {', '.join(r.accounts_moved)}")
    naive = bridge_mod.read_naive(db_path(workdir))
    typer.echo("")
    typer.echo(
        f"naive snapshot misattributes {bridge_mod.dollars(naive.misattributed_cents)} of "
        f"{bridge_mod.dollars(naive.total_cents)} ({naive.misattributed_invoices} invoices, "
        f"{naive.accounts_affected} accounts)"
    )
    if data is not None:
        truth = load_truth(data)
        src, dst = truth["source_territory"], truth["target_territory"]
        credited = bridge_mod.naive_credited(db_path(workdir), src, dst)
        typer.echo(
            f"naive snapshot credits {bridge_mod.dollars(credited)} of {dst} revenue to {src} "
            f"between {truth['split_date']} and {truth['recorded_date']} "
            f"(truth: {bridge_mod.dollars(truth['backdated_window_revenue_cents'])})"
        )
        if credited != truth["backdated_window_revenue_cents"]:
            raise typer.Exit(1)
