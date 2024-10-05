from __future__ import annotations

import json
import shutil

from typer.testing import CliRunner

from backdated.cli import app

runner = CliRunner()


def test_generate_writes_sources_and_truth(tmp_path):
    result = runner.invoke(
        app, ["generate", "--out", str(tmp_path), "--size", "tests", "--seed", "3"]
    )
    assert result.exit_code == 0, result.output
    assert "150 accounts" in result.output and "3 batches" in result.output
    assert json.loads((tmp_path / "truth.json").read_text())["config"]["seed"] == 3
    assert sorted(p.name for p in (tmp_path / "changes").iterdir()) == [
        "batch_001.parquet",
        "batch_002.parquet",
        "batch_003.parquet",
    ]


def test_generate_rejects_an_unknown_size(tmp_path):
    result = runner.invoke(app, ["generate", "--out", str(tmp_path), "--size", "huge"])
    assert result.exit_code != 0


def test_build_oracle_check_and_bridge(small_built, tmp_path):
    work = tmp_path / "work"
    built = runner.invoke(app, ["build", "--data", str(small_built.data), "--workdir", str(work)])
    assert built.exit_code == 0, built.output
    assert "65 data and unit tests passed" in built.output and "0 failed" in built.output

    checked = runner.invoke(
        app, ["oracle-check", "--data", str(small_built.data), "--workdir", str(work)]
    )
    assert checked.exit_code == 0, checked.output
    assert checked.output.count("0 mismatched") == 2

    shown = runner.invoke(
        app,
        ["bridge", "--workdir", str(work), "--data", str(small_built.data), "--territory", "T-07"],
    )
    assert shown.exit_code == 0, shown.output
    assert "T-07" in shown.output and "naive snapshot credits" in shown.output


def test_oracle_check_exits_nonzero_on_a_corrupted_dimension(small_built, tmp_path):
    import duckdb

    work = tmp_path / "work"
    work.mkdir()
    shutil.copy(small_built.db, work / "backdated.duckdb")
    con = duckdb.connect(str(work / "backdated.duckdb"))
    con.execute("update dim_account_scd2 set territory_id = 'T-99' where version_no = 1")
    con.close()
    result = runner.invoke(
        app, ["oracle-check", "--data", str(small_built.data), "--workdir", str(work)]
    )
    assert result.exit_code == 1


def test_simulate_command_prints_one_line_per_batch(small_built, tmp_path):
    result = runner.invoke(
        app,
        [
            "simulate",
            "--data",
            str(small_built.data),
            "--workdir",
            str(tmp_path / "sim"),
            "--batches",
            "2",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "all 2 batches: incremental == full refresh == oracle" in result.output
