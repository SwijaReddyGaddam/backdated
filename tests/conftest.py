from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import pytest

from backdated.dbt_run import DbtOutcome, db_path, run_dbt
from backdated.synth import SynthConfig, generate

os.environ.setdefault("DO_NOT_TRACK", "1")


@dataclass
class Built:
    data: Path
    workdir: Path
    outcome: DbtOutcome
    truth: dict

    @property
    def db(self) -> Path:
        return db_path(self.workdir)


def _build(tmp_path_factory: pytest.TempPathFactory, name: str, config: SynthConfig) -> Built:
    root = tmp_path_factory.mktemp(name)
    data = root / "data"
    truth = generate(config, data)
    workdir = root / "work"
    outcome = run_dbt("build", workdir, data)
    assert outcome.success, outcome.failures
    return Built(data, workdir, outcome, truth)


@pytest.fixture(scope="session")
def full_built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    return _build(tmp_path_factory, "full", SynthConfig())


@pytest.fixture(scope="session")
def small_built(tmp_path_factory: pytest.TempPathFactory) -> Built:
    return _build(tmp_path_factory, "small", SynthConfig.tests())
