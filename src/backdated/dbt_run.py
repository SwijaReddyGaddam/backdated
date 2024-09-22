"""Run the dbt project in-process through ``dbtRunner``, fully offline.

Everything dbt writes (profile, DuckDB file, logs, target directory) lives under one work
directory, so a run never touches the project directory or the user's own dbt profile.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

DB_NAME = "backdated.duckdb"
OK_STATUSES = {"success", "pass"}


class DbtError(RuntimeError):
    pass


def warehouse_dir() -> Path:
    """Locate the dbt project: ``$BACKDATED_WAREHOUSE``, the installed copy, or the repo copy."""
    override = os.environ.get("BACKDATED_WAREHOUSE")
    candidates = [Path(override)] if override else []
    here = Path(__file__).resolve()
    candidates += [here.parent / "warehouse", here.parents[2] / "warehouse"]
    for candidate in candidates:
        if (candidate / "dbt_project.yml").is_file():
            return candidate
    raise DbtError("dbt project not found; set BACKDATED_WAREHOUSE")


def db_path(workdir: Path) -> Path:
    return Path(workdir) / DB_NAME


def write_profile(workdir: Path) -> Path:
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    profile = workdir / "profiles.yml"
    profile.write_text(
        "backdated:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: duckdb\n"
        f"      path: {json.dumps(str(db_path(workdir)))}\n"
        "      threads: 1\n"
    )
    return profile


@dataclass
class DbtOutcome:
    success: bool
    results: list[tuple[str, str]] = field(default_factory=list)  # (node name, status)
    error: str | None = None

    @property
    def failures(self) -> list[tuple[str, str]]:
        return [(name, status) for name, status in self.results if status not in OK_STATUSES]

    def count(self, status: str) -> int:
        return sum(1 for _, s in self.results if s == status)


def _release_database() -> None:
    """Drop dbt-duckdb's process-wide DuckDB handle so the file can be opened by the caller
    (the oracle, the simulation) or by the next dbt invocation.

    The cached environment is a private adapter attribute (``_ENV``) and the public
    ``close_all_connections`` hook reads it too. Both steps are best effort: if a future adapter
    renames or removes the attribute, they are skipped and the run itself is unaffected.
    """
    try:
        from dbt.adapters.duckdb.connections import DuckDBConnectionManager
    except ImportError:  # pragma: no cover - the adapter is a hard dependency
        return
    env = getattr(DuckDBConnectionManager, "_ENV", None)
    close = getattr(env, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # noqa: BLE001 - releasing is best effort, the run already finished
            pass
    hook = getattr(DuckDBConnectionManager, "close_all_connections", None)
    if callable(hook):
        try:
            hook()
        except AttributeError:  # the hook itself reads the private cache attribute
            pass


def run_dbt(
    command: str,
    workdir: Path,
    data_dir: Path,
    max_batch: int | None = None,
    select: list[str] | None = None,
    verbose: bool = False,
    extra: list[str] | None = None,
) -> DbtOutcome:
    """Invoke ``dbt <command>`` for the warehouse project and summarise the node results."""
    from dbt.cli.main import dbtRunner

    os.environ.setdefault("DO_NOT_TRACK", "1")
    workdir = Path(workdir).resolve()
    profile = write_profile(workdir)
    variables: dict[str, object] = {"source_dir": str(Path(data_dir).resolve())}
    if max_batch is not None:
        variables["max_batch"] = max_batch
    args = ["--no-version-check", "--log-path", str(workdir / "logs")]
    if not verbose:
        args.append("--quiet")
    args += [
        command,
        "--project-dir",
        str(warehouse_dir()),
        "--profiles-dir",
        str(profile.parent),
        "--target-path",
        str(workdir / "target"),
        "--vars",
        json.dumps(variables),
    ]
    if select:
        args += ["--select", *select]
    args += extra or []

    try:
        result = dbtRunner().invoke(args)
    finally:
        _release_database()
    nodes: list[tuple[str, str]] = []
    inner = getattr(result.result, "results", None)
    for node_result in inner or []:
        nodes.append((node_result.node.name, str(node_result.status)))
    error = str(result.exception) if result.exception else None
    return DbtOutcome(result.success, nodes, error)
