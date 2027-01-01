"""High-volume reindexing and nested vector migration. Keep the existing /dataimport command separate."""
from __future__ import annotations

import json
from enum import StrEnum
from pathlib import Path

import typer
import yaml

from solradm.migration.engine import Run, control, make_plan
from solradm.migration.plan import Inventory, Spec
from solradm.migration.solr import discover
from .subapp import app

migration = typer.Typer(no_args_is_help=True)
app.add_typer(migration, name="migrate", help="Reindex flat collections or convert vectors to children on Solr 9 and 10.")


class Stage(StrEnum):
    scan = "scan"
    transform = "transform"
    build = "build"
    direct = "direct"


def _plan(file, state, inventory, stage=None, shards=None):
    spec = Spec.model_validate(yaml.safe_load(file.read_text()))
    if not spec.kube:
        spec.worker = str(Path(spec.worker).resolve())
    if stage:
        spec = spec.model_copy(update={"strategy": stage.value if stage in (Stage.direct, Stage.build) else "build",
                                       "install": False})
    inv = Inventory.model_validate(yaml.safe_load(inventory.read_text())) if inventory else discover(spec)
    make_plan(state, spec, inv, stage.value if stage else spec.strategy, set(shards.split(",")) if shards else None)
    return Run(state)


def _report(run):
    typer.echo(json.dumps(run.summary(), indent=2))


def _execute(run, resume=False):
    try:
        run.execute(resume)
    finally:
        _report(run)


@migration.command()
def plan(file: Path, state: Path, inventory: Path | None = None):
    """Discover and pin a committed source and target layout in a new state directory."""
    _report(_plan(file, state, inventory))


@migration.command()
def benchmark(file: Path, state: Path, stage: Stage, shards: str = typer.Option(...),
              inventory: Path | None = None):
    """Time selected comma-separated source shards. Direct writes to an empty pilot collection."""
    _execute(_plan(file, state, inventory, stage, shards))


@migration.command()
def start(state: Path):
    """Start a planned migration in the foreground."""
    _execute(Run(state))


@migration.command()
def status(state: Path, details: bool = False):
    """Show durable counters, rates, failures and the vector histogram."""
    run = Run(state)
    if details:
        typer.echo(json.dumps({"summary": run.summary(), "jobs": run.jobs}, indent=2))
    else:
        _report(run)


@migration.command()
def pause(state: Path):
    """Stop scheduling new Jobs and let active Jobs finish."""
    control(state, "pause")


@migration.command()
def resume(state: Path):
    """Recover interrupted work or retry failed partitions."""
    _execute(Run(state), True)


@migration.command()
def validate(state: Path, rescan: bool = False):
    """Reconcile every recorded partition, checksum and live replica count."""
    run = Run(state)
    run.validate(rescan=rescan)
    _report(run)


@migration.command()
def abort(state: Path):
    """Cancel active workers and leave artifacts in place for inspection."""
    control(state, "abort")
