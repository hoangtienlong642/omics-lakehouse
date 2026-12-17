"""MLflow tracking (BR-24): each run records the Iceberg snapshot of its input, the seed, the
parameters and the code version, so a result in Gold can be traced back (BQ-12)."""
import os
from pathlib import Path

os.environ.setdefault("GIT_PYTHON_REFRESH", "quiet")   # no git binary in the images; code_version reads .git
import mlflow  # noqa: E402

EXPERIMENT = os.environ.get("MLFLOW_EXPERIMENT_NAME", "omics-pancancer")
ROOT = Path(__file__).resolve().parents[1]


def code_version(repo: Path = ROOT) -> str:
    """Commit checked out in `repo` (read from .git, no git binary needed); 'unknown' outside a repo."""
    git = repo / ".git"
    try:
        head = (git / "HEAD").read_text().strip()
        if not head.startswith("ref: "):
            return head
        ref = head[5:]
        if (git / ref).exists():
            return (git / ref).read_text().strip()
        for line in (git / "packed-refs").read_text().splitlines():
            if line.endswith(" " + ref):
                return line.split()[0]
    except OSError:
        pass
    return "unknown"


def start_run(snapshot_id: int, seed: int, params: dict, experiment: str | None = None,
              run_name: str | None = None) -> str:
    """Start (and leave active) an MLflow run with the lineage every result needs; returns its id."""
    mlflow.set_experiment(experiment or EXPERIMENT)
    run = mlflow.start_run(run_name=run_name)
    mlflow.log_params({"silver_snapshot_id": snapshot_id, "seed": seed, **params})
    mlflow.set_tags({"code_version": code_version()})
    return run.info.run_id
