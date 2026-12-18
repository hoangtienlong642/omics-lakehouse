"""MLflow tracking (BR-24): every run records the input snapshot, the seed and the code version."""
import re
import uuid

import mlflow
import pytest

from ml.tracking import code_version, start_run


@pytest.fixture()
def experiment():
    name = f"test-tracking-{uuid.uuid4().hex[:8]}"
    yield name
    client = mlflow.tracking.MlflowClient()
    exp = client.get_experiment_by_name(name)
    if exp is not None:
        client.delete_experiment(exp.experiment_id)


def test_start_run_logs_snapshot_id_and_seed(experiment):
    run_id = start_run(snapshot_id=123456789, seed=42, params={"top_variance": 5000}, experiment=experiment)
    mlflow.end_run()
    run = mlflow.tracking.MlflowClient().get_run(run_id)
    assert run.data.params["silver_snapshot_id"] == "123456789"
    assert run.data.params["seed"] == "42" and run.data.params["top_variance"] == "5000"
    assert run.data.tags["code_version"] == code_version()


def test_code_version_is_the_checked_out_commit():
    assert re.fullmatch(r"[0-9a-f]{40}", code_version())
