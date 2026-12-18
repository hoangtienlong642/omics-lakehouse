"""DAG 3 - ML pipeline: batch diagnostics, classification experiments, Gold marts on the results.

Starts by itself when the transform pipeline updated the cohort, or manually. Not per project: the
pan-cancer classifier needs all 33 cancer types together.
Params:
  tier  "fast" (default, ~10 min) or "full" (anova_l1 + extra seeds, ~30 min; never skipped)
  seed  random seed of the folds and models
ml_needed exits 99 (downstream skipped) when every fast-tier configuration already has a run on the
current Silver snapshot and cohort content.
Airflow Variable ml_auto_run=off (set by `make pipeline SKIP_ML=1`, used by `make demo`) also skips the runs
started by the cohort Dataset; manual runs (`make ml`) are never skipped by it.
"""
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from orchestration.pipeline_common import COHORT, DAG_KWARGS

with DAG(
    dag_id="ml_pipeline",
    description="Batch diagnostics -> experiments (MLflow + ml.*) -> Gold ML marts",
    schedule=[COHORT],
    params={"tier": Param("fast", enum=["fast", "full"]), "seed": Param(42, type="integer")},
    tags=["omics", "pipeline", "ml"],
    **DAG_KWARGS,
) as dag:
    ml_needed = BashOperator(task_id="ml_needed", skip_on_exit_code=99,
                             bash_command='[ "{{ dag_run.run_type }}" = dataset_triggered ] && '
                                          '[ "{{ var.value.get(\'ml_auto_run\', \'on\') }}" = off ] && exit 99; '
                                          '[ "{{ params.tier }}" = full ] && exit 0; python -m ml.needs_rerun')
    batch_analysis = BashOperator(task_id="batch_analysis", bash_command="python -m ml.batch",
                                  env={"SPARK_DRIVER_MEMORY": "1536m"})
    experiment = BashOperator(task_id="experiment",
                              bash_command="python -m ml.run_experiment --tier {{ params.tier }} --seed {{ params.seed }}")
    gold_ml = BashOperator(task_id="gold_ml", bash_command="bash scripts/build_batched.sh gold_ml")
    ml_needed >> batch_analysis >> experiment >> gold_ml
