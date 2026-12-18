"""DAG 2 - transform pipeline (dbt): Bronze -> Silver -> Gold, per project where it can be.

Starts by itself when the landing pipeline updated Bronze, or manually.
Params:
  project_ids  projects to rebuild (an idempotent upsert of their Silver/Gold partitions); empty =
               projects whose current Bronze load is not in Silver yet
Order: shared Silver tables (seed, dim_gene, dim_sample, clinical: whole tables, seconds) -> one
mapped group per project (silver.expression_long, gold.mart_qc_sample) -> shared Gold (ml_cohort,
cohort overview, data health) -> tests -> the cohort dataset (the ML pipeline starts on it).
"""
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from orchestration.pipeline_common import BRONZE, COHORT, DAG_KWARGS, DBT, DBT_ARGS, label_project

with DAG(
    dag_id="transform_pipeline",
    description="dbt: shared Silver dims -> per project Silver/Gold partitions -> shared Gold -> tests",
    schedule=[BRONZE],
    params={"project_ids": Param([], type="array", items={"type": "string"},
                                 description="e.g. [\"TCGA-CHOL\"]; empty = projects with a new Bronze load")},
    tags=["omics", "pipeline", "transform"],
    **DAG_KWARGS,
) as dag:
    @task
    def resolve_projects(params=None) -> list[str]:
        import json
        import os
        import re
        import subprocess

        requested = params["project_ids"]
        bad = [p for p in requested if not re.fullmatch(r"TCGA-[A-Z]+", p)]
        if bad:
            raise ValueError(f"not TCGA project ids: {bad}")       # they end up in shell commands
        if requested:
            return sorted(set(requested))
        out = subprocess.run([os.environ["DBT_BIN"], "--no-use-colors", "run-operation", "pending_list",
                              "--args", "{model: expression_long}", "--project-dir", "dbt/omics"],
                             cwd="/opt/airflow/project", capture_output=True, text=True, check=True).stdout
        projects = json.loads(re.search(r"PENDING_PROJECTS=(\[.*\])", out).group(1))
        print(f"projects to rebuild: {projects or 'none'}")
        return projects

    shared_silver = BashOperator(task_id="shared_silver",
                                 bash_command=f"{DBT} seed {DBT_ARGS} && {DBT} run -s dim_gene dim_sample clinical {DBT_ARGS}")

    @task_group(group_id="project")
    def per_project(project_id: str):
        @task.bash(map_index_template="{{ project_id }}")
        def silver_expression(project_id: str) -> str:
            label_project(project_id)
            return f"{DBT} run -s expression_long --vars '{{projects: [{project_id}]}}' {DBT_ARGS}"

        @task.bash(map_index_template="{{ project_id }}")
        def gold_qc(project_id: str) -> str:
            label_project(project_id)
            return f"{DBT} run -s mart_qc_sample --vars '{{projects: [{project_id}]}}' {DBT_ARGS}"

        silver_expression(project_id) >> gold_qc(project_id)

    # runs even when no project needed a rebuild (e.g. only clinical changed): the shared tables are cheap
    shared_gold = BashOperator(task_id="shared_gold", trigger_rule="none_failed",
                               bash_command=f"{DBT} run -s gold --exclude mart_qc_sample tag:ml_results {DBT_ARGS}")
    tests = BashOperator(task_id="tests", bash_command=f"{DBT} test -s silver gold --exclude tag:ml_results {DBT_ARGS}")

    @task(outlets=[COHORT])
    def publish_cohort() -> None:
        """Updates the cohort dataset: the ML pipeline is triggered by it."""

    groups = per_project.expand(project_id=resolve_projects())
    shared_silver >> groups
    groups >> shared_gold >> tests >> publish_cohort()
