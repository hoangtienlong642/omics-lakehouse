"""DAG 1 - landing pipeline: hub version check, then for each project: download -> Bronze -> gate.

Params (Trigger DAG w/ config):
  project_ids  projects to (re)load; empty = only projects whose pinned manifest files differ from
               the last Bronze load (expression or clinical)
  release      expected source release, e.g. "gdc-dr40"; empty = whatever the manifest pins. The hub
               serves only its latest version, so this is a check, never a request for old data.
Each project is one mapped task group named after its project. Loads are idempotent: an unchanged
file is skipped, a changed one replaces that project's Bronze partition. When at least one project
was processed, the Bronze dataset is updated and the transform pipeline starts on its own.
"""
from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from orchestration.pipeline_common import BRONZE, DAG_KWARGS, label_project

with DAG(
    dag_id="landing_pipeline",
    description="Hub release check; per project: download -> Bronze -> quality gate",
    schedule=None,
    params={
        "project_ids": Param([], type="array", items={"type": "string"},
                             description="e.g. [\"TCGA-CHOL\"]; empty = projects with new or changed files"),
        "release": Param("", type="string", description="expected release (e.g. gdc-dr40); empty = manifest's"),
    },
    tags=["omics", "pipeline", "landing"],
    **DAG_KWARGS,
) as dag:
    check_release = BashOperator(
        task_id="check_release",
        bash_command="python -m ingestion.release_check "
                     "|| echo 'WARNING: release check failed (report only, nothing depends on it)'",
    )

    @task
    def resolve_projects(params=None) -> list[str]:
        """Validated against the manifest (so nothing else reaches the shell commands below)."""
        from pathlib import Path

        from ingestion.manifest import load_manifest
        from ingestion.pending import last_loaded_from_audit, resolve_projects as resolve

        manifest = Path("/opt/airflow/project/ingestion/manifest.yaml")
        entries = load_manifest(manifest, overlay=manifest.with_name("manifest.local.yaml"))
        projects = resolve(entries, last_loaded_from_audit(), params["project_ids"], params["release"] or None)
        print(f"projects to load: {projects or 'none'}")
        return projects

    @task_group(group_id="project")
    def per_project(project_id: str):
        @task.bash(map_index_template="{{ project_id }}")
        def download(project_id: str) -> str:
            label_project(project_id)
            return (f"python -m ingestion.download --landing s3://landing --pause 5 "
                    f"--only expression:{project_id} --only clinical:{project_id}")

        @task.bash(map_index_template="{{ project_id }}")
        def load_bronze(project_id: str) -> str:
            label_project(project_id)
            return f"python -m ingestion.bronze_loader --landing s3://landing --project {project_id}"

        @task.bash(map_index_template="{{ project_id }}")
        def gate(project_id: str) -> str:
            label_project(project_id)
            return f"python -m ingestion.ge_checks --project {project_id}"

        download(project_id) >> load_bronze(project_id) >> gate(project_id)

    @task(outlets=[BRONZE])
    def publish_bronze() -> None:
        """Updates the Bronze dataset: the transform pipeline is triggered by it."""

    per_project.expand(project_id=resolve_projects()) >> publish_bronze()
