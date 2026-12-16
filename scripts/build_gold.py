"""Build sample QC per project, then the shared dbt Gold cohort models."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parents[1]
PROJECT_DIR = ROOT / "dbt" / "omics"
PROJECT_ID = re.compile(r"TCGA-[A-Z0-9]+\Z")


def dbt_args() -> list[str]:
    return [os.environ.get("DBT_BIN", "dbt"), "--no-use-colors"]


def dbt_paths() -> list[str]:
    return [
        "--project-dir", str(PROJECT_DIR),
        "--profiles-dir", str(PROJECT_DIR),
    ]


def silver_projects(command: list[str]) -> list[str]:
    result = subprocess.run(
        command + ["run-operation", "list_silver_projects"] + dbt_paths(),
        cwd=ROOT, capture_output=True, text=True, check=True,
    )
    matches = re.findall(r"^SILVER_PROJECTS=(\[.*\])$", result.stdout, re.MULTILINE)
    if len(matches) != 1:
        raise RuntimeError("dbt did not return exactly one SILVER_PROJECTS list")
    return json.loads(matches[0])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("projects", nargs="*", help="TCGA project IDs; default: all projects in Silver")
    args = parser.parse_args()

    command = dbt_args()
    requested = args.projects or os.environ.get("PROJECTS", "").split()
    projects = sorted(set(requested or silver_projects(command)))
    if not projects:
        parser.error("no projects found in Silver expression_long")
    invalid = [project for project in projects if not PROJECT_ID.fullmatch(project)]
    if invalid:
        parser.error(f"invalid project IDs: {invalid}")

    for project in projects:
        print(f"Building Gold QC: {project}", flush=True)
        subprocess.run(
            command + ["run", "-s", "mart_qc_sample", "--vars", json.dumps({"projects": [project]})]
            + dbt_paths(),
            cwd=ROOT, check=True,
        )

    print("Building Gold cohort models", flush=True)
    subprocess.run(command + ["run", "-s", "ml_cohort", "mart_cohort_overview"] + dbt_paths(),
                   cwd=ROOT, check=True)


if __name__ == "__main__":
    main()
