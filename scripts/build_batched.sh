#!/usr/bin/env bash
# Build dbt layers on the single-worker Trino: plain models in one run, the batched models
# (macros/pending_projects.sql) a few projects per run until nothing is pending, then the tests.
#   bash scripts/build_batched.sh silver        # make silver
#   bash scripts/build_batched.sh gold          # make gold
#   bash scripts/build_batched.sh gold_core     # Gold without the marts on ML results (pipeline, before ML)
#   bash scripts/build_batched.sh gold_ml       # only the marts on ml.* results (pipeline, after ML)
#   FULL_REFRESH=1 bash scripts/build_batched.sh silver   # rebuild everything (after a logic change)
set -euo pipefail
LAYER="${1:?usage: build_batched.sh silver|gold|gold_core|gold_ml}"
DBT="${DBT_BIN:-dbt} --no-use-colors"     # Airflow runs dbt from its own venv (DBT_BIN)
ARGS=(--project-dir dbt/omics)
BATCH="${PROJECTS_PER_RUN:-3}"
SELECT="$LAYER"; EXCLUDE=()
case "$LAYER" in
  silver)    PLAIN=(dim_gene dim_sample clinical); BATCHED=expression_long ;;
  gold)      PLAIN=();                            BATCHED=mart_qc_sample ;;
  gold_core) PLAIN=();                            BATCHED=mart_qc_sample; SELECT=gold; EXCLUDE=(--exclude tag:ml_results) ;;
  gold_ml)   $DBT build -s tag:ml_results "${ARGS[@]}"; exit $? ;;
  *) echo "unknown layer $LAYER" >&2; exit 2 ;;
esac
FULL=(); [ "${FULL_REFRESH:-0}" = "1" ] && FULL=(--full-refresh)

[ ${#PLAIN[@]} -gt 0 ] && $DBT run -s "${PLAIN[@]}" "${FULL[@]}" "${ARGS[@]}"
first=1
for i in $(seq 1 40); do
  if [ $first = 1 ] && [ ${#FULL[@]} -gt 0 ]; then pending=all; else
    pending=$($DBT run-operation pending_count --args "{model: $BATCHED}" "${ARGS[@]}" | sed -n 's/.*PENDING=\([0-9]*\).*/\1/p')
  fi
  echo "$BATCHED: ${pending} project(s) pending"
  [ "${pending}" = "0" ] && break
  if [ $first = 1 ]; then $DBT run -s "$BATCHED" "${FULL[@]}" --vars "{expression_projects_per_run: $BATCH, qc_projects_per_run: $BATCH}" "${ARGS[@]}"
  else $DBT run -s "$BATCHED" --vars "{expression_projects_per_run: $BATCH, qc_projects_per_run: $BATCH}" "${ARGS[@]}"; fi
  first=0
done
[ "${pending}" = "0" ] || { echo "still pending after 40 runs" >&2; exit 1; }
# The rest of the layer (models that summarise the batched one), then every test of the layer.
$DBT run -s "$SELECT" --exclude "$BATCHED" "${PLAIN[@]}" "${EXCLUDE[@]:1}" "${FULL[@]}" "${ARGS[@]}"
$DBT test -s "$SELECT" "${EXCLUDE[@]}" "${ARGS[@]}"
