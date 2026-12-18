{#-
  Batched incremental builds. The single Trino worker (~1.2 GB per query) can neither write all 33
  partitions of silver.expression_long nor hold per-sample medians of all 11k samples in one query,
  so these models (re)build a few projects per dbt run and scripts/build_batched.sh repeats the run
  until nothing is pending. "Pending" = a (project_id, ingest_id) pair upstream that the target does
  not hold yet, so reloading one project in Bronze rebuilds exactly that project downstream.
  `--full-refresh` treats the target as empty (the first run replaces it, later runs fill it).
-#}

{#- Newest successful Bronze expression load per project (written by the loader after Bronze commits). -#}
{% macro current_expression_loads_sql() -%}
    select project_id, ingest_id from (
        select project_id, ingest_id,
               row_number() over (partition by project_id order by ingested_at desc) as rn
        from {{ source('audit', 'ingest_audit') }}
        where status = 'loaded' and coalesce(dataset, 'expression') = 'expression' and project_id like 'TCGA-%'
    ) where rn = 1
{%- endmacro %}

{#- Upstream (project_id, ingest_id) pairs each batched model follows. -#}
{% macro batched_upstream_sql(model_name) -%}
    {%- if model_name == 'expression_long' -%}
        {{ current_expression_loads_sql() }}
    {%- elif model_name == 'mart_qc_sample' -%}
        select distinct project_id, ingest_id from {{ ref('expression_long') }}
    {%- else -%}
        {{ exceptions.raise_compiler_error("no batched build defined for " ~ model_name) }}
    {%- endif -%}
{%- endmacro %}

{% macro batched_schema(model_name) -%}
    {{ 'silver' if model_name == 'expression_long' else 'gold' }}
{%- endmacro %}

{#- (project_id, ingest_id) pairs to build for `model_name`, at most `limit`, by project.
    `projects` (a list, e.g. from --vars '{projects: [TCGA-CHOL]}' passed by the transform DAG) forces
    exactly those projects to be rebuilt (delete+insert = an idempotent upsert of their partitions),
    whether pending or not; without it, the pending ones. -#}
{% macro pending_projects_sql(model_name, limit=none, projects=none) -%}
    {%- set existing = none if flags.FULL_REFRESH else
        adapter.get_relation(target.database, batched_schema(model_name), model_name) %}
    select project_id, ingest_id from (
        {{ batched_upstream_sql(model_name) }}
        {% if projects %}
        ) where project_id in ({% for p in projects %}'{{ p }}'{% if not loop.last %}, {% endif %}{% endfor %})
        {% elif existing is not none %}
        except
        select distinct project_id, ingest_id from {{ existing }}
        )
        {% else %}
        )
        {% endif %}
    order by project_id
    {% if limit is not none %} limit {{ limit }} {% endif %}
{%- endmacro %}

{#- `dbt run-operation pending_count --args '{model: expression_long}'` prints PENDING=<n>. -#}
{% macro pending_count(model) %}
    {% set result = run_query("select count(*) from (" ~ pending_projects_sql(model) ~ ")") %}
    {{ print("PENDING=" ~ result.columns[0].values()[0]) }}
{% endmacro %}

{#- `dbt run-operation pending_list --args '{model: expression_long}'` prints PENDING_PROJECTS=<json list>. -#}
{% macro pending_list(model) %}
    {% set result = run_query("select distinct project_id from (" ~ pending_projects_sql(model) ~ ") order by 1") %}
    {{ print("PENDING_PROJECTS=" ~ tojson(result.columns[0].values() | list)) }}
{% endmacro %}
