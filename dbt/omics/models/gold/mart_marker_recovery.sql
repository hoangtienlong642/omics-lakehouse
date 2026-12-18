-- BQ-08 in one table: for each run with per-class genes and each project that has known markers,
-- how many of those markers are among the class's top genes.
with markers as (
    select project_id, count(*) as n_markers from {{ ref('ref_marker_genes') }} group by project_id
),
hits as (
    select run_id, project_id, count(*) as n_found,
           array_join(array_agg(hgnc_symbol order by rank), ', ') as markers_found,
           min(rank) as best_rank
    from {{ ref('mart_feature_importance') }} where is_marker_for_project group by run_id, project_id
),
runs as (
    select distinct run_id, run_name, model, selector, is_latest from {{ ref('mart_feature_importance') }}
    where project_id <> '*'
)
select r.run_id, r.run_name, r.model, r.selector, r.is_latest, m.project_id, m.n_markers,
       coalesce(h.n_found, 0) as n_found, h.markers_found, h.best_rank
from runs r cross join markers m
left join hits h on h.run_id = r.run_id and h.project_id = m.project_id
