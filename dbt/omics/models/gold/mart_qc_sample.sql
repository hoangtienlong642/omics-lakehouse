-- Per-sample expression summary and QC status (DQ-08, BR-04).
-- Build one project at a time: median aggregation across all projects exceeds Trino memory.
{{ config(materialized='incremental', incremental_strategy='delete+insert',
          unique_key='project_id', on_schema_change='fail',
          properties={'partitioning': "ARRAY['project_id']"}) }}
{% set projects = var('projects', []) %}
{% if execute and (projects | length != 1 or projects[0] not in var('tcga_projects')) %}
    {{ exceptions.raise_compiler_error("mart_qc_sample requires one of the 33 TCGA projects: --vars '{projects: [TCGA-CHOL]}'") }}
{% endif %}
{% set project_id = projects[0] if projects else '__PROJECT_REQUIRED__' %}
with batch as (
    select distinct project_id, ingest_id
    from {{ ref('expression_long') }}
    where project_id = '{{ project_id }}'
),
stats as (
    select
        e.project_id,
        e.sample_id,
        count(*)                                                as n_genes,
        -- exact median (sorted values, mean of the two middle ones): approx_percentile depends on the
        -- order partial digests are merged in, so QC flags near the threshold moved between rebuilds
        element_at(array_sort(array_agg(e.value)), cast((count(*) + 1) / 2 as integer)) / 2
          + element_at(array_sort(array_agg(e.value)), cast(count(*) / 2 + 1 as integer)) / 2 as median_expr,
        avg(e.value)                                            as mean_expr,
        stddev_samp(e.value)                                    as sd_expr,
        avg(case when e.value = 0 then 1e0 else 0e0 end)        as zero_fraction
    from {{ ref('expression_long') }} e
    where e.project_id in (select project_id from batch)
    group by e.project_id, e.sample_id
),
project_center as (
    select project_id,
           element_at(array_sort(array_agg(median_expr)), cast((count(*) + 1) / 2 as integer)) / 2
             + element_at(array_sort(array_agg(median_expr)), cast(count(*) / 2 + 1 as integer)) / 2 as project_median
    from stats group by project_id
),
project_spread as (
    select s.project_id,
           element_at(array_sort(array_agg(abs(s.median_expr - c.project_median))), cast((count(*) + 1) / 2 as integer)) / 2
             + element_at(array_sort(array_agg(abs(s.median_expr - c.project_median))), cast(count(*) / 2 + 1 as integer)) / 2 as mad
    from stats s join project_center c on c.project_id = s.project_id
    group by s.project_id
),
scored as (
    -- robust z (Iglewicz & Hoaglin): 1.4826 * MAD estimates the SD; floor 0.05 avoids dividing by ~0
    select s.*,
           (s.median_expr - c.project_median) / greatest(1.4826 * p.mad, 0.05) as robust_z
    from stats s
    join project_center c on c.project_id = s.project_id
    join project_spread p on p.project_id = s.project_id
)
select
    d.sample_id,
    d.project_id,
    d.is_tumor,
    d.is_representative,
    d.exclusion_reason,
    case
        when not d.has_expression or q.sample_id is null then 'no_expression'
        when coalesce(q.sd_expr, 0) = 0                  then 'constant_values'
        when q.robust_z < -3.5                           then 'low_median_outlier'
        else 'ok'
    end                as qc_status,
    q.n_genes,
    q.median_expr,
    q.mean_expr,
    q.sd_expr,
    q.zero_fraction,
    q.robust_z,
    b.ingest_id
from {{ ref('dim_sample') }} d
join batch b on b.project_id = d.project_id
left join scored q on q.sample_id = d.sample_id
