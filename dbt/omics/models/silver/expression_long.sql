-- Protein-coding expression, version-free gene ids, one partition per project.
-- Each run (re)builds up to var('expression_projects_per_run') projects whose current Bronze load
-- is not in Silver yet (macros/pending_projects.sql); delete+insert on project_id replaces exactly
-- those partitions. scripts/build_batched.sh loops until no project is pending.
{%- set batch = var('expression_projects_per_run', 3) %}
with batch as (
    {{ pending_projects_sql('expression_long', limit=batch, projects=var('projects', none)) }}
)
select
    s.sample_id,
    g.ensembl_id  as gene_id,
    b.value,
    b.project_id,
    b.ingest_id,
    b.source_release
from {{ source('bronze', 'expression_long') }} b
join {{ ref('dim_gene') }} g
  on g.ensembl_id_versioned = b.gene_id and g.is_protein_coding
join {{ ref('dim_sample') }} s
  on s.sample_id = b.sample_barcode and s.project_id = b.project_id and s.participant_id is not null
where b.project_id in (select project_id from batch)
