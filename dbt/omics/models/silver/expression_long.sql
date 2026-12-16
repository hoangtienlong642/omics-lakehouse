-- Protein-coding expression, version-free gene ids, one partition per project.
-- Rebuild exactly one project per run to keep the Trino query within memory limits.
{{ config(materialized='incremental', incremental_strategy='delete+insert',
          unique_key='project_id', on_schema_change='fail',
          properties={'partitioning': "ARRAY['project_id']", 'sorted_by': "ARRAY['gene_id', 'sample_id']"}) }}
{% set projects = var('projects', []) %}
{% if execute and (projects | length != 1 or projects[0] not in var('tcga_projects')) %}
    {{ exceptions.raise_compiler_error("expression_long requires one of the 33 TCGA projects: --vars '{projects: [TCGA-CHOL]}'") }}
{% endif %}
{% set project_id = projects[0] if projects else '__PROJECT_REQUIRED__' %}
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
where b.project_id = '{{ project_id }}'
