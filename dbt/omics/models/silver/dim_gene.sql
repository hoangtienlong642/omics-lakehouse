-- GENCODE v36 genes, version stripped (BR-06), protein-coding flag (BR-07).
-- `_PAR_Y` twins are always 0 (GDC masks chrY PAR) and would collide with the X copy once the
-- version is stripped, so they are dropped here (domain doc section 11 #12).
with genes as (
    select * from {{ source('bronze', 'ref_gene_annotation') }}
    where ensembl_id_versioned not like '%\_PAR\_Y' escape '\'
)
select
    regexp_extract(ensembl_id_versioned, '^(ENSG[0-9]+)\.[0-9]+$', 1)                 as ensembl_id,
    cast(regexp_extract(ensembl_id_versioned, '\.([0-9]+)$', 1) as integer)          as ensembl_version,
    ensembl_id_versioned,
    hgnc_symbol,
    hgnc_id,
    gene_type,
    gene_type = 'protein_coding'                                                     as is_protein_coding,
    count(*) over (partition by hgnc_symbol) > 1 and hgnc_symbol is not null         as is_ambiguous_symbol
from genes
