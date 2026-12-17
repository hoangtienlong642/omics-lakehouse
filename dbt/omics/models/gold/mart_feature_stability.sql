-- BQ-06 / BR-20: how often each gene was selected across the folds of a run.
with picks as (
    select run_id, method, gene_id, count(distinct fold) as n_folds_selected
    from {{ source('ml', 'ml_selected_features') }} group by run_id, method, gene_id
),
markers as (select distinct hgnc_symbol from {{ ref('ref_marker_genes') }})
select r.run_id, r.run_name, r.split, r.model, r.is_latest, r.stability_jaccard,
       p.method, p.gene_id, g.hgnc_symbol, p.n_folds_selected,
       cast(p.n_folds_selected as double) / r.n_splits                  as selection_frequency,
       m.hgnc_symbol is not null                                         as is_known_marker
from picks p
join {{ ref('mart_model_metrics') }} r on r.run_id = p.run_id
left join {{ ref('dim_gene') }} g on g.ensembl_id = p.gene_id
left join markers m on m.hgnc_symbol = g.hgnc_symbol
