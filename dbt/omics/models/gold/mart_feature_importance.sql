-- BQ-08 / BR-21: the genes that drive each class (logistic regression: largest positive
-- coefficients; random forest: global importance, project_id '*'), with their HGNC symbol and
-- whether they are a known tissue marker of that cancer type.
select r.run_id, r.run_name, r.model, r.selector, r.is_latest,
       f.project_id, f.rank, f.gene_id, g.hgnc_symbol, f.importance,
       m.hgnc_symbol is not null as is_marker_for_project
from {{ source('ml', 'ml_feature_importance') }} f
join {{ ref('mart_model_metrics') }} r on r.run_id = f.run_id
left join {{ ref('dim_gene') }} g on g.ensembl_id = f.gene_id
left join {{ ref('ref_marker_genes') }} m on m.project_id = f.project_id and m.hgnc_symbol = g.hgnc_symbol
