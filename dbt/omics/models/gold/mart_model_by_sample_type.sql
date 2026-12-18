-- Accuracy by sample type (user request: are metastatic `06` samples, mostly SKCM, classified worse?).
select r.run_id, r.run_name, r.split, r.model, r.selector, r.is_latest,
       c.sample_type_code,
       count(*)                                                        as n,
       avg(case when p.true_project = p.predicted_project then 1e0 else 0e0 end) as accuracy
from {{ source('ml', 'ml_predictions') }} p
join {{ ref('ml_cohort') }} c on c.sample_id = p.sample_id
join {{ ref('mart_model_metrics') }} r on r.run_id = p.run_id
group by r.run_id, r.run_name, r.split, r.model, r.selector, r.is_latest, c.sample_type_code
