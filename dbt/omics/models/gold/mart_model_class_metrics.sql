-- Which cancer types are easy or hard to classify, per run (BR-22).
select r.run_id, r.run_name, r.split, r.model, r.selector, r.is_latest,
       c.project_id, c.precision, c.recall, c.f1, c.support
from {{ source('ml', 'ml_class_metrics') }} c
join {{ ref('mart_model_metrics') }} r on r.run_id = c.run_id
