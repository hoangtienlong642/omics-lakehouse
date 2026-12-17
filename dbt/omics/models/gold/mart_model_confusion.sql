-- BQ-10 / BR-23: which cancer type is mistaken for which (off-diagonal cells only).
with cells as (
    select c.run_id, c.true_project, c.predicted_project, c.n,
           sum(c.n) over (partition by c.run_id, c.true_project) as n_true
    from {{ source('ml', 'ml_confusion') }} c
)
select r.run_id, r.run_name, r.split, r.model, r.selector, r.is_latest,
       cells.true_project, cells.predicted_project, cells.n,
       cast(cells.n as double) / nullif(cells.n_true, 0) as share_of_true,
       row_number() over (partition by cells.run_id order by cells.n desc, cells.true_project, cells.predicted_project)
           as rank_in_run
from cells
join {{ ref('mart_model_metrics') }} r on r.run_id = cells.run_id
where cells.true_project <> cells.predicted_project and cells.n > 0
