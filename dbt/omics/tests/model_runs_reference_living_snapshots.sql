-- DQ-10 / BQ-12: every run names the Silver and cohort snapshots it read, and those snapshots still
-- exist (make maintain-tables tags them before expiring, so time travel to them keeps working).
select r.run_id, r.silver_snapshot_id, r.cohort_snapshot_id
from {{ ref('mart_model_metrics') }} r
left join iceberg.silver."expression_long$snapshots" s on s.snapshot_id = r.silver_snapshot_id
left join iceberg.gold."ml_cohort$snapshots" c on c.snapshot_id = r.cohort_snapshot_id
where r.silver_snapshot_id is null or r.cohort_snapshot_id is null or s.snapshot_id is null or c.snapshot_id is null
