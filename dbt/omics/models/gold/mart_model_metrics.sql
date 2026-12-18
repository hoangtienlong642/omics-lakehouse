-- BQ-07 / BQ-09 / BQ-11: one row per run, with the majority baseline of the same data next to it
-- and, for each pipeline, the gap between the patient split and leave-TSS-out.
-- A project collected at a single site (LAML) has no training sample in its leave-TSS-out fold, so
-- it is unpredictable there by construction; *_multi_site metrics leave such projects out so the
-- drop measures reliance on site batch, not this artefact.
with runs as (
    select *,
           row_number() over (partition by model, selector, split, seed order by created_at desc) = 1 as is_latest
    from {{ source('ml', 'ml_runs') }}
),
baseline as (
    select silver_snapshot_id, cohort_snapshot_id, max_by(balanced_accuracy, created_at) as baseline_balanced_accuracy
    from runs where model = 'majority' group by silver_snapshot_id, cohort_snapshot_id
),
single_site as (
    select project_id from {{ ref('ml_cohort') }} where in_cohort group by project_id having count(distinct tss) = 1
),
multi_site as (
    -- balanced accuracy = mean per-class recall, over projects sampled at two or more sites
    select run_id, avg(recall) as balanced_accuracy_multi_site, count(*) as n_multi_site_classes
    from (select run_id, true_project,
                 avg(case when true_project = predicted_project then 1e0 else 0e0 end) as recall
          from {{ source('ml', 'ml_predictions') }}
          where true_project not in (select project_id from single_site)
          group by run_id, true_project)
    group by run_id
),
tss as (
    select r.model, r.selector, r.seed, r.silver_snapshot_id,
           max_by(r.balanced_accuracy, r.created_at) as tss_balanced_accuracy,
           max_by(ms.balanced_accuracy_multi_site, r.created_at) as tss_balanced_accuracy_multi_site
    from runs r left join multi_site ms on ms.run_id = r.run_id
    where r.split = 'leave_tss_out' group by r.model, r.selector, r.seed, r.silver_snapshot_id
)
select
    r.run_id, r.run_name, r.tier, r.split, r.model, r.selector, r.k, r.n_splits, r.seed,
    r.n_samples, r.n_classes,
    r.accuracy, r.accuracy_std, r.balanced_accuracy, r.balanced_accuracy_std, r.macro_f1, r.macro_f1_std,
    r.roc_auc_ovr, r.stability_jaccard, r.fit_seconds,
    b.baseline_balanced_accuracy,
    r.balanced_accuracy - b.baseline_balanced_accuracy                         as lift_over_baseline,
    case when r.split = 'patient' then r.balanced_accuracy - t.tss_balanced_accuracy end as drop_under_leave_tss_out,
    ms.balanced_accuracy_multi_site,
    ms.n_multi_site_classes,
    case when r.split = 'patient' then ms.balanced_accuracy_multi_site - t.tss_balanced_accuracy_multi_site end
        as drop_under_leave_tss_out_multi_site,
    r.silver_snapshot_id, r.cohort_snapshot_id, r.code_version, r.created_at, r.is_latest
from runs r
left join baseline b on b.silver_snapshot_id = r.silver_snapshot_id and b.cohort_snapshot_id = r.cohort_snapshot_id
left join multi_site ms on ms.run_id = r.run_id
left join tss t on t.model = r.model and t.selector = r.selector and t.seed = r.seed
               and t.silver_snapshot_id = r.silver_snapshot_id
