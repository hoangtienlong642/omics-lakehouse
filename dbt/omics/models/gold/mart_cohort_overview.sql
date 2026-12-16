-- BQ-01: samples in, samples kept, and why the rest are out, per project.
with qc as (
    select project_id, count_if(qc_status not in ('ok', 'no_expression')) as n_qc_flagged
    from {{ ref('mart_qc_sample') }} group by project_id
),
cohort as (
    select project_id, count_if(in_cohort) as n_ml_cohort, count_if(not in_cohort) as n_qc_excluded
    from {{ ref('ml_cohort') }} group by project_id
)
select
    d.project_id,
    count(*)                                                                    as n_samples_raw,
    count_if(d.has_expression)                                                  as n_with_expression,
    count(distinct case when d.has_expression then d.participant_id end)        as n_participants,
    count_if(d.has_expression and d.is_tumor)                                   as n_tumor,
    count_if(d.has_expression and d.is_normal)                                  as n_normal,
    count_if(d.is_representative and d.is_tumor)                                as n_samples_kept,
    count_if(d.is_representative and d.is_normal)                               as n_normal_kept,
    count_if(d.exclusion_reason = 'no_expression')                              as n_excluded_no_expression,
    count_if(d.exclusion_reason = 'lower_priority_sample_of_participant')       as n_excluded_lower_priority,
    count_if(d.exclusion_reason in ('unparseable_barcode', 'not_tumor_or_normal')) as n_excluded_other,
    coalesce(max(qc.n_qc_flagged), 0)                                           as n_qc_flagged,
    coalesce(max(co.n_qc_excluded), 0)                                          as n_qc_excluded,
    coalesce(max(co.n_ml_cohort), 0)                                            as n_ml_cohort,
    count(distinct case when d.has_expression then d.tss end)                   as n_tss
from {{ source('silver', 'dim_sample') }} d
left join qc on qc.project_id = d.project_id
left join cohort co on co.project_id = d.project_id
group by d.project_id
