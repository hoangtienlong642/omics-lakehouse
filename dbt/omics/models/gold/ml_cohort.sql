-- The ML cohort (Task 12): representative tumor samples; QC-flagged ones excluded with a reason.
select
    d.sample_id,
    d.participant_id,
    d.project_id,
    d.tss,
    d.sample_type_code,
    d.vial,
    c.year_of_diagnosis,
    case when c.year_of_diagnosis is not null
         then cast(c.year_of_diagnosis / 5 * 5 as varchar) || '-' || cast(c.year_of_diagnosis / 5 * 5 + 4 as varchar)
    end                                         as diagnosis_era,
    q.qc_status,
    q.qc_status = 'ok'                          as in_cohort,
    case q.qc_status
        when 'low_median_outlier' then 'qc_low_median_outlier'
        when 'constant_values'    then 'qc_constant_values'
    end                                         as cohort_exclusion_reason
from {{ source('silver', 'dim_sample') }} d
join {{ ref('mart_qc_sample') }} q on q.sample_id = d.sample_id
left join {{ source('silver', 'clinical') }} c on c.sample_id = d.sample_id
where d.is_representative and d.is_tumor
