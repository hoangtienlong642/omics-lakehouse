-- BR-05: a representative tumor sample is either in the ML cohort or says why not.
select sample_id from {{ ref('ml_cohort') }}
where in_cohort = (cohort_exclusion_reason is not null)
