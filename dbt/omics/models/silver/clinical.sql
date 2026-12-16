-- One row per sample with clinical data; text -> types, "not reported" spellings -> NULL.
-- Stage: the first staging system present (AJCC pathologic, AJCC clinical, FIGO, Ann Arbor, Masaoka, IGCCCG).
with pivoted as (
    select
        project_id,
        sample_barcode as sample_id,
        max(ingest_id) as ingest_id,
        max(source_release) as source_release,
        max(case when field = 'sample_type.samples' then value end)                                   as sample_type_name,
        max(case when field = 'gender.demographic' then value end)                                    as gender,
        max(case when field = 'race.demographic' then value end)                                      as race,
        max(case when field = 'ethnicity.demographic' then value end)                                 as ethnicity,
        max(case when field = 'vital_status.demographic' then value end)                              as vital_status,
        max(case when field = 'age_at_earliest_diagnosis_in_years.diagnoses.xena_derived' then value end) as age_at_diagnosis_years,
        max(case when field = 'age_at_index.demographic' then value end)                              as age_at_index,
        max(case when field = 'year_of_diagnosis.diagnoses' then value end)                           as year_of_diagnosis,
        max(case when field = 'days_to_death.demographic' then value end)                             as days_to_death,
        max(case when field = 'days_to_last_follow_up.diagnoses' then value end)                      as days_to_last_follow_up,
        max(case when field = 'primary_diagnosis.diagnoses' then value end)                           as primary_diagnosis,
        max(case when field = 'disease_type' then value end)                                          as disease_type,
        max(case when field = 'primary_site' then value end)                                          as primary_site,
        max(case when field = 'tissue_or_organ_of_origin.diagnoses' then value end)                   as tissue_or_organ_of_origin,
        max(case when field = 'ajcc_pathologic_stage.diagnoses' then value end)                       as ajcc_pathologic,
        max(case when field = 'ajcc_clinical_stage.diagnoses' then value end)                         as ajcc_clinical,
        max(case when field = 'figo_stage.diagnoses' then value end)                                  as figo,
        max(case when field = 'ann_arbor_clinical_stage.diagnoses' then value end)                    as ann_arbor,
        max(case when field = 'masaoka_stage.diagnoses' then value end)                               as masaoka,
        max(case when field = 'igcccg_stage.diagnoses' then value end)                                as igcccg
    from {{ source('bronze', 'clinical_long') }}
    group by project_id, sample_barcode
),
cleaned as (
    select
        sample_id, project_id, ingest_id, source_release,
        {{ null_if_unknown('sample_type_name') }}         as sample_type_name,
        {{ null_if_unknown('gender') }}                   as gender,
        {{ null_if_unknown('race') }}                     as race,
        {{ null_if_unknown('ethnicity') }}                as ethnicity,
        {{ null_if_unknown('vital_status') }}             as vital_status,
        try_cast({{ null_if_unknown('age_at_diagnosis_years') }} as double)                 as age_at_diagnosis_years,
        cast(try_cast({{ null_if_unknown('age_at_index') }} as double) as integer)          as age_at_index,
        cast(try_cast({{ null_if_unknown('year_of_diagnosis') }} as double) as integer)     as year_of_diagnosis,
        try_cast({{ null_if_unknown('days_to_death') }} as double)                          as days_to_death,
        try_cast({{ null_if_unknown('days_to_last_follow_up') }} as double)                 as days_to_last_follow_up,
        {{ null_if_unknown('primary_diagnosis') }}        as primary_diagnosis,
        {{ null_if_unknown('disease_type') }}             as disease_type,
        {{ null_if_unknown('primary_site') }}             as primary_site,
        {{ null_if_unknown('tissue_or_organ_of_origin') }} as tissue_or_organ_of_origin,
        {{ null_if_unknown('ajcc_pathologic') }} as ajcc_pathologic, {{ null_if_unknown('ajcc_clinical') }} as ajcc_clinical,
        {{ null_if_unknown('figo') }} as figo, {{ null_if_unknown('ann_arbor') }} as ann_arbor,
        {{ null_if_unknown('masaoka') }} as masaoka, {{ null_if_unknown('igcccg') }} as igcccg
    from pivoted
)
select
    sample_id,
    regexp_extract(sample_id, '^(TCGA-[A-Z0-9]{2}-[A-Z0-9]{4})', 1) as participant_id,
    project_id,
    sample_type_name, gender, race, ethnicity, vital_status,
    age_at_diagnosis_years, age_at_index, year_of_diagnosis, days_to_death, days_to_last_follow_up,
    primary_diagnosis, disease_type, primary_site, tissue_or_organ_of_origin,
    coalesce(ajcc_pathologic, ajcc_clinical, figo, ann_arbor, masaoka, igcccg) as tumor_stage,
    case
        when ajcc_pathologic is not null then 'ajcc_pathologic'
        when ajcc_clinical is not null then 'ajcc_clinical'
        when figo is not null then 'figo'
        when ann_arbor is not null then 'ann_arbor'
        when masaoka is not null then 'masaoka'
        when igcccg is not null then 'igcccg'
    end as stage_system,
    ingest_id,
    source_release
from cleaned
